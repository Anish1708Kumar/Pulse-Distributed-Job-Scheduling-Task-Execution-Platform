package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/pulse-scheduler/pulse/internal/domain"
)

// PostgresStore implements the Store interface backed by a PostgreSQL 15+ database.
type PostgresStore struct {
	pool *pgxpool.Pool
}

// NewPostgresStore creates a new PostgresStore with an established connection pool.
func NewPostgresStore(ctx context.Context, dsn string) (*PostgresStore, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parsing postgres dsn: %w", err)
	}

	config.MaxConns = 25
	config.MinConns = 5
	config.MaxConnLifetime = 30 * time.Minute
	config.MaxConnIdleTime = 5 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("connecting to postgres pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pinging postgres pool: %w", err)
	}

	return &PostgresStore{pool: pool}, nil
}

// Ping checks database connectivity.
func (s *PostgresStore) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// Close terminates all pool connections.
func (s *PostgresStore) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

// CreateJob persists a new job using an atomic ON CONFLICT DO NOTHING clause.
//
// Distributed Systems Decision (Idempotency Handling):
// Instead of a check-then-insert pattern (which suffers from classic race conditions
// under concurrent submission), we use PostgreSQL's atomic UNIQUE constraint with ON CONFLICT DO NOTHING.
//
// We structure a single CTE query:
//  1. Attempt the INSERT using both unique indexes on non-null idempotency keys.
//  2. If the insertion succeeded, the CTE yields 1 row with created=true.
//  3. If a conflict occurred, the fallback reads the existing row with created=false.
//     If the winner committed after the statement took its snapshot, a retry can see that row.
func (s *PostgresStore) CreateJob(ctx context.Context, job *domain.Job) (*domain.Job, bool, error) {
	if job == nil {
		return nil, false, errors.New("job cannot be nil")
	}

	if job.IdempotencyKey != nil && *job.IdempotencyKey != "" {
		query := `
			WITH inserted AS (
				INSERT INTO jobs (
					id, queue, payload, priority, status, max_retries, attempt_count,
					run_after, cron_expr, idempotency_key, created_at, updated_at
				)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
				ON CONFLICT (idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
				RETURNING id, queue, payload, priority, status, max_retries, attempt_count,
				          run_after, cron_expr, idempotency_key, created_at, updated_at
			)
			SELECT id, queue, payload, priority, status, max_retries, attempt_count,
			       run_after, cron_expr, idempotency_key, created_at, updated_at, true AS created
			FROM inserted
			UNION ALL
			SELECT id, queue, payload, priority, status, max_retries, attempt_count,
			       run_after, cron_expr, idempotency_key, created_at, updated_at, false AS created
			FROM jobs
			WHERE idempotency_key = $10 AND NOT EXISTS (SELECT 1 FROM inserted);
		`

		var (
			res            domain.Job
			rawPayload     []byte
			cronExpr       *string
			idempotencyKey *string
			created        bool
		)

		args := []any{
			job.ID,
			job.Queue,
			job.Payload,
			job.Priority,
			job.Status.String(),
			job.MaxRetries,
			job.AttemptCount,
			job.RunAfter,
			job.CronExpr,
			job.IdempotencyKey,
			job.CreatedAt,
			job.UpdatedAt,
		}
		readResult := func() error {
			return s.pool.QueryRow(ctx, query, args...).Scan(
				&res.ID,
				&res.Queue,
				&rawPayload,
				&res.Priority,
				&res.Status,
				&res.MaxRetries,
				&res.AttemptCount,
				&res.RunAfter,
				&cronExpr,
				&idempotencyKey,
				&res.CreatedAt,
				&res.UpdatedAt,
				&created,
			)
		}
		err := readResult()
		if errors.Is(err, pgx.ErrNoRows) {
			err = readResult()
		}
		if err != nil {
			return nil, false, fmt.Errorf("upserting job with idempotency key: %w", err)
		}

		res.Payload = rawPayload
		res.CronExpr = cronExpr
		res.IdempotencyKey = idempotencyKey

		if created {
			// Populate the idempotency_keys tracking table for fast lookup / TTL bookkeeping
			_, _ = s.pool.Exec(ctx, `
				INSERT INTO idempotency_keys (key, job_id, created_at)
				VALUES ($1, $2, $3)
				ON CONFLICT (key) DO NOTHING;
			`, *job.IdempotencyKey, res.ID, res.CreatedAt)
		}

		return &res, created, nil
	}

	// Non-idempotent submission: standard direct insert
	query := `
		INSERT INTO jobs (
			id, queue, payload, priority, status, max_retries, attempt_count,
			run_after, cron_expr, idempotency_key, created_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
		RETURNING id, queue, payload, priority, status, max_retries, attempt_count,
		          run_after, cron_expr, idempotency_key, created_at, updated_at;
	`

	var (
		res            domain.Job
		rawPayload     []byte
		cronExpr       *string
		idempotencyKey *string
	)

	err := s.pool.QueryRow(ctx, query,
		job.ID,
		job.Queue,
		job.Payload,
		job.Priority,
		job.Status.String(),
		job.MaxRetries,
		job.AttemptCount,
		job.RunAfter,
		job.CronExpr,
		job.IdempotencyKey,
		job.CreatedAt,
		job.UpdatedAt,
	).Scan(
		&res.ID,
		&res.Queue,
		&rawPayload,
		&res.Priority,
		&res.Status,
		&res.MaxRetries,
		&res.AttemptCount,
		&res.RunAfter,
		&cronExpr,
		&idempotencyKey,
		&res.CreatedAt,
		&res.UpdatedAt,
	)
	if err != nil {
		return nil, false, fmt.Errorf("inserting job: %w", err)
	}

	res.Payload = rawPayload
	res.CronExpr = cronExpr
	res.IdempotencyKey = idempotencyKey

	return &res, true, nil
}

// GetJobByID retrieves a single job domain object.
func (s *PostgresStore) GetJobByID(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	query := `
		SELECT id, queue, payload, priority, status, max_retries, attempt_count,
		       run_after, cron_expr, idempotency_key, created_at, updated_at
		FROM jobs
		WHERE id = $1;
	`
	var (
		job            domain.Job
		rawPayload     []byte
		cronExpr       *string
		idempotencyKey *string
	)

	err := s.pool.QueryRow(ctx, query, id).Scan(
		&job.ID,
		&job.Queue,
		&rawPayload,
		&job.Priority,
		&job.Status,
		&job.MaxRetries,
		&job.AttemptCount,
		&job.RunAfter,
		&cronExpr,
		&idempotencyKey,
		&job.CreatedAt,
		&job.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrJobNotFound
		}
		return nil, fmt.Errorf("querying job: %w", err)
	}

	job.Payload = rawPayload
	job.CronExpr = cronExpr
	job.IdempotencyKey = idempotencyKey

	return &job, nil
}

// GetJob retrieves a job along with all its execution attempts.
func (s *PostgresStore) GetJob(ctx context.Context, id uuid.UUID) (*domain.JobWithAttempts, error) {
	job, err := s.GetJobByID(ctx, id)
	if err != nil {
		return nil, err
	}

	attemptQuery := `
		SELECT id, job_id, worker_id, started_at, finished_at, outcome, error_message, attempt_number, created_at
		FROM job_attempts
		WHERE job_id = $1
		ORDER BY attempt_number ASC;
	`
	rows, err := s.pool.Query(ctx, attemptQuery, id)
	if err != nil {
		return nil, fmt.Errorf("querying job attempts: %w", err)
	}
	defer rows.Close()

	var attempts []domain.Attempt
	for rows.Next() {
		var (
			att      domain.Attempt
			errMsg   *string
			finAt    *time.Time
			outcome  string
		)
		if err := rows.Scan(
			&att.ID,
			&att.JobID,
			&att.WorkerID,
			&att.StartedAt,
			&finAt,
			&outcome,
			&errMsg,
			&att.AttemptNumber,
			&att.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("scanning attempt row: %w", err)
		}
		att.FinishedAt = finAt
		att.Outcome = domain.AttemptOutcome(outcome)
		att.ErrorMessage = errMsg
		attempts = append(attempts, att)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating attempt rows: %w", err)
	}

	return &domain.JobWithAttempts{
		Job:      *job,
		Attempts: attempts,
	}, nil
}

// ListJobs returns jobs matching the filter with cursor pagination.
func (s *PostgresStore) ListJobs(ctx context.Context, filter domain.JobListFilter) ([]domain.Job, *string, error) {
	limit := filter.Limit
	if limit <= 0 || limit > 100 {
		limit = 20
	}

	query := `
		SELECT id, queue, payload, priority, status, max_retries, attempt_count,
		       run_after, cron_expr, idempotency_key, created_at, updated_at
		FROM jobs
		WHERE ($1::text IS NULL OR status = $1)
		  AND ($2::text IS NULL OR queue = $2)
		  AND ($3::timestamptz IS NULL OR created_at < $3)
		ORDER BY created_at DESC
		LIMIT $4;
	`

	var (
		statusParam *string
		cursorTime  *time.Time
	)
	if filter.Status != nil {
		str := filter.Status.String()
		statusParam = &str
	}
	if filter.Cursor != nil && *filter.Cursor != "" {
		parsed, err := time.Parse(time.RFC3339Nano, *filter.Cursor)
		if err == nil {
			cursorTime = &parsed
		}
	}

	// Fetch limit + 1 to detect if next page exists
	rows, err := s.pool.Query(ctx, query, statusParam, filter.Queue, cursorTime, limit+1)
	if err != nil {
		return nil, nil, fmt.Errorf("listing jobs: %w", err)
	}
	defer rows.Close()

	var jobs []domain.Job
	for rows.Next() {
		var (
			j              domain.Job
			rawPayload     []byte
			cronExpr       *string
			idempotencyKey *string
		)
		if err := rows.Scan(
			&j.ID,
			&j.Queue,
			&rawPayload,
			&j.Priority,
			&j.Status,
			&j.MaxRetries,
			&j.AttemptCount,
			&j.RunAfter,
			&cronExpr,
			&idempotencyKey,
			&j.CreatedAt,
			&j.UpdatedAt,
		); err != nil {
			return nil, nil, fmt.Errorf("scanning listed job: %w", err)
		}
		j.Payload = rawPayload
		j.CronExpr = cronExpr
		j.IdempotencyKey = idempotencyKey
		jobs = append(jobs, j)
	}

	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterating listed jobs: %w", err)
	}

	var nextCursor *string
	if len(jobs) > limit {
		lastItem := jobs[limit-1]
		cursorStr := lastItem.CreatedAt.Format(time.RFC3339Nano)
		nextCursor = &cursorStr
		jobs = jobs[:limit]
	}

	return jobs, nextCursor, nil
}

// CancelJob cancels a job.
//
// Distributed Systems Decision (Handling Running Jobs):
// If the job is in StatusPending or StatusQueued, it transitions immediately to StatusCancelled.
// If the job is in StatusRunning, it transitions to StatusCancelled in the database.
// The active worker checks the job's cancellation status on its periodic heartbeat/lease renewal.
// Upon observing StatusCancelled, the worker aborts execution and abandons task results.
// If the job is already terminal (succeeded, failed, dead_lettered), cancellation is rejected.
func (s *PostgresStore) CancelJob(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("beginning cancel transaction: %w", err)
	}
	defer tx.Rollback(ctx)

	var (
		currentStatus  string
		cronExpr       *string
		idempotencyKey *string
		job            domain.Job
		rawPayload     []byte
	)

	selectQuery := `
		SELECT id, queue, payload, priority, status, max_retries, attempt_count,
		       run_after, cron_expr, idempotency_key, created_at, updated_at
		FROM jobs
		WHERE id = $1
		FOR UPDATE;
	`
	err = tx.QueryRow(ctx, selectQuery, id).Scan(
		&job.ID,
		&job.Queue,
		&rawPayload,
		&job.Priority,
		&currentStatus,
		&job.MaxRetries,
		&job.AttemptCount,
		&job.RunAfter,
		&cronExpr,
		&idempotencyKey,
		&job.CreatedAt,
		&job.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, domain.ErrJobNotFound
		}
		return nil, fmt.Errorf("locking job for cancellation: %w", err)
	}

	status := domain.JobStatus(currentStatus)
	job.Status = status
	job.Payload = rawPayload
	job.CronExpr = cronExpr
	job.IdempotencyKey = idempotencyKey

	if status == domain.StatusCancelled {
		return &job, nil // Idempotent cancellation
	}

	if status.IsTerminal() {
		return nil, domain.ErrJobTerminal
	}

	if err := domain.ValidateTransition(status, domain.StatusCancelled); err != nil {
		return nil, err
	}

	updateQuery := `
		UPDATE jobs
		SET status = $1, updated_at = NOW()
		WHERE id = $2
		RETURNING updated_at;
	`
	err = tx.QueryRow(ctx, updateQuery, domain.StatusCancelled.String(), id).Scan(&job.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("updating status to cancelled: %w", err)
	}
	job.Status = domain.StatusCancelled

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("committing cancellation: %w", err)
	}

	return &job, nil
}

// UpdateJobStatus updates the status with an atomic transition check.
func (s *PostgresStore) UpdateJobStatus(ctx context.Context, id uuid.UUID, from, to domain.JobStatus) error {
	if err := domain.ValidateTransition(from, to); err != nil {
		return err
	}

	query := `
		UPDATE jobs
		SET status = $1, updated_at = NOW()
		WHERE id = $2 AND status = $3;
	`
	tag, err := s.pool.Exec(ctx, query, to.String(), id, from.String())
	if err != nil {
		return fmt.Errorf("updating job status: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("job %s could not transition from %s to %s: status changed or not found", id, from, to)
	}
	return nil
}

// RecordJobRetry updates status, increments attempt_count, and sets the next run_after time.
func (s *PostgresStore) RecordJobRetry(ctx context.Context, id uuid.UUID, nextRunAfter time.Time, nextStatus domain.JobStatus) error {
	query := `
		UPDATE jobs
		SET status = $1, attempt_count = attempt_count + 1, run_after = $2, updated_at = NOW()
		WHERE id = $3;
	`
	tag, err := s.pool.Exec(ctx, query, nextStatus.String(), nextRunAfter, id)
	if err != nil {
		return fmt.Errorf("recording job retry: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrJobNotFound
	}
	return nil
}

// CreateAttempt persists a worker attempt log.
func (s *PostgresStore) CreateAttempt(ctx context.Context, attempt *domain.Attempt) error {
	query := `
		INSERT INTO job_attempts (
			id, job_id, worker_id, started_at, finished_at, outcome, error_message, attempt_number, created_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9);
	`
	_, err := s.pool.Exec(ctx, query,
		attempt.ID,
		attempt.JobID,
		attempt.WorkerID,
		attempt.StartedAt,
		attempt.FinishedAt,
		string(attempt.Outcome),
		attempt.ErrorMessage,
		attempt.AttemptNumber,
		attempt.CreatedAt,
	)
	if err != nil {
		return fmt.Errorf("recording attempt: %w", err)
	}
	return nil
}

// FinishAttempt updates an execution attempt record upon completion.
func (s *PostgresStore) FinishAttempt(ctx context.Context, attemptID uuid.UUID, outcome domain.AttemptOutcome, errorMessage *string) error {
	now := time.Now().UTC()
	query := `
		UPDATE job_attempts
		SET finished_at = $1, outcome = $2, error_message = $3
		WHERE id = $4;
	`
	_, err := s.pool.Exec(ctx, query, now, string(outcome), errorMessage, attemptID)
	if err != nil {
		return fmt.Errorf("finishing attempt: %w", err)
	}
	return nil
}

// GetQueueStats aggregates metrics for a queue.
func (s *PostgresStore) GetQueueStats(ctx context.Context, queueName string) (*domain.QueueStats, error) {
	query := `
		SELECT 
			COALESCE(COUNT(*) FILTER (WHERE status = 'pending'), 0) AS pending_count,
			COALESCE(COUNT(*) FILTER (WHERE status = 'queued'), 0) AS queued_count,
			COALESCE(COUNT(*) FILTER (WHERE status = 'running'), 0) AS running_count,
			COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at) FILTER (WHERE status IN ('pending', 'queued')))), 0) AS oldest_age
		FROM jobs
		WHERE queue = $1;
	`

	var (
		pending   int64
		queued    int64
		running   int64
		oldestSec float64
	)

	err := s.pool.QueryRow(ctx, query, queueName).Scan(&pending, &queued, &running, &oldestSec)
	if err != nil {
		return nil, fmt.Errorf("aggregating queue stats: %w", err)
	}

	return &domain.QueueStats{
		QueueName:       queueName,
		PendingCount:    pending,
		QueuedCount:     queued,
		RunningCount:    running,
		OldestJobAgeSec: oldestSec,
	}, nil
}

// ListDeadLetters lists dead-letter records.
func (s *PostgresStore) ListDeadLetters(ctx context.Context, limit int) ([]domain.DeadLetterJob, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}

	query := `
		SELECT job_id, reason, moved_at, original_payload
		FROM dead_letter_jobs
		ORDER BY moved_at DESC
		LIMIT $1;
	`
	rows, err := s.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("listing dead letters: %w", err)
	}
	defer rows.Close()

	var results []domain.DeadLetterJob
	for rows.Next() {
		var (
			dl      domain.DeadLetterJob
			payload []byte
		)
		if err := rows.Scan(&dl.JobID, &dl.Reason, &dl.MovedAt, &payload); err != nil {
			return nil, fmt.Errorf("scanning dead letter: %w", err)
		}
		dl.OriginalPayload = payload
		results = append(results, dl)
	}

	return results, nil
}

// MoveToDeadLetter relocates a failed job to dead_letter_jobs and sets status to dead_lettered.
func (s *PostgresStore) MoveToDeadLetter(ctx context.Context, jobID uuid.UUID, reason string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("starting move-to-dlq tx: %w", err)
	}
	defer tx.Rollback(ctx)

	var payload []byte
	err = tx.QueryRow(ctx, "SELECT payload FROM jobs WHERE id = $1 FOR UPDATE;", jobID).Scan(&payload)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrJobNotFound
		}
		return fmt.Errorf("querying job payload for dlq: %w", err)
	}

	dlqInsert := `
		INSERT INTO dead_letter_jobs (job_id, reason, moved_at, original_payload)
		VALUES ($1, $2, NOW(), $3)
		ON CONFLICT (job_id) DO UPDATE
		SET reason = EXCLUDED.reason, moved_at = EXCLUDED.moved_at;
	`
	if _, err := tx.Exec(ctx, dlqInsert, jobID, reason, payload); err != nil {
		return fmt.Errorf("inserting to dead_letter_jobs: %w", err)
	}

	updateJob := `
		UPDATE jobs
		SET status = $1, updated_at = NOW()
		WHERE id = $2;
	`
	if _, err := tx.Exec(ctx, updateJob, domain.StatusDeadLettered.String(), jobID); err != nil {
		return fmt.Errorf("updating job status to dead_lettered: %w", err)
	}

	return tx.Commit(ctx)
}

// ReplayDeadLetter restores a dead-lettered job to active queued state.
func (s *PostgresStore) ReplayDeadLetter(ctx context.Context, jobID uuid.UUID) (*domain.Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("starting replay tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// Ensure job exists in dead_letter_jobs
	var dlqJobID uuid.UUID
	err = tx.QueryRow(ctx, "SELECT job_id FROM dead_letter_jobs WHERE job_id = $1 FOR UPDATE;", jobID).Scan(&dlqJobID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("job %s is not in dead letter queue", jobID)
		}
		return nil, fmt.Errorf("checking dlq record: %w", err)
	}

	// Remove from dead_letter_jobs
	if _, err := tx.Exec(ctx, "DELETE FROM dead_letter_jobs WHERE job_id = $1;", jobID); err != nil {
		return nil, fmt.Errorf("deleting dlq record: %w", err)
	}

	// Reset status to queued, clear attempt counter, set run_after to NOW()
	updateQuery := `
		UPDATE jobs
		SET status = $1, attempt_count = 0, run_after = NOW(), updated_at = NOW()
		WHERE id = $2
		RETURNING id, queue, payload, priority, status, max_retries, attempt_count,
		          run_after, cron_expr, idempotency_key, created_at, updated_at;
	`
	var (
		res            domain.Job
		rawPayload     []byte
		cronExpr       *string
		idempotencyKey *string
	)
	err = tx.QueryRow(ctx, updateQuery, domain.StatusQueued.String(), jobID).Scan(
		&res.ID,
		&res.Queue,
		&rawPayload,
		&res.Priority,
		&res.Status,
		&res.MaxRetries,
		&res.AttemptCount,
		&res.RunAfter,
		&cronExpr,
		&idempotencyKey,
		&res.CreatedAt,
		&res.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("updating replayed job: %w", err)
	}

	res.Payload = rawPayload
	res.CronExpr = cronExpr
	res.IdempotencyKey = idempotencyKey

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("committing dlq replay: %w", err)
	}

	return &res, nil
}

// RegisterWorker updates or inserts worker heartbeat and status.
func (s *PostgresStore) RegisterWorker(ctx context.Context, worker *domain.Worker) error {
	query := `
		INSERT INTO workers (id, hostname, started_at, last_heartbeat_at, status)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (id) DO UPDATE
		SET last_heartbeat_at = EXCLUDED.last_heartbeat_at,
		    status = EXCLUDED.status;
	`
	_, err := s.pool.Exec(ctx, query,
		worker.ID,
		worker.Hostname,
		worker.StartedAt,
		worker.LastHeartbeatAt,
		string(worker.Status),
	)
	if err != nil {
		return fmt.Errorf("registering worker heartbeat: %w", err)
	}
	return nil
}

// IsUniqueViolation checks if an error represents a PostgreSQL unique constraint error.
func IsUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23505"
	}
	return false
}
