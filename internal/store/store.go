package store

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/pulse-scheduler/pulse/internal/domain"
)

// Store defines the persistent storage interface for Pulse's data layer.
// Implementations must guarantee atomicity and thread-safety under concurrent load.
type Store interface {
	// CreateJob persists a new job. If an idempotency key is supplied and already exists,
	// it atomically returns the existing job and created=false without duplicating rows.
	CreateJob(ctx context.Context, job *domain.Job) (storedJob *domain.Job, created bool, err error)

	// GetJob retrieves a job along with all its execution attempts.
	GetJob(ctx context.Context, id uuid.UUID) (*domain.JobWithAttempts, error)

	// GetJobByID retrieves only the job record.
	GetJobByID(ctx context.Context, id uuid.UUID) (*domain.Job, error)

	// ListJobs returns jobs matching the filter with cursor-based pagination.
	ListJobs(ctx context.Context, filter domain.JobListFilter) ([]domain.Job, *string, error)

	// CancelJob cancels a job. Pending and queued jobs are cancelled immediately.
	// For running jobs, status is updated to cancelled so workers abort on heartbeat.
	CancelJob(ctx context.Context, id uuid.UUID) (*domain.Job, error)

	// UpdateJobStatus performs an atomic guarded state transition.
	UpdateJobStatus(ctx context.Context, id uuid.UUID, from, to domain.JobStatus) error

	// RecordJobRetry updates status, increments attempt_count, and sets the next run_after time.
	RecordJobRetry(ctx context.Context, id uuid.UUID, nextRunAfter time.Time, nextStatus domain.JobStatus) error

	// CreateAttempt logs a new worker execution attempt.
	CreateAttempt(ctx context.Context, attempt *domain.Attempt) error

	// FinishAttempt updates the outcome and finished_at of an execution attempt.
	FinishAttempt(ctx context.Context, attemptID uuid.UUID, outcome domain.AttemptOutcome, errorMessage *string) error

	// GetQueueStats aggregates metrics (pending, queued, in-flight, oldest age) for a given queue.
	GetQueueStats(ctx context.Context, queueName string) (*domain.QueueStats, error)

	// ListDeadLetters returns quarantined dead-letter records.
	ListDeadLetters(ctx context.Context, limit int) ([]domain.DeadLetterJob, error)

	// MoveToDeadLetter moves a failed job into the dead letter store.
	MoveToDeadLetter(ctx context.Context, jobID uuid.UUID, reason string) error

	// ReplayDeadLetter restores a dead-lettered job back into the queued state.
	ReplayDeadLetter(ctx context.Context, jobID uuid.UUID) (*domain.Job, error)

	// RegisterWorker records or updates a worker's heartbeat and status.
	RegisterWorker(ctx context.Context, worker *domain.Worker) error

	// Ping checks connectivity to the underlying storage engine.
	Ping(ctx context.Context) error

	// Close releases connection pools and resources.
	Close()
}
