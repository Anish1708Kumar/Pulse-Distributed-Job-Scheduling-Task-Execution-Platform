package store

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/pulse-scheduler/pulse/internal/domain"
)

// MemoryStore provides a thread-safe in-memory implementation of the Store interface.
// It is intended for unit tests and local mock execution, mirroring the concurrency
// semantics and idempotency guarantees of PostgresStore.
type MemoryStore struct {
	mu          sync.RWMutex
	jobs        map[uuid.UUID]*domain.Job
	idempotency map[string]uuid.UUID
	attempts    map[uuid.UUID][]*domain.Attempt
	deadLetters map[uuid.UUID]*domain.DeadLetterJob
	workers     map[string]*domain.Worker
}

// NewMemoryStore constructs an initialized in-memory store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		jobs:        make(map[uuid.UUID]*domain.Job),
		idempotency: make(map[string]uuid.UUID),
		attempts:    make(map[uuid.UUID][]*domain.Attempt),
		deadLetters: make(map[uuid.UUID]*domain.DeadLetterJob),
		workers:     make(map[string]*domain.Worker),
	}
}

// Ping returns nil for in-memory store.
func (m *MemoryStore) Ping(ctx context.Context) error {
	return nil
}

// Close cleans up resources.
func (m *MemoryStore) Close() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs = nil
	m.idempotency = nil
	m.attempts = nil
	m.deadLetters = nil
	m.workers = nil
}

// CreateJob persists a new job atomically.
func (m *MemoryStore) CreateJob(ctx context.Context, job *domain.Job) (*domain.Job, bool, error) {
	if job == nil {
		return nil, false, fmt.Errorf("job cannot be nil")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// Handle idempotency deduplication atomically under mutex
	if job.IdempotencyKey != nil && *job.IdempotencyKey != "" {
		if existingID, exists := m.idempotency[*job.IdempotencyKey]; exists {
			existingJob := m.jobs[existingID]
			// Return a copy of the existing job with created=false
			copied := *existingJob
			return &copied, false, nil
		}
		m.idempotency[*job.IdempotencyKey] = job.ID
	}

	// Deep copy to prevent external mutation
	copied := *job
	m.jobs[job.ID] = &copied

	return &copied, true, nil
}

// GetJobByID retrieves a job by UUID.
func (m *MemoryStore) GetJobByID(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	j, ok := m.jobs[id]
	if !ok {
		return nil, domain.ErrJobNotFound
	}
	copied := *j
	return &copied, nil
}

// GetJob retrieves a job with its attempts.
func (m *MemoryStore) GetJob(ctx context.Context, id uuid.UUID) (*domain.JobWithAttempts, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	j, ok := m.jobs[id]
	if !ok {
		return nil, domain.ErrJobNotFound
	}

	var attemptsCopy []domain.Attempt
	if atts, ok := m.attempts[id]; ok {
		for _, a := range atts {
			attemptsCopy = append(attemptsCopy, *a)
		}
	}

	return &domain.JobWithAttempts{
		Job:      *j,
		Attempts: attemptsCopy,
	}, nil
}

// ListJobs retrieves jobs with optional filtering and cursor pagination.
func (m *MemoryStore) ListJobs(ctx context.Context, filter domain.JobListFilter) ([]domain.Job, *string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	limit := filter.Limit
	if limit <= 0 || limit > 100 {
		limit = 20
	}

	var filtered []domain.Job
	var cursorTime *time.Time
	if filter.Cursor != nil && *filter.Cursor != "" {
		parsed, err := time.Parse(time.RFC3339Nano, *filter.Cursor)
		if err == nil {
			cursorTime = &parsed
		}
	}

	for _, j := range m.jobs {
		if filter.Status != nil && j.Status != *filter.Status {
			continue
		}
		if filter.Queue != nil && *filter.Queue != "" && j.Queue != *filter.Queue {
			continue
		}
		if cursorTime != nil && !j.CreatedAt.Before(*cursorTime) {
			continue
		}
		filtered = append(filtered, *j)
	}

	// Sort newest first
	sort.Slice(filtered, func(i, j int) bool {
		return filtered[i].CreatedAt.After(filtered[j].CreatedAt)
	})

	var nextCursor *string
	if len(filtered) > limit {
		lastItem := filtered[limit-1]
		cursorStr := lastItem.CreatedAt.Format(time.RFC3339Nano)
		nextCursor = &cursorStr
		filtered = filtered[:limit]
	}

	return filtered, nextCursor, nil
}

// CancelJob cancels a job according to domain rules.
func (m *MemoryStore) CancelJob(ctx context.Context, id uuid.UUID) (*domain.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[id]
	if !ok {
		return nil, domain.ErrJobNotFound
	}

	if j.Status == domain.StatusCancelled {
		copied := *j
		return &copied, nil
	}

	if j.Status.IsTerminal() {
		return nil, domain.ErrJobTerminal
	}

	if err := domain.ValidateTransition(j.Status, domain.StatusCancelled); err != nil {
		return nil, err
	}

	j.Status = domain.StatusCancelled
	j.UpdatedAt = time.Now().UTC()
	copied := *j
	return &copied, nil
}

// UpdateJobStatus updates status guarding transitions.
func (m *MemoryStore) UpdateJobStatus(ctx context.Context, id uuid.UUID, from, to domain.JobStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[id]
	if !ok {
		return domain.ErrJobNotFound
	}
	if j.Status != from {
		return fmt.Errorf("job status conflict: expected %s, got %s", from, j.Status)
	}
	if err := domain.ValidateTransition(from, to); err != nil {
		return err
	}
	j.Status = to
	j.UpdatedAt = time.Now().UTC()
	return nil
}

// RecordJobRetry updates status, increments attempt_count, and sets the next run_after time.
func (m *MemoryStore) RecordJobRetry(ctx context.Context, id uuid.UUID, nextRunAfter time.Time, nextStatus domain.JobStatus) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[id]
	if !ok {
		return domain.ErrJobNotFound
	}
	j.Status = nextStatus
	j.AttemptCount++
	j.RunAfter = nextRunAfter
	j.UpdatedAt = time.Now().UTC()
	return nil
}

// CreateAttempt records a worker attempt.
func (m *MemoryStore) CreateAttempt(ctx context.Context, attempt *domain.Attempt) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	copied := *attempt
	m.attempts[attempt.JobID] = append(m.attempts[attempt.JobID], &copied)
	return nil
}

// FinishAttempt updates attempt outcome.
func (m *MemoryStore) FinishAttempt(ctx context.Context, attemptID uuid.UUID, outcome domain.AttemptOutcome, errorMessage *string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	for _, attList := range m.attempts {
		for _, a := range attList {
			if a.ID == attemptID {
				a.Outcome = outcome
				a.ErrorMessage = errorMessage
				a.FinishedAt = &now
				return nil
			}
		}
	}
	return fmt.Errorf("attempt %s not found", attemptID)
}

// GetQueueStats aggregates metrics for a queue in memory.
func (m *MemoryStore) GetQueueStats(ctx context.Context, queueName string) (*domain.QueueStats, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var (
		pending   int64
		queued    int64
		running   int64
		oldestAge float64
		now       = time.Now().UTC()
		oldestT   time.Time
	)

	for _, j := range m.jobs {
		if j.Queue != queueName {
			continue
		}
		switch j.Status {
		case domain.StatusPending:
			pending++
		case domain.StatusQueued:
			queued++
		case domain.StatusRunning:
			running++
		}

		if j.Status == domain.StatusPending || j.Status == domain.StatusQueued {
			if oldestT.IsZero() || j.CreatedAt.Before(oldestT) {
				oldestT = j.CreatedAt
			}
		}
	}

	if !oldestT.IsZero() {
		oldestAge = now.Sub(oldestT).Seconds()
	}

	return &domain.QueueStats{
		QueueName:       queueName,
		PendingCount:    pending,
		QueuedCount:     queued,
		RunningCount:    running,
		OldestJobAgeSec: oldestAge,
	}, nil
}

// ListDeadLetters lists dead-lettered jobs.
func (m *MemoryStore) ListDeadLetters(ctx context.Context, limit int) ([]domain.DeadLetterJob, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var list []domain.DeadLetterJob
	for _, dl := range m.deadLetters {
		list = append(list, *dl)
		if limit > 0 && len(list) >= limit {
			break
		}
	}
	return list, nil
}

// MoveToDeadLetter moves job to dead letter table.
func (m *MemoryStore) MoveToDeadLetter(ctx context.Context, jobID uuid.UUID, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[jobID]
	if !ok {
		return domain.ErrJobNotFound
	}
	j.Status = domain.StatusDeadLettered
	j.UpdatedAt = time.Now().UTC()

	m.deadLetters[jobID] = &domain.DeadLetterJob{
		JobID:           jobID,
		Reason:          reason,
		MovedAt:         time.Now().UTC(),
		OriginalPayload: j.Payload,
	}
	return nil
}

// ReplayDeadLetter restores dead letter job back to queue.
func (m *MemoryStore) ReplayDeadLetter(ctx context.Context, jobID uuid.UUID) (*domain.Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.deadLetters[jobID]; !exists {
		return nil, fmt.Errorf("job %s is not in dead letter queue", jobID)
	}
	delete(m.deadLetters, jobID)

	j, ok := m.jobs[jobID]
	if !ok {
		return nil, domain.ErrJobNotFound
	}

	j.Status = domain.StatusQueued
	j.AttemptCount = 0
	j.RunAfter = time.Now().UTC()
	j.UpdatedAt = time.Now().UTC()

	copied := *j
	return &copied, nil
}

// RegisterWorker records worker heartbeat.
func (m *MemoryStore) RegisterWorker(ctx context.Context, worker *domain.Worker) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	copied := *worker
	m.workers[worker.ID] = &copied
	return nil
}
