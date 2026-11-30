package domain

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

var (
	ErrEmptyQueueName = errors.New("job queue name cannot be empty")
	ErrJobNotFound    = errors.New("job not found")
	ErrJobCancelled   = errors.New("job is already cancelled")
	ErrJobTerminal    = errors.New("job is in a terminal state and cannot be modified")
)

// Job represents a unit of work managed and scheduled by Pulse.
type Job struct {
	ID             uuid.UUID       `json:"id"`
	Queue          string          `json:"queue"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"` // Higher integer = higher execution priority
	Status         JobStatus       `json:"status"`
	MaxRetries     int             `json:"max_retries"`
	AttemptCount   int             `json:"attempt_count"`
	RunAfter       time.Time       `json:"run_after"`
	CronExpr       *string         `json:"cron_expr,omitempty"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

// NewJob creates a newly initialized Job validating initial parameters.
func NewJob(queue string, payload []byte, priority int, maxRetries int, runAfter time.Time, cronExpr *string, idempotencyKey *string) (*Job, error) {
	if queue == "" {
		return nil, ErrEmptyQueueName
	}
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	if maxRetries < 0 {
		maxRetries = 0
	}
	now := time.Now().UTC()
	if runAfter.IsZero() {
		runAfter = now
	}

	// Initial status determination:
	// If run_after is in the future, it is pending; otherwise, queued for dispatch.
	initialStatus := StatusQueued
	if runAfter.After(now.Add(100 * time.Millisecond)) {
		initialStatus = StatusPending
	}

	return &Job{
		ID:             uuid.New(),
		Queue:          queue,
		Payload:        payload,
		Priority:       priority,
		Status:         initialStatus,
		MaxRetries:     maxRetries,
		AttemptCount:   0,
		RunAfter:       runAfter,
		CronExpr:       cronExpr,
		IdempotencyKey: idempotencyKey,
		CreatedAt:      now,
		UpdatedAt:      now,
	}, nil
}

// JobWithAttempts encapsulates a job along with all historical execution attempts.
type JobWithAttempts struct {
	Job      Job       `json:"job"`
	Attempts []Attempt `json:"attempts"`
}

// JobListFilter defines filtering parameters for paginated job listings.
type JobListFilter struct {
	Status *JobStatus
	Queue  *string
	Limit  int
	Cursor *string // Cursor-based pagination using ISO timestamp or ID
}

// DeadLetterJob represents a quarantined job that failed after exhausting all retry budgets.
type DeadLetterJob struct {
	JobID           uuid.UUID       `json:"job_id"`
	Reason          string          `json:"reason"`
	MovedAt         time.Time       `json:"moved_at"`
	OriginalPayload json.RawMessage `json:"original_payload"`
}

// QueueStats contains aggregated metrics for a specific queue.
type QueueStats struct {
	QueueName      string        `json:"queue_name"`
	PendingCount   int64         `json:"pending_count"`
	QueuedCount    int64         `json:"queued_count"`
	RunningCount   int64         `json:"running_count"`
	OldestJobAgeSec float64      `json:"oldest_job_age_seconds"`
}
