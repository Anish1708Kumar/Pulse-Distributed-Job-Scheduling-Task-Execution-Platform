package domain

import (
	"time"

	"github.com/google/uuid"
)

// AttemptOutcome defines the terminal outcome of a single worker attempt.
type AttemptOutcome string

const (
	OutcomeSucceeded AttemptOutcome = "succeeded"
	OutcomeFailed    AttemptOutcome = "failed"
	OutcomeCancelled AttemptOutcome = "cancelled"
	OutcomeTimedOut  AttemptOutcome = "timed_out"
)

// Attempt represents a single execution run of a job by a specific worker node.
type Attempt struct {
	ID            uuid.UUID      `json:"id"`
	JobID         uuid.UUID      `json:"job_id"`
	WorkerID      string         `json:"worker_id"`
	StartedAt     time.Time      `json:"started_at"`
	FinishedAt    *time.Time     `json:"finished_at,omitempty"`
	Outcome       AttemptOutcome `json:"outcome"`
	ErrorMessage  *string        `json:"error_message,omitempty"`
	AttemptNumber int            `json:"attempt_number"`
	CreatedAt     time.Time      `json:"created_at"`
}
