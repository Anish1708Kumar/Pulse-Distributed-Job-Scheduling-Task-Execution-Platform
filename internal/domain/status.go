package domain

import (
	"fmt"
)

// JobStatus represents the lifecycle state of a job in Pulse.
type JobStatus string

const (
	// StatusPending represents a job waiting for its scheduled execution time (delayed or cron).
	StatusPending JobStatus = "pending"

	// StatusQueued represents a job placed on the ready queue, waiting to be claimed by a worker.
	StatusQueued JobStatus = "queued"

	// StatusRunning represents a job actively executing on a worker node holding an active lease.
	StatusRunning JobStatus = "running"

	// StatusSucceeded represents a job that completed its execution successfully (terminal state).
	StatusSucceeded JobStatus = "succeeded"

	// StatusFailed represents a job that encountered a fatal error or exhausted retries without DLQ routing.
	StatusFailed JobStatus = "failed"

	// StatusDeadLettered represents a job moved to the Dead Letter Queue for inspection/replay.
	StatusDeadLettered JobStatus = "dead_lettered"

	// StatusCancelled represents a job explicitly cancelled by an operator or client.
	StatusCancelled JobStatus = "cancelled"
)

// AllJobStatuses returns a slice containing every valid JobStatus.
func AllJobStatuses() []JobStatus {
	return []JobStatus{
		StatusPending,
		StatusQueued,
		StatusRunning,
		StatusSucceeded,
		StatusFailed,
		StatusDeadLettered,
		StatusCancelled,
	}
}

// IsValid checks whether the given status is a recognized JobStatus.
func (s JobStatus) IsValid() bool {
	switch s {
	case StatusPending, StatusQueued, StatusRunning, StatusSucceeded, StatusFailed, StatusDeadLettered, StatusCancelled:
		return true
	default:
		return false
	}
}

// String returns the string representation of JobStatus.
func (s JobStatus) String() string {
	return string(s)
}

// IsTerminal returns true if the status is an end-of-life state from which normal scheduling ceases.
func (s JobStatus) IsTerminal() bool {
	switch s {
	case StatusSucceeded, StatusCancelled, StatusDeadLettered, StatusFailed:
		return true
	default:
		return false
	}
}

// ErrInvalidTransition is returned when a requested state transition violates business invariants.
type ErrInvalidTransition struct {
	From JobStatus
	To   JobStatus
}

func (e ErrInvalidTransition) Error() string {
	return fmt.Sprintf("invalid job state transition: cannot move from %q to %q", e.From, e.To)
}
