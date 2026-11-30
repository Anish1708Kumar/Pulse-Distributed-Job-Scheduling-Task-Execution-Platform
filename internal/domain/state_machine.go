package domain

// validTransitions defines the allowed directed edges in the Pulse job state machine.
//
// Distributed Systems Rationale:
// State machines in distributed schedulers must be monotonically guarded at the persistence layer.
// Restricting transitions to explicit edges prevents split-brain dispatch, zombie worker acks,
// and double-completion anomalies.
var validTransitions = map[JobStatus]map[JobStatus]bool{
	StatusPending: {
		StatusQueued:    true, // Scheduled time elapsed or immediate queue dispatch
		StatusCancelled: true, // User/operator cancelled before dispatch
	},
	StatusQueued: {
		StatusRunning:   true, // Worker acquired lease from Redis ready queue
		StatusCancelled: true, // User/operator cancelled while waiting in queue
	},
	StatusRunning: {
		StatusSucceeded:    true, // Worker completed successfully
		StatusQueued:       true, // Transient failure -> immediate retry
		StatusPending:      true, // Transient failure -> retry with exponential backoff delay
		StatusFailed:       true, // Non-retryable error or retries exhausted without DLQ
		StatusDeadLettered: true, // Retries exhausted -> quarantined in dead-letter table
		StatusCancelled:    true, // Operator cancelled during execution (worker aborts on heartbeat)
	},
	StatusFailed: {
		StatusQueued:       true, // Manual operator replay
		StatusDeadLettered: true, // Explicit quarantine
	},
	StatusDeadLettered: {
		StatusQueued: true, // Replay API: re-enters the active queue with reset attempts
	},
	StatusCancelled: {
		// Cancelled is terminal. If a client desires re-running, a new job should be submitted.
	},
	StatusSucceeded: {
		// Succeeded is strictly terminal to preserve idempotency guarantees.
	},
}

// CanTransition evaluates whether moving from current to next is an allowed state transition.
// It is a pure, side-effect-free function suitable for unit tests and domain validation.
func CanTransition(from, to JobStatus) bool {
	if !from.IsValid() || !to.IsValid() {
		return false
	}
	if from == to {
		return true // Idempotent self-transition
	}
	targets, ok := validTransitions[from]
	if !ok {
		return false
	}
	return targets[to]
}

// ValidateTransition verifies whether a transition is permitted and returns an error if not.
func ValidateTransition(from, to JobStatus) error {
	if !CanTransition(from, to) {
		return ErrInvalidTransition{From: from, To: to}
	}
	return nil
}
