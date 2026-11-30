package domain_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pulse-scheduler/pulse/internal/domain"
)

func TestStateTransitions(t *testing.T) {
	tests := []struct {
		name      string
		from      domain.JobStatus
		to        domain.JobStatus
		wantValid bool
	}{
		// Pending transitions
		{"pending to queued", domain.StatusPending, domain.StatusQueued, true},
		{"pending to cancelled", domain.StatusPending, domain.StatusCancelled, true},
		{"pending to running (invalid - must be queued first)", domain.StatusPending, domain.StatusRunning, false},
		{"pending to succeeded (invalid)", domain.StatusPending, domain.StatusSucceeded, false},

		// Queued transitions
		{"queued to running", domain.StatusQueued, domain.StatusRunning, true},
		{"queued to cancelled", domain.StatusQueued, domain.StatusCancelled, true},
		{"queued to succeeded (invalid - must run first)", domain.StatusQueued, domain.StatusSucceeded, false},
		{"queued to failed (invalid)", domain.StatusQueued, domain.StatusFailed, false},

		// Running transitions
		{"running to succeeded", domain.StatusRunning, domain.StatusSucceeded, true},
		{"running to queued (retryable backoff)", domain.StatusRunning, domain.StatusQueued, true},
		{"running to failed", domain.StatusRunning, domain.StatusFailed, true},
		{"running to dead_lettered", domain.StatusRunning, domain.StatusDeadLettered, true},
		{"running to cancelled (interrupted)", domain.StatusRunning, domain.StatusCancelled, true},
		{"running to pending (retry with delayed backoff)", domain.StatusRunning, domain.StatusPending, true},

		// Failed transitions
		{"failed to queued (replay)", domain.StatusFailed, domain.StatusQueued, true},
		{"failed to dead_lettered", domain.StatusFailed, domain.StatusDeadLettered, true},
		{"failed to running (invalid)", domain.StatusFailed, domain.StatusRunning, false},

		// Dead letter transitions
		{"dead_lettered to queued (replay)", domain.StatusDeadLettered, domain.StatusQueued, true},
		{"dead_lettered to running (invalid)", domain.StatusDeadLettered, domain.StatusRunning, false},
		{"dead_lettered to succeeded (invalid)", domain.StatusDeadLettered, domain.StatusSucceeded, false},

		// Terminal states (succeeded, cancelled)
		{"succeeded to queued (invalid)", domain.StatusSucceeded, domain.StatusQueued, false},
		{"succeeded to running (invalid)", domain.StatusSucceeded, domain.StatusRunning, false},
		{"cancelled to queued (invalid)", domain.StatusCancelled, domain.StatusQueued, false},

		// Idempotent self-transitions
		{"pending to pending (self-idempotent)", domain.StatusPending, domain.StatusPending, true},
		{"running to running (self-idempotent)", domain.StatusRunning, domain.StatusRunning, true},

		// Invalid statuses
		{"unknown from status", domain.JobStatus("unknown"), domain.StatusQueued, false},
		{"unknown to status", domain.StatusPending, domain.JobStatus("unknown"), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := domain.CanTransition(tt.from, tt.to)
			assert.Equal(t, tt.wantValid, got, "CanTransition(%s, %s)", tt.from, tt.to)

			err := domain.ValidateTransition(tt.from, tt.to)
			if tt.wantValid {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
				var invalidErr domain.ErrInvalidTransition
				require.ErrorAs(t, err, &invalidErr)
				assert.Equal(t, tt.from, invalidErr.From)
				assert.Equal(t, tt.to, invalidErr.To)
			}
		})
	}
}

func TestJobStatusEnums(t *testing.T) {
	for _, status := range domain.AllJobStatuses() {
		assert.True(t, status.IsValid(), "status %s should be valid", status)
		assert.NotEmpty(t, status.String())
	}
	assert.False(t, domain.JobStatus("bogus").IsValid())
}
