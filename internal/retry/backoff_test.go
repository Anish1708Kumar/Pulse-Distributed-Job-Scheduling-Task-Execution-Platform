package retry_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/pulse-scheduler/pulse/internal/retry"
)

func TestCalculateBackoffRangesAndJitter(t *testing.T) {
	policy := retry.Policy{
		MaxRetries: 4,
		BaseDelay:  100 * time.Millisecond,
		MaxDelay:   500 * time.Millisecond,
		JitterMax:  30 * time.Millisecond,
	}

	// 1. Assert backoff falls within expected range [base, base + jitter]
	tests := []struct {
		attempt int
		min     time.Duration
		max     time.Duration
	}{
		{attempt: 1, min: 100 * time.Millisecond, max: 130 * time.Millisecond},
		{attempt: 2, min: 200 * time.Millisecond, max: 230 * time.Millisecond},
		{attempt: 3, min: 400 * time.Millisecond, max: 430 * time.Millisecond},
		{attempt: 4, min: 500 * time.Millisecond, max: 530 * time.Millisecond}, // Capped at MaxDelay
		{attempt: 5, min: 500 * time.Millisecond, max: 530 * time.Millisecond}, // Capped at MaxDelay
	}

	for _, tt := range tests {
		delay := policy.CalculateBackoff(tt.attempt)
		assert.GreaterOrEqual(t, delay, tt.min, "attempt %d delay %v below min %v", tt.attempt, delay, tt.min)
		assert.LessOrEqual(t, delay, tt.max, "attempt %d delay %v above max %v", tt.attempt, delay, tt.max)
	}

	// 2. Assert jitter produces non-identical values across multiple runs
	samples := make(map[time.Duration]bool)
	for i := 0; i < 50; i++ {
		d := policy.CalculateBackoff(1)
		samples[d] = true
	}
	assert.Greater(t, len(samples), 5, "jitter must produce diverse delay samples, not fixed values")
}

func TestShouldRetry(t *testing.T) {
	policy := retry.Policy{MaxRetries: 3}
	assert.True(t, policy.ShouldRetry(0))
	assert.True(t, policy.ShouldRetry(1))
	assert.True(t, policy.ShouldRetry(2))
	assert.False(t, policy.ShouldRetry(3))
	assert.False(t, policy.ShouldRetry(4))
}
