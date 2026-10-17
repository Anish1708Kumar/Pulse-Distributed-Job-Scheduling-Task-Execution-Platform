package retry

import (
	"crypto/rand"
	"math/big"
	"time"
)

// Policy defines the parameters for exponential backoff with jitter and retry limits.
type Policy struct {
	MaxRetries int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
	JitterMax  time.Duration
}

// DefaultPolicy provides production-ready default retry parameters.
var DefaultPolicy = Policy{
	MaxRetries: 3,
	BaseDelay:  1 * time.Second,
	MaxDelay:   60 * time.Second,
	JitterMax:  500 * time.Millisecond,
}

// CalculateBackoff computes the exponential backoff duration for a given attempt number.
//
// Distributed Systems Decision (Exponential Backoff with Full/Decorrelated Jitter):
// When external dependencies or worker resources experience transient outages,
// simultaneous worker retries without jitter result in the "thundering herd" problem,
// causing synchronized retry storms that further degrade the failing service.
//
// Formula:
//   backoff = min(MaxDelay, BaseDelay * 2^(attempt-1)) + rand(0, JitterMax)
func (p Policy) CalculateBackoff(attempt int) time.Duration {
	if attempt <= 0 {
		attempt = 1
	}

	// 1. Calculate exponential scale: 2^(attempt - 1)
	shift := attempt - 1
	if shift > 30 {
		shift = 30 // Guard against int overflow
	}
	multiplier := 1 << shift

	// 2. Exponential delay
	backoff := p.BaseDelay * time.Duration(multiplier)
	if p.MaxDelay > 0 && backoff > p.MaxDelay {
		backoff = p.MaxDelay
	}

	// 3. Add cryptographic or high-quality random jitter: [0, JitterMax)
	if p.JitterMax > 0 {
		jitterNanos := p.JitterMax.Nanoseconds()
		randVal, err := rand.Int(rand.Reader, big.NewInt(jitterNanos))
		if err == nil {
			backoff += time.Duration(randVal.Int64())
		}
	}

	return backoff
}

// ShouldRetry checks if another retry attempt is permitted.
func (p Policy) ShouldRetry(currentAttemptCount int) bool {
	return currentAttemptCount < p.MaxRetries
}
