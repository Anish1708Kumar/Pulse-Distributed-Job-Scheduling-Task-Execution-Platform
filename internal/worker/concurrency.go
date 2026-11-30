package worker

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// Lua script to atomically increment queue concurrency only if below max.
const tryAcquireConcurrencyLuaScript = `
local key = KEYS[1]
local maxLimit = tonumber(ARGV[1])

local current = tonumber(redis.call('GET', key) or '0')
if maxLimit > 0 and current >= maxLimit then
    return 0
end

redis.call('INCR', key)
return 1
`

// Lua script to atomically decrement queue concurrency without going below 0.
const releaseConcurrencyLuaScript = `
local key = KEYS[1]
local current = tonumber(redis.call('GET', key) or '0')

if current > 1 then
    redis.call('DECR', key)
else
    redis.call('DEL', key)
end
return 1
`

// ConcurrencyLimiter controls the maximum number of concurrent in-flight jobs per queue.
//
// Distributed Systems Rationale:
// Without per-queue concurrency throttling, a single noisy queue (e.g. bulk batch imports)
// can monopolize the global worker pool, starving latency-sensitive critical workloads
// (e.g. payment webhooks, user verification emails).
type ConcurrencyLimiter struct {
	client redis.UniversalClient
}

// NewConcurrencyLimiter creates an initialized ConcurrencyLimiter.
func NewConcurrencyLimiter(client redis.UniversalClient) *ConcurrencyLimiter {
	return &ConcurrencyLimiter{client: client}
}

func concurrencyKey(queueName string) string {
	return fmt.Sprintf("pulse:concurrency:%s", queueName)
}

// TryAcquire attempts to reserve an execution slot for the queue up to maxConcurrency.
// If maxConcurrency <= 0, concurrency is unconstrained and returns true immediately.
func (cl *ConcurrencyLimiter) TryAcquire(ctx context.Context, queueName string, maxConcurrency int) (bool, error) {
	if maxConcurrency <= 0 {
		return true, nil
	}

	key := concurrencyKey(queueName)
	script := redis.NewScript(tryAcquireConcurrencyLuaScript)

	res, err := script.Run(ctx, cl.client, []string{key}, maxConcurrency).Int()
	if err != nil {
		return false, fmt.Errorf("acquiring concurrency slot: %w", err)
	}

	return res == 1, nil
}

// Release frees an execution slot for the specified queue.
func (cl *ConcurrencyLimiter) Release(ctx context.Context, queueName string) error {
	key := concurrencyKey(queueName)
	script := redis.NewScript(releaseConcurrencyLuaScript)

	_, err := script.Run(ctx, cl.client, []string{key}).Result()
	if err != nil && err != redis.Nil {
		return fmt.Errorf("releasing concurrency slot: %w", err)
	}

	return nil
}

// GetCurrentConcurrency queries the active in-flight count for a queue.
func (cl *ConcurrencyLimiter) GetCurrentConcurrency(ctx context.Context, queueName string) (int, error) {
	key := concurrencyKey(queueName)
	val, err := cl.client.Get(ctx, key).Int()
	if err != nil {
		if err == redis.Nil {
			return 0, nil
		}
		return 0, err
	}
	return val, nil
}
