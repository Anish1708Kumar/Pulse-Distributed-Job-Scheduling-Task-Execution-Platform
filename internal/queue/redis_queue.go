package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/pulse-scheduler/pulse/internal/domain"
)

// moveDueJobsLuaScript atomically retrieves and removes up to ARGV[2] jobs
// from the delayed sorted set whose score (unix millisecond timestamp) <= ARGV[1].
//
// Distributed Systems Rationale:
// Executing the range query and removal in a single atomic Lua script prevents
// race conditions where multiple scheduler instances or dispatcher threads
// duplicate jobs into the ready queues.
const moveDueJobsLuaScript = `
local delayedKey = KEYS[1]
local maxScore = ARGV[1]
local batchLimit = tonumber(ARGV[2])

local dueItems = redis.call('ZRANGEBYSCORE', delayedKey, '-inf', maxScore, 'LIMIT', 0, batchLimit)
local result = {}

for i, item in ipairs(dueItems) do
    local removed = redis.call('ZREM', delayedKey, item)
    if removed > 0 then
        table.insert(result, item)
    end
end

return result
`

// RedisQueue implements the Queue interface backed by Redis lists and sorted sets.
type RedisQueue struct {
	client  redis.UniversalClient
	weights map[domain.PriorityLevel]int

	mu     sync.Mutex
	quotas map[string]map[domain.PriorityLevel]int // per-queue active WRR quotas
}

// NewRedisQueue constructs an initialized RedisQueue.
func NewRedisQueue(client redis.UniversalClient, weights map[domain.PriorityLevel]int) *RedisQueue {
	if weights == nil {
		weights = DefaultPriorityWeights
	}
	return &RedisQueue{
		client:  client,
		weights: weights,
		quotas:  make(map[string]map[domain.PriorityLevel]int),
	}
}

// TrackQueue records a queue name in the active queues set.
func (q *RedisQueue) TrackQueue(ctx context.Context, queueName string) error {
	return q.client.SAdd(ctx, trackedQueuesKey, queueName).Err()
}

// ListTrackedQueues returns all active queue names.
func (q *RedisQueue) ListTrackedQueues(ctx context.Context) ([]string, error) {
	return q.client.SMembers(ctx, trackedQueuesKey).Result()
}

// EnqueueReady pushes a job into the Redis list corresponding to (queue, priority).
func (q *RedisQueue) EnqueueReady(ctx context.Context, job *domain.Job) error {
	if job == nil {
		return fmt.Errorf("cannot enqueue nil job")
	}

	payload, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("marshaling job for ready queue: %w", err)
	}

	tier := domain.ParsePriority(job.Priority)
	key := readyQueueKey(job.Queue, tier)

	// RPUSH adds to tail; LPOP removes from head (FIFO within priority tier)
	pipe := q.client.Pipeline()
	pipe.RPush(ctx, key, payload)
	pipe.SAdd(ctx, trackedQueuesKey, job.Queue)
	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("enqueuing ready job: %w", err)
	}

	return nil
}

// EnqueueDelayed stores a job in the Redis sorted set scored by its execution timestamp.
func (q *RedisQueue) EnqueueDelayed(ctx context.Context, job *domain.Job) error {
	if job == nil {
		return fmt.Errorf("cannot enqueue nil job")
	}

	payload, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("marshaling job for delayed queue: %w", err)
	}

	score := float64(job.RunAfter.UnixMilli())
	key := delayedQueueKey(job.Queue)

	pipe := q.client.Pipeline()
	pipe.ZAdd(ctx, key, redis.Z{
		Score:  score,
		Member: payload,
	})
	pipe.SAdd(ctx, trackedQueuesKey, job.Queue)
	_, err = pipe.Exec(ctx)
	if err != nil {
		return fmt.Errorf("enqueuing delayed job: %w", err)
	}

	return nil
}

// Dequeue extracts the next job using Weighted Round-Robin (WRR) across priority levels.
//
// Starvation Avoidance Rationale:
// A naive strict-priority consumer always drains higher-priority queues completely before
// inspecting lower-priority queues. Under sustained bursts of critical/high traffic, low-priority
// tasks suffer unbounded latency (starvation).
//
// Pulse enforces Weighted Round-Robin (WRR):
//   - Critical: 8 jobs
//   - High:     4 jobs
//   - Normal:   2 jobs
//   - Low:      1 job
//
// Once a priority exhausts its quota for the cycle, subsequent Dequeue calls advance to lower tiers.
// When all quotas reach zero or corresponding queues are empty, quotas reset to full weight.
func (q *RedisQueue) Dequeue(ctx context.Context, queueName string) (*domain.Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	queueQuotas, exists := q.quotas[queueName]
	if !exists || allQuotasExhausted(queueQuotas) {
		queueQuotas = q.resetQuotas()
		q.quotas[queueName] = queueQuotas
	}

	// Try popping according to priority order with remaining quota
	for _, tier := range domain.AllPriorityLevels() {
		if queueQuotas[tier] <= 0 {
			continue
		}

		key := readyQueueKey(queueName, tier)
		data, err := q.client.LPop(ctx, key).Bytes()
		if err != nil {
			if err == redis.Nil {
				// Queue empty; exhaust its quota for this cycle so lower tiers are served
				queueQuotas[tier] = 0
				continue
			}
			return nil, fmt.Errorf("lpop from %s: %w", key, err)
		}

		// Job retrieved
		queueQuotas[tier]--

		var job domain.Job
		if err := json.Unmarshal(data, &job); err != nil {
			return nil, fmt.Errorf("unmarshaling dequeued job: %w", err)
		}
		return &job, nil
	}

	// If no job was found in queues with remaining quota, reset quotas and do a fallback check
	queueQuotas = q.resetQuotas()
	q.quotas[queueName] = queueQuotas

	for _, tier := range domain.AllPriorityLevels() {
		key := readyQueueKey(queueName, tier)
		data, err := q.client.LPop(ctx, key).Bytes()
		if err != nil {
			if err == redis.Nil {
				continue
			}
			return nil, fmt.Errorf("fallback lpop from %s: %w", key, err)
		}

		queueQuotas[tier]--

		var job domain.Job
		if err := json.Unmarshal(data, &job); err != nil {
			return nil, fmt.Errorf("unmarshaling dequeued job: %w", err)
		}
		return &job, nil
	}

	// Entire queue across all priorities is empty
	return nil, nil
}

func (q *RedisQueue) resetQuotas() map[domain.PriorityLevel]int {
	m := make(map[domain.PriorityLevel]int, len(q.weights))
	for k, v := range q.weights {
		m[k] = v
	}
	return m
}

func allQuotasExhausted(quotas map[domain.PriorityLevel]int) bool {
	for _, remaining := range quotas {
		if remaining > 0 {
			return false
		}
	}
	return true
}

// MoveDueJobs scans the delayed set for overdue jobs and moves them atomically to ready lists.
func (q *RedisQueue) MoveDueJobs(ctx context.Context, queueName string, maxBatch int) ([]*domain.Job, error) {
	if maxBatch <= 0 {
		maxBatch = 50
	}

	nowMs := time.Now().UTC().UnixMilli()
	delayedKey := delayedQueueKey(queueName)

	script := redis.NewScript(moveDueJobsLuaScript)
	res, err := script.Run(ctx, q.client, []string{delayedKey}, nowMs, maxBatch).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, fmt.Errorf("running moveDueJobs Lua script: %w", err)
	}

	rawItems, ok := res.([]any)
	if !ok || len(rawItems) == 0 {
		return nil, nil
	}

	var moved []*domain.Job
	for _, raw := range rawItems {
		strItem, ok := raw.(string)
		if !ok {
			continue
		}

		var job domain.Job
		if err := json.Unmarshal([]byte(strItem), &job); err != nil {
			continue
		}

		// Re-enqueue into ready list
		job.Status = domain.StatusQueued
		if err := q.EnqueueReady(ctx, &job); err != nil {
			return moved, fmt.Errorf("re-enqueuing due job %s: %w", job.ID, err)
		}

		moved = append(moved, &job)
	}

	return moved, nil
}

// GetQueueDepth reports queue sizes across ready priority tiers and the delayed set.
func (q *RedisQueue) GetQueueDepth(ctx context.Context, queueName string) (map[domain.PriorityLevel]int64, int64, error) {
	pipe := q.client.Pipeline()

	readyCmds := make(map[domain.PriorityLevel]*redis.IntCmd)
	for _, tier := range domain.AllPriorityLevels() {
		key := readyQueueKey(queueName, tier)
		readyCmds[tier] = pipe.LLen(ctx, key)
	}

	delayedKey := delayedQueueKey(queueName)
	delayedCmd := pipe.ZCard(ctx, delayedKey)

	_, err := pipe.Exec(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("querying queue depth pipeline: %w", err)
	}

	readyDepths := make(map[domain.PriorityLevel]int64, len(readyCmds))
	for tier, cmd := range readyCmds {
		readyDepths[tier] = cmd.Val()
	}

	return readyDepths, delayedCmd.Val(), nil
}

// Close closes the Redis client connection.
func (q *RedisQueue) Close() error {
	return q.client.Close()
}
