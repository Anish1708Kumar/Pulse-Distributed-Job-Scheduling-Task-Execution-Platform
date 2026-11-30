package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/pulse-scheduler/pulse/internal/domain"
)

const (
	// DefaultJobLeaseTTL is the default time a worker holds exclusive execution rights.
	DefaultJobLeaseTTL = 30 * time.Second

	// DefaultHeartbeatRatio determines renewal frequency (LeaseTTL / HeartbeatRatio).
	DefaultHeartbeatRatio = 3
)

// Lua script for atomic pop-and-lease.
//
// Distributed Systems Rationale:
// In distributed queue architectures, a check-then-set pattern (e.g. popping from a Redis list
// and setting a lease key in separate round-trips) introduces catastrophic failure modes:
// 1. Double-Claim: Two workers popping simultaneously can both attempt lease acquisition.
// 2. Job Loss: A worker crashing between LPOP and SET loses the job forever because it is
//    neither in the ready queue nor protected by an expiring lease key.
//
// Executing LPOP, lease SET (PX), and in-flight set tracking in an atomic Lua script guarantees
// crash-resilient at-least-once delivery with zero phantom claims.
const popAndLeaseLuaScript = `
local readyKey = KEYS[1]
local inFlightKey = KEYS[2]
local workerId = ARGV[1]
local leaseMs = tonumber(ARGV[2])

local item = redis.call('LPOP', readyKey)
if not item then
    return nil
end

local decoded = cjson.decode(item)
local jobId = decoded["id"]
local leaseKey = "pulse:lease:" .. jobId

redis.call('SET', leaseKey, workerId, 'PX', leaseMs)
redis.call('SADD', inFlightKey, jobId)

return item
`

// Lua script to renew lease only if the caller still holds it.
const renewJobLeaseLuaScript = `
local leaseKey = KEYS[1]
local workerId = ARGV[1]
local leaseMs = tonumber(ARGV[2])

if redis.call("get", leaseKey) == workerId then
    return redis.call("pexpire", leaseKey, leaseMs)
else
    return 0
end
`

// Lua script to release lease and remove from in-flight tracking.
const releaseJobLeaseLuaScript = `
local leaseKey = KEYS[1]
local inFlightKey = KEYS[2]
local workerId = ARGV[1]
local jobId = ARGV[2]

if redis.call("get", leaseKey) == workerId then
    redis.call("del", leaseKey)
end
redis.call("srem", inFlightKey, jobId)
return 1
`

// LeaseManager coordinates distributed job leases and heartbeats.
type LeaseManager struct {
	client redis.UniversalClient
}

// NewLeaseManager creates an initialized LeaseManager.
func NewLeaseManager(client redis.UniversalClient) *LeaseManager {
	return &LeaseManager{client: client}
}

func jobLeaseKey(jobID uuid.UUID) string {
	return fmt.Sprintf("pulse:lease:%s", jobID.String())
}

func inFlightSetKey(queue string) string {
	return fmt.Sprintf("pulse:in_flight:%s", queue)
}

// ClaimJobFromQueue atomically pops a job from the specified ready list and acquires its lease.
func (lm *LeaseManager) ClaimJobFromQueue(ctx context.Context, readyKey string, queueName string, workerID string, leaseTTL time.Duration) (*domain.Job, error) {
	inFlightKey := inFlightSetKey(queueName)
	script := redis.NewScript(popAndLeaseLuaScript)

	res, err := script.Run(ctx, lm.client, []string{readyKey, inFlightKey}, workerID, leaseTTL.Milliseconds()).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, nil // Queue is empty
		}
		return nil, fmt.Errorf("atomic pop-and-lease failed: %w", err)
	}

	strItem, ok := res.(string)
	if !ok || strItem == "" {
		return nil, nil
	}

	var job domain.Job
	if err := json.Unmarshal([]byte(strItem), &job); err != nil {
		return nil, fmt.Errorf("unmarshaling claimed job: %w", err)
	}

	return &job, nil
}

// RenewLease extends the duration of an active job lease.
func (lm *LeaseManager) RenewLease(ctx context.Context, jobID uuid.UUID, workerID string, leaseTTL time.Duration) (bool, error) {
	key := jobLeaseKey(jobID)
	script := redis.NewScript(renewJobLeaseLuaScript)

	res, err := script.Run(ctx, lm.client, []string{key}, workerID, leaseTTL.Milliseconds()).Int()
	if err != nil {
		if err == redis.Nil {
			return false, nil
		}
		return false, fmt.Errorf("renewing job lease: %w", err)
	}

	return res == 1, nil
}

// ReleaseLease surrenders the lease upon job completion or failure.
func (lm *LeaseManager) ReleaseLease(ctx context.Context, queueName string, jobID uuid.UUID, workerID string) error {
	leaseKey := jobLeaseKey(jobID)
	inFlightKey := inFlightSetKey(queueName)
	script := redis.NewScript(releaseJobLeaseLuaScript)

	_, err := script.Run(ctx, lm.client, []string{leaseKey, inFlightKey}, workerID, jobID.String()).Result()
	if err != nil && err != redis.Nil {
		return fmt.Errorf("releasing job lease: %w", err)
	}

	return nil
}

// IsLeaseActive checks whether an active lease exists and returns the owner.
func (lm *LeaseManager) IsLeaseActive(ctx context.Context, jobID uuid.UUID) (bool, string, error) {
	key := jobLeaseKey(jobID)
	owner, err := lm.client.Get(ctx, key).Result()
	if err != nil {
		if err == redis.Nil {
			return false, "", nil
		}
		return false, "", err
	}
	return true, owner, nil
}

// GetInFlightJobIDs returns all tracked in-flight job IDs for a queue.
func (lm *LeaseManager) GetInFlightJobIDs(ctx context.Context, queueName string) ([]string, error) {
	key := inFlightSetKey(queueName)
	return lm.client.SMembers(ctx, key).Result()
}
