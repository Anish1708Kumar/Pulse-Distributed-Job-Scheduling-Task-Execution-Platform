package coordination

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
)

const (
	// DefaultLeaderLockKey is the standard Redis key for scheduler dispatcher election.
	DefaultLeaderLockKey = "pulse:leader:scheduler"

	// DefaultLeaderTTL is the expiration TTL of the leadership lease.
	DefaultLeaderTTL = 3 * time.Second

	// DefaultHeartbeatRatio determines renewal frequency (TTL / HeartbeatRatio).
	DefaultHeartbeatRatio = 3
)

// Lua script to renew leadership lease atomically only if the caller still holds the lock.
const renewLeaderLuaScript = `
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("pexpire", KEYS[1], ARGV[2])
else
    return 0
end
`

// Lua script to release leadership lock cleanly only if caller is the owner.
const releaseLeaderLuaScript = `
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
`

// LeaderElector defines the interface for distributed leader election.
type LeaderElector interface {
	// Run runs the election loop until the parent context is cancelled.
	// When leadership is attained, onAcquired is invoked with a leaderCtx that is cancelled if leadership is lost.
	// When leadership is lost or surrendered, onLost is invoked.
	Run(ctx context.Context, onAcquired func(leaderCtx context.Context), onLost func()) error

	// IsLeader returns true if this instance currently holds the active leadership lease.
	IsLeader() bool

	// LeaderID returns the identifier of the current leader node.
	LeaderID(ctx context.Context) (string, error)

	// StepDown voluntarily yields leadership.
	StepDown(ctx context.Context) error
}

// RedisLeaderElector implements leader election over Redis using atomic SETNX and lease renewals.
//
// Distributed Systems Rationale:
// Schedulers must operate with strictly one active dispatcher to prevent duplicate cron firings
// and redundant delayed-queue scans. Standbys remain dormant until the active leader fails to renew
// its lease (e.g. node crash, network partition, or OOM), at which point a standby seamlessly claims
// leadership within DefaultLeaderTTL.
type RedisLeaderElector struct {
	client        redis.UniversalClient
	lockKey       string
	nodeID        string
	ttl           time.Duration
	retryInterval time.Duration
	logger        zerolog.Logger

	isLeader atomic.Bool
	mu       sync.Mutex
	stopRenew chan struct{}
}

// NewRedisLeaderElector creates a new RedisLeaderElector instance.
func NewRedisLeaderElector(client redis.UniversalClient, lockKey string, nodeID string, ttl time.Duration, logger zerolog.Logger) *RedisLeaderElector {
	if lockKey == "" {
		lockKey = DefaultLeaderLockKey
	}
	if nodeID == "" {
		nodeID = uuid.New().String()
	}
	if ttl <= 0 {
		ttl = DefaultLeaderTTL
	}

	return &RedisLeaderElector{
		client:        client,
		lockKey:       lockKey,
		nodeID:        nodeID,
		ttl:           ttl,
		retryInterval: ttl / 4,
		logger:        logger.With().Str("node_id", nodeID).Str("lock_key", lockKey).Logger(),
	}
}

// IsLeader checks if the local node is currently leader.
func (e *RedisLeaderElector) IsLeader() bool {
	return e.isLeader.Load()
}

// LeaderID queries Redis for the current leader node ID.
func (e *RedisLeaderElector) LeaderID(ctx context.Context) (string, error) {
	val, err := e.client.Get(ctx, e.lockKey).Result()
	if err != nil {
		if err == redis.Nil {
			return "", nil
		}
		return "", err
	}
	return val, nil
}

// Run executes the leader acquisition and maintenance loop.
func (e *RedisLeaderElector) Run(ctx context.Context, onAcquired func(leaderCtx context.Context), onLost func()) error {
	e.logger.Info().Msg("Starting leader election contender loop")

	ticker := time.NewTicker(e.retryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			e.logger.Info().Msg("Leader election loop exiting due to context cancellation")
			_ = e.StepDown(context.Background())
			return nil
		case <-ticker.C:
			if e.isLeader.Load() {
				continue
			}

			acquired, err := e.tryAcquire(ctx)
			if err != nil {
				e.logger.Warn().Err(err).Msg("Error attempting to acquire leadership lock")
				continue
			}

			if acquired {
				e.isLeader.Store(true)
				e.logger.Info().
					Str("ttl", e.ttl.String()).
					Msg("★ Leadership acquired! Activating dispatcher.")

				leaderCtx, cancelLeader := context.WithCancel(ctx)
				e.mu.Lock()
				e.stopRenew = make(chan struct{})
				e.mu.Unlock()

				// Start lease renewal goroutine
				go e.renewLeaseLoop(leaderCtx, cancelLeader, onLost)

				// Invoke leader activation callback
				if onAcquired != nil {
					go onAcquired(leaderCtx)
				}
			}
		}
	}
}

func (e *RedisLeaderElector) tryAcquire(ctx context.Context) (bool, error) {
	return e.client.SetNX(ctx, e.lockKey, e.nodeID, e.ttl).Result()
}

func (e *RedisLeaderElector) renewLeaseLoop(leaderCtx context.Context, cancelLeader context.CancelFunc, onLost func()) {
	defer cancelLeader()

	renewInterval := e.ttl / time.Duration(DefaultHeartbeatRatio)
	ticker := time.NewTicker(renewInterval)
	defer ticker.Stop()

	renewScript := redis.NewScript(renewLeaderLuaScript)
	ttlMs := e.ttl.Milliseconds()

	for {
		select {
		case <-e.stopRenew:
			return
		case <-leaderCtx.Done():
			return
		case <-ticker.C:
			res, err := renewScript.Run(context.Background(), e.client, []string{e.lockKey}, e.nodeID, ttlMs).Int()
			if err != nil || res == 0 {
				e.logger.Warn().
					Err(err).
					Int("res", res).
					Msg("Leadership lease renewal failed! Yielding leadership.")

				e.isLeader.Store(false)
				cancelLeader()
				if onLost != nil {
					onLost()
				}
				return
			}
		}
	}
}

// StepDown voluntarily releases the leadership lock.
func (e *RedisLeaderElector) StepDown(ctx context.Context) error {
	if !e.isLeader.Swap(false) {
		return nil
	}

	e.mu.Lock()
	if e.stopRenew != nil {
		close(e.stopRenew)
		e.stopRenew = nil
	}
	e.mu.Unlock()

	e.logger.Info().Msg("Stepping down as leader, releasing Redis lock")

	releaseScript := redis.NewScript(releaseLeaderLuaScript)
	_, err := releaseScript.Run(ctx, e.client, []string{e.lockKey}, e.nodeID).Result()
	if err != nil && err != redis.Nil {
		return fmt.Errorf("releasing leader lock: %w", err)
	}

	return nil
}
