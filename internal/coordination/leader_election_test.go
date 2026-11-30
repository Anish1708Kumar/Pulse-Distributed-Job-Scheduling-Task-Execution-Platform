package coordination_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pulse-scheduler/pulse/internal/coordination"
)

func TestLeaderElectionFailover(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})
	t.Cleanup(func() {
		_ = client.Close()
		mr.Close()
	})

	logger := zerolog.Nop()
	lockKey := "test:pulse:leader"
	ttl := 400 * time.Millisecond // Short TTL for fast test execution

	electorA := coordination.NewRedisLeaderElector(client, lockKey, "node-A", ttl, logger)
	electorB := coordination.NewRedisLeaderElector(client, lockKey, "node-B", ttl, logger)

	var nodeALeadershipCount atomic.Int32
	var nodeBLeadershipCount atomic.Int32

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	ctxB, cancelB := context.WithCancel(context.Background())
	defer cancelB()

	// Start Node A
	go func() {
		_ = electorA.Run(ctxA,
			func(leaderCtx context.Context) {
				nodeALeadershipCount.Add(1)
			},
			func() {},
		)
	}()

	// Wait for Node A to acquire leadership
	require.Eventually(t, func() bool {
		return electorA.IsLeader()
	}, 1*time.Second, 20*time.Millisecond, "node A should acquire leadership")

	// Start Node B (standby replica)
	go func() {
		_ = electorB.Run(ctxB,
			func(leaderCtx context.Context) {
				nodeBLeadershipCount.Add(1)
			},
			func() {},
		)
	}()

	// Assert mutual exclusion: Node A is leader, Node B must remain standby
	time.Sleep(100 * time.Millisecond)
	assert.True(t, electorA.IsLeader(), "Node A must be leader")
	assert.False(t, electorB.IsLeader(), "Node B must NOT be leader while Node A is active")
	assert.Equal(t, int32(1), nodeALeadershipCount.Load())
	assert.Equal(t, int32(0), nodeBLeadershipCount.Load())

	currentLeaderID, err := electorA.LeaderID(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "node-A", currentLeaderID)

	// Kill Leader Node A by cancelling its context
	cancelA()

	// Assert Standby Node B takes over leadership within lock TTL
	require.Eventually(t, func() bool {
		return electorB.IsLeader()
	}, 2*time.Second, 30*time.Millisecond, "node B should take over leadership after node A terminates")

	assert.False(t, electorA.IsLeader(), "Node A must no longer be leader")
	assert.True(t, electorB.IsLeader(), "Node B must now be leader")
	assert.Equal(t, int32(1), nodeBLeadershipCount.Load())

	newLeaderID, err := electorB.LeaderID(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "node-B", newLeaderID)
}
