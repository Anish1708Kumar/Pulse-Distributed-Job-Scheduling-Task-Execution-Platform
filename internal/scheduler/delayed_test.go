package scheduler_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pulse-scheduler/pulse/internal/coordination"
	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/scheduler"
	"github.com/pulse-scheduler/pulse/internal/store"
)

// TestDelayedJobInvisibilityAndDispatch asserts that a delayed job is completely
// invisible to workers until its scheduled execution time arrives, at which point
// the scheduler dispatcher promotes it to the ready queue.
func TestDelayedJobInvisibilityAndDispatch(t *testing.T) {
	mr := miniredis.RunT(t)
	rClient := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = rClient.Close()
		mr.Close()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	st := store.NewMemoryStore()
	defer st.Close()

	q := queue.NewRedisQueue(rClient, nil)
	logger := zerolog.Nop()
	elector := coordination.NewRedisLeaderElector(rClient, "lock:sched", "node-1", time.Second, logger)
	met := metrics.NewMetrics(nil)

	disp := scheduler.NewDispatcher(st, q, elector, met, logger, scheduler.DispatcherConfig{
		PollInterval: 50 * time.Millisecond,
		BatchSize:    10,
	})

	// Start dispatcher in background
	go func() {
		_ = disp.Start(ctx)
	}()

	// Wait for leader acquisition
	require.Eventually(t, func() bool {
		return elector.IsLeader()
	}, 1*time.Second, 20*time.Millisecond)

	// 1. Submit a delayed job scheduled 300ms in the future
	delayDuration := 300 * time.Millisecond
	futureTime := time.Now().UTC().Add(delayDuration)

	job, err := domain.NewJob(
		"reports",
		[]byte(`{"report_id": 99}`),
		20, // High priority
		3,
		futureTime,
		nil,
		nil,
	)
	require.NoError(t, err)

	// Persist to store (status = pending)
	persistedJob, _, err := st.CreateJob(ctx, job)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusPending, persistedJob.Status)

	// Add to delayed queue
	err = q.EnqueueDelayed(ctx, persistedJob)
	require.NoError(t, err)

	// 2. Immediately attempt worker dequeue -> MUST BE INVISIBLE
	workerJob, err := q.Dequeue(ctx, "reports")
	require.NoError(t, err)
	assert.Nil(t, workerJob, "delayed job must be invisible to workers before run_after")

	// 3. Wait until run_after has elapsed
	time.Sleep(delayDuration + 100*time.Millisecond)

	// 4. Assert dispatcher has promoted the job to the ready queue and updated database status
	require.Eventually(t, func() bool {
		j, err := q.Dequeue(ctx, "reports")
		if err != nil || j == nil {
			return false
		}
		workerJob = j
		return true
	}, 1*time.Second, 30*time.Millisecond, "job should be promoted to ready queue once due")

	require.NotNil(t, workerJob)
	assert.Equal(t, persistedJob.ID, workerJob.ID)

	// Check updated database status
	updatedJob, err := st.GetJobByID(ctx, persistedJob.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusQueued, updatedJob.Status, "database status should be updated to queued")
}
