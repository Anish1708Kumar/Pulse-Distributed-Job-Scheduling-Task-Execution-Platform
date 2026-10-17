package worker_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/retry"
	"github.com/pulse-scheduler/pulse/internal/store"
	"github.com/pulse-scheduler/pulse/internal/worker"
)

func setupTestWorkerEnvironment(t *testing.T) (*store.MemoryStore, queue.Queue, *worker.LeaseManager, *worker.ConcurrencyLimiter, *miniredis.Miniredis) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = client.Close()
		mr.Close()
	})

	st := store.NewMemoryStore()
	t.Cleanup(func() {
		st.Close()
	})

	q := queue.NewRedisQueue(client, nil)
	lm := worker.NewLeaseManager(client)
	limiter := worker.NewConcurrencyLimiter(client)

	return st, q, lm, limiter, mr
}

// TestWorkerPoolExecuteAndAck verifies that a worker pulls a job, sets an atomic lease,
// executes the registered handler, and acks the job to terminal success in PostgreSQL.
func TestWorkerPoolExecuteAndAck(t *testing.T) {
	st, q, lm, limiter, _ := setupTestWorkerEnvironment(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := zerolog.Nop()
	met := metrics.NewMetrics(nil)

	cfg := worker.DefaultPoolConfig
	cfg.Concurrency = 2
	cfg.WorkerID = "test-worker-1"

	pool := worker.NewPool(st, q, lm, limiter, met, logger, cfg)

	var executed atomic.Bool
	pool.RegisterHandler("tasks", func(ctx context.Context, job *domain.Job) error {
		executed.Store(true)
		return nil
	})

	// Submit job
	job, err := domain.NewJob("tasks", []byte(`{"action":"send"}`), 20, 3, time.Now().UTC(), nil, nil)
	require.NoError(t, err)

	persisted, _, err := st.CreateJob(ctx, job)
	require.NoError(t, err)
	require.NoError(t, q.EnqueueReady(ctx, persisted))

	require.NoError(t, pool.Start(ctx))

	// Wait for execution
	require.Eventually(t, func() bool {
		return executed.Load()
	}, 1*time.Second, 20*time.Millisecond)

	// Stop pool
	require.NoError(t, pool.Stop(1*time.Second))

	// Assert final database state
	updatedJob, err := st.GetJobByID(ctx, persisted.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusSucceeded, updatedJob.Status)

	// Assert attempt record
	jobWithAttempts, err := st.GetJob(ctx, persisted.ID)
	require.NoError(t, err)
	require.Len(t, jobWithAttempts.Attempts, 1)
	assert.Equal(t, domain.OutcomeSucceeded, jobWithAttempts.Attempts[0].Outcome)
	assert.Equal(t, "test-worker-1", jobWithAttempts.Attempts[0].WorkerID)

	// Assert lease was released
	active, _, err := lm.IsLeaseActive(ctx, persisted.ID)
	require.NoError(t, err)
	assert.False(t, active)
}

// TestWorkerPoolRetryAndDeadLetter verifies that on handler error, a job is retried with backoff,
// and after exhausting max_retries, it is moved to dead_letter_jobs.
func TestWorkerPoolRetryAndDeadLetter(t *testing.T) {
	st, q, lm, limiter, _ := setupTestWorkerEnvironment(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := zerolog.Nop()
	met := metrics.NewMetrics(nil)

	cfg := worker.DefaultPoolConfig
	cfg.Concurrency = 1
	cfg.RetryPolicy = retry.Policy{
		MaxRetries: 1, // Only 1 attempt allowed
		BaseDelay:  10 * time.Millisecond,
		MaxDelay:   20 * time.Millisecond,
		JitterMax:  5 * time.Millisecond,
	}

	pool := worker.NewPool(st, q, lm, limiter, met, logger, cfg)

	var executionAttempts atomic.Int32
	pool.RegisterHandler("failing-queue", func(ctx context.Context, job *domain.Job) error {
		executionAttempts.Add(1)
		return errors.New("simulated third-party gateway timeout")
	})

	// Submit job with MaxRetries = 1
	job, err := domain.NewJob("failing-queue", []byte(`{"charge": 50}`), 10, 1, time.Now().UTC(), nil, nil)
	require.NoError(t, err)

	persisted, _, err := st.CreateJob(ctx, job)
	require.NoError(t, err)
	require.NoError(t, q.EnqueueReady(ctx, persisted))

	require.NoError(t, pool.Start(ctx))

	// Wait for execution to fail
	require.Eventually(t, func() bool {
		return executionAttempts.Load() >= 1
	}, 1*time.Second, 20*time.Millisecond)

	time.Sleep(100 * time.Millisecond)
	_ = pool.Stop(1 * time.Second)

	// Assert job moved to Dead Letter Queue
	dlqList, err := st.ListDeadLetters(ctx, 10)
	require.NoError(t, err)
	require.Len(t, dlqList, 1)
	assert.Equal(t, persisted.ID, dlqList[0].JobID)
	assert.Contains(t, dlqList[0].Reason, "simulated third-party gateway timeout")

	// Assert job status in database is dead_lettered
	finalJob, err := st.GetJobByID(ctx, persisted.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusDeadLettered, finalJob.Status)
}

// TestWorkerCrashRecoveryBySecondWorker asserts crash fault-tolerance:
// 1. Worker 1 claims job with a short lease TTL (200ms) and begins execution.
// 2. Worker 1 is abruptly terminated mid-job (context cancelled, lease heartbeats cease).
// 3. Lease expires.
// 4. LeaseReaper discovers expired lease, logs timed-out attempt, and re-queues the job.
// 5. Worker 2 boots up, claims the orphaned job, and executes it to completion.
func TestWorkerCrashRecoveryBySecondWorker(t *testing.T) {
	st, q, lm, limiter, mr := setupTestWorkerEnvironment(t)

	logger := zerolog.Nop()
	met := metrics.NewMetrics(nil)

	shortLeaseTTL := 150 * time.Millisecond

	// 1. Submit job
	job, err := domain.NewJob("critical-sync", []byte(`{"account":"user-42"}`), 30, 3, time.Now().UTC(), nil, nil)
	require.NoError(t, err)
	persisted, _, err := st.CreateJob(context.Background(), job)
	require.NoError(t, err)
	require.NoError(t, q.EnqueueReady(context.Background(), persisted))

	// 2. Worker 1 starts and begins execution
	ctx1, cancel1 := context.WithCancel(context.Background())

	cfg1 := worker.DefaultPoolConfig
	cfg1.Concurrency = 1
	cfg1.WorkerID = "worker-node-1"
	cfg1.LeaseTTL = shortLeaseTTL

	pool1 := worker.NewPool(st, q, lm, limiter, met, logger, cfg1)

	worker1Executing := make(chan struct{})
	pool1.RegisterHandler("critical-sync", func(ctx context.Context, job *domain.Job) error {
		close(worker1Executing)
		// Simulate long work / hang until killed
		<-ctx.Done()
		return ctx.Err()
	})

	require.NoError(t, pool1.Start(ctx1))

	// Wait until Worker 1 has claimed and is executing
	<-worker1Executing

	// Verify lease is held by Worker 1
	active, owner, err := lm.IsLeaseActive(context.Background(), persisted.ID)
	require.NoError(t, err)
	assert.True(t, active)
	assert.Equal(t, "worker-node-1", owner)

	// 3. ABRUPT CRASH: Kill Worker 1 immediately without graceful cleanup
	cancel1()

	// Wait and advance miniredis clock past lease TTL
	time.Sleep(20 * time.Millisecond)
	mr.FastForward(shortLeaseTTL + 100*time.Millisecond)

	// Verify lease has expired in Redis
	active, _, err = lm.IsLeaseActive(context.Background(), persisted.ID)
	require.NoError(t, err)
	assert.False(t, active, "lease must expire after worker 1 crashes")

	// 4. Run Lease Reaper to recover the orphaned job
	reaper := worker.NewLeaseReaper(st, q, lm, limiter, retry.Policy{
		MaxRetries: 3,
		BaseDelay:  0, // Immediate re-queue for test speed
		MaxDelay:   0,
	}, logger, worker.ReaperConfig{ScanInterval: 50 * time.Millisecond})

	reapedCount, err := reaper.ReapOnce(context.Background())
	require.NoError(t, err)
	assert.Equal(t, 1, reapedCount, "reaper must recover the 1 orphaned job")

	// Promote from delayed set if needed or verify ready queue
	_, _ = q.MoveDueJobs(context.Background(), "critical-sync", 10)

	// 5. Worker 2 boots up to claim and finish the recovered job
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	cfg2 := worker.DefaultPoolConfig
	cfg2.Concurrency = 1
	cfg2.WorkerID = "worker-node-2"

	pool2 := worker.NewPool(st, q, lm, limiter, met, logger, cfg2)

	var worker2Succeeded atomic.Bool
	pool2.RegisterHandler("critical-sync", func(ctx context.Context, job *domain.Job) error {
		worker2Succeeded.Store(true)
		return nil
	})

	require.NoError(t, pool2.Start(ctx2))

	// Wait for Worker 2 to complete the task
	require.Eventually(t, func() bool {
		return worker2Succeeded.Load()
	}, 1*time.Second, 20*time.Millisecond, "worker 2 must pick up and complete the recovered job")

	_ = pool2.Stop(1 * time.Second)

	// Assert final job state in PostgreSQL is Succeeded
	finalJob, err := st.GetJobByID(context.Background(), persisted.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusSucceeded, finalJob.Status)

	// Verify attempt history: Attempt 1 by worker-node-1 (timed out), Attempt 2 by worker-node-2 (succeeded)
	history, err := st.GetJob(context.Background(), persisted.ID)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(history.Attempts), 2)
	assert.Equal(t, domain.OutcomeTimedOut, history.Attempts[0].Outcome)
	assert.Equal(t, domain.OutcomeSucceeded, history.Attempts[len(history.Attempts)-1].Outcome)
	assert.Equal(t, "worker-node-2", history.Attempts[len(history.Attempts)-1].WorkerID)
}

// TestPerQueueConcurrencyLimiter asserts that concurrency limits prevent noisy queues
// from exceeding their allocated execution capacity.
func TestPerQueueConcurrencyLimiter(t *testing.T) {
	_, _, _, limiter, _ := setupTestWorkerEnvironment(t)
	ctx := context.Background()

	const queueName = "bulk-export"
	const maxConcurrency = 2

	// Slot 1: should succeed
	ok1, err := limiter.TryAcquire(ctx, queueName, maxConcurrency)
	require.NoError(t, err)
	assert.True(t, ok1)

	// Slot 2: should succeed
	ok2, err := limiter.TryAcquire(ctx, queueName, maxConcurrency)
	require.NoError(t, err)
	assert.True(t, ok2)

	// Slot 3: should be rejected (at capacity)
	ok3, err := limiter.TryAcquire(ctx, queueName, maxConcurrency)
	require.NoError(t, err)
	assert.False(t, ok3, "must reject third slot when maxConcurrency is 2")

	// Release 1 slot
	require.NoError(t, limiter.Release(ctx, queueName))

	// Now slot 3 should succeed
	ok4, err := limiter.TryAcquire(ctx, queueName, maxConcurrency)
	require.NoError(t, err)
	assert.True(t, ok4, "should acquire after slot released")
}
