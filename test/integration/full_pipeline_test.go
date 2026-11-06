package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pulse-scheduler/pulse/internal/api"
	"github.com/pulse-scheduler/pulse/internal/coordination"
	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/retry"
	"github.com/pulse-scheduler/pulse/internal/scheduler"
	"github.com/pulse-scheduler/pulse/internal/store"
	"github.com/pulse-scheduler/pulse/internal/worker"
)

// setupIntegrationHarness creates an isolated test harness consisting of:
// - An in-memory/Postgres store
// - A miniredis backed Queue, LeaseManager, and ConcurrencyLimiter
// - An API router wired to store & queue
// - Prometheus metrics collectors
func setupIntegrationHarness(t *testing.T) (*miniredis.Miniredis, *redis.Client, store.Store, queue.Queue, *worker.LeaseManager, *worker.ConcurrencyLimiter, *metrics.Metrics, http.Handler) {
	t.Helper()

	mr := miniredis.RunT(t)
	rClient := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = rClient.Close()
		mr.Close()
	})

	st := store.NewMemoryStore()
	t.Cleanup(func() {
		st.Close()
	})

	q := queue.NewRedisQueue(rClient, nil)
	lm := worker.NewLeaseManager(rClient)
	limiter := worker.NewConcurrencyLimiter(rClient)
	logger := zerolog.Nop()
	met := metrics.NewMetrics(nil)

	router := api.NewRouterWithQueue(st, q, met, logger)

	return mr, rClient, st, q, lm, limiter, met, router
}

// 1. Full Pipeline: Submit (REST HTTP) -> Queue -> Worker Pool Claims & Leases -> Executes Handler -> Acks & Succeeded
func TestFullPipeline_SubmitClaimExecuteSucceed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, _, st, q, lm, limiter, met, router := setupIntegrationHarness(t)
	logger := zerolog.Nop()

	var executedCount atomic.Int32
	executedPayload := make(chan string, 1)

	// Create and start worker pool
	poolCfg := worker.DefaultPoolConfig
	poolCfg.WorkerID = "worker-integration-1"
	poolCfg.Concurrency = 2
	pool := worker.NewPool(st, q, lm, limiter, met, logger, poolCfg)
	pool.RegisterHandler("tasks", func(ctx context.Context, job *domain.Job) error {
		executedCount.Add(1)
		var p map[string]string
		_ = json.Unmarshal(job.Payload, &p)
		executedPayload <- p["data"]
		return nil
	})
	require.NoError(t, pool.Start(ctx))
	defer func() { _ = pool.Stop(1 * time.Second) }()

	// Submit job via REST API
	submitBody, _ := json.Marshal(api.SubmitJobRequest{
		Queue:    "tasks",
		Payload:  json.RawMessage(`{"data":"pulse-integration-payload"}`),
		Priority: 25, // High priority
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(submitBody))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated, w.Code)

	var submitResp api.SubmitJobResponse
	require.NoError(t, json.NewDecoder(w.Body).Decode(&submitResp))
	jobID := submitResp.Job.ID

	// Wait for worker execution and ACK
	select {
	case payload := <-executedPayload:
		assert.Equal(t, "pulse-integration-payload", payload)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for worker to execute job")
	}

	assert.Equal(t, int32(1), executedCount.Load())

	// Verify terminal state in store
	var finalJob *domain.Job
	require.Eventually(t, func() bool {
		j, err := st.GetJobByID(ctx, jobID)
		if err != nil {
			return false
		}
		finalJob = j
		return j.Status == domain.StatusSucceeded
	}, 2*time.Second, 50*time.Millisecond)

	assert.Equal(t, domain.StatusSucceeded, finalJob.Status)

	// Verify execution attempt was logged
	withAttempts, err := st.GetJob(ctx, jobID)
	require.NoError(t, err)
	require.Len(t, withAttempts.Attempts, 1)
	assert.Equal(t, domain.OutcomeSucceeded, withAttempts.Attempts[0].Outcome)
	assert.Equal(t, "worker-integration-1", withAttempts.Attempts[0].WorkerID)
}

// 2. Delayed Execution: Submit Delayed -> Invisible -> Clock Advances -> Dispatcher Promotes -> Worker Executes
func TestFullPipeline_DelayedJobExecution(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, rClient, st, q, lm, limiter, met, router := setupIntegrationHarness(t)
	logger := zerolog.Nop()

	// Setup Dispatcher with leader election
	elector := coordination.NewRedisLeaderElector(rClient, "pulse:leader:delayed-test", "dispatcher-delayed", time.Second, logger)
	disp := scheduler.NewDispatcher(st, q, elector, met, logger, scheduler.DispatcherConfig{
		PollInterval: 50 * time.Millisecond,
		BatchSize:    50,
	})
	go func() { _ = disp.Start(ctx) }()

	require.Eventually(t, func() bool {
		return elector.IsLeader()
	}, 1*time.Second, 20*time.Millisecond)

	// Setup Worker Pool
	var executed atomic.Bool
	pool := worker.NewPool(st, q, lm, limiter, met, logger, worker.DefaultPoolConfig)
	pool.RegisterHandler("delayed-queue", func(ctx context.Context, job *domain.Job) error {
		executed.Store(true)
		return nil
	})
	require.NoError(t, pool.Start(ctx))
	defer func() { _ = pool.Stop(1 * time.Second) }()

	// Submit delayed job with 200ms delay
	submitBody, _ := json.Marshal(api.SubmitJobRequest{
		Queue:        "delayed-queue",
		Payload:      json.RawMessage(`{"scheduled":true}`),
		Priority:     10,
		DelaySeconds: 1,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(submitBody))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated, w.Code)

	var resp api.SubmitJobResponse
	_ = json.NewDecoder(w.Body).Decode(&resp)
	jobID := resp.Job.ID

	// Immediately, job should not be executed
	time.Sleep(100 * time.Millisecond)
	assert.False(t, executed.Load(), "delayed job must not be executed before due time")

	// Wait for 1-second delay to elapse in real wall clock time
	time.Sleep(1100 * time.Millisecond)

	// Dispatcher promotes and worker picks it up
	require.Eventually(t, func() bool {
		return executed.Load()
	}, 3*time.Second, 50*time.Millisecond, "delayed job should execute after delay elapses")

	// Verify terminal status
	finalJob, err := st.GetJobByID(ctx, jobID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusSucceeded, finalJob.Status)
}

// 3. Stateless Cron Execution: Cron Template -> Evaluator Spawns Child with Idempotency Key -> Worker Executes Child
func TestFullPipeline_CronJobSpawning(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mr, rClient, st, q, lm, limiter, met, _ := setupIntegrationHarness(t)
	logger := zerolog.Nop()

	cronExpr := "*/5 * * * *" // Every 5 minutes
	now := time.Now().UTC()
	dueRunAfter := now.Add(-10 * time.Second) // Due right now

	cronTemplate, err := domain.NewJob(
		"cron-tasks",
		[]byte(`{"report":"analytics"}`),
		20,
		3,
		dueRunAfter,
		&cronExpr,
		nil,
	)
	require.NoError(t, err)
	cronTemplate.Status = domain.StatusPending
	persistedTemplate, _, err := st.CreateJob(ctx, cronTemplate)
	require.NoError(t, err)

	// Start dispatcher to run cron evaluation
	elector := coordination.NewRedisLeaderElector(rClient, "pulse:leader:cron-test", "dispatcher-cron", time.Second, logger)
	disp := scheduler.NewDispatcher(st, q, elector, met, logger, scheduler.DispatcherConfig{
		PollInterval: 50 * time.Millisecond,
		BatchSize:    10,
	})
	go func() { _ = disp.Start(ctx) }()

	require.Eventually(t, func() bool {
		return elector.IsLeader()
	}, 1*time.Second, 20*time.Millisecond)

	// Setup Worker Pool to process spawned child jobs
	var childExecuted atomic.Int32
	pool := worker.NewPool(st, q, lm, limiter, met, logger, worker.DefaultPoolConfig)
	pool.RegisterHandler("cron-tasks", func(ctx context.Context, job *domain.Job) error {
		childExecuted.Add(1)
		return nil
	})
	require.NoError(t, pool.Start(ctx))
	defer func() { _ = pool.Stop(1 * time.Second) }()

	// Trigger miniredis tick
	mr.FastForward(1 * time.Second)

	// Wait for child job to be spawned and executed
	require.Eventually(t, func() bool {
		return childExecuted.Load() == 1
	}, 3*time.Second, 50*time.Millisecond)

	// Verify template was preserved and advanced
	updatedTemplate, err := st.GetJobByID(ctx, persistedTemplate.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusPending, updatedTemplate.Status, "cron template should remain pending for next fires")
	assert.True(t, updatedTemplate.RunAfter.After(now), "cron template run_after should be advanced to future")

	// Verify child job row in store
	allJobs, _, err := st.ListJobs(ctx, domain.JobListFilter{Queue: strPtr("cron-tasks")})
	require.NoError(t, err)
	assert.Len(t, allJobs, 2, "should have 1 template + 1 spawned child job")
}

// 4. Retry with Exponential Backoff & Jitter: Failing Handler -> Nack -> Delayed Retry -> Success on Next Attempt
func TestFullPipeline_RetryWithBackoffAndJitter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mr, rClient, st, q, lm, limiter, met, router := setupIntegrationHarness(t)
	logger := zerolog.Nop()

	// Dispatcher for delayed retry movement
	elector := coordination.NewRedisLeaderElector(rClient, "pulse:leader:retry-test", "dispatcher-retry", time.Second, logger)
	disp := scheduler.NewDispatcher(st, q, elector, met, logger, scheduler.DispatcherConfig{
		PollInterval: 50 * time.Millisecond,
		BatchSize:    10,
	})
	go func() { _ = disp.Start(ctx) }()

	require.Eventually(t, func() bool { return elector.IsLeader() }, 1*time.Second, 20*time.Millisecond)

	var executionAttempts atomic.Int32

	poolCfg := worker.DefaultPoolConfig
	poolCfg.RetryPolicy = retry.Policy{
		MaxRetries: 3,
		BaseDelay:  200 * time.Millisecond,
		MaxDelay:   2 * time.Second,
		JitterMax:  50 * time.Millisecond,
	}

	pool := worker.NewPool(st, q, lm, limiter, met, logger, poolCfg)
	pool.RegisterHandler("flaky-queue", func(ctx context.Context, job *domain.Job) error {
		attempt := executionAttempts.Add(1)
		if attempt == 1 {
			return errors.New("transient network timeout")
		}
		return nil // Success on attempt 2
	})
	require.NoError(t, pool.Start(ctx))
	defer func() { _ = pool.Stop(1 * time.Second) }()

	// Submit job with max_retries = 3
	submitBody, _ := json.Marshal(api.SubmitJobRequest{
		Queue:      "flaky-queue",
		Payload:    json.RawMessage(`{"action":"sync"}`),
		Priority:   10,
		MaxRetries: 3,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(submitBody))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated, w.Code)

	var resp api.SubmitJobResponse
	_ = json.NewDecoder(w.Body).Decode(&resp)
	jobID := resp.Job.ID

	// First attempt runs and fails
	require.Eventually(t, func() bool {
		return executionAttempts.Load() == 1
	}, 2*time.Second, 20*time.Millisecond)

	// Fast forward past backoff delay
	mr.FastForward(1 * time.Second)

	// Second attempt runs and succeeds
	require.Eventually(t, func() bool {
		return executionAttempts.Load() == 2
	}, 3*time.Second, 50*time.Millisecond)

	// Verify terminal status is succeeded
	finalJob, err := st.GetJobByID(ctx, jobID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusSucceeded, finalJob.Status)

	// Verify 2 attempt audit rows
	withAttempts, err := st.GetJob(ctx, jobID)
	require.NoError(t, err)
	assert.Len(t, withAttempts.Attempts, 2)
	assert.Equal(t, domain.OutcomeFailed, withAttempts.Attempts[0].Outcome)
	assert.Equal(t, domain.OutcomeSucceeded, withAttempts.Attempts[1].Outcome)
}

// 5. Dead Letter Queue & Replay: Exhausted Retries -> DLQ -> Admin Replay -> Succeeded
func TestFullPipeline_DeadLetterQuarantineAndReplay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_, _, st, q, lm, limiter, met, router := setupIntegrationHarness(t)
	logger := zerolog.Nop()

	var shouldFail atomic.Bool
	shouldFail.Store(true)

	poolCfg := worker.DefaultPoolConfig
	poolCfg.RetryPolicy = retry.Policy{
		MaxRetries: 1, // Only 1 attempt before DLQ
		BaseDelay:  10 * time.Millisecond,
		MaxDelay:   20 * time.Millisecond,
	}

	pool := worker.NewPool(st, q, lm, limiter, met, logger, poolCfg)
	pool.RegisterHandler("dlq-queue", func(ctx context.Context, job *domain.Job) error {
		if shouldFail.Load() {
			return errors.New("permanent failure: bad schema")
		}
		return nil
	})
	require.NoError(t, pool.Start(ctx))
	defer func() { _ = pool.Stop(1 * time.Second) }()

	// Submit job with max_retries = 0
	submitBody, _ := json.Marshal(api.SubmitJobRequest{
		Queue:      "dlq-queue",
		Payload:    json.RawMessage(`{"item":"corrupted"}`),
		Priority:   10,
		MaxRetries: 0,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(submitBody))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated, w.Code)

	var resp api.SubmitJobResponse
	_ = json.NewDecoder(w.Body).Decode(&resp)
	jobID := resp.Job.ID

	// Wait for job to land in dead letter table
	require.Eventually(t, func() bool {
		dlqJobs, err := st.ListDeadLetters(ctx, 10)
		if err != nil || len(dlqJobs) == 0 {
			return false
		}
		return dlqJobs[0].JobID == jobID
	}, 2*time.Second, 50*time.Millisecond)

	finalJob, err := st.GetJobByID(ctx, jobID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusDeadLettered, finalJob.Status)

	// Now fix the handler failure condition and replay the dead letter job
	shouldFail.Store(false)

	replayReq := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/v1/dead-letters/%s/replay", jobID), nil)
	replayW := httptest.NewRecorder()
	router.ServeHTTP(replayW, replayReq)
	require.Equal(t, http.StatusOK, replayW.Code)

	// Worker should pick up replayed job and complete it successfully
	require.Eventually(t, func() bool {
		j, err := st.GetJobByID(ctx, jobID)
		if err != nil {
			return false
		}
		return j.Status == domain.StatusSucceeded
	}, 2*time.Second, 50*time.Millisecond)
}

// 6. Mid-Job Worker Crash & Reaper Recovery: Worker Dies Mid-Job -> Lease Expires -> Reaper Reclaims & Recovers
func TestFullPipeline_CrashRecoveryReaper(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mr, _, st, q, lm, limiter, met, _ := setupIntegrationHarness(t)
	logger := zerolog.Nop()

	job, err := domain.NewJob("crash-queue", []byte(`{"critical_tx":123}`), 10, 3, time.Now().UTC(), nil, nil)
	require.NoError(t, err)
	_, _, err = st.CreateJob(ctx, job)
	require.NoError(t, err)
	require.NoError(t, q.EnqueueReady(ctx, job))

	// Worker 1 claims job with a short lease
	worker1ID := "worker-crash-node"
	claimed, err := lm.ClaimJobFromQueue(ctx, "pulse:ready:crash-queue:normal", "crash-queue", worker1ID, 1*time.Second)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	assert.Equal(t, job.ID, claimed.ID)

	// Update job status to running in DB
	require.NoError(t, st.UpdateJobStatus(ctx, job.ID, domain.StatusQueued, domain.StatusRunning))

	// Simulate Worker 1 crashing: Worker 1 terminates abruptly without renewing or releasing lease.
	// We fast-forward miniredis clock past the 1-second lease TTL
	mr.FastForward(2 * time.Second)

	// Verify lease is now expired in Redis
	active, _, err := lm.IsLeaseActive(ctx, job.ID)
	require.NoError(t, err)
	assert.False(t, active, "lease must be expired after worker crash")

	// Worker 2's LeaseReaper runs to recover orphaned jobs
	reaper := worker.NewLeaseReaper(st, q, lm, limiter, retry.Policy{
		MaxRetries: 3,
		BaseDelay:  0, // Immediate re-enqueue
	}, logger, worker.ReaperConfig{ScanInterval: 50 * time.Millisecond})
	reaper.SetMetrics(met)

	reaped, err := reaper.ReapOnce(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, reaped, "reaper must recover exactly 1 orphaned job")

	// Verify timed-out attempt was recorded
	withAttempts, err := st.GetJob(ctx, job.ID)
	require.NoError(t, err)
	require.Len(t, withAttempts.Attempts, 1)
	assert.Equal(t, domain.OutcomeTimedOut, withAttempts.Attempts[0].Outcome)

	// Verify job was placed back into ready queue
	popped, err := q.Dequeue(ctx, "crash-queue")
	require.NoError(t, err)
	require.NotNil(t, popped, "orphaned job should be re-enqueued to ready queue")
	assert.Equal(t, job.ID, popped.ID)
}

// 7. Distributed Leader Election Failover: Leader Dies -> Standby Takes Over
func TestFullPipeline_LeaderElectionFailover(t *testing.T) {
	mr := miniredis.RunT(t)
	rClient := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = rClient.Close()
		mr.Close()
	})

	logger := zerolog.Nop()
	lockKey := "pulse:leader:failover-integration"
	leaseTTL := 400 * time.Millisecond

	elector1 := coordination.NewRedisLeaderElector(rClient, lockKey, "scheduler-node-1", leaseTTL, logger)
	elector2 := coordination.NewRedisLeaderElector(rClient, lockKey, "scheduler-node-2", leaseTTL, logger)

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	var node1Leader atomic.Bool
	var node2Leader atomic.Bool

	go func() {
		_ = elector1.Run(ctx1, func(lCtx context.Context) {
			node1Leader.Store(true)
			<-lCtx.Done()
			node1Leader.Store(false)
		}, nil)
	}()

	// Wait for node 1 to acquire leadership first
	require.Eventually(t, func() bool {
		return elector1.IsLeader() && node1Leader.Load()
	}, 2*time.Second, 20*time.Millisecond)

	// Start standby node 2
	go func() {
		_ = elector2.Run(ctx2, func(lCtx context.Context) {
			node2Leader.Store(true)
			<-lCtx.Done()
			node2Leader.Store(false)
		}, nil)
	}()

	time.Sleep(100 * time.Millisecond)
	assert.False(t, elector2.IsLeader(), "standby node must not be leader while active leader holds lock")
	assert.False(t, node2Leader.Load())

	// Simulate Leader 1 crashing / stopping abruptly
	cancel1()

	// Advance time past lease TTL
	mr.FastForward(1 * time.Second)

	// Node 2 must acquire leadership automatically
	require.Eventually(t, func() bool {
		return elector2.IsLeader() && node2Leader.Load()
	}, 3*time.Second, 50*time.Millisecond, "standby scheduler should take over leadership after leader loss")

	assert.False(t, node1Leader.Load(), "node 1 must no longer be leader")
	assert.True(t, node2Leader.Load(), "node 2 must be the active leader")
}

func strPtr(s string) *string {
	return &s
}
