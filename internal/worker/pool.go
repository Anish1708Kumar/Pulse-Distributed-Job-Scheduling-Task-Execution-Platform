package worker

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"

	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/retry"
	"github.com/pulse-scheduler/pulse/internal/store"
)

// TaskHandler defines the signature for custom job execution business logic.
type TaskHandler func(ctx context.Context, job *domain.Job) error

// PoolConfig tunes concurrency, buffer sizes, and heartbeat intervals for a worker node.
type PoolConfig struct {
	WorkerID                string
	Hostname                string
	Concurrency             int           // Number of parallel executor goroutines
	BufferCapacity          int           // Decoupled puller-to-executor buffer size
	LeaseTTL                time.Duration // Expiration duration of worker claim leases
	WorkerHeartbeatInterval time.Duration // Interval to refresh worker health in DB
	QueueConcurrencyLimits  map[string]int
	RetryPolicy             retry.Policy
}

// DefaultPoolConfig provides production-tuned defaults.
var DefaultPoolConfig = PoolConfig{
	Concurrency:             10,
	BufferCapacity:          20,
	LeaseTTL:                DefaultJobLeaseTTL,
	WorkerHeartbeatInterval: 5 * time.Second,
	RetryPolicy:             retry.DefaultPolicy,
}

type workItem struct {
	job        *domain.Job
	attemptID  uuid.UUID
	claimedAt  time.Time
}

// Pool coordinates decoupled job pulling, atomic lease claims, heartbeats, and safe task execution.
type Pool struct {
	store      store.Store
	queue      queue.Queue
	leaseMgr   *LeaseManager
	limiter    *ConcurrencyLimiter
	metrics    *metrics.Metrics
	logger     zerolog.Logger
	config     PoolConfig

	handlersMu sync.RWMutex
	handlers   map[string]TaskHandler

	workChan   chan *workItem
	isDraining atomic.Bool
	started    atomic.Bool

	executorsWg sync.WaitGroup
	pullerWg    sync.WaitGroup
	hbCancel    context.CancelFunc
}

// NewPool constructs an initialized worker Pool.
func NewPool(
	st store.Store,
	q queue.Queue,
	lm *LeaseManager,
	limiter *ConcurrencyLimiter,
	met *metrics.Metrics,
	logger zerolog.Logger,
	cfg PoolConfig,
) *Pool {
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = DefaultPoolConfig.Concurrency
	}
	if cfg.BufferCapacity <= 0 {
		cfg.BufferCapacity = DefaultPoolConfig.BufferCapacity
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = DefaultPoolConfig.LeaseTTL
	}
	if cfg.WorkerHeartbeatInterval <= 0 {
		cfg.WorkerHeartbeatInterval = DefaultPoolConfig.WorkerHeartbeatInterval
	}
	if cfg.WorkerID == "" {
		hostname, _ := os.Hostname()
		cfg.WorkerID = fmt.Sprintf("worker-%s-%s", hostname, uuid.New().String()[:8])
	}
	if cfg.Hostname == "" {
		cfg.Hostname, _ = os.Hostname()
	}

	return &Pool{
		store:    st,
		queue:    q,
		leaseMgr: lm,
		limiter:  limiter,
		metrics:  met,
		logger:   logger.With().Str("worker_id", cfg.WorkerID).Logger(),
		config:   cfg,
		handlers: make(map[string]TaskHandler),
		workChan: make(chan *workItem, cfg.BufferCapacity),
	}
}

// RegisterHandler registers an execution function for a specific queue name.
func (p *Pool) RegisterHandler(queueName string, handler TaskHandler) {
	p.handlersMu.Lock()
	defer p.handlersMu.Unlock()
	p.handlers[queueName] = handler
}

// Start boots the worker pool, registers health with PostgreSQL, and starts the decoupled puller and executors.
func (p *Pool) Start(ctx context.Context) error {
	if !p.started.CompareAndSwap(false, true) {
		return errors.New("worker pool is already started")
	}

	p.logger.Info().
		Int("concurrency", p.config.Concurrency).
		Int("buffer_capacity", p.config.BufferCapacity).
		Dur("lease_ttl", p.config.LeaseTTL).
		Msg("Starting Pulse Worker Pool")

	// 1. Register worker node in the durable registry
	now := time.Now().UTC()
	err := p.store.RegisterWorker(ctx, &domain.Worker{
		ID:              p.config.WorkerID,
		Hostname:        p.config.Hostname,
		StartedAt:       now,
		LastHeartbeatAt: now,
		Status:          domain.WorkerStatusActive,
	})
	if err != nil {
		p.logger.Warn().Err(err).Msg("Failed initial worker registration in PostgreSQL")
	}

	// 2. Start node heartbeat loop
	hbCtx, hbCancel := context.WithCancel(context.Background())
	p.hbCancel = hbCancel
	go p.workerHeartbeatLoop(hbCtx)

	// 3. Start pool of executor goroutines
	for i := 0; i < p.config.Concurrency; i++ {
		p.executorsWg.Add(1)
		go p.executorLoop(ctx, i)
	}

	// 4. Start decoupled puller goroutine
	p.pullerWg.Add(1)
	go p.pullerLoop(ctx)

	// 5. Track active worker in Prometheus metrics
	if p.metrics != nil {
		p.metrics.SetActiveWorker(p.config.WorkerID, true)
	}

	return nil
}

// Stop executes graceful shutdown:
//  1. Marks worker as draining in PostgreSQL.
//  2. Halts puller from claiming new work and closes workChan.
//  3. Waits for in-flight executor goroutines to finish current jobs.
func (p *Pool) Stop(timeout time.Duration) error {
	if !p.isDraining.CompareAndSwap(false, true) {
		return nil // Already stopping
	}

	p.logger.Info().Msg("Initiating graceful worker pool draining...")

	// Mark status as draining in PostgreSQL
	_ = p.store.RegisterWorker(context.Background(), &domain.Worker{
		ID:              p.config.WorkerID,
		Hostname:        p.config.Hostname,
		LastHeartbeatAt: time.Now().UTC(),
		Status:          domain.WorkerStatusDraining,
	})

	// Cancel node heartbeat loop
	if p.hbCancel != nil {
		p.hbCancel()
	}

	// Wait for puller to exit
	p.pullerWg.Wait()

	// Wait for executors to drain in-flight jobs with timeout
	done := make(chan struct{})
	go func() {
		p.executorsWg.Wait()
		close(done)
	}()

	select {
	case <-done:
		p.logger.Info().Msg("All in-flight jobs completed cleanly. Worker pool shut down.")
	case <-time.After(timeout):
		p.logger.Warn().Dur("timeout", timeout).Msg("Worker pool drain timeout exceeded; terminating in-flight executors")
	}

	// Mark worker as dead in registry
	_ = p.store.RegisterWorker(context.Background(), &domain.Worker{
		ID:              p.config.WorkerID,
		Hostname:        p.config.Hostname,
		LastHeartbeatAt: time.Now().UTC(),
		Status:          domain.WorkerStatusDead,
	})

	if p.metrics != nil {
		p.metrics.SetActiveWorker(p.config.WorkerID, false)
	}

	return nil
}

// workerHeartbeatLoop periodically updates the node's health in the database.
func (p *Pool) workerHeartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(p.config.WorkerHeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = p.store.RegisterWorker(ctx, &domain.Worker{
				ID:              p.config.WorkerID,
				Hostname:        p.config.Hostname,
				LastHeartbeatAt: time.Now().UTC(),
				Status:          domain.WorkerStatusActive,
			})
		}
	}
}

// pullerLoop continuously fetches jobs from Redis ready lists and dispatches to workChan.
func (p *Pool) pullerLoop(ctx context.Context) {
	defer p.pullerWg.Done()
	defer close(p.workChan)

	pollDelay := 50 * time.Millisecond

	for {
		if p.isDraining.Load() {
			return
		}

		select {
		case <-ctx.Done():
			return
		default:
		}

		queues, err := p.queue.ListTrackedQueues(ctx)
		if err != nil || len(queues) == 0 {
			time.Sleep(pollDelay)
			continue
		}

		claimedAny := false
		for _, qName := range queues {
			if p.isDraining.Load() {
				return
			}

			// Check per-queue concurrency limit
			maxConcurrency := 0
			if p.config.QueueConcurrencyLimits != nil {
				maxConcurrency = p.config.QueueConcurrencyLimits[qName]
			}

			allowed, err := p.limiter.TryAcquire(ctx, qName, maxConcurrency)
			if err != nil || !allowed {
				continue // Queue at capacity
			}

			// Try popping from highest priority down
			var claimedJob *domain.Job
			for _, tier := range domain.AllPriorityLevels() {
				readyKey := fmt.Sprintf("pulse:ready:%s:%s", qName, tier.String())
				job, err := p.leaseMgr.ClaimJobFromQueue(ctx, readyKey, qName, p.config.WorkerID, p.config.LeaseTTL)
				if err != nil {
					p.logger.Error().Err(err).Str("queue", qName).Msg("Error claiming job")
					break
				}
				if job != nil {
					claimedJob = job
					break
				}
			}

			if claimedJob == nil {
				// No job available; release concurrency slot
				_ = p.limiter.Release(ctx, qName)
				continue
			}

			claimedAny = true

			// Record attempt in PostgreSQL
			now := time.Now().UTC()
			attemptID := uuid.New()
			attempt := &domain.Attempt{
				ID:            attemptID,
				JobID:         claimedJob.ID,
				WorkerID:      p.config.WorkerID,
				StartedAt:     now,
				Outcome:       domain.OutcomeTimedOut, // Default until succeeded/failed
				AttemptNumber: claimedJob.AttemptCount + 1,
				CreatedAt:     now,
			}
			_ = p.store.CreateAttempt(ctx, attempt)
			_ = p.store.UpdateJobStatus(ctx, claimedJob.ID, domain.StatusQueued, domain.StatusRunning)

			// Record queue wait time (submit -> claim) and in-flight count
			if p.metrics != nil {
				waitDuration := now.Sub(claimedJob.CreatedAt)
				p.metrics.RecordQueueWaitTime(claimedJob.Queue, waitDuration)
				p.metrics.InFlightJobsGauge.WithLabelValues(claimedJob.Queue).Inc()
			}

			item := &workItem{
				job:       claimedJob,
				attemptID: attemptID,
				claimedAt: now,
			}

			// Decoupled handoff: send to buffered channel
			select {
			case p.workChan <- item:
			case <-ctx.Done():
				return
			}
		}

		if !claimedAny {
			time.Sleep(pollDelay)
		}
	}
}

// executorLoop runs an individual worker goroutine consuming from workChan.
func (p *Pool) executorLoop(ctx context.Context, workerIndex int) {
	defer p.executorsWg.Done()

	for item := range p.workChan {
		p.executeJob(ctx, item)
	}
}

func (p *Pool) executeJob(ctx context.Context, item *workItem) {
	job := item.job
	qName := job.Queue
	attemptNum := job.AttemptCount + 1
	execStart := time.Now()

	p.logger.Info().
		Str("job_id", job.ID.String()).
		Str("worker_id", p.config.WorkerID).
		Int("attempt_number", attemptNum).
		Str("queue", qName).
		Int("priority", job.Priority).
		Msg("Worker claimed job. Starting execution.")

	// Create cancellable context for execution
	execCtx, cancelExec := context.WithCancel(ctx)
	defer cancelExec()

	// Start background lease renewal and cancellation heartbeat
	hbDone := make(chan struct{})
	go p.jobLeaseHeartbeat(execCtx, job, attemptNum, cancelExec, hbDone)

	// Look up registered task handler
	p.handlersMu.RLock()
	handler, exists := p.handlers[qName]
	p.handlersMu.RUnlock()

	var execErr error
	if exists {
		execErr = handler(execCtx, job)
	} else {
		// Default handler logs payload
		p.logger.Info().
			Str("job_id", job.ID.String()).
			Str("worker_id", p.config.WorkerID).
			Int("attempt_number", attemptNum).
			RawJSON("payload", job.Payload).
			Msg("Executed default job handler")
	}

	// Stop heartbeat loop
	cancelExec()
	<-hbDone

	execDuration := time.Since(execStart)
	e2eDuration := time.Since(job.CreatedAt)

	// Complete execution
	if execErr == nil {
		p.ackJob(job, item.attemptID, attemptNum, execDuration, e2eDuration)
	} else {
		// If the worker's parent context was abruptly cancelled (simulating a crash or hard kill),
		// the worker process is terminating and cannot cleanly nack. The lease will expire and the
		// reaper will recover the orphaned job.
		if ctx.Err() != nil && !p.isDraining.Load() {
			if p.metrics != nil {
				p.metrics.InFlightJobsGauge.WithLabelValues(job.Queue).Dec()
			}
			p.logger.Warn().
				Str("job_id", job.ID.String()).
				Str("worker_id", p.config.WorkerID).
				Int("attempt_number", attemptNum).
				Msg("Worker context cancelled abruptly; abandoning in-flight job to lease reaper")
			return
		}
		p.nackJob(job, item.attemptID, attemptNum, execErr, execDuration, e2eDuration)
	}
}

func (p *Pool) jobLeaseHeartbeat(ctx context.Context, job *domain.Job, attemptNum int, abortFunc context.CancelFunc, done chan struct{}) {
	defer close(done)

	renewInterval := p.config.LeaseTTL / time.Duration(DefaultHeartbeatRatio)
	ticker := time.NewTicker(renewInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// 1. Check if job was cancelled in PostgreSQL
			latestJob, err := p.store.GetJobByID(context.Background(), job.ID)
			if err == nil && latestJob.Status == domain.StatusCancelled {
				p.logger.Warn().
					Str("job_id", job.ID.String()).
					Str("worker_id", p.config.WorkerID).
					Int("attempt_number", attemptNum).
					Msg("Job cancellation observed during heartbeat! Aborting execution context.")
				abortFunc()
				return
			}

			// 2. Renew Redis lease
			renewed, err := p.leaseMgr.RenewLease(context.Background(), job.ID, p.config.WorkerID, p.config.LeaseTTL)
			if err != nil || !renewed {
				p.logger.Error().
					Str("job_id", job.ID.String()).
					Str("worker_id", p.config.WorkerID).
					Int("attempt_number", attemptNum).
					Msg("Lease renewal failed or lease stolen! Aborting execution context.")
				abortFunc()
				return
			}
		}
	}
}

func (p *Pool) ackJob(job *domain.Job, attemptID uuid.UUID, attemptNum int, execDuration, e2eDuration time.Duration) {
	ctx := context.Background()

	// 1. Release Redis lease and concurrency slot
	_ = p.leaseMgr.ReleaseLease(ctx, job.Queue, job.ID, p.config.WorkerID)
	if p.limiter != nil {
		_ = p.limiter.Release(ctx, job.Queue)
	}

	// 2. Mark attempt finished as succeeded
	_ = p.store.FinishAttempt(ctx, attemptID, domain.OutcomeSucceeded, nil)

	// 3. Mark job status as succeeded in PostgreSQL
	_ = p.store.UpdateJobStatus(ctx, job.ID, domain.StatusRunning, domain.StatusSucceeded)

	if p.metrics != nil {
		p.metrics.InFlightJobsGauge.WithLabelValues(job.Queue).Dec()
		p.metrics.RecordJobSucceeded(job.Queue, execDuration, e2eDuration)
	}

	p.logger.Info().
		Str("job_id", job.ID.String()).
		Str("worker_id", p.config.WorkerID).
		Int("attempt_number", attemptNum).
		Str("queue", job.Queue).
		Dur("exec_duration", execDuration).
		Dur("e2e_duration", e2eDuration).
		Msg("Job execution succeeded (ACK)")
}

func (p *Pool) nackJob(job *domain.Job, attemptID uuid.UUID, attemptNum int, execErr error, execDuration, e2eDuration time.Duration) {
	ctx := context.Background()

	// 1. Release Redis lease and concurrency slot
	_ = p.leaseMgr.ReleaseLease(ctx, job.Queue, job.ID, p.config.WorkerID)
	if p.limiter != nil {
		_ = p.limiter.Release(ctx, job.Queue)
	}

	// 2. Mark attempt finished as failed
	errMsg := execErr.Error()
	_ = p.store.FinishAttempt(ctx, attemptID, domain.OutcomeFailed, &errMsg)

	if p.metrics != nil {
		p.metrics.InFlightJobsGauge.WithLabelValues(job.Queue).Dec()
		p.metrics.RecordJobFailed(job.Queue, execDuration)
	}

	nextAttempt := job.AttemptCount + 1

	// 3. Retry vs Dead-Letter routing
	if p.config.RetryPolicy.ShouldRetry(nextAttempt) {
		backoff := p.config.RetryPolicy.CalculateBackoff(nextAttempt)
		nextRun := time.Now().UTC().Add(backoff)

		_ = p.store.RecordJobRetry(ctx, job.ID, nextRun, domain.StatusPending)

		job.Status = domain.StatusPending
		job.RunAfter = nextRun
		job.AttemptCount = nextAttempt

		_ = p.queue.EnqueueDelayed(ctx, job)

		if p.metrics != nil {
			p.metrics.RecordJobRetried(job.Queue)
		}

		p.logger.Warn().
			Str("job_id", job.ID.String()).
			Str("worker_id", p.config.WorkerID).
			Int("attempt_number", nextAttempt).
			Str("queue", job.Queue).
			Dur("backoff", backoff).
			Dur("exec_duration", execDuration).
			Err(execErr).
			Msg("Job execution failed (NACK), scheduled for retry with exponential backoff")
	} else {
		// Max retries exceeded -> Dead Letter Queue
		_ = p.store.MoveToDeadLetter(ctx, job.ID, fmt.Sprintf("max retries exceeded: %v", execErr))

		if p.metrics != nil {
			p.metrics.RecordJobDeadLettered(job.Queue, e2eDuration)
		}

		p.logger.Error().
			Str("job_id", job.ID.String()).
			Str("worker_id", p.config.WorkerID).
			Int("attempt_number", nextAttempt).
			Str("queue", job.Queue).
			Dur("exec_duration", execDuration).
			Dur("e2e_duration", e2eDuration).
			Err(execErr).
			Msg("Job exhausted max retries -> moved to dead-letter queue")
	}
}
