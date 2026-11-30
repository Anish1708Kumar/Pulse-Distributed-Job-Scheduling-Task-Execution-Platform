package worker

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"

	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/retry"
	"github.com/pulse-scheduler/pulse/internal/store"
)

// ReaperConfig configures the lease reaper polling frequency.
type ReaperConfig struct {
	ScanInterval time.Duration
}

// DefaultReaperConfig provides standard production defaults.
var DefaultReaperConfig = ReaperConfig{
	ScanInterval: 2 * time.Second,
}

// LeaseReaper scans for in-flight jobs whose worker leases have expired without completion.
//
// Distributed Systems Rationale (Crash Fault-Tolerance):
// When a worker node crashes (OOM, SIGKILL, hardware failure, network partition),
// it cannot execute deferred cleanup or publish a nack.
// The LeaseReaper detects lease expiration in Redis, marks the failed attempt as timed out,
// increments attempt counts, and re-queues the task with exponential backoff or routes it to DLQ.
type LeaseReaper struct {
	store       store.Store
	queue       queue.Queue
	leaseMgr    *LeaseManager
	limiter     *ConcurrencyLimiter
	retryPolicy retry.Policy
	metrics     *metrics.Metrics
	logger      zerolog.Logger
	config      ReaperConfig
}

// NewLeaseReaper constructs a new LeaseReaper instance.
func NewLeaseReaper(
	st store.Store,
	q queue.Queue,
	lm *LeaseManager,
	limiter *ConcurrencyLimiter,
	policy retry.Policy,
	logger zerolog.Logger,
	cfg ReaperConfig,
) *LeaseReaper {
	if cfg.ScanInterval <= 0 {
		cfg.ScanInterval = DefaultReaperConfig.ScanInterval
	}
	return &LeaseReaper{
		store:       st,
		queue:       q,
		leaseMgr:    lm,
		limiter:     limiter,
		retryPolicy: policy,
		logger:      logger.With().Str("component", "lease_reaper").Logger(),
		config:      cfg,
	}
}

// SetMetrics configures a Prometheus metrics collector for reaper actions.
func (r *LeaseReaper) SetMetrics(m *metrics.Metrics) {
	r.metrics = m
}

// Start runs the periodic reaper scan until context is cancelled.
func (r *LeaseReaper) Start(ctx context.Context) {
	r.logger.Info().Dur("interval", r.config.ScanInterval).Msg("Starting lease reaper background daemon")
	ticker := time.NewTicker(r.config.ScanInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.logger.Info().Msg("Lease reaper daemon shutting down")
			return
		case <-ticker.C:
			reaped, err := r.ReapOnce(ctx)
			if err != nil {
				r.logger.Error().Err(err).Msg("Error during lease reaper cycle")
			} else if reaped > 0 {
				r.logger.Warn().Int("reaped_jobs", reaped).Msg("Successfully reaped and recovered orphaned jobs")
			}
		}
	}
}

// ReapOnce executes a single scan across all tracked queues for expired worker leases.
func (r *LeaseReaper) ReapOnce(ctx context.Context) (int, error) {
	queues, err := r.queue.ListTrackedQueues(ctx)
	if err != nil {
		return 0, fmt.Errorf("listing tracked queues: %w", err)
	}

	reapedTotal := 0
	for _, qName := range queues {
		inFlightIDs, err := r.leaseMgr.GetInFlightJobIDs(ctx, qName)
		if err != nil {
			r.logger.Error().Err(err).Str("queue", qName).Msg("Failed querying in-flight job IDs")
			continue
		}

		for _, idStr := range inFlightIDs {
			jobID, err := uuid.Parse(idStr)
			if err != nil {
				continue
			}

			// Check if lease is still active in Redis
			active, _, err := r.leaseMgr.IsLeaseActive(ctx, jobID)
			if err != nil {
				continue
			}
			if active {
				continue // Worker is actively heartbeating
			}

			// Lease expired! Worker died or dropped off. Recover job.
			if err := r.recoverJob(ctx, qName, jobID); err != nil {
				r.logger.Error().Err(err).Str("job_id", idStr).Str("queue", qName).Msg("Failed recovering orphaned job")
			} else {
				reapedTotal++
			}
		}
	}

	return reapedTotal, nil
}

func (r *LeaseReaper) recoverJob(ctx context.Context, queueName string, jobID uuid.UUID) error {
	r.logger.Warn().
		Str("job_id", jobID.String()).
		Str("worker_id", "reaper").
		Str("queue", queueName).
		Msg("⚡ Detected orphaned job with expired lease! Initiating recovery.")

	// Evict from in-flight and release concurrency slot
	_ = r.leaseMgr.ReleaseLease(ctx, queueName, jobID, "")
	if r.limiter != nil {
		_ = r.limiter.Release(ctx, queueName)
	}

	job, err := r.store.GetJobByID(ctx, jobID)
	if err != nil {
		return fmt.Errorf("fetching orphaned job %s: %w", jobID, err)
	}

	// If job is already succeeded, cancelled, or dead lettered, nothing to do
	if job.Status != domain.StatusRunning {
		return nil
	}

	now := time.Now().UTC()
	errMsg := "worker lease expired without heartbeat / completion"
	nextAttempt := job.AttemptCount + 1
	attempt := &domain.Attempt{
		ID:            uuid.New(),
		JobID:         jobID,
		WorkerID:      "reaper",
		StartedAt:     job.UpdatedAt,
		FinishedAt:    &now,
		Outcome:       domain.OutcomeTimedOut,
		ErrorMessage:  &errMsg,
		AttemptNumber: nextAttempt,
		CreatedAt:     now,
	}
	_ = r.store.CreateAttempt(ctx, attempt)

	if r.retryPolicy.ShouldRetry(nextAttempt) {
		backoff := r.retryPolicy.CalculateBackoff(nextAttempt)
		nextRun := now.Add(backoff)

		targetStatus := domain.StatusPending
		if backoff <= 0 {
			targetStatus = domain.StatusQueued
		}

		if err := r.store.RecordJobRetry(ctx, job.ID, nextRun, targetStatus); err != nil {
			return fmt.Errorf("updating job retry status in store: %w", err)
		}

		job.Status = targetStatus
		job.RunAfter = nextRun
		job.AttemptCount = nextAttempt

		if backoff <= 0 {
			if err := r.queue.EnqueueReady(ctx, job); err != nil {
				return fmt.Errorf("re-enqueuing job to ready queue: %w", err)
			}
		} else {
			if err := r.queue.EnqueueDelayed(ctx, job); err != nil {
				return fmt.Errorf("re-enqueuing job to delayed queue: %w", err)
			}
		}

		if r.metrics != nil {
			r.metrics.RecordJobRetried(job.Queue)
		}

		r.logger.Info().
			Str("job_id", job.ID.String()).
			Str("worker_id", "reaper").
			Int("attempt_number", nextAttempt).
			Str("queue", queueName).
			Dur("backoff", backoff).
			Str("status", string(targetStatus)).
			Msg("Orphaned job recovered and re-queued")
	} else {
		// Exhausted retries -> Dead Letter Queue
		if err := r.store.MoveToDeadLetter(ctx, job.ID, fmt.Sprintf("max retries exceeded: %s", errMsg)); err != nil {
			return fmt.Errorf("moving orphaned job to dlq: %w", err)
		}

		if r.metrics != nil {
			r.metrics.RecordJobDeadLettered(job.Queue, time.Since(job.CreatedAt))
		}

		r.logger.Error().
			Str("job_id", job.ID.String()).
			Str("worker_id", "reaper").
			Int("attempt_number", nextAttempt).
			Str("queue", queueName).
			Msg("Orphaned job exhausted retries -> quarantined in dead-letter table")
	}

	return nil
}
