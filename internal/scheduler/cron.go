package scheduler

import (
	"context"
	"fmt"
	"time"

	"github.com/robfig/cron/v3"
	"github.com/rs/zerolog"

	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/store"
)

// standardParser initializes a standard 5-field cron parser with optional descriptors (@hourly, @daily).
var standardParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

// NextRun calculates the subsequent execution time for a cron expression given a reference time.
// It is a pure, stateless function.
func NextRun(cronExpr string, from time.Time) (time.Time, error) {
	schedule, err := standardParser.Parse(cronExpr)
	if err != nil {
		return time.Time{}, fmt.Errorf("parsing cron expression %q: %w", cronExpr, err)
	}
	return schedule.Next(from), nil
}

// IsValidCron checks whether a cron expression is syntactically valid.
func IsValidCron(cronExpr string) bool {
	_, err := standardParser.Parse(cronExpr)
	return err == nil
}

// CronEvaluator handles evaluation and spawning of concrete job instances from cron definitions.
type CronEvaluator struct {
	store  store.Store
	queue  queue.Queue
	logger zerolog.Logger
}

// NewCronEvaluator creates a new CronEvaluator instance.
func NewCronEvaluator(st store.Store, q queue.Queue, logger zerolog.Logger) *CronEvaluator {
	return &CronEvaluator{
		store:  st,
		queue:  q,
		logger: logger.With().Str("component", "cron_evaluator").Logger(),
	}
}

// EvaluateCronJob inspects a cron template job. If its run_after <= now,
// it spawns a concrete child job instance and advances the template's run_after timestamp.
//
// Distributed Systems Guarantee:
// Instead of mutating the parent job in-place (which loses execution history and creates race conditions),
// a child job row is enqueued on each fire. The child job is stamped with a deterministic idempotency key
// (e.g. "cron:<parent_id>:<scheduled_unix_sec>") to guarantee at-most-once spawning even under failover.
func (c *CronEvaluator) EvaluateCronJob(ctx context.Context, template *domain.Job) error {
	if template.CronExpr == nil || *template.CronExpr == "" {
		return nil
	}

	now := time.Now().UTC()
	if template.RunAfter.After(now) {
		return nil // Not yet due
	}

	// Compute next scheduled fire time
	nextRun, err := NextRun(*template.CronExpr, now)
	if err != nil {
		c.logger.Error().Err(err).Str("cron_expr", *template.CronExpr).Msg("Invalid cron expression in template")
		return err
	}

	// Generate deterministic idempotency key for this specific fire instance
	scheduledTimestamp := template.RunAfter.Unix()
	idemKey := fmt.Sprintf("cron:%s:%d", template.ID, scheduledTimestamp)

	// Construct concrete execution child job
	childJob, err := domain.NewJob(
		template.Queue,
		template.Payload,
		template.Priority,
		template.MaxRetries,
		template.RunAfter,
		nil, // Child job does not repeat
		&idemKey,
	)
	if err != nil {
		return fmt.Errorf("creating child cron job: %w", err)
	}

	// Persist child job in PostgreSQL atomically
	persistedChild, created, err := c.store.CreateJob(ctx, childJob)
	if err != nil {
		return fmt.Errorf("persisting child cron job: %w", err)
	}

	// Advance template run_after timestamp in store so it schedules for the next occurrence
	if err := c.store.RecordJobRetry(ctx, template.ID, nextRun, domain.StatusPending); err != nil {
		c.logger.Error().Err(err).Str("template_id", template.ID.String()).Msg("Failed advancing cron template run_after")
	}

	// If newly created, push into Redis ready queue
	if created && c.queue != nil {
		if err := c.queue.EnqueueReady(ctx, persistedChild); err != nil {
			c.logger.Error().Err(err).Str("child_id", persistedChild.ID.String()).Msg("Failed enqueuing child cron job to Redis")
		}
	}

	c.logger.Info().
		Str("job_id", persistedChild.ID.String()).
		Str("template_id", template.ID.String()).
		Str("child_id", persistedChild.ID.String()).
		Str("queue", template.Queue).
		Int("attempt_number", 0).
		Bool("created", created).
		Time("next_run", nextRun).
		Msg("Cron job fired, scheduled next instance")

	return nil
}
