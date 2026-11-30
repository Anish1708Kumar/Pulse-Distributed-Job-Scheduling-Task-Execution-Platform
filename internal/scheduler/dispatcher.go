package scheduler

import (
	"context"
	"time"

	"github.com/rs/zerolog"

	"github.com/pulse-scheduler/pulse/internal/coordination"
	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/store"
)

// DispatcherConfig tunes the scheduling and delayed job mover loop.
type DispatcherConfig struct {
	PollInterval time.Duration
	BatchSize    int
}

// DefaultDispatcherConfig provides sensible production defaults.
var DefaultDispatcherConfig = DispatcherConfig{
	PollInterval: 200 * time.Millisecond,
	BatchSize:    100,
}

// Dispatcher orchestrates leader election, delayed-job moving, and cron evaluations.
type Dispatcher struct {
	store         store.Store
	queue         queue.Queue
	leaderElector coordination.LeaderElector
	cronEval      *CronEvaluator
	metrics       *metrics.Metrics
	logger        zerolog.Logger
	config        DispatcherConfig
}

// NewDispatcher constructs an initialized Dispatcher instance.
func NewDispatcher(
	st store.Store,
	q queue.Queue,
	elector coordination.LeaderElector,
	met *metrics.Metrics,
	logger zerolog.Logger,
	cfg DispatcherConfig,
) *Dispatcher {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = DefaultDispatcherConfig.PollInterval
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = DefaultDispatcherConfig.BatchSize
	}

	return &Dispatcher{
		store:         st,
		queue:         q,
		leaderElector: elector,
		cronEval:      NewCronEvaluator(st, q, logger),
		metrics:       met,
		logger:        logger.With().Str("component", "dispatcher").Logger(),
		config:        cfg,
	}
}

// Start begins the leader election loop. Only the elected leader runs the dispatch loop.
func (d *Dispatcher) Start(ctx context.Context) error {
	d.logger.Info().Msg("Starting scheduler dispatcher daemon")

	return d.leaderElector.Run(ctx,
		func(leaderCtx context.Context) {
			d.logger.Info().Msg("★ Active Dispatcher started (Leader node)")
			d.runLeaderLoop(leaderCtx)
		},
		func() {
			d.logger.Warn().Msg("⚡ Active Dispatcher suspended (Demoted or lock lost)")
		},
	)
}

func (d *Dispatcher) runLeaderLoop(ctx context.Context) {
	ticker := time.NewTicker(d.config.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			d.logger.Info().Msg("Leader dispatch loop exiting")
			return
		case <-ticker.C:
			d.tick(ctx)
		}
	}
}

// tick executes one dispatch cycle across delayed queues and cron schedules.
func (d *Dispatcher) tick(ctx context.Context) {
	// 1. Move due delayed jobs to ready queues
	if d.queue != nil {
		queues, err := d.queue.ListTrackedQueues(ctx)
		if err == nil {
			for _, qName := range queues {
				moved, err := d.queue.MoveDueJobs(ctx, qName, d.config.BatchSize)
				if err != nil {
					d.logger.Error().Err(err).Str("queue", qName).Msg("Error moving due jobs from delayed set")
					continue
				}

				// Synchronize status transition in PostgreSQL and emit structured trace
				for _, j := range moved {
					_ = d.store.UpdateJobStatus(ctx, j.ID, domain.StatusPending, domain.StatusQueued)
					d.logger.Info().
						Str("job_id", j.ID.String()).
						Str("queue", qName).
						Int("attempt_number", j.AttemptCount).
						Msg("Moved due delayed job to ready queue")
				}

				if len(moved) > 0 {
					d.logger.Debug().
						Str("queue", qName).
						Int("moved_count", len(moved)).
						Msg("Moved due jobs from delayed set to ready queue")
				}

				// Update queue depth metrics
				if d.metrics != nil {
					readyDepths, delayedDepth, err := d.queue.GetQueueDepth(ctx, qName)
					if err == nil {
						for tier, depth := range readyDepths {
							d.metrics.SetQueueDepth(qName, tier.String(), float64(depth))
						}
						d.metrics.SetDelayedQueueDepth(qName, float64(delayedDepth))
					}
				}
			}
		}
	}

	// 2. Evaluate due cron templates in PostgreSQL
	pendingStatus := domain.StatusPending
	cronJobs, _, err := d.store.ListJobs(ctx, domain.JobListFilter{
		Status: &pendingStatus,
		Limit:  d.config.BatchSize,
	})
	if err == nil {
		for i := range cronJobs {
			if cronJobs[i].CronExpr != nil {
				_ = d.cronEval.EvaluateCronJob(ctx, &cronJobs[i])
			}
		}
	}
}
