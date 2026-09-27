package queue

import (
	"context"
	"fmt"

	"github.com/pulse-scheduler/pulse/internal/domain"
)

// DefaultPriorityWeights configures the weighted round-robin distribution
// to guarantee starvation avoidance under sustained high-priority load.
var DefaultPriorityWeights = map[domain.PriorityLevel]int{
	domain.PriorityCritical: 8,
	domain.PriorityHigh:     4,
	domain.PriorityNormal:   2,
	domain.PriorityLow:      1,
}

// Queue defines the queueing abstraction for Pulse.
// Implementations back ready queues via Redis lists and delayed queues via Redis sorted sets.
type Queue interface {
	// EnqueueReady pushes an immediately executable job into its appropriate priority list.
	EnqueueReady(ctx context.Context, job *domain.Job) error

	// EnqueueDelayed schedules a job in the delayed sorted set scored by run_after timestamp.
	EnqueueDelayed(ctx context.Context, job *domain.Job) error

	// Dequeue pulls a single job using Weighted Round-Robin across priority tiers.
	// If no jobs are available, it returns (nil, nil).
	Dequeue(ctx context.Context, queueName string) (*domain.Job, error)

	// MoveDueJobs scans the delayed set for jobs where run_after <= now and moves them
	// atomically into their respective priority ready lists.
	MoveDueJobs(ctx context.Context, queueName string, maxBatch int) ([]*domain.Job, error)

	// GetQueueDepth reports current depths across priority ready queues and the delayed set.
	GetQueueDepth(ctx context.Context, queueName string) (readyDepths map[domain.PriorityLevel]int64, delayedDepth int64, err error)

	// TrackQueue registers a queue name into the global active queues set.
	TrackQueue(ctx context.Context, queueName string) error

	// ListTrackedQueues returns all active queue names registered in Redis.
	ListTrackedQueues(ctx context.Context) ([]string, error)

	// Close terminates queue client connections.
	Close() error
}

func readyQueueKey(queue string, priority domain.PriorityLevel) string {
	return fmt.Sprintf("pulse:ready:%s:%s", queue, priority.String())
}

func delayedQueueKey(queue string) string {
	return fmt.Sprintf("pulse:delayed:%s", queue)
}

const trackedQueuesKey = "pulse:active_queues"
