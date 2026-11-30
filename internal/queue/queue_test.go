package queue_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/queue"
)

func setupTestRedisQueue(t *testing.T) (*queue.RedisQueue, *miniredis.Miniredis) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})
	t.Cleanup(func() {
		_ = client.Close()
		mr.Close()
	})

	q := queue.NewRedisQueue(client, nil)
	return q, mr
}

// TestPriorityAndAntiStarvation verifies that 100 jobs distributed across all 4 priority tiers
// are popped with priority preference while rigorously preventing starvation of low-priority jobs
// via Weighted Round-Robin (WRR).
func TestPriorityAndAntiStarvation(t *testing.T) {
	q, _ := setupTestRedisQueue(t)
	ctx := context.Background()

	const queueName = "order-processing"
	const jobsPerTier = 25

	// Enqueue 25 jobs per tier: Critical (30), High (20), Normal (10), Low (0)
	tiers := []struct {
		priority int
		level    domain.PriorityLevel
	}{
		{priority: 30, level: domain.PriorityCritical},
		{priority: 20, level: domain.PriorityHigh},
		{priority: 10, level: domain.PriorityNormal},
		{priority: 0, level: domain.PriorityLow},
	}

	for _, tier := range tiers {
		for i := 0; i < jobsPerTier; i++ {
			job, err := domain.NewJob(
				queueName,
				[]byte(fmt.Sprintf(`{"tier":"%s","idx":%d}`, tier.level, i)),
				tier.priority,
				3,
				time.Now().UTC(),
				nil,
				nil,
			)
			require.NoError(t, err)
			err = q.EnqueueReady(ctx, job)
			require.NoError(t, err)
		}
	}

	// Dequeue all 100 jobs and record the pop sequence
	var poppedLevels []domain.PriorityLevel
	for i := 0; i < 100; i++ {
		job, err := q.Dequeue(ctx, queueName)
		require.NoError(t, err)
		require.NotNil(t, job, "expected job at pop index %d", i)

		poppedLevels = append(poppedLevels, domain.ParsePriority(job.Priority))
	}

	// Queue should now be completely drained
	emptyJob, err := q.Dequeue(ctx, queueName)
	require.NoError(t, err)
	assert.Nil(t, emptyJob, "queue should be empty after 100 pops")

	// 1. Verify totals: all 25 jobs for each tier must be retrieved
	counts := make(map[domain.PriorityLevel]int)
	for _, l := range poppedLevels {
		counts[l]++
	}
	assert.Equal(t, 25, counts[domain.PriorityCritical], "must pop all 25 critical jobs")
	assert.Equal(t, 25, counts[domain.PriorityHigh], "must pop all 25 high jobs")
	assert.Equal(t, 25, counts[domain.PriorityNormal], "must pop all 25 normal jobs")
	assert.Equal(t, 25, counts[domain.PriorityLow], "must pop all 25 low jobs")

	// 2. Anti-Starvation Assertion:
	// In pure strict priority, the first Low-priority job would appear only at index 75 (after 25 Critical + 25 High + 25 Normal).
	// Under Weighted Round-Robin (8:4:2:1 quota cycle = 15 jobs per cycle),
	// the first Low-priority job MUST appear within the first 15 pops!
	firstLowIndex := -1
	for idx, level := range poppedLevels {
		if level == domain.PriorityLow {
			firstLowIndex = idx
			break
		}
	}
	assert.NotEqual(t, -1, firstLowIndex, "a low-priority job must have been popped")
	assert.LessOrEqual(t, firstLowIndex, 15,
		"anti-starvation violation: first low-priority job was popped at index %d (expected <= 15)", firstLowIndex)

	// 3. Priority Order Assertion:
	// The first 8 popped jobs must all be Critical (since Critical quota is 8)
	for i := 0; i < 8; i++ {
		assert.Equal(t, domain.PriorityCritical, poppedLevels[i], "pop %d must be Critical under WRR", i)
	}
	// The next 4 popped jobs must all be High
	for i := 8; i < 12; i++ {
		assert.Equal(t, domain.PriorityHigh, poppedLevels[i], "pop %d must be High under WRR", i)
	}
	// The next 2 popped jobs must be Normal
	for i := 12; i < 14; i++ {
		assert.Equal(t, domain.PriorityNormal, poppedLevels[i], "pop %d must be Normal under WRR", i)
	}
	// Pop 14 (15th job) must be Low
	assert.Equal(t, domain.PriorityLow, poppedLevels[14], "pop 14 must be Low under WRR")
}

func TestDelayedJobMoveDue(t *testing.T) {
	q, _ := setupTestRedisQueue(t)
	ctx := context.Background()

	const queueName = "notifications"

	// Create a job due in the past (overdue)
	pastJob, err := domain.NewJob(
		queueName,
		[]byte(`{"task":"send"}`),
		20,
		3,
		time.Now().UTC().Add(-5*time.Second),
		nil,
		nil,
	)
	require.NoError(t, err)

	err = q.EnqueueDelayed(ctx, pastJob)
	require.NoError(t, err)

	// Before moving, ready queue should be empty
	dequeued, err := q.Dequeue(ctx, queueName)
	require.NoError(t, err)
	assert.Nil(t, dequeued, "job should be in delayed set, not ready queue")

	// Move due jobs
	moved, err := q.MoveDueJobs(ctx, queueName, 50)
	require.NoError(t, err)
	require.Len(t, moved, 1)
	assert.Equal(t, pastJob.ID, moved[0].ID)

	// After moving, job must be in ready queue
	dequeued, err = q.Dequeue(ctx, queueName)
	require.NoError(t, err)
	require.NotNil(t, dequeued)
	assert.Equal(t, pastJob.ID, dequeued.ID)
}

func TestQueueDepthTracking(t *testing.T) {
	q, _ := setupTestRedisQueue(t)
	ctx := context.Background()

	const queueName = "analytics"

	j1, _ := domain.NewJob(queueName, []byte("{}"), 30, 3, time.Now().UTC(), nil, nil)
	j2, _ := domain.NewJob(queueName, []byte("{}"), 10, 3, time.Now().UTC(), nil, nil)
	jDelayed, _ := domain.NewJob(queueName, []byte("{}"), 20, 3, time.Now().UTC().Add(time.Hour), nil, nil)

	require.NoError(t, q.EnqueueReady(ctx, j1))
	require.NoError(t, q.EnqueueReady(ctx, j2))
	require.NoError(t, q.EnqueueDelayed(ctx, jDelayed))

	readyDepths, delayedDepth, err := q.GetQueueDepth(ctx, queueName)
	require.NoError(t, err)

	assert.Equal(t, int64(1), readyDepths[domain.PriorityCritical])
	assert.Equal(t, int64(1), readyDepths[domain.PriorityNormal])
	assert.Equal(t, int64(0), readyDepths[domain.PriorityLow])
	assert.Equal(t, int64(1), delayedDepth)
}
