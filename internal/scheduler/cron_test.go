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

	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/scheduler"
	"github.com/pulse-scheduler/pulse/internal/store"
)

func TestCronNextRun(t *testing.T) {
	// Reference time: 2026-09-27 12:00:00 UTC
	refTime := time.Date(2026, 9, 27, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		expr     string
		from     time.Time
		wantNext time.Time
		wantErr  bool
	}{
		{
			expr:     "*/15 * * * *",
			from:     refTime,
			wantNext: time.Date(2026, 9, 27, 12, 15, 0, 0, time.UTC),
			wantErr:  false,
		},
		{
			expr:     "0 14 * * *",
			from:     refTime,
			wantNext: time.Date(2026, 9, 27, 14, 0, 0, 0, time.UTC),
			wantErr:  false,
		},
		{
			expr:     "@hourly",
			from:     refTime,
			wantNext: time.Date(2026, 9, 27, 13, 0, 0, 0, time.UTC),
			wantErr:  false,
		},
		{
			expr:    "invalid-cron-expr",
			from:    refTime,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			got, err := scheduler.NextRun(tt.expr, tt.from)
			if tt.wantErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.Equal(t, tt.wantNext, got)
			}
		})
	}

	assert.True(t, scheduler.IsValidCron("0 * * * *"))
	assert.False(t, scheduler.IsValidCron("not a cron"))
}

func TestCronEvaluationPreservesTemplateAndSpawnsChild(t *testing.T) {
	mr := miniredis.RunT(t)
	rClient := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = rClient.Close()
		mr.Close()
	})

	ctx := context.Background()
	st := store.NewMemoryStore()
	defer st.Close()

	q := queue.NewRedisQueue(rClient, nil)
	logger := zerolog.Nop()
	evaluator := scheduler.NewCronEvaluator(st, q, logger)

	cronExpr := "*/10 * * * *"
	dueTime := time.Now().UTC().Add(-1 * time.Minute)

	// Create parent cron template job
	templateJob, err := domain.NewJob(
		"billing-recurring",
		[]byte(`{"action":"generate_invoices"}`),
		20,
		3,
		dueTime,
		&cronExpr,
		nil,
	)
	require.NoError(t, err)

	persistedTemplate, _, err := st.CreateJob(ctx, templateJob)
	require.NoError(t, err)

	// Evaluate cron template
	err = evaluator.EvaluateCronJob(ctx, persistedTemplate)
	require.NoError(t, err)

	// 1. Assert concrete child job was placed in Redis ready queue
	childJob, err := q.Dequeue(ctx, "billing-recurring")
	require.NoError(t, err)
	require.NotNil(t, childJob, "child job must be enqueued into ready queue")

	assert.NotEqual(t, persistedTemplate.ID, childJob.ID, "child job must have unique ID distinct from template")
	assert.Equal(t, "billing-recurring", childJob.Queue)
	assert.Equal(t, domain.StatusQueued, childJob.Status)
	assert.Nil(t, childJob.CronExpr, "child job should not repeat itself")
	assert.NotNil(t, childJob.IdempotencyKey, "child job must carry deterministic idempotency key")
	assert.Contains(t, *childJob.IdempotencyKey, "cron:"+persistedTemplate.ID.String())

	// 2. Re-evaluating the same template with identical scheduled time does not create a duplicate
	err = evaluator.EvaluateCronJob(ctx, persistedTemplate)
	require.NoError(t, err)

	// Ensure no second child job was pushed
	secondChild, err := q.Dequeue(ctx, "billing-recurring")
	require.NoError(t, err)
	assert.Nil(t, secondChild, "idempotent cron evaluation must not duplicate child jobs")
}
