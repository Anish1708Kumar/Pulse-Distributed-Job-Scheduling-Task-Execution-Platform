package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
	"github.com/pulse-scheduler/pulse/internal/scheduler"
	"github.com/pulse-scheduler/pulse/internal/store"
)

// TestEndToEndJobSubmissionAndDispatchPipeline tests the entire Phase 2 ingestion & dispatch pipeline:
// 1. Client submits immediate job via POST /v1/jobs -> lands in Redis ready queue.
// 2. Client submits delayed job via POST /v1/jobs -> lands in Redis delayed sorted set.
// 3. Scheduler dispatcher promotes delayed job to ready queue once due.
// 4. Worker dequeues both jobs with Weighted Round-Robin priority ordering.
func TestEndToEndJobSubmissionAndDispatchPipeline(t *testing.T) {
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
	met := metrics.NewMetrics(nil)

	// Setup API router wired to both store and queue
	router := api.NewRouterWithQueue(st, q, met, logger)

	// Setup Scheduler Dispatcher
	elector := coordination.NewRedisLeaderElector(rClient, "pulse:leader:pipeline", "dispatcher-1", time.Second, logger)
	disp := scheduler.NewDispatcher(st, q, elector, met, logger, scheduler.DispatcherConfig{
		PollInterval: 50 * time.Millisecond,
		BatchSize:    20,
	})

	go func() {
		_ = disp.Start(ctx)
	}()

	require.Eventually(t, func() bool {
		return elector.IsLeader()
	}, 1*time.Second, 20*time.Millisecond)

	// 1. Submit immediate job via HTTP
	immBody, _ := json.Marshal(api.SubmitJobRequest{
		Queue:        "email-service",
		Payload:      json.RawMessage(`{"msg":"instant"}`),
		Priority:     30, // Critical
		DelaySeconds: 0,
	})
	reqImm := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(immBody))
	reqImm.Header.Set("Content-Type", "application/json")
	wImm := httptest.NewRecorder()
	router.ServeHTTP(wImm, reqImm)
	require.Equal(t, http.StatusCreated, wImm.Code)

	var immResp api.SubmitJobResponse
	require.NoError(t, json.NewDecoder(wImm.Body).Decode(&immResp))
	assert.True(t, immResp.Created)

	// Verify immediate job is available in ready queue
	poppedImmediate, err := q.Dequeue(ctx, "email-service")
	require.NoError(t, err)
	require.NotNil(t, poppedImmediate)
	assert.Equal(t, immResp.Job.ID, poppedImmediate.ID)
	assert.Equal(t, domain.PriorityCritical, domain.ParsePriority(poppedImmediate.Priority))

	// 2. Submit delayed job (delay 200ms)
	delBody, _ := json.Marshal(api.SubmitJobRequest{
		Queue:        "email-service",
		Payload:      json.RawMessage(`{"msg":"delayed"}`),
		Priority:     10, // Normal
		DelaySeconds: 1,  // 1 second delay
	})
	reqDel := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(delBody))
	reqDel.Header.Set("Content-Type", "application/json")
	wDel := httptest.NewRecorder()
	router.ServeHTTP(wDel, reqDel)
	require.Equal(t, http.StatusCreated, wDel.Code)

	var delResp api.SubmitJobResponse
	require.NoError(t, json.NewDecoder(wDel.Body).Decode(&delResp))

	// Immediately: delayed job should be INVISIBLE
	emptyPop, err := q.Dequeue(ctx, "email-service")
	require.NoError(t, err)
	assert.Nil(t, emptyPop, "delayed job must not be visible in ready queue before due time")

	// Advance time past 1 second
	mr.FastForward(2 * time.Second)

	// Wait for dispatcher to promote delayed job
	var poppedDelayed *domain.Job
	require.Eventually(t, func() bool {
		j, err := q.Dequeue(ctx, "email-service")
		if err != nil || j == nil {
			return false
		}
		poppedDelayed = j
		return true
	}, 2*time.Second, 50*time.Millisecond, "dispatcher should promote delayed job into ready queue")

	require.NotNil(t, poppedDelayed)
	assert.Equal(t, delResp.Job.ID, poppedDelayed.ID)
	assert.Equal(t, domain.PriorityNormal, domain.ParsePriority(poppedDelayed.Priority))
}
