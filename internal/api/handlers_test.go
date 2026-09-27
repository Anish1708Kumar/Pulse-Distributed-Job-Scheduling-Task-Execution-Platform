package api_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/pulse-scheduler/pulse/internal/api"
	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/store"
)

func setupTestRouter() (*store.MemoryStore, http.Handler) {
	st := store.NewMemoryStore()
	logger := zerolog.Nop()
	met := metrics.NewMetrics(nil)
	router := api.NewRouter(st, met, logger)
	return st, router
}

func TestSubmitAndGetJob(t *testing.T) {
	_, router := setupTestRouter()

	// Submit Job
	submitReq := api.SubmitJobRequest{
		Queue:        "emails",
		Payload:      json.RawMessage(`{"recipient":"user@example.com","subject":"Welcome"}`),
		Priority:     10,
		MaxRetries:   3,
		DelaySeconds: 0,
	}
	body, _ := json.Marshal(submitReq)

	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	router.ServeHTTP(w, req)

	require.Equal(t, http.StatusCreated, w.Code)

	var submitResp api.SubmitJobResponse
	err := json.NewDecoder(w.Body).Decode(&submitResp)
	require.NoError(t, err)
	assert.True(t, submitResp.Created)
	assert.Equal(t, "emails", submitResp.Job.Queue)
	assert.Equal(t, domain.StatusQueued, submitResp.Job.Status)
	assert.Equal(t, 10, submitResp.Job.Priority)

	jobID := submitResp.Job.ID

	// Read Job back by ID
	getReq := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+jobID.String(), nil)
	getW := httptest.NewRecorder()

	router.ServeHTTP(getW, getReq)

	require.Equal(t, http.StatusOK, getW.Code)

	var getResp domain.JobWithAttempts
	err = json.NewDecoder(getW.Body).Decode(&getResp)
	require.NoError(t, err)
	assert.Equal(t, jobID, getResp.Job.ID)
	assert.Equal(t, "emails", getResp.Job.Queue)
	assert.Empty(t, getResp.Attempts)
}

func TestIdempotencyDeduplication(t *testing.T) {
	_, router := setupTestRouter()

	idemKey := "order-12345-charge"
	submitReq := api.SubmitJobRequest{
		Queue:          "payments",
		Payload:        json.RawMessage(`{"amount":99.99,"currency":"USD"}`),
		Priority:       5,
		MaxRetries:     3,
		IdempotencyKey: &idemKey,
	}
	body, _ := json.Marshal(submitReq)

	// First submission: should return 201 Created
	req1 := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(body))
	w1 := httptest.NewRecorder()
	router.ServeHTTP(w1, req1)

	require.Equal(t, http.StatusCreated, w1.Code)
	var resp1 api.SubmitJobResponse
	require.NoError(t, json.NewDecoder(w1.Body).Decode(&resp1))
	assert.True(t, resp1.Created)
	firstJobID := resp1.Job.ID

	// Second submission with exact same idempotency key: should return 200 OK
	req2 := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(body))
	w2 := httptest.NewRecorder()
	router.ServeHTTP(w2, req2)

	require.Equal(t, http.StatusOK, w2.Code)
	var resp2 api.SubmitJobResponse
	require.NoError(t, json.NewDecoder(w2.Body).Decode(&resp2))
	assert.False(t, resp2.Created)
	assert.Equal(t, firstJobID, resp2.Job.ID, "idempotent retry must return the same job ID")
}

func TestConcurrentIdempotencyDeduplication(t *testing.T) {
	_, router := setupTestRouter()

	const concurrentClients = 50
	idemKey := "concurrent-key-test"
	submitReq := api.SubmitJobRequest{
		Queue:          "critical-tasks",
		Payload:        json.RawMessage(`{"task":"init"}`),
		IdempotencyKey: &idemKey,
	}
	body, _ := json.Marshal(submitReq)

	var wg sync.WaitGroup
	results := make([]int, concurrentClients)
	jobIDs := make([]uuid.UUID, concurrentClients)

	for i := 0; i < concurrentClients; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()

			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(body))
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)

			results[idx] = w.Code
			if w.Code == http.StatusCreated || w.Code == http.StatusOK {
				var resp api.SubmitJobResponse
				_ = json.NewDecoder(w.Body).Decode(&resp)
				jobIDs[idx] = resp.Job.ID
			}
		}(i)
	}

	wg.Wait()

	var createdCount int
	var deduplicatedCount int
	var canonicalID uuid.UUID

	for i, code := range results {
		if code == http.StatusCreated {
			createdCount++
			canonicalID = jobIDs[i]
		} else if code == http.StatusOK {
			deduplicatedCount++
		}
	}

	assert.Equal(t, 1, createdCount, "exactly one concurrent request must create the job (201 Created)")
	assert.Equal(t, concurrentClients-1, deduplicatedCount, "all other requests must be deduplicated (200 OK)")

	// All returned job IDs must match the single created canonical ID
	for _, id := range jobIDs {
		assert.Equal(t, canonicalID, id, "all requests must return the canonical job ID")
	}
}

func TestCancelJob(t *testing.T) {
	st, router := setupTestRouter()

	// 1. Submit a job
	job, err := domain.NewJob("reports", []byte("{}"), 0, 3, time.Now().UTC(), nil, nil)
	require.NoError(t, err)
	persisted, _, err := st.CreateJob(t.Context(), job)
	require.NoError(t, err)

	// 2. Cancel the job
	cancelReq := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/v1/jobs/%s/cancel", persisted.ID), nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, cancelReq)

	assert.Equal(t, http.StatusOK, w.Code)
	var cancelResp api.CancelJobResponse
	require.NoError(t, json.NewDecoder(w.Body).Decode(&cancelResp))
	assert.Equal(t, domain.StatusCancelled, cancelResp.Job.Status)

	// 3. Cancelling a terminal (succeeded) job returns 409 Conflict
	succJob, _ := domain.NewJob("reports", []byte("{}"), 0, 3, time.Now().UTC(), nil, nil)
	succPersisted, _, _ := st.CreateJob(t.Context(), succJob)
	_ = st.UpdateJobStatus(t.Context(), succPersisted.ID, domain.StatusQueued, domain.StatusRunning)
	_ = st.UpdateJobStatus(t.Context(), succPersisted.ID, domain.StatusRunning, domain.StatusSucceeded)

	cancelSuccReq := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/v1/jobs/%s/cancel", succPersisted.ID), nil)
	w2 := httptest.NewRecorder()
	router.ServeHTTP(w2, cancelSuccReq)

	assert.Equal(t, http.StatusConflict, w2.Code)
}

func TestQueueStats(t *testing.T) {
	st, router := setupTestRouter()

	// Seed queue jobs
	j1, _ := domain.NewJob("webhooks", []byte("{}"), 1, 3, time.Now().UTC().Add(time.Hour), nil, nil)
	j2, _ := domain.NewJob("webhooks", []byte("{}"), 1, 3, time.Now().UTC(), nil, nil)
	_, _, _ = st.CreateJob(t.Context(), j1)
	_, _, _ = st.CreateJob(t.Context(), j2)

	req := httptest.NewRequest(http.MethodGet, "/v1/queues/webhooks/stats", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	var stats domain.QueueStats
	require.NoError(t, json.NewDecoder(w.Body).Decode(&stats))
	assert.Equal(t, "webhooks", stats.QueueName)
	assert.Equal(t, int64(2), stats.PendingCount+stats.QueuedCount)
}

func TestDeadLetterReplay(t *testing.T) {
	st, router := setupTestRouter()

	// Seed failed job and move to DLQ
	job, _ := domain.NewJob("sync", []byte(`{"id":42}`), 1, 0, time.Now().UTC(), nil, nil)
	persisted, _, _ := st.CreateJob(t.Context(), job)
	_ = st.MoveToDeadLetter(t.Context(), persisted.ID, "max retries exceeded: timeout")

	// List DLQ
	listReq := httptest.NewRequest(http.MethodGet, "/v1/dead-letters", nil)
	wList := httptest.NewRecorder()
	router.ServeHTTP(wList, listReq)
	assert.Equal(t, http.StatusOK, wList.Code)

	var listResp struct {
		DeadLetters []domain.DeadLetterJob `json:"dead_letters"`
	}
	require.NoError(t, json.NewDecoder(wList.Body).Decode(&listResp))
	assert.Len(t, listResp.DeadLetters, 1)
	assert.Equal(t, persisted.ID, listResp.DeadLetters[0].JobID)

	// Replay DLQ
	replayReq := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/v1/dead-letters/%s/replay", persisted.ID), nil)
	wReplay := httptest.NewRecorder()
	router.ServeHTTP(wReplay, replayReq)
	assert.Equal(t, http.StatusOK, wReplay.Code)

	var replayResp struct {
		Job     domain.Job `json:"job"`
		Message string     `json:"message"`
	}
	require.NoError(t, json.NewDecoder(wReplay.Body).Decode(&replayResp))
	assert.Equal(t, domain.StatusQueued, replayResp.Job.Status)
	assert.Equal(t, 0, replayResp.Job.AttemptCount)
}

func TestHealthz(t *testing.T) {
	_, router := setupTestRouter()

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	body, _ := io.ReadAll(w.Body)
	assert.Contains(t, string(body), "healthy")
}
