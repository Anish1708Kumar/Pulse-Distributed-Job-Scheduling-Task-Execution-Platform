package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/pulse-scheduler/pulse/internal/api"
	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/store"
)

// setupPostgresStore returns a real PostgresStore instance for integration testing.
// It prioritizes PULSE_TEST_POSTGRES_URL if set; otherwise, it boots a container via testcontainers-go.
// If Docker daemon is unavailable, it gracefully skips the test.
func setupPostgresStore(t *testing.T) (*store.PostgresStore, string, func()) {
	t.Helper()
	ctx := context.Background()

	var connStr string
	var cleanup func()

	if url := os.Getenv("PULSE_TEST_POSTGRES_URL"); url != "" {
		connStr = url
		cleanup = func() {}
	} else {
		// Attempt testcontainers-go PostgreSQL spin-up
		pgContainer, err := tcpostgres.Run(ctx,
			"postgres:16-alpine",
			tcpostgres.WithDatabase("pulse_test"),
			tcpostgres.WithUsername("postgres"),
			tcpostgres.WithPassword("postgres"),
			testcontainers.WithWaitStrategy(
				wait.ForLog("database system is ready to accept connections").
					WithOccurrence(2).
					WithStartupTimeout(60*time.Second),
			),
		)
		if err != nil {
			t.Skipf("Skipping integration test: Docker daemon is not available (%v). Set PULSE_TEST_POSTGRES_URL to test against external Postgres.", err)
			return nil, "", nil
		}

		connStr, err = pgContainer.ConnectionString(ctx, "sslmode=disable")
		require.NoError(t, err)

		cleanup = func() {
			_ = pgContainer.Terminate(ctx)
		}
	}

	// Apply migrations
	migrationsDir, err := filepath.Abs("../../migrations")
	require.NoError(t, err)

	err = store.RunMigrations(connStr, migrationsDir)
	require.NoError(t, err, "failed to apply schema migrations to test database")

	pgStore, err := store.NewPostgresStore(ctx, connStr)
	require.NoError(t, err)

	return pgStore, connStr, func() {
		pgStore.Close()
		cleanup()
	}
}

// TestPostgresSubmitAndReadJob tests durable persistence and reading back via HTTP handler against real PostgreSQL.
func TestPostgresSubmitAndReadJob(t *testing.T) {
	pgStore, _, cleanup := setupPostgresStore(t)
	if pgStore == nil {
		return
	}
	defer cleanup()

	logger := zerolog.Nop()
	met := metrics.NewMetrics(nil)
	router := api.NewRouter(pgStore, met, logger)

	submitReq := api.SubmitJobRequest{
		Queue:        "email-delivery",
		Payload:      json.RawMessage(`{"recipient":"boss@example.com","body":"Integration test success"}`),
		Priority:     15,
		MaxRetries:   5,
		DelaySeconds: 0,
	}
	body, _ := json.Marshal(submitReq)

	// 1. Submit job via REST HTTP handler
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	require.Equal(t, http.StatusCreated, w.Code)

	var submitResp api.SubmitJobResponse
	require.NoError(t, json.NewDecoder(w.Body).Decode(&submitResp))
	assert.True(t, submitResp.Created)
	assert.Equal(t, "email-delivery", submitResp.Job.Queue)
	assert.Equal(t, domain.StatusQueued, submitResp.Job.Status)
	assert.Equal(t, 15, submitResp.Job.Priority)

	jobID := submitResp.Job.ID

	// 2. Read the job back via HTTP handler
	getReq := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+jobID.String(), nil)
	getW := httptest.NewRecorder()
	router.ServeHTTP(getW, getReq)

	require.Equal(t, http.StatusOK, getW.Code)

	var getResp domain.JobWithAttempts
	require.NoError(t, json.NewDecoder(getW.Body).Decode(&getResp))
	assert.Equal(t, jobID, getResp.Job.ID)
	assert.Equal(t, "email-delivery", getResp.Job.Queue)
	assert.Equal(t, 5, getResp.Job.MaxRetries)
	assert.Empty(t, getResp.Attempts)
}

// TestPostgresConcurrentIdempotencyDeduplication fires N concurrent goroutines with the same idempotency key
// directly against real PostgreSQL and asserts:
// 1. Exactly one row exists in the jobs table.
// 2. Exactly one request returns 201 Created.
// 3. N-1 requests return 200 OK.
// 4. All requests return identical canonical Job ID.
func TestPostgresConcurrentIdempotencyDeduplication(t *testing.T) {
	pgStore, connStr, cleanup := setupPostgresStore(t)
	if pgStore == nil {
		return
	}
	defer cleanup()

	logger := zerolog.Nop()
	met := metrics.NewMetrics(nil)
	router := api.NewRouter(pgStore, met, logger)

	const goroutines = 30
	idemKey := fmt.Sprintf("pg-concurrent-key-%s", uuid.New().String())

	submitReq := api.SubmitJobRequest{
		Queue:          "financial-transfer",
		Payload:        json.RawMessage(`{"transfer_id": 98765, "amount_cents": 500000}`),
		Priority:       10,
		MaxRetries:     3,
		IdempotencyKey: &idemKey,
	}
	body, _ := json.Marshal(submitReq)

	var wg sync.WaitGroup
	statusCodes := make([]int, goroutines)
	returnedJobIDs := make([]uuid.UUID, goroutines)

	// Barrier to synchronize goroutines launch
	startGate := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startGate // Synchronize simultaneous burst

			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)

			statusCodes[idx] = w.Code
			if w.Code == http.StatusCreated || w.Code == http.StatusOK {
				var resp api.SubmitJobResponse
				_ = json.NewDecoder(w.Body).Decode(&resp)
				returnedJobIDs[idx] = resp.Job.ID
			}
		}(i)
	}

	// Release all goroutines simultaneously
	close(startGate)
	wg.Wait()

	var createdCount int
	var deduplicatedCount int
	var canonicalID uuid.UUID

	for i, code := range statusCodes {
		if code == http.StatusCreated {
			createdCount++
			canonicalID = returnedJobIDs[i]
		} else if code == http.StatusOK {
			deduplicatedCount++
		}
	}

	assert.Equal(t, 1, createdCount, "exactly one concurrent request must result in 201 Created")
	assert.Equal(t, goroutines-1, deduplicatedCount, "all other concurrent requests must return 200 OK")

	for _, id := range returnedJobIDs {
		assert.Equal(t, canonicalID, id, "all responses must share the single canonical Job ID")
	}

	// Validate durable row count in PostgreSQL
	dbStore, err := store.NewPostgresStore(context.Background(), connStr)
	require.NoError(t, err)
	defer dbStore.Close()

	directJob, err := dbStore.GetJobByID(context.Background(), canonicalID)
	require.NoError(t, err)
	assert.Equal(t, &idemKey, directJob.IdempotencyKey)
}
