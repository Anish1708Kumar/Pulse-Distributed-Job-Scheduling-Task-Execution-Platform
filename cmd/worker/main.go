package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"

	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/retry"
	"github.com/pulse-scheduler/pulse/internal/store"
	"github.com/pulse-scheduler/pulse/internal/worker"
)

func main() {
	zerolog.TimeFieldFormat = time.RFC3339Nano
	hostname, _ := os.Hostname()
	workerID := getEnv("PULSE_WORKER_ID", fmt.Sprintf("worker-%s-%s", hostname, uuid.New().String()[:8]))

	logger := zerolog.New(os.Stdout).With().
		Timestamp().
		Str("service", "pulse-worker").
		Str("worker_id", workerID).
		Logger()

	dbURL := getEnv("PULSE_DATABASE_URL", "postgres://postgres:postgres@localhost:5432/pulse?sslmode=disable")
	redisAddr := getEnv("PULSE_REDIS_ADDR", "localhost:6379")
	metricsPort := getEnv("PULSE_METRICS_PORT", "8081")
	concurrency, _ := strconv.Atoi(getEnv("PULSE_CONCURRENCY", "10"))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info().Str("redis_addr", redisAddr).Msg("Connecting to Redis...")
	redisClient := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer redisClient.Close()

	if err := redisClient.Ping(ctx).Err(); err != nil {
		logger.Warn().Err(err).Msg("Redis ping failed; check connection")
	}

	logger.Info().Msg("Connecting to PostgreSQL...")
	var st store.Store
	pgStore, err := store.NewPostgresStore(ctx, dbURL)
	if err != nil {
		logger.Warn().Err(err).Msg("PostgreSQL unavailable; using in-memory store for standalone run")
		st = store.NewMemoryStore()
	} else {
		st = pgStore
	}
	defer st.Close()

	q := queue.NewRedisQueue(redisClient, nil)
	leaseMgr := worker.NewLeaseManager(redisClient)
	limiter := worker.NewConcurrencyLimiter(redisClient)
	appMetrics := metrics.NewMetrics(nil)

	// Expose HTTP /metrics and /healthz endpoints for Prometheus scraping
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.HandlerFor(appMetrics.Registry, promhttp.HandlerOpts{}))
	metricsMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"healthy","component":"pulse-worker"}`))
	})
	metricsServer := &http.Server{
		Addr:    ":" + metricsPort,
		Handler: metricsMux,
	}

	go func() {
		logger.Info().Str("port", metricsPort).Msg("Pulse Worker metrics server listening on /metrics")
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error().Err(err).Msg("Worker metrics server failed")
		}
	}()

	// Initialize and run background lease reaper
	reaper := worker.NewLeaseReaper(st, q, leaseMgr, limiter, retry.DefaultPolicy, logger, worker.DefaultReaperConfig)
	reaper.SetMetrics(appMetrics)
	go reaper.Start(ctx)

	// Initialize worker pool
	poolCfg := worker.DefaultPoolConfig
	poolCfg.WorkerID = workerID
	poolCfg.Hostname = hostname
	poolCfg.Concurrency = concurrency

	pool := worker.NewPool(st, q, leaseMgr, limiter, appMetrics, logger, poolCfg)

	// Register sample task execution handlers
	pool.RegisterHandler("emails", func(ctx context.Context, job *domain.Job) error {
		logger.Info().
			Str("job_id", job.ID.String()).
			Str("worker_id", workerID).
			Int("attempt_number", job.AttemptCount+1).
			Str("queue", "emails").
			Msg("Processing email delivery task")
		time.Sleep(50 * time.Millisecond) // Simulating work
		return nil
	})

	pool.RegisterHandler("reports", func(ctx context.Context, job *domain.Job) error {
		logger.Info().
			Str("job_id", job.ID.String()).
			Str("worker_id", workerID).
			Int("attempt_number", job.AttemptCount+1).
			Str("queue", "reports").
			Msg("Generating analytical report")
		time.Sleep(100 * time.Millisecond)
		return nil
	})

	logger.Info().Msg("Starting Pulse Worker Pool...")
	if err := pool.Start(ctx); err != nil {
		logger.Fatal().Err(err).Msg("Worker pool failed to start")
	}

	// Wait for shutdown signal
	<-ctx.Done()
	logger.Info().Msg("Received termination signal, initiating graceful drain...")

	if err := pool.Stop(15 * time.Second); err != nil {
		logger.Error().Err(err).Msg("Worker pool drain error")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = metricsServer.Shutdown(shutdownCtx)

	logger.Info().Msg("Pulse Worker shutdown complete")
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
