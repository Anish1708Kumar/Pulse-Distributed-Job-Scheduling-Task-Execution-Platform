package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"

	"github.com/pulse-scheduler/pulse/internal/coordination"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/scheduler"
	"github.com/pulse-scheduler/pulse/internal/store"
)

func main() {
	zerolog.TimeFieldFormat = time.RFC3339Nano
	nodeID := getEnv("PULSE_NODE_ID", "scheduler-"+uuid.New().String()[:8])
	logger := zerolog.New(os.Stdout).With().
		Timestamp().
		Str("service", "pulse-scheduler").
		Str("node_id", nodeID).
		Logger()

	dbURL := getEnv("PULSE_DATABASE_URL", "postgres://postgres:postgres@localhost:5432/pulse?sslmode=disable")
	redisAddr := getEnv("PULSE_REDIS_ADDR", "localhost:6379")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info().Str("redis_addr", redisAddr).Msg("Connecting to Redis...")
	redisClient := redis.NewClient(&redis.Options{
		Addr: redisAddr,
	})
	defer redisClient.Close()

	if err := redisClient.Ping(ctx).Err(); err != nil {
		logger.Warn().Err(err).Msg("Redis ping failed; check connection settings")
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
	elector := coordination.NewRedisLeaderElector(redisClient, coordination.DefaultLeaderLockKey, nodeID, 3*time.Second, logger)
	appMetrics := metrics.NewMetrics(nil)

	disp := scheduler.NewDispatcher(
		st,
		q,
		elector,
		appMetrics,
		logger,
		scheduler.DefaultDispatcherConfig,
	)

	logger.Info().Msg("Pulse Scheduler starting...")
	if err := disp.Start(ctx); err != nil {
		logger.Fatal().Err(err).Msg("Dispatcher failed")
	}

	logger.Info().Msg("Pulse Scheduler gracefully terminated")
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}
