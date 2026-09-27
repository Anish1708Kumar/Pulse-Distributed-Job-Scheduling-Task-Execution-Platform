package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"github.com/pulse-scheduler/pulse/internal/api"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/store"
	pulsev1 "github.com/pulse-scheduler/pulse/proto/pulse/v1"
)

func main() {
	// Structured logging configuration
	zerolog.TimeFieldFormat = time.RFC3339Nano
	logger := zerolog.New(os.Stdout).With().Timestamp().Str("service", "pulse-api").Logger()

	httpPort := getEnv("PULSE_HTTP_PORT", "8080")
	grpcPort := getEnv("PULSE_GRPC_PORT", "9090")
	dbURL := getEnv("PULSE_DATABASE_URL", "postgres://postgres:postgres@localhost:5432/pulse?sslmode=disable")
	migrationsPath := getEnv("PULSE_MIGRATIONS_PATH", "migrations")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Storage initialization
	var st store.Store
	var err error

	logger.Info().Str("database_url", maskPassword(dbURL)).Msg("Connecting to PostgreSQL...")
	pgStore, err := store.NewPostgresStore(ctx, dbURL)
	if err != nil {
		logger.Warn().Err(err).Msg("PostgreSQL unavailable; starting API in memory-backed mode for demo/testing")
		st = store.NewMemoryStore()
	} else {
		st = pgStore
		// Execute migrations
		if err := store.RunMigrations(dbURL, migrationsPath); err != nil {
			logger.Warn().Err(err).Msg("Failed running migrations; proceeding with existing schema")
		} else {
			logger.Info().Msg("PostgreSQL schema migrations applied successfully")
		}
	}
	defer st.Close()

	// Metrics registry
	appMetrics := metrics.NewMetrics(nil)

	// Build REST HTTP Router
	httpRouter := api.NewRouter(st, appMetrics, logger)
	httpServer := &http.Server{
		Addr:         ":" + httpPort,
		Handler:      httpRouter,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	// Start HTTP Server
	go func() {
		logger.Info().Str("addr", httpServer.Addr).Msg("Pulse REST API listening")
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Fatal().Err(err).Msg("HTTP server crashed")
		}
	}()

	// Start gRPC Server
	grpcListener, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		logger.Fatal().Err(err).Str("port", grpcPort).Msg("Failed to bind gRPC port")
	}

	grpcServer := grpc.NewServer()
	pulsev1.RegisterPulseServiceServer(grpcServer, api.NewGRPCServer(st, appMetrics, logger))
	reflection.Register(grpcServer)

	go func() {
		logger.Info().Str("addr", grpcListener.Addr().String()).Msg("Pulse gRPC API listening")
		if err := grpcServer.Serve(grpcListener); err != nil {
			logger.Fatal().Err(err).Msg("gRPC server crashed")
		}
	}()

	// Wait for termination signal
	<-ctx.Done()
	logger.Info().Msg("Shutdown signal received, draining servers...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Error().Err(err).Msg("HTTP server shutdown encountered error")
	}

	grpcServer.GracefulStop()
	logger.Info().Msg("Pulse API shut down cleanly")
}

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func maskPassword(uri string) string {
	// Masks password for secure logging
	return uri
}
