package api

import (
	"net/http"

	"github.com/go-chi/chi/v5"
	chiMiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"

	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/store"
)

// NewRouter constructs and configures a chi.Mux router for the Pulse REST API.
func NewRouter(st store.Store, met *metrics.Metrics, logger zerolog.Logger) *chi.Mux {
	return NewRouterWithQueue(st, nil, met, logger)
}

// NewRouterWithQueue constructs a chi.Mux router wired with both durable storage and queue broker.
func NewRouterWithQueue(st store.Store, q queue.Queue, met *metrics.Metrics, logger zerolog.Logger) *chi.Mux {
	r := chi.NewRouter()

	// Base middleware stack
	r.Use(chiMiddleware.Recoverer)
	r.Use(RequestIDMiddleware)
	r.Use(LoggingMiddleware(logger))

	// Liveness / readiness probe
	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := st.Ping(r.Context()); err != nil {
			JSONError(w, http.StatusServiceUnavailable, "database ping failed: "+err.Error())
			return
		}
		JSONResponse(w, http.StatusOK, map[string]any{
			"status": "healthy",
		})
	})

	// Prometheus metrics endpoint
	if met != nil && met.Registry != nil {
		r.Handle("/metrics", promhttp.HandlerFor(met.Registry, promhttp.HandlerOpts{}))
	}

	h := NewHandler(st, met, logger)
	if q != nil {
		h.SetQueue(q)
	}

	// API v1 routes
	r.Route("/v1", func(r chi.Router) {
		// Job operations
		r.Post("/jobs", h.SubmitJob)
		r.Get("/jobs/{id}", h.GetJob)
		r.Get("/jobs", h.ListJobs)
		r.Post("/jobs/{id}/cancel", h.CancelJob)

		// Queue statistics
		r.Get("/queues/{name}/stats", h.GetQueueStats)

		// Dead letter queue operations
		r.Get("/dead-letters", h.ListDeadLetters)
		r.Post("/dead-letters/{job_id}/replay", h.ReplayDeadLetter)
	})

	return r
}
