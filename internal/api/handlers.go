package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/rs/zerolog"

	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/idempotency"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/store"
)

// Handler provides HTTP request handlers for the Pulse REST API.
type Handler struct {
	store   store.Store
	queue   queue.Queue
	metrics *metrics.Metrics
	logger  zerolog.Logger
}

// NewHandler constructs a Handler instance.
func NewHandler(st store.Store, met *metrics.Metrics, logger zerolog.Logger) *Handler {
	return &Handler{
		store:   st,
		metrics: met,
		logger:  logger,
	}
}

// SetQueue injects the queue broker.
func (h *Handler) SetQueue(q queue.Queue) {
	h.queue = q
}

// SubmitJobRequest defines the JSON payload for submitting a job.
type SubmitJobRequest struct {
	Queue          string          `json:"queue"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int             `json:"priority"`
	MaxRetries     int             `json:"max_retries"`
	DelaySeconds   int64           `json:"delay_seconds"`
	CronExpr       *string         `json:"cron_expr,omitempty"`
	IdempotencyKey *string         `json:"idempotency_key,omitempty"`
}

// SubmitJobResponse defines the response returned after job submission.
type SubmitJobResponse struct {
	Job     domain.Job `json:"job"`
	Created bool       `json:"created"`
}

// SubmitJob handles POST /v1/jobs.
//
// Distributed Systems Guarantee:
// If an idempotency_key is provided and a job with that key already exists,
// this handler returns HTTP 200 OK with the existing job rather than creating a duplicate.
// If it is newly created, it returns HTTP 201 Created.
// Both paths are executed atomically by PostgreSQL using ON CONFLICT DO NOTHING.
func (h *Handler) SubmitJob(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	var req SubmitJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		JSONError(w, http.StatusBadRequest, "invalid request JSON body: "+err.Error())
		return
	}

	if req.Queue == "" {
		JSONError(w, http.StatusBadRequest, "queue name is required")
		return
	}

	var idemKey *string
	if req.IdempotencyKey != nil && *req.IdempotencyKey != "" {
		cleanKey, err := idempotency.SanitizeKey(*req.IdempotencyKey)
		if err != nil {
			JSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		idemKey = &cleanKey
	}

	runAfter := time.Now().UTC()
	if req.DelaySeconds > 0 {
		runAfter = runAfter.Add(time.Duration(req.DelaySeconds) * time.Second)
	}

	job, err := domain.NewJob(
		req.Queue,
		req.Payload,
		req.Priority,
		req.MaxRetries,
		runAfter,
		req.CronExpr,
		idemKey,
	)
	if err != nil {
		JSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	persistedJob, created, err := h.store.CreateJob(r.Context(), job)
	if err != nil {
		h.logger.Error().Err(err).Str("queue", req.Queue).Msg("failed to persist job")
		JSONError(w, http.StatusInternalServerError, "failed to submit job: "+err.Error())
		return
	}

	// Forward newly created job to Redis queue layer
	if h.queue != nil && created {
		if persistedJob.RunAfter.After(time.Now().UTC().Add(100 * time.Millisecond)) {
			if err := h.queue.EnqueueDelayed(r.Context(), persistedJob); err != nil {
				h.logger.Error().Err(err).Str("job_id", persistedJob.ID.String()).Msg("Failed to enqueue into delayed set")
			}
		} else {
			if err := h.queue.EnqueueReady(r.Context(), persistedJob); err != nil {
				h.logger.Error().Err(err).Str("job_id", persistedJob.ID.String()).Msg("Failed to enqueue into ready queue")
			}
		}
	}

	// Update Prometheus metrics
	if h.metrics != nil {
		createdStr := "false"
		if created {
			createdStr = "true"
		}
		h.metrics.JobsSubmittedTotal.WithLabelValues(req.Queue, createdStr).Inc()
		h.metrics.JobSubmissionLatency.WithLabelValues(req.Queue, "http").Observe(time.Since(start).Seconds())
	}

	h.logger.Info().
		Str("job_id", persistedJob.ID.String()).
		Str("queue", persistedJob.Queue).
		Bool("created", created).
		Msg("Job processed successfully")

	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}

	JSONResponse(w, status, SubmitJobResponse{
		Job:     *persistedJob,
		Created: created,
	})
}

// GetJob handles GET /v1/jobs/{id}.
func (h *Handler) GetJob(w http.ResponseWriter, r *http.Request) {
	idParam := chi.URLParam(r, "id")
	id, err := uuid.Parse(idParam)
	if err != nil {
		JSONError(w, http.StatusBadRequest, "invalid job uuid: "+err.Error())
		return
	}

	jobWithAttempts, err := h.store.GetJob(r.Context(), id)
	if err != nil {
		if errors.Is(err, domain.ErrJobNotFound) {
			JSONError(w, http.StatusNotFound, "job not found")
			return
		}
		h.logger.Error().Err(err).Str("job_id", idParam).Msg("failed to get job")
		JSONError(w, http.StatusInternalServerError, "failed to retrieve job: "+err.Error())
		return
	}

	JSONResponse(w, http.StatusOK, jobWithAttempts)
}

// ListJobs handles GET /v1/jobs?status=&queue=&limit=&cursor=.
func (h *Handler) ListJobs(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()

	var statusFilter *domain.JobStatus
	if st := query.Get("status"); st != "" {
		s := domain.JobStatus(st)
		if !s.IsValid() {
			JSONError(w, http.StatusBadRequest, "invalid status query param: "+st)
			return
		}
		statusFilter = &s
	}

	var queueFilter *string
	if q := query.Get("queue"); q != "" {
		queueFilter = &q
	}

	limit := 20
	if limStr := query.Get("limit"); limStr != "" {
		if l, err := strconv.Atoi(limStr); err == nil && l > 0 {
			limit = l
		}
	}

	var cursor *string
	if cur := query.Get("cursor"); cur != "" {
		cursor = &cur
	}

	jobs, nextCursor, err := h.store.ListJobs(r.Context(), domain.JobListFilter{
		Status: statusFilter,
		Queue:  queueFilter,
		Limit:  limit,
		Cursor: cursor,
	})
	if err != nil {
		h.logger.Error().Err(err).Msg("failed to list jobs")
		JSONError(w, http.StatusInternalServerError, "failed to list jobs: "+err.Error())
		return
	}

	if jobs == nil {
		jobs = []domain.Job{}
	}

	response := map[string]any{
		"jobs": jobs,
	}
	if nextCursor != nil {
		response["next_cursor"] = *nextCursor
	}

	JSONResponse(w, http.StatusOK, response)
}

// CancelJobResponse defines the response after attempting to cancel a job.
type CancelJobResponse struct {
	Job     domain.Job `json:"job"`
	Message string     `json:"message"`
}

// CancelJob handles POST /v1/jobs/{id}/cancel.
func (h *Handler) CancelJob(w http.ResponseWriter, r *http.Request) {
	idParam := chi.URLParam(r, "id")
	id, err := uuid.Parse(idParam)
	if err != nil {
		JSONError(w, http.StatusBadRequest, "invalid job uuid: "+err.Error())
		return
	}

	cancelledJob, err := h.store.CancelJob(r.Context(), id)
	if err != nil {
		if errors.Is(err, domain.ErrJobNotFound) {
			JSONError(w, http.StatusNotFound, "job not found")
			return
		}
		if errors.Is(err, domain.ErrJobTerminal) {
			JSONError(w, http.StatusConflict, "cannot cancel job in terminal state")
			return
		}
		var invalidErr domain.ErrInvalidTransition
		if errors.As(err, &invalidErr) {
			JSONError(w, http.StatusConflict, invalidErr.Error())
			return
		}

		h.logger.Error().Err(err).Str("job_id", idParam).Msg("failed to cancel job")
		JSONError(w, http.StatusInternalServerError, "failed to cancel job: "+err.Error())
		return
	}

	msg := "Job cancelled successfully."
	if cancelledJob.Status == domain.StatusCancelled {
		msg = "Job cancelled. If active on a worker, worker lease will abort upon next heartbeat or attempt completion."
	}

	h.logger.Info().
		Str("job_id", cancelledJob.ID.String()).
		Str("status", cancelledJob.Status.String()).
		Msg("Job cancelled")

	JSONResponse(w, http.StatusOK, CancelJobResponse{
		Job:     *cancelledJob,
		Message: msg,
	})
}

// GetQueueStats handles GET /v1/queues/{name}/stats.
func (h *Handler) GetQueueStats(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	if name == "" {
		JSONError(w, http.StatusBadRequest, "queue name required")
		return
	}

	stats, err := h.store.GetQueueStats(r.Context(), name)
	if err != nil {
		h.logger.Error().Err(err).Str("queue", name).Msg("failed to get queue stats")
		JSONError(w, http.StatusInternalServerError, "failed to query queue stats: "+err.Error())
		return
	}

	JSONResponse(w, http.StatusOK, stats)
}

// ListDeadLetters handles GET /v1/dead-letters.
func (h *Handler) ListDeadLetters(w http.ResponseWriter, r *http.Request) {
	limit := 20
	if limStr := r.URL.Query().Get("limit"); limStr != "" {
		if l, err := strconv.Atoi(limStr); err == nil && l > 0 {
			limit = l
		}
	}

	list, err := h.store.ListDeadLetters(r.Context(), limit)
	if err != nil {
		h.logger.Error().Err(err).Msg("failed to list dead letters")
		JSONError(w, http.StatusInternalServerError, "failed to list dead letters: "+err.Error())
		return
	}

	if list == nil {
		list = []domain.DeadLetterJob{}
	}

	JSONResponse(w, http.StatusOK, map[string]any{
		"dead_letters": list,
	})
}

// ReplayDeadLetter handles POST /v1/dead-letters/{job_id}/replay.
func (h *Handler) ReplayDeadLetter(w http.ResponseWriter, r *http.Request) {
	idParam := chi.URLParam(r, "job_id")
	id, err := uuid.Parse(idParam)
	if err != nil {
		JSONError(w, http.StatusBadRequest, "invalid job uuid: "+err.Error())
		return
	}

	replayedJob, err := h.store.ReplayDeadLetter(r.Context(), id)
	if err != nil {
		h.logger.Error().Err(err).Str("job_id", idParam).Msg("failed to replay dead letter")
		JSONError(w, http.StatusBadRequest, "failed to replay dead letter: "+err.Error())
		return
	}

	if h.queue != nil {
		if err := h.queue.EnqueueReady(r.Context(), replayedJob); err != nil {
			h.logger.Error().Err(err).Str("job_id", idParam).Msg("failed to re-enqueue replayed dead letter job")
		}
	}

	h.logger.Info().
		Str("job_id", replayedJob.ID.String()).
		Msg("Dead letter replayed back to queued state")

	JSONResponse(w, http.StatusOK, map[string]any{
		"job":     replayedJob,
		"message": "Job successfully replayed and restored to queued state",
	})
}
