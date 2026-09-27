package api

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/pulse-scheduler/pulse/internal/domain"
	"github.com/pulse-scheduler/pulse/internal/idempotency"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/queue"
	"github.com/pulse-scheduler/pulse/internal/store"
	pulsev1 "github.com/pulse-scheduler/pulse/proto/pulse/v1"
)

// GRPCServer implements the pulsev1.PulseServiceServer interface.
type GRPCServer struct {
	pulsev1.UnimplementedPulseServiceServer
	store   store.Store
	queue   queue.Queue
	metrics *metrics.Metrics
	logger  zerolog.Logger
}

// NewGRPCServer creates a new GRPCServer instance.
func NewGRPCServer(st store.Store, met *metrics.Metrics, logger zerolog.Logger) *GRPCServer {
	return &GRPCServer{
		store:   st,
		metrics: met,
		logger:  logger,
	}
}

// SetQueue injects the queue broker.
func (s *GRPCServer) SetQueue(q queue.Queue) {
	s.queue = q
}

// SubmitJob handles gRPC job submission with deduplication semantics.
func (s *GRPCServer) SubmitJob(ctx context.Context, req *pulsev1.SubmitJobRequest) (*pulsev1.SubmitJobResponse, error) {
	start := time.Now()

	if req.Queue == "" {
		return nil, status.Error(codes.InvalidArgument, "queue name is required")
	}

	var idemKey *string
	if req.IdempotencyKey != nil && *req.IdempotencyKey != "" {
		cleanKey, err := idempotency.SanitizeKey(*req.IdempotencyKey)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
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
		int(req.Priority),
		int(req.MaxRetries),
		runAfter,
		req.CronExpr,
		idemKey,
	)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	persisted, created, err := s.store.CreateJob(ctx, job)
	if err != nil {
		s.logger.Error().Err(err).Str("queue", req.Queue).Msg("gRPC SubmitJob failed")
		return nil, status.Error(codes.Internal, "failed to submit job: "+err.Error())
	}

	// Forward newly created job to Redis queue layer
	if s.queue != nil && created {
		if persisted.RunAfter.After(time.Now().UTC().Add(100 * time.Millisecond)) {
			if err := s.queue.EnqueueDelayed(ctx, persisted); err != nil {
				s.logger.Error().Err(err).Str("job_id", persisted.ID.String()).Msg("Failed to enqueue into delayed set via gRPC")
			}
		} else {
			if err := s.queue.EnqueueReady(ctx, persisted); err != nil {
				s.logger.Error().Err(err).Str("job_id", persisted.ID.String()).Msg("Failed to enqueue into ready queue via gRPC")
			}
		}
	}

	if s.metrics != nil {
		createdStr := "false"
		if created {
			createdStr = "true"
		}
		s.metrics.JobsSubmittedTotal.WithLabelValues(req.Queue, createdStr).Inc()
		s.metrics.JobSubmissionLatency.WithLabelValues(req.Queue, "grpc").Observe(time.Since(start).Seconds())
	}

	s.logger.Info().
		Str("job_id", persisted.ID.String()).
		Bool("created", created).
		Msg("gRPC job submission completed")

	return &pulsev1.SubmitJobResponse{
		Job:     toProtoJob(persisted),
		Created: created,
	}, nil
}

// GetJob retrieves a job and its execution history.
func (s *GRPCServer) GetJob(ctx context.Context, req *pulsev1.GetJobRequest) (*pulsev1.GetJobResponse, error) {
	id, err := uuid.Parse(req.Id)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid uuid: "+err.Error())
	}

	jobWithAttempts, err := s.store.GetJob(ctx, id)
	if err != nil {
		if errors.Is(err, domain.ErrJobNotFound) {
			return nil, status.Error(codes.NotFound, "job not found")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}

	var protoAttempts []*pulsev1.Attempt
	for _, att := range jobWithAttempts.Attempts {
		protoAttempts = append(protoAttempts, toProtoAttempt(&att))
	}

	return &pulsev1.GetJobResponse{
		Job:      toProtoJob(&jobWithAttempts.Job),
		Attempts: protoAttempts,
	}, nil
}

// ListJobs retrieves paginated jobs.
func (s *GRPCServer) ListJobs(ctx context.Context, req *pulsev1.ListJobsRequest) (*pulsev1.ListJobsResponse, error) {
	var statusFilter *domain.JobStatus
	if req.Status != nil && *req.Status != "" {
		st := domain.JobStatus(*req.Status)
		if !st.IsValid() {
			return nil, status.Error(codes.InvalidArgument, "invalid status: "+*req.Status)
		}
		statusFilter = &st
	}

	var limit = 20
	if req.Limit > 0 {
		limit = int(req.Limit)
	}

	jobs, nextCursor, err := s.store.ListJobs(ctx, domain.JobListFilter{
		Status: statusFilter,
		Queue:  req.Queue,
		Limit:  limit,
		Cursor: req.Cursor,
	})
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	var protoJobs []*pulsev1.Job
	for i := range jobs {
		protoJobs = append(protoJobs, toProtoJob(&jobs[i]))
	}

	cursorStr := ""
	if nextCursor != nil {
		cursorStr = *nextCursor
	}

	return &pulsev1.ListJobsResponse{
		Jobs:       protoJobs,
		NextCursor: cursorStr,
	}, nil
}

// CancelJob cancels an active or queued job.
func (s *GRPCServer) CancelJob(ctx context.Context, req *pulsev1.CancelJobRequest) (*pulsev1.CancelJobResponse, error) {
	id, err := uuid.Parse(req.Id)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid uuid: "+err.Error())
	}

	cancelledJob, err := s.store.CancelJob(ctx, id)
	if err != nil {
		if errors.Is(err, domain.ErrJobNotFound) {
			return nil, status.Error(codes.NotFound, "job not found")
		}
		if errors.Is(err, domain.ErrJobTerminal) {
			return nil, status.Error(codes.FailedPrecondition, "cannot cancel job in terminal state")
		}
		return nil, status.Error(codes.Internal, err.Error())
	}

	msg := "Job cancelled successfully."
	if cancelledJob.Status == domain.StatusCancelled {
		msg = "Job cancelled. Worker will abort upon next heartbeat."
	}

	return &pulsev1.CancelJobResponse{
		Job:     toProtoJob(cancelledJob),
		Message: msg,
	}, nil
}

// GetQueueStats returns aggregated queue metrics.
func (s *GRPCServer) GetQueueStats(ctx context.Context, req *pulsev1.GetQueueStatsRequest) (*pulsev1.GetQueueStatsResponse, error) {
	if req.Queue == "" {
		return nil, status.Error(codes.InvalidArgument, "queue name required")
	}

	stats, err := s.store.GetQueueStats(ctx, req.Queue)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &pulsev1.GetQueueStatsResponse{
		QueueName:            stats.QueueName,
		PendingCount:         stats.PendingCount,
		QueuedCount:          stats.QueuedCount,
		RunningCount:         stats.RunningCount,
		OldestJobAgeSeconds: stats.OldestJobAgeSec,
	}, nil
}

// ReplayDeadLetter restores a dead-lettered job.
func (s *GRPCServer) ReplayDeadLetter(ctx context.Context, req *pulsev1.ReplayDeadLetterRequest) (*pulsev1.ReplayDeadLetterResponse, error) {
	id, err := uuid.Parse(req.JobId)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid uuid: "+err.Error())
	}

	replayed, err := s.store.ReplayDeadLetter(ctx, id)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	return &pulsev1.ReplayDeadLetterResponse{
		Job:     toProtoJob(replayed),
		Message: "Job successfully replayed and restored to queued state",
	}, nil
}

func toProtoJob(j *domain.Job) *pulsev1.Job {
	if j == nil {
		return nil
	}
	return &pulsev1.Job{
		Id:             j.ID.String(),
		Queue:          j.Queue,
		Payload:        j.Payload,
		Priority:       int32(j.Priority),
		Status:         j.Status.String(),
		MaxRetries:     int32(j.MaxRetries),
		AttemptCount:   int32(j.AttemptCount),
		RunAfter:       timestamppb.New(j.RunAfter),
		CronExpr:       j.CronExpr,
		IdempotencyKey: j.IdempotencyKey,
		CreatedAt:      timestamppb.New(j.CreatedAt),
		UpdatedAt:      timestamppb.New(j.UpdatedAt),
	}
}

func toProtoAttempt(a *domain.Attempt) *pulsev1.Attempt {
	if a == nil {
		return nil
	}
	var fin *timestamppb.Timestamp
	if a.FinishedAt != nil {
		fin = timestamppb.New(*a.FinishedAt)
	}
	return &pulsev1.Attempt{
		Id:            a.ID.String(),
		JobId:         a.JobID.String(),
		WorkerId:      a.WorkerID,
		StartedAt:     timestamppb.New(a.StartedAt),
		FinishedAt:    fin,
		Outcome:       string(a.Outcome),
		ErrorMessage:  a.ErrorMessage,
		AttemptNumber: int32(a.AttemptNumber),
		CreatedAt:     timestamppb.New(a.CreatedAt),
	}
}
