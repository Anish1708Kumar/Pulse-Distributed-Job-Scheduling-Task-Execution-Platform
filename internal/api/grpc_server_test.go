package api_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/pulse-scheduler/pulse/internal/api"
	"github.com/pulse-scheduler/pulse/internal/metrics"
	"github.com/pulse-scheduler/pulse/internal/store"
	pulsev1 "github.com/pulse-scheduler/pulse/proto/pulse/v1"
)

const bufSize = 1024 * 1024

func setupGRPCTest(t *testing.T) (pulsev1.PulseServiceClient, *store.MemoryStore, func()) {
	lis := bufconn.Listen(bufSize)
	s := grpc.NewServer()

	st := store.NewMemoryStore()
	met := metrics.NewMetrics(nil)
	logger := zerolog.Nop()

	grpcSrv := api.NewGRPCServer(st, met, logger)
	pulsev1.RegisterPulseServiceServer(s, grpcSrv)

	go func() {
		if err := s.Serve(lis); err != nil {
			return
		}
	}()

	conn, err := grpc.NewClient("passthrough://bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)

	client := pulsev1.NewPulseServiceClient(conn)

	cleanup := func() {
		_ = conn.Close()
		s.Stop()
		_ = lis.Close()
	}

	return client, st, cleanup
}

func TestGRPCSubmitAndGetJob(t *testing.T) {
	client, _, cleanup := setupGRPCTest(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 1. Submit a job via gRPC
	submitResp, err := client.SubmitJob(ctx, &pulsev1.SubmitJobRequest{
		Queue:        "image-processing",
		Payload:      []byte(`{"image_id": "abc-xyz"}`),
		Priority:     20,
		MaxRetries:   2,
		DelaySeconds: 0,
	})
	require.NoError(t, err)
	assert.True(t, submitResp.Created)
	assert.Equal(t, "image-processing", submitResp.Job.Queue)
	assert.Equal(t, int32(20), submitResp.Job.Priority)

	jobID := submitResp.Job.Id

	// 2. Query the job back via gRPC
	getResp, err := client.GetJob(ctx, &pulsev1.GetJobRequest{Id: jobID})
	require.NoError(t, err)
	assert.Equal(t, jobID, getResp.Job.Id)
	assert.Equal(t, "image-processing", getResp.Job.Queue)
	assert.Empty(t, getResp.Attempts)
}

func TestGRPCIdempotencyDeduplication(t *testing.T) {
	client, _, cleanup := setupGRPCTest(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	idemKey := "grpc-key-999"
	req := &pulsev1.SubmitJobRequest{
		Queue:          "billing",
		Payload:        []byte(`{"invoice": "inv-101"}`),
		Priority:       5,
		MaxRetries:     3,
		IdempotencyKey: &idemKey,
	}

	// First call -> created = true
	res1, err := client.SubmitJob(ctx, req)
	require.NoError(t, err)
	assert.True(t, res1.Created)

	// Second call with same key -> created = false, same job id
	res2, err := client.SubmitJob(ctx, req)
	require.NoError(t, err)
	assert.False(t, res2.Created)
	assert.Equal(t, res1.Job.Id, res2.Job.Id)
}

func TestGRPCCancelJob(t *testing.T) {
	client, _, cleanup := setupGRPCTest(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Submit job
	sub, err := client.SubmitJob(ctx, &pulsev1.SubmitJobRequest{
		Queue:   "reports",
		Payload: []byte("{}"),
	})
	require.NoError(t, err)

	// Cancel job
	cancelRes, err := client.CancelJob(ctx, &pulsev1.CancelJobRequest{Id: sub.Job.Id})
	require.NoError(t, err)
	assert.Equal(t, "cancelled", cancelRes.Job.Status)
}

func TestGRPCQueueStats(t *testing.T) {
	client, _, cleanup := setupGRPCTest(t)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Submit 2 jobs
	_, err := client.SubmitJob(ctx, &pulsev1.SubmitJobRequest{
		Queue:   "ml-inference",
		Payload: []byte("{}"),
	})
	require.NoError(t, err)

	stats, err := client.GetQueueStats(ctx, &pulsev1.GetQueueStatsRequest{Queue: "ml-inference"})
	require.NoError(t, err)
	assert.Equal(t, "ml-inference", stats.QueueName)
	assert.Equal(t, int64(1), stats.QueuedCount)
}
