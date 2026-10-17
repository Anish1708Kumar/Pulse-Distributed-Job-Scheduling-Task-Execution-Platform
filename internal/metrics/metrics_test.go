package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMetrics_RegistrationAndRecording(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)

	require.NotNil(t, m)
	require.NotNil(t, m.Registry)

	// Test RecordJobSubmitted
	m.RecordJobSubmitted("test-queue", true, "http", 25*time.Millisecond)
	m.RecordJobSubmitted("test-queue", false, "grpc", 10*time.Millisecond)

	// Test RecordQueueWaitTime
	m.RecordQueueWaitTime("test-queue", 100*time.Millisecond)

	// Test RecordJobSucceeded
	m.RecordJobSucceeded("test-queue", 50*time.Millisecond, 150*time.Millisecond)

	// Test RecordJobFailed & RecordJobRetried
	m.RecordJobFailed("test-queue", 30*time.Millisecond)
	m.RecordJobRetried("test-queue")

	// Test RecordJobDeadLettered
	m.RecordJobDeadLettered("test-queue", 500*time.Millisecond)

	// Test Gauges
	m.SetQueueDepth("test-queue", "critical", 5)
	m.SetDelayedQueueDepth("test-queue", 3)
	m.SetInFlightJobs("test-queue", 2)
	m.SetActiveWorker("worker-1", true)

	// Gather metrics and assert
	metricFamilies, err := reg.Gather()
	require.NoError(t, err)

	names := make(map[string]*dto.MetricFamily)
	for _, mf := range metricFamilies {
		names[mf.GetName()] = mf
	}

	expectedMetrics := []string{
		"pulse_job_submitted_total",
		"pulse_job_succeeded_total",
		"pulse_job_failed_total",
		"pulse_job_retried_total",
		"pulse_job_dead_lettered_total",
		"pulse_queue_depth",
		"pulse_queue_delayed_depth",
		"pulse_job_in_flight",
		"pulse_worker_active",
		"pulse_job_submission_duration_seconds",
		"pulse_job_execution_duration_seconds",
		"pulse_job_queue_wait_duration_seconds",
		"pulse_job_e2e_duration_seconds",
	}

	for _, name := range expectedMetrics {
		assert.Contains(t, names, name, "metric %s should be registered and gathered", name)
	}

	// Verify ActiveWorker value
	workerMetric := names["pulse_worker_active"]
	require.NotNil(t, workerMetric)
	require.Len(t, workerMetric.Metric, 1)
	assert.Equal(t, 1.0, workerMetric.Metric[0].Gauge.GetValue())

	// Set worker to inactive
	m.SetActiveWorker("worker-1", false)
	metricFamilies, err = reg.Gather()
	require.NoError(t, err)
	names = make(map[string]*dto.MetricFamily)
	for _, mf := range metricFamilies {
		names[mf.GetName()] = mf
	}
	assert.Equal(t, 0.0, names["pulse_worker_active"].Metric[0].Gauge.GetValue())
}
