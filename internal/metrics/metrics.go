package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics encapsulates Prometheus collectors for Pulse distributed scheduler, API, and workers.
type Metrics struct {
	Registry *prometheus.Registry

	// Counters
	JobsSubmittedTotal    *prometheus.CounterVec // pulse_job_submitted_total{queue, created}
	JobsSucceededTotal    *prometheus.CounterVec // pulse_job_succeeded_total{queue}
	JobsFailedTotal       *prometheus.CounterVec // pulse_job_failed_total{queue}
	JobsRetriedTotal      *prometheus.CounterVec // pulse_job_retried_total{queue}
	JobsDeadLetteredTotal *prometheus.CounterVec // pulse_job_dead_lettered_total{queue}

	// Backward compatibility counters
	AttemptsTotal    *prometheus.CounterVec // pulse_attempt_total{queue, outcome}
	DeadLettersTotal *prometheus.CounterVec // pulse_dead_letter_total{queue}

	// Gauges
	QueueDepthGauge        *prometheus.GaugeVec // pulse_queue_depth{queue, priority}
	DelayedQueueDepthGauge *prometheus.GaugeVec // pulse_queue_delayed_depth{queue}
	InFlightJobsGauge      *prometheus.GaugeVec // pulse_job_in_flight{queue}
	ActiveWorkersGauge     *prometheus.GaugeVec // pulse_worker_active{worker_id}

	// Histograms
	JobSubmissionLatency *prometheus.HistogramVec // pulse_job_submission_duration_seconds{queue, transport}
	JobExecutionLatency  *prometheus.HistogramVec // pulse_job_execution_duration_seconds{queue}
	QueueWaitTime        *prometheus.HistogramVec // pulse_job_queue_wait_duration_seconds{queue}
	JobE2ELatency        *prometheus.HistogramVec // pulse_job_e2e_duration_seconds{queue, outcome}
}

// NewMetrics instantiates and registers Prometheus collectors.
func NewMetrics(reg *prometheus.Registry) *Metrics {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}

	factory := promauto.With(reg)

	m := &Metrics{
		Registry: reg,

		// 1. Counters
		JobsSubmittedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "submitted_total",
				Help:      "Total number of jobs submitted, partitioned by queue and created outcome.",
			},
			[]string{"queue", "created"},
		),
		JobsSucceededTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "succeeded_total",
				Help:      "Total number of successfully executed jobs by queue.",
			},
			[]string{"queue"},
		),
		JobsFailedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "failed_total",
				Help:      "Total number of failed job execution attempts by queue.",
			},
			[]string{"queue"},
		),
		JobsRetriedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "retried_total",
				Help:      "Total number of job retry attempts scheduled by queue.",
			},
			[]string{"queue"},
		),
		JobsDeadLetteredTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "dead_lettered_total",
				Help:      "Total number of jobs transferred to dead-letter queue.",
			},
			[]string{"queue"},
		),
		AttemptsTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "pulse",
				Subsystem: "attempt",
				Name:      "total",
				Help:      "Total execution attempts categorized by terminal outcome.",
			},
			[]string{"queue", "outcome"},
		),
		DeadLettersTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "pulse",
				Subsystem: "dead_letter",
				Name:      "total",
				Help:      "Total jobs moved to dead letter queue.",
			},
			[]string{"queue"},
		),

		// 2. Gauges
		QueueDepthGauge: factory.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: "pulse",
				Subsystem: "queue",
				Name:      "depth",
				Help:      "Current ready queue depth partitioned by queue and priority tier.",
			},
			[]string{"queue", "priority"},
		),
		DelayedQueueDepthGauge: factory.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: "pulse",
				Subsystem: "queue",
				Name:      "delayed_depth",
				Help:      "Current delayed sorted set depth partitioned by queue.",
			},
			[]string{"queue"},
		),
		InFlightJobsGauge: factory.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "in_flight",
				Help:      "Current number of jobs actively being executed by workers.",
			},
			[]string{"queue"},
		),
		ActiveWorkersGauge: factory.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: "pulse",
				Subsystem: "worker",
				Name:      "active",
				Help:      "Active worker instances reporting health.",
			},
			[]string{"worker_id"},
		),

		// 3. Histograms
		JobSubmissionLatency: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "submission_duration_seconds",
				Help:      "Duration of job submission requests in seconds.",
				Buckets:   prometheus.DefBuckets,
			},
			[]string{"queue", "transport"},
		),
		JobExecutionLatency: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "execution_duration_seconds",
				Help:      "Job execution latency (time from worker claim to execution completion) in seconds.",
				Buckets:   []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
			},
			[]string{"queue"},
		),
		QueueWaitTime: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "queue_wait_duration_seconds",
				Help:      "Queue wait time (time elapsed from job submission to worker claim) in seconds.",
				Buckets:   []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60},
			},
			[]string{"queue"},
		),
		JobE2ELatency: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "e2e_duration_seconds",
				Help:      "End-to-end latency (time elapsed from job creation to terminal state) in seconds.",
				Buckets:   []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300},
			},
			[]string{"queue", "outcome"},
		),
	}

	return m
}

// RecordJobSubmitted records a submitted job and its submission request latency.
func (m *Metrics) RecordJobSubmitted(queue string, created bool, transport string, duration time.Duration) {
	if m == nil {
		return
	}
	createdStr := "false"
	if created {
		createdStr = "true"
	}
	m.JobsSubmittedTotal.WithLabelValues(queue, createdStr).Inc()
	m.JobSubmissionLatency.WithLabelValues(queue, transport).Observe(duration.Seconds())
}

// RecordJobSucceeded records a successful job execution and its latencies.
func (m *Metrics) RecordJobSucceeded(queue string, execDuration, e2eDuration time.Duration) {
	if m == nil {
		return
	}
	m.JobsSucceededTotal.WithLabelValues(queue).Inc()
	m.AttemptsTotal.WithLabelValues(queue, "succeeded").Inc()
	m.JobExecutionLatency.WithLabelValues(queue).Observe(execDuration.Seconds())
	m.JobE2ELatency.WithLabelValues(queue, "succeeded").Observe(e2eDuration.Seconds())
}

// RecordJobFailed records a failed attempt and its execution latency.
func (m *Metrics) RecordJobFailed(queue string, execDuration time.Duration) {
	if m == nil {
		return
	}
	m.JobsFailedTotal.WithLabelValues(queue).Inc()
	m.AttemptsTotal.WithLabelValues(queue, "failed").Inc()
	m.JobExecutionLatency.WithLabelValues(queue).Observe(execDuration.Seconds())
}

// RecordJobRetried records a retry attempt.
func (m *Metrics) RecordJobRetried(queue string) {
	if m == nil {
		return
	}
	m.JobsRetriedTotal.WithLabelValues(queue).Inc()
	m.AttemptsTotal.WithLabelValues(queue, "retried").Inc()
}

// RecordJobDeadLettered records a job moving to the dead-letter queue and its e2e latency.
func (m *Metrics) RecordJobDeadLettered(queue string, e2eDuration time.Duration) {
	if m == nil {
		return
	}
	m.JobsDeadLetteredTotal.WithLabelValues(queue).Inc()
	m.DeadLettersTotal.WithLabelValues(queue).Inc()
	m.AttemptsTotal.WithLabelValues(queue, "dead_lettered").Inc()
	m.JobE2ELatency.WithLabelValues(queue, "dead_lettered").Observe(e2eDuration.Seconds())
}

// RecordQueueWaitTime records the time elapsed between job creation and worker claim.
func (m *Metrics) RecordQueueWaitTime(queue string, waitDuration time.Duration) {
	if m == nil {
		return
	}
	if waitDuration < 0 {
		waitDuration = 0
	}
	m.QueueWaitTime.WithLabelValues(queue).Observe(waitDuration.Seconds())
}

// SetQueueDepth updates the ready queue gauge for a queue and priority tier.
func (m *Metrics) SetQueueDepth(queue, priority string, depth float64) {
	if m == nil {
		return
	}
	m.QueueDepthGauge.WithLabelValues(queue, priority).Set(depth)
}

// SetDelayedQueueDepth updates the delayed queue gauge for a queue.
func (m *Metrics) SetDelayedQueueDepth(queue string, depth float64) {
	if m == nil {
		return
	}
	m.DelayedQueueDepthGauge.WithLabelValues(queue).Set(depth)
}

// SetInFlightJobs updates the in-flight jobs gauge for a queue.
func (m *Metrics) SetInFlightJobs(queue string, count float64) {
	if m == nil {
		return
	}
	m.InFlightJobsGauge.WithLabelValues(queue).Set(count)
}

// SetActiveWorker updates the active worker gauge for a worker ID.
func (m *Metrics) SetActiveWorker(workerID string, active bool) {
	if m == nil {
		return
	}
	val := 0.0
	if active {
		val = 1.0
	}
	m.ActiveWorkersGauge.WithLabelValues(workerID).Set(val)
}
