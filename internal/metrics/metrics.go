package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics encapsulates Prometheus collectors for Pulse.
type Metrics struct {
	Registry             *prometheus.Registry
	JobsSubmittedTotal   *prometheus.CounterVec
	JobSubmissionLatency *prometheus.HistogramVec
	QueueDepthGauge      *prometheus.GaugeVec
	AttemptsTotal        *prometheus.CounterVec
	DeadLettersTotal     *prometheus.CounterVec
}

// NewMetrics instantiates and registers Prometheus collectors.
func NewMetrics(reg *prometheus.Registry) *Metrics {
	if reg == nil {
		reg = prometheus.NewRegistry()
	}

	factory := promauto.With(reg)

	m := &Metrics{
		Registry: reg,
		JobsSubmittedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "submitted_total",
				Help:      "Total number of jobs submitted, partitioned by queue and idempotency outcome.",
			},
			[]string{"queue", "created"},
		),
		JobSubmissionLatency: factory.NewHistogramVec(
			prometheus.HistogramOpts{
				Namespace: "pulse",
				Subsystem: "job",
				Name:      "submission_duration_seconds",
				Help:      "Duration of job submission requests.",
				Buckets:   prometheus.DefBuckets,
			},
			[]string{"queue", "transport"},
		),
		QueueDepthGauge: factory.NewGaugeVec(
			prometheus.GaugeOpts{
				Namespace: "pulse",
				Subsystem: "queue",
				Name:      "depth",
				Help:      "Current depth of jobs by queue and status.",
			},
			[]string{"queue", "status"},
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
	}

	return m
}
