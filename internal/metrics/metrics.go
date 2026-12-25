package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Numeric values for infermux_worker_circuit_state gauge.
const (
	CircuitStateClosed   float64 = 0
	CircuitStateHalfOpen float64 = 1
	CircuitStateOpen     float64 = 2
)

// Metrics owns a dedicated Prometheus registry and all infermux metric collectors.
type Metrics struct {
	Registry *prometheus.Registry

	RequestsTotal          *prometheus.CounterVec
	TTFTSeconds            *prometheus.HistogramVec
	RequestDurationSeconds *prometheus.HistogramVec
	PrefixMatchRatio       *prometheus.HistogramVec
	WorkerInflight         *prometheus.GaugeVec
	WorkerCircuitState     *prometheus.GaugeVec
	QueueDepth             prometheus.Gauge
	RequestsShedTotal      prometheus.Counter
	RetriesTotal           *prometheus.CounterVec
	CacheDriftEventsTotal  *prometheus.CounterVec
	CacheDriftPrunedTotal  *prometheus.CounterVec
}

// New creates a Metrics bundle backed by an isolated Prometheus registry.
func New() *Metrics {
	reg := prometheus.NewRegistry()

	m := &Metrics{
		Registry: reg,
		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "infermux_requests_total",
			Help: "Total number of inference requests handled by infermux.",
		}, []string{"strategy", "worker", "status"}),
		TTFTSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "infermux_ttft_seconds",
			Help:    "Time-To-First-Token in seconds from request receipt to first streamed byte.",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0},
		}, []string{"strategy"}),
		RequestDurationSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "infermux_request_duration_seconds",
			Help:    "End-to-end inference request duration in seconds.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0},
		}, []string{"strategy"}),
		PrefixMatchRatio: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "infermux_prefix_match_ratio",
			Help:    "Matched prompt prefix ratio [0, 1] used for routing.",
			Buckets: []float64{0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 1.0},
		}, []string{"strategy"}),
		WorkerInflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "infermux_worker_inflight",
			Help: "Current number of active in-flight requests per worker.",
		}, []string{"worker"}),
		WorkerCircuitState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "infermux_worker_circuit_state",
			Help: "Circuit breaker state per worker (0=closed, 1=half_open, 2=open).",
		}, []string{"worker"}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "infermux_queue_depth",
			Help: "Current number of requests waiting in the admission control queue.",
		}),
		RequestsShedTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "infermux_requests_shed_total",
			Help: "Total number of requests rejected with 503 due to admission control.",
		}),
		RetriesTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "infermux_retries_total",
			Help: "Total number of pre-first-byte retry attempts by reason.",
		}, []string{"reason"}),
		CacheDriftEventsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "infermux_cache_drift_events_total",
			Help: "Total number of detected router-worker KV-cache drift events.",
		}, []string{"worker", "mode"}),
		CacheDriftPrunedTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "infermux_cache_drift_pruned_entries_total",
			Help: "Total number of stale radix tree entries pruned due to cache drift.",
		}, []string{"worker"}),
	}

	reg.MustRegister(
		m.RequestsTotal,
		m.TTFTSeconds,
		m.RequestDurationSeconds,
		m.PrefixMatchRatio,
		m.WorkerInflight,
		m.WorkerCircuitState,
		m.QueueDepth,
		m.RequestsShedTotal,
		m.RetriesTotal,
		m.CacheDriftEventsTotal,
		m.CacheDriftPrunedTotal,
	)

	return m
}

// InitWorkers pre-initializes per-worker gauges to zero so they appear on /metrics at startup.
func (m *Metrics) InitWorkers(workerIDs []string) {
	for _, id := range workerIDs {
		m.WorkerInflight.WithLabelValues(id).Set(0)
		m.WorkerCircuitState.WithLabelValues(id).Set(CircuitStateClosed)
	}
}

// Handler returns an HTTP handler exposing the custom Prometheus registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.Registry, promhttp.HandlerOpts{})
}
