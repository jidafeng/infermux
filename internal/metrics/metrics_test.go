package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsRegistrationAndExposition(t *testing.T) {
	m := New()
	m.InitWorkers([]string{"worker-1", "worker-2"})

	// Exercise all vector metrics so Gather exposes every registered series.
	m.RequestsTotal.WithLabelValues("prefix-aware", "worker-1", "200").Inc()
	m.TTFTSeconds.WithLabelValues("prefix-aware").Observe(0.042)
	m.RequestDurationSeconds.WithLabelValues("prefix-aware").Observe(0.350)
	m.PrefixMatchRatio.WithLabelValues("prefix-aware").Observe(0.85)
	m.WorkerInflight.WithLabelValues("worker-1").Set(2)
	m.WorkerCircuitState.WithLabelValues("worker-2").Set(CircuitStateOpen)
	m.QueueDepth.Set(3)
	m.RequestsShedTotal.Inc()
	m.RetriesTotal.WithLabelValues("upstream_5xx").Inc()

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	m.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}

	body := rec.Body.String()
	expectedNames := []string{
		"infermux_requests_total",
		"infermux_ttft_seconds",
		"infermux_request_duration_seconds",
		"infermux_prefix_match_ratio",
		"infermux_worker_inflight",
		"infermux_worker_circuit_state",
		"infermux_queue_depth",
		"infermux_requests_shed_total",
		"infermux_retries_total",
	}

	for _, name := range expectedNames {
		if !strings.Contains(body, name) {
			t.Errorf("/metrics output missing %q", name)
		}
	}
}

func TestMetricsIsolatedRegistries(t *testing.T) {
	// Creating two Metrics instances must not panic with duplicate registration.
	m1 := New()
	m2 := New()
	m1.QueueDepth.Set(5)
	m2.QueueDepth.Set(1)

	rec := httptest.NewRecorder()
	m2.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "infermux_queue_depth 1") {
		t.Errorf("expected isolated queue depth 1, got:\n%s", rec.Body.String())
	}
}
