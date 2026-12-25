package pool

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"infermux/internal/config"
)

func TestPoolActiveHealthChecks(t *testing.T) {
	var w2Healthy atomic.Bool
	w2Healthy.Store(true)

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !w2Healthy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv2.Close()

	p := New(
		[]config.WorkerConfig{
			{ID: "worker-1", URL: srv1.URL},
			{ID: "worker-2", URL: srv2.URL},
		},
		config.HealthCheckConfig{
			Interval: 50 * time.Millisecond,
			Timeout:  500 * time.Millisecond,
			Path:     "/healthz",
		},
		nil,
	)

	// Both workers start healthy and stay healthy after probe.
	p.CheckOnce(context.Background())
	if got := len(p.HealthyWorkers()); got != 2 {
		t.Fatalf("HealthyWorkers() = %d, want 2", got)
	}

	// Mark worker-2 unhealthy and probe again.
	w2Healthy.Store(false)
	p.CheckOnce(context.Background())
	healthy := p.HealthyWorkers()
	if len(healthy) != 1 || healthy[0].ID != "worker-1" {
		t.Fatalf("HealthyWorkers() = %v, want only worker-1", healthy)
	}

	// Recover worker-2 and verify periodic background prober picks it up.
	w2Healthy.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	p.Start(ctx)

	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if len(p.HealthyWorkers()) == 2 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("expected worker-2 to recover, got %d healthy workers", len(p.HealthyWorkers()))
}

func TestPoolAllWorkersDown(t *testing.T) {
	// Closed server guarantees immediate connection refused.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	downURL := srv.URL
	srv.Close()

	p := New(
		[]config.WorkerConfig{{ID: "worker-down", URL: downURL}},
		config.HealthCheckConfig{Interval: time.Second, Timeout: 200 * time.Millisecond, Path: "/healthz"},
		nil,
	)

	p.CheckOnce(context.Background())
	if got := len(p.HealthyWorkers()); got != 0 {
		t.Fatalf("HealthyWorkers() = %d, want 0", got)
	}
}

func TestWorkerAtomicInflight(t *testing.T) {
	w := NewWorker("worker-1", "http://127.0.0.1:9001/")
	if w.URL != "http://127.0.0.1:9001" {
		t.Errorf("URL trailing slash not trimmed: %q", w.URL)
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				w.IncInflight()
				w.DecInflight()
			}
		}()
	}
	wg.Wait()

	if got := w.Inflight(); got != 0 {
		t.Fatalf("Inflight() = %d, want 0", got)
	}
}
