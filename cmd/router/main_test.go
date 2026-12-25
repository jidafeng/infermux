package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"infermux/internal/config"
	"infermux/internal/metrics"
)

func TestBuildHandlerEndpoints(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Workers = []config.WorkerConfig{
		{ID: "worker-1", URL: "http://127.0.0.1:9001"},
	}

	m := metrics.New()
	m.InitWorkers([]string{"worker-1"})

	ready := true
	stubInference := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	})
	h := buildHandler(cfg, m, func() bool { return ready }, stubInference, nil)

	// Inference routes are wired for POST.
	for _, path := range []string{"/v1/completions", "/v1/chat/completions"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, nil))
		if rec.Code != http.StatusAccepted {
			t.Fatalf("POST %s status = %d, want 202", path, rec.Code)
		}
	}

	// /healthz returns 200 OK.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", rec.Code)
	}
	if strings.TrimSpace(rec.Body.String()) != `{"status":"ok"}` {
		t.Errorf("/healthz body = %q, want {\"status\":\"ok\"}", rec.Body.String())
	}

	// /readyz returns 200 when ready, 503 when not ready.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/readyz (ready) status = %d, want 200", rec.Code)
	}

	ready = false
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz (unready) status = %d, want 503", rec.Code)
	}

	// /metrics exposes infermux metrics.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "infermux_queue_depth") {
		t.Errorf("/metrics missing infermux_queue_depth")
	}

	// /debug/pprof/ is enabled when EnablePprof is true.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/debug/pprof/ status = %d, want 200", rec.Code)
	}

	// /debug/pprof/ returns 404 when disabled.
	cfg.Server.EnablePprof = false
	hNoPprof := buildHandler(cfg, m, func() bool { return true }, stubInference, nil)
	rec = httptest.NewRecorder()
	hNoPprof.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("/debug/pprof/ (disabled) status = %d, want 404", rec.Code)
	}
}

func TestRunGracefulShutdown(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Server.ListenAddr = "127.0.0.1:0"
	cfg.Server.ShutdownTimeout = 2 * time.Second
	cfg.Workers = []config.WorkerConfig{
		{ID: "worker-1", URL: "http://127.0.0.1:9001"},
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, false, logger)
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned error on shutdown: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for graceful shutdown")
	}
}
