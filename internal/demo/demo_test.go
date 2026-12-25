package demo

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"infermux/internal/config"
	"infermux/internal/metrics"
	"infermux/internal/pool"
	"infermux/internal/prefix"
	"infermux/internal/proxy"
	"infermux/internal/resilience"
	"infermux/internal/router"
)

func TestDemoControllerLifecycleAndEndpoints(t *testing.T) {
	cfg := config.DefaultConfig()
	m := metrics.New()
	tree := prefix.NewTree(cfg.Routing.PrefixMaxEntries, cfg.Routing.PrefixTTL)
	p := pool.New(nil, cfg.HealthCheck, nil)
	p.ConfigureCircuitBreakers(cfg.Resilience.CircuitBreaker, func(workerID string, state pool.CircuitState) {
		m.WorkerCircuitState.WithLabelValues(workerID).Set(float64(state))
		if state == pool.StateOpen {
			tree.EvictWorker(workerID)
		}
	})

	strat, err := router.NewFromConfig(cfg.Routing, tree)
	if err != nil {
		t.Fatalf("NewFromConfig: %v", err)
	}
	drift := prefix.NewDriftDetector(cfg.Routing.CacheDriftSync)
	limiter := resilience.NewLimiter(8, 8, time.Second, nil)
	proxyHandler := proxy.New(p, strat, tree, cfg.Routing.ChunkSizeBytes, m, nil)
	proxyHandler.SetResilience(limiter, 2)
	proxyHandler.SetDriftDetector(drift)

	ctrl := New(p, proxyHandler, tree, drift, limiter, m, cfg.Routing, cfg.Resilience, nil)
	defer ctrl.Shutdown(context.Background())

	if err := ctrl.StartDefaultWorkers(2); err != nil {
		t.Fatalf("StartDefaultWorkers: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("POST /v1/completions", proxyHandler)
	ctrl.RegisterRoutes(mux)

	srv := httptest.NewServer(mux)
	defer srv.Close()

	// GET /ui and split static assets serve cleanly from embedded FS.
	for _, asset := range []struct {
		path    string
		contain string
	}{
		{"/ui", "infermux"},
		{"/ui/style.css", "--surface:"},
		{"/ui/render.js", "renderWorkers"},
		{"/ui/radix.js", "renderRadixTree"},
		{"/ui/app.js", "pollState"},
	} {
		resp, err := http.Get(srv.URL + asset.path)
		if err != nil {
			t.Fatalf("GET %s: %v", asset.path, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), asset.contain) {
			t.Fatalf("GET %s status=%d missing %q", asset.path, resp.StatusCode, asset.contain)
		}
	}

	// Add a 3rd worker dynamically.
	resp, err := http.Post(srv.URL+"/api/demo/workers/add", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /api/demo/workers/add: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("add worker status = %d, want 200", resp.StatusCode)
	}

	// Switch strategy to round-robin and back to prefix-aware.
	resp, err = http.Post(srv.URL+"/api/demo/routing", "application/json",
		strings.NewReader(`{"strategy":"round-robin"}`))
	if err != nil {
		t.Fatalf("POST /api/demo/routing: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("update routing status = %d, want 200", resp.StatusCode)
	}

	// Send two requests with a shared prefix to populate radix tree and event feed.
	shared := strings.Repeat("S", 256)
	for _, suffix := range []string{"q1", "q2"} {
		reqBody := bytes.NewBufferString(`{"model":"mock","prompt":"` + shared + suffix + `","max_tokens":2,"stream":false}`)
		r, err := http.Post(srv.URL+"/v1/completions", "application/json", reqBody)
		if err != nil {
			t.Fatalf("POST /v1/completions: %v", err)
		}
		_, _ = io.ReadAll(r.Body)
		r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("completion status = %d, want 200", r.StatusCode)
		}
	}

	// Inspect GET /api/demo/state.
	stateResp, err := http.Get(srv.URL + "/api/demo/state")
	if err != nil {
		t.Fatalf("GET /api/demo/state: %v", err)
	}
	defer stateResp.Body.Close()

	var snap StateSnapshot
	if err := json.NewDecoder(stateResp.Body).Decode(&snap); err != nil {
		t.Fatalf("decode state: %v", err)
	}
	if len(snap.Workers) != 3 {
		t.Errorf("len(Workers) = %d, want 3", len(snap.Workers))
	}
	if snap.Routing.Strategy != config.StrategyRoundRobin {
		t.Errorf("Strategy = %q, want round-robin", snap.Routing.Strategy)
	}
	if snap.Radix.Entries != 2 || snap.Radix.NodeCount < 3 {
		t.Errorf("unexpected radix snapshot: entries=%d nodes=%d", snap.Radix.Entries, snap.Radix.NodeCount)
	}
	if len(snap.Events) != 2 {
		t.Errorf("len(Events) = %d, want 2", len(snap.Events))
	}

	// Remove worker-3 and clear prefix tree.
	resp, err = http.Post(srv.URL+"/api/demo/workers/remove", "application/json",
		strings.NewReader(`{"id":"worker-3"}`))
	if err != nil {
		t.Fatalf("remove worker: %v", err)
	}
	resp.Body.Close()
	if len(p.Workers()) != 2 {
		t.Fatalf("workers after remove = %d, want 2", len(p.Workers()))
	}

	resp, err = http.Post(srv.URL+"/api/demo/prefix/clear", "application/json", nil)
	if err != nil {
		t.Fatalf("clear prefix: %v", err)
	}
	resp.Body.Close()
	if tree.Len() != 0 {
		t.Fatalf("tree.Len() after clear = %d, want 0", tree.Len())
	}

	// Mark worker-1 unhealthy + 500s, trip breaker, then verify POST /api/demo/reset restores everything cleanly.
	_, _ = http.Post(srv.URL+"/api/demo/workers/health", "application/json", strings.NewReader(`{"id":"worker-1"}`))
	_, _ = http.Post(srv.URL+"/api/demo/workers/fail-rate", "application/json", strings.NewReader(`{"id":"worker-1"}`))
	p.GetWorker("worker-1").Breaker().RecordFailure()
	p.GetWorker("worker-1").Breaker().RecordFailure()
	p.GetWorker("worker-1").Breaker().RecordFailure()
	p.GetWorker("worker-1").Breaker().RecordFailure()
	p.GetWorker("worker-1").Breaker().RecordFailure()

	resetResp, err := http.Post(srv.URL+"/api/demo/reset", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /api/demo/reset: %v", err)
	}
	resetResp.Body.Close()

	stateResp2, err := http.Get(srv.URL + "/api/demo/state")
	if err != nil {
		t.Fatalf("GET /api/demo/state after reset: %v", err)
	}
	defer stateResp2.Body.Close()

	var afterReset StateSnapshot
	if err := json.NewDecoder(stateResp2.Body).Decode(&afterReset); err != nil {
		t.Fatalf("decode state after reset: %v", err)
	}
	if len(afterReset.Events) != 0 || afterReset.Radix.Entries != 0 {
		t.Errorf("expected empty events & radix after reset, got events=%d entries=%d", len(afterReset.Events), afterReset.Radix.Entries)
	}
	for _, w := range afterReset.Workers {
		if !w.Healthy || w.CircuitState != "closed" || w.FailRate != 0 || w.Requests != 0 {
			t.Errorf("worker %q not fully reset: %+v", w.ID, w)
		}
	}
}
