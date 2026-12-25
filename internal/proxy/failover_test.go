package proxy

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"infermux/internal/config"
	"infermux/internal/metrics"
	"infermux/internal/pool"
	"infermux/internal/resilience"
	"infermux/internal/router"
)

func TestFailoverPreFirstByte500RetriesAnotherWorker(t *testing.T) {
	var failHits atomic.Int32
	var okHits atomic.Int32

	failingWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		failHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
	}))
	defer failingWorker.Close()

	healthyWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		okHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"tok\":\"ok\"}\n\n")
		flusher.Flush()
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		flusher.Flush()
	}))
	defer healthyWorker.Close()

	p := pool.New(
		[]config.WorkerConfig{
			{ID: "worker-bad", URL: failingWorker.URL},
			{ID: "worker-good", URL: healthyWorker.URL},
		},
		config.HealthCheckConfig{Interval: time.Second, Timeout: time.Second, Path: "/healthz"},
		nil,
	)
	p.ConfigureCircuitBreakers(config.CircuitBreakerConfig{
		FailureThreshold:  2,
		OpenTimeout:       10 * time.Second,
		HalfOpenMaxProbes: 1,
	}, nil)

	m := metrics.New()
	m.InitWorkers([]string{"worker-bad", "worker-good"})

	// RoundRobin picks worker-bad first, then retries onto worker-good.
	h := New(p, router.NewRoundRobin(), nil, 32, m, nil)
	h.SetResilience(nil, 2)

	routerSrv := httptest.NewServer(h)
	defer routerSrv.Close()

	for i := 0; i < 6; i++ {
		resp, err := http.Post(routerSrv.URL+"/v1/completions", "application/json",
			bytes.NewReader([]byte(`{"model":"mock","prompt":"hi","stream":true}`)))
		if err != nil {
			t.Fatalf("req %d failed: %v", i, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			t.Fatalf("req %d status = %d, want 200", i, resp.StatusCode)
		}
		if got := resp.Header.Get(HeaderWorker); got != "worker-good" {
			t.Fatalf("req %d handled by %q, want worker-good", i, got)
		}
		if !strings.Contains(string(raw), "[DONE]") {
			t.Errorf("req %d missing [DONE]: %q", i, string(raw))
		}
	}

	// After 2 consecutive failures, worker-bad's circuit must trip Open and stop receiving traffic.
	if st := p.Workers()[0].BreakerState(); st != pool.StateOpen {
		t.Fatalf("worker-bad breaker state = %v, want open", st)
	}
	if failHits.Load() != 2 {
		t.Errorf("worker-bad hits = %d, want 2 (stopped once circuit opened)", failHits.Load())
	}
	if okHits.Load() != 6 {
		t.Errorf("worker-good hits = %d, want 6", okHits.Load())
	}
}

func TestFailoverConnectionRefusedRetriesAnotherWorker(t *testing.T) {
	// Closed test server triggers immediate connection refused.
	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	deadURL := deadSrv.URL
	deadSrv.Close()

	goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"id":"ok"}`)
	}))
	defer goodSrv.Close()

	p := pool.New(
		[]config.WorkerConfig{
			{ID: "worker-dead", URL: deadURL},
			{ID: "worker-good", URL: goodSrv.URL},
		},
		config.HealthCheckConfig{Interval: time.Second, Timeout: time.Second, Path: "/healthz"},
		nil,
	)
	m := metrics.New()
	m.InitWorkers([]string{"worker-dead", "worker-good"})

	h := New(p, router.NewRoundRobin(), nil, 32, m, nil)
	h.SetResilience(nil, 2)

	routerSrv := httptest.NewServer(h)
	defer routerSrv.Close()

	resp, err := http.Post(routerSrv.URL+"/v1/completions", "application/json",
		bytes.NewReader([]byte(`{"model":"mock","prompt":"hi","stream":false}`)))
	if err != nil {
		t.Fatalf("POST failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 via failover", resp.StatusCode)
	}
	if got := resp.Header.Get(HeaderWorker); got != "worker-good" {
		t.Errorf("worker = %q, want worker-good", got)
	}
}

func TestFailoverMidstreamDropDoesNotRetry(t *testing.T) {
	var dropHits atomic.Int32
	var backupHits atomic.Int32

	// Flushes one chunk, then hijacks and abruptly closes the TCP connection.
	dropWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dropHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"tok\":0}\n\n")
		flusher.Flush()

		if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
			_ = conn.Close()
		}
	}))
	defer dropWorker.Close()

	backupWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backupHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer backupWorker.Close()

	p := pool.New(
		[]config.WorkerConfig{
			{ID: "worker-drop", URL: dropWorker.URL},
			{ID: "worker-backup", URL: backupWorker.URL},
		},
		config.HealthCheckConfig{Interval: time.Second, Timeout: time.Second, Path: "/healthz"},
		nil,
	)
	m := metrics.New()
	m.InitWorkers([]string{"worker-drop", "worker-backup"})

	h := New(p, router.NewRoundRobin(), nil, 32, m, nil)
	h.SetResilience(nil, 2)

	routerSrv := httptest.NewServer(h)
	defer routerSrv.Close()

	resp, err := http.Post(routerSrv.URL+"/v1/completions", "application/json",
		bytes.NewReader([]byte(`{"model":"mock","prompt":"hi","stream":true}`)))
	if err != nil {
		t.Fatalf("POST failed: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()

	// Client must receive the first chunk and router must NOT retry on backupWorker.
	if !strings.Contains(string(raw), `"tok":0`) {
		t.Errorf("expected first chunk before drop, got %q", string(raw))
	}
	if dropHits.Load() != 1 {
		t.Errorf("dropWorker hits = %d, want 1", dropHits.Load())
	}
	if backupHits.Load() != 0 {
		t.Errorf("backupWorker hits = %d, want 0 (must never retry after first byte sent)", backupHits.Load())
	}
}

func TestProxyAdmissionControlSheds503WithRetryAfter(t *testing.T) {
	releaseWorker := make(chan struct{})
	workerStarted := make(chan struct{}, 1)

	slowWorker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case workerStarted <- struct{}{}:
		default:
		}
		<-releaseWorker
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, `{"ok":true}`)
	}))
	defer slowWorker.Close()

	p := pool.New(
		[]config.WorkerConfig{{ID: "worker-1", URL: slowWorker.URL}},
		config.HealthCheckConfig{Interval: time.Second, Timeout: time.Second, Path: "/healthz"},
		nil,
	)
	m := metrics.New()
	m.InitWorkers([]string{"worker-1"})

	// 1 active slot, 0 queue slots -> 2nd concurrent request is shed immediately with 503.
	limiter := resilience.NewLimiter(1, 0, time.Second, func(d int64) {
		m.QueueDepth.Set(float64(d))
	})
	h := New(p, router.NewRoundRobin(), nil, 32, m, nil)
	h.SetResilience(limiter, 0)

	routerSrv := httptest.NewServer(h)
	defer routerSrv.Close()

	firstDone := make(chan int, 1)
	go func() {
		resp, err := http.Post(routerSrv.URL+"/v1/completions", "application/json",
			bytes.NewReader([]byte(`{"model":"mock","prompt":"slow"}`)))
		if err != nil {
			firstDone <- 0
			return
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		firstDone <- resp.StatusCode
	}()

	<-workerStarted

	// 2nd concurrent request must be shed with 503 + Retry-After: 1.
	resp2, err := http.Post(routerSrv.URL+"/v1/completions", "application/json",
		bytes.NewReader([]byte(`{"model":"mock","prompt":"shed-me"}`)))
	if err != nil {
		t.Fatalf("req 2 failed: %v", err)
	}
	_, _ = io.ReadAll(resp2.Body)
	resp2.Body.Close()

	if resp2.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("shed status = %d, want 503", resp2.StatusCode)
	}
	if got := resp2.Header.Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}

	close(releaseWorker)
	if code := <-firstDone; code != http.StatusOK {
		t.Fatalf("req 1 status = %d, want 200", code)
	}

	// Verify infermux_requests_shed_total incremented.
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(rec.Body.String(), "infermux_requests_shed_total 1") {
		t.Errorf("expected infermux_requests_shed_total 1 in metrics:\n%s", rec.Body.String())
	}
}
