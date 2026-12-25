package proxy

import (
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
	"infermux/internal/prefix"
	"infermux/internal/router"
)

func TestProxyClosedLoopDriftExplicitAndBlackbox(t *testing.T) {
	t.Run("explicit worker header prunes older ghost entries", func(t *testing.T) {
		var wiped atomic.Bool
		workerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if wiped.Load() {
				w.Header().Set("X-Worker-Cached-Bytes", "0")
			} else {
				w.Header().Set("X-Worker-Cached-Bytes", "4096")
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			fmt.Fprintln(w, `{"id":"ok"}`)
		}))
		defer workerSrv.Close()

		p := pool.New(
			[]config.WorkerConfig{{ID: "worker-1", URL: workerSrv.URL}},
			config.HealthCheckConfig{Interval: time.Second, Timeout: time.Second, Path: "/healthz"},
			nil,
		)
		routingCfg := config.DefaultConfig().Routing
		idx := prefix.NewTree(100, 5*time.Minute)
		strat := router.NewPrefixAware(routingCfg, idx)
		m := metrics.New()
		m.InitWorkers([]string{"worker-1"})

		h := New(p, strat, idx, 32, m, nil)
		h.SetDriftDetector(prefix.NewDriftDetector(prefix.DriftModeExplicit))

		routerSrv := httptest.NewServer(h)
		defer routerSrv.Close()

		// Seed two older prefixes on worker-1 (pOld at t0, pMid at t0+1s).
		t0 := time.Now().Add(-10 * time.Second)
		pOld := strings.Repeat("O", 4096)
		pMid := strings.Repeat("M", 4096)
		idx.Insert(prefix.ChunkPrompt(pOld, 32), "worker-1", t0)
		idx.Insert(prefix.ChunkPrompt(pMid, 32), "worker-1", t0.Add(time.Second))

		// Simulate silent eviction on worker-1; querying pMid triggers explicit drift and prunes BOTH pOld and pMid!
		wiped.Store(true)
		resp, err := http.Post(routerSrv.URL+"/v1/completions", "application/json",
			strings.NewReader(fmt.Sprintf(`{"model":"m","prompt":"%s q1","stream":false}`, pMid)))
		if err != nil {
			t.Fatalf("POST failed: %v", err)
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()

		if got := resp.Header.Get(HeaderCacheDrift); got != "explicit" {
			t.Fatalf("%s = %q, want explicit", HeaderCacheDrift, got)
		}
		// pOld must have been pruned from worker-1 by LRU monotonicity, while fresh pMid q1 is now indexed.
		if res := idx.Match(prefix.ChunkPrompt(pOld, 32), time.Now()); res.MatchedChunks != 0 {
			t.Errorf("expected stale pOld to be pruned after drift on pMid, still matched %d chunks", res.MatchedChunks)
		}
		if res := idx.Match(prefix.ChunkPrompt(pMid, 32), time.Now()); res.MatchedChunks == 0 {
			t.Errorf("expected newly prefilled pMid to be re-indexed after drift")
		}
	})

	t.Run("blackbox TTFT anomaly detects silent eviction without headers", func(t *testing.T) {
		var slowNext atomic.Bool
		workerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			// Emit NO X-Worker-Cached-Bytes header at all (pure black-box server).
			if slowNext.Load() {
				time.Sleep(110 * time.Millisecond)
			} else {
				time.Sleep(10 * time.Millisecond)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			fmt.Fprintln(w, `{"id":"ok"}`)
		}))
		defer workerSrv.Close()

		p := pool.New(
			[]config.WorkerConfig{{ID: "worker-1", URL: workerSrv.URL}},
			config.HealthCheckConfig{Interval: time.Second, Timeout: time.Second, Path: "/healthz"},
			nil,
		)
		routingCfg := config.DefaultConfig().Routing
		idx := prefix.NewTree(100, 5*time.Minute)
		strat := router.NewPrefixAware(routingCfg, idx)
		m := metrics.New()
		m.InitWorkers([]string{"worker-1"})

		h := New(p, strat, idx, 32, m, nil)
		h.SetDriftDetector(prefix.NewDriftDetector(prefix.DriftModeBlackbox))

		routerSrv := httptest.NewServer(h)
		defer routerSrv.Close()

		pA := strings.Repeat("A", 4096)

		// 1. Cold miss (~110ms) trains cold baseline.
		slowNext.Store(true)
		resp1, err := http.Post(routerSrv.URL+"/v1/completions", "application/json",
			strings.NewReader(fmt.Sprintf(`{"model":"m","prompt":"%s q1","stream":false}`, pA)))
		if err != nil {
			t.Fatalf("req 1 failed: %v", err)
		}
		_, _ = io.ReadAll(resp1.Body)
		resp1.Body.Close()

		// 2. Warm hit (~10ms) trains warm baseline.
		slowNext.Store(false)
		resp2, err := http.Post(routerSrv.URL+"/v1/completions", "application/json",
			strings.NewReader(fmt.Sprintf(`{"model":"m","prompt":"%s q2","stream":false}`, pA)))
		if err != nil {
			t.Fatalf("req 2 failed: %v", err)
		}
		_, _ = io.ReadAll(resp2.Body)
		resp2.Body.Close()

		// 3. Silent eviction: router expects warm hit (~10ms), worker suddenly takes ~110ms -> blackbox drift!
		slowNext.Store(true)
		resp3, err := http.Post(routerSrv.URL+"/v1/completions", "application/json",
			strings.NewReader(fmt.Sprintf(`{"model":"m","prompt":"%s q3","stream":false}`, pA)))
		if err != nil {
			t.Fatalf("req 3 failed: %v", err)
		}
		_, _ = io.ReadAll(resp3.Body)
		resp3.Body.Close()

		if got := resp3.Header.Get(HeaderCacheDrift); got != "ttft_anomaly" {
			t.Fatalf("%s = %q, want ttft_anomaly", HeaderCacheDrift, got)
		}
	})
}
