package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestBuildWorkloadDeterministicAndZipfSkewed(t *testing.T) {
	a := buildWorkload(42, 200, 12)
	b := buildWorkload(42, 200, 12)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("buildWorkload was not deterministic for identical seed")
	}

	// Verify prompts are 3–6 KB+ and Tenant-00 appears much more frequently than Tenant-11 (Zipf).
	var hotCount, coldCount int
	for _, p := range a {
		if len(p) < 3072 {
			t.Fatalf("prompt too short: %d bytes", len(p))
		}
		if strings.HasPrefix(p, "Tenant-00") {
			hotCount++
		}
		if strings.HasPrefix(p, "Tenant-11") {
			coldCount++
		}
	}
	if hotCount <= coldCount*2 {
		t.Errorf("expected Zipf skew (Tenant-00 >> Tenant-11), got hot=%d cold=%d", hotCount, coldCount)
	}
}

func TestPercentileCalculation(t *testing.T) {
	vals := []float64{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}
	if got := percentile(vals, 50); got != 50 {
		t.Errorf("p50 = %v, want 50", got)
	}
	if got := percentile(vals, 95); got != 100 {
		t.Errorf("p95 = %v, want 100", got)
	}
	if got := percentile(nil, 50); got != 0 {
		t.Errorf("percentile(nil) = %v, want 0", got)
	}
}

func TestRunBenchmarkStreamsAndTriggersChaos(t *testing.T) {
	var chaosCalled atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/admin/fail":
			chaosCalled.Store(true)
			w.WriteHeader(http.StatusOK)
			return
		case "/stats":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintln(w, `{"worker_id":"w1","requests":10,"cache_hit_bytes":8000,"total_prompt_bytes":10000}`)
			return
		case "/v1/completions":
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("X-Infermux-Strategy", "prefix-aware")
			w.Header().Set("X-Infermux-Prefix-Match-Ratio", "0.85")
			w.WriteHeader(http.StatusOK)
			flusher := w.(http.Flusher)
			for i := 0; i < 3; i++ {
				if i > 0 {
					time.Sleep(2 * time.Millisecond)
				}
				fmt.Fprintf(w, "data: {\"choices\":[{\"text\":\"tok%d \"}]}\n\n", i)
				flusher.Flush()
			}
			fmt.Fprint(w, "data: [DONE]\n\n")
			flusher.Flush()
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	summary, err := runBenchmark(context.Background(), benchConfig{
		URL:          srv.URL,
		Requests:     12,
		Concurrency:  4,
		Tenants:      4,
		MaxTokens:    3,
		Seed:         42,
		ChaosKillURL: srv.URL + "/admin/fail",
	})
	if err != nil {
		t.Fatalf("runBenchmark failed: %v", err)
	}

	if summary.SuccessCount != 12 || summary.SuccessRatePct != 100 {
		t.Errorf("success = %d (%.1f%%), want 12 (100%%)", summary.SuccessCount, summary.SuccessRatePct)
	}
	if summary.Strategy != "prefix-aware" {
		t.Errorf("strategy = %q, want prefix-aware", summary.Strategy)
	}
	if summary.MeanPrefixMatchRatio < 0.84 || summary.MeanPrefixMatchRatio > 0.86 {
		t.Errorf("MeanPrefixMatchRatio = %v, want ~0.85", summary.MeanPrefixMatchRatio)
	}
	if !chaosCalled.Load() || !summary.ChaosTriggered {
		t.Errorf("expected chaos kill endpoint to be triggered mid-run")
	}
	if summary.TPOTP50Ms <= 0 {
		t.Errorf("expected positive TPOT p50, got %v", summary.TPOTP50Ms)
	}
}
