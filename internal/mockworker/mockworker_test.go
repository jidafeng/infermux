package mockworker

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"infermux/internal/api"
)

func TestKVCacheExactAndPartialPrefixMatch(t *testing.T) {
	cache := NewKVCache(64, 32)

	sharedPrefix := strings.Repeat("S", 128)
	promptA := sharedPrefix + strings.Repeat("A", 40)
	promptB := sharedPrefix + strings.Repeat("B", 40)

	if got := cache.LongestPrefixBytes(promptA); got != 0 {
		t.Fatalf("cold cache match = %d, want 0", got)
	}

	cache.Put(promptA)

	if got := cache.LongestPrefixBytes(promptA); got != len(promptA) {
		t.Fatalf("exact match = %d, want %d", got, len(promptA))
	}
	if got := cache.LongestPrefixBytes(promptB); got != len(sharedPrefix) {
		t.Fatalf("partial prefix match = %d, want %d", got, len(sharedPrefix))
	}
	if got := cache.LongestPrefixBytes("X" + promptA[1:]); got != 0 {
		t.Fatalf("mismatched first chunk = %d, want 0", got)
	}
}

func TestKVCacheLRUEvictionAndConcurrency(t *testing.T) {
	// 4 blocks capacity holds two 64-byte (2-block) prompts; inserting a 3rd evicts the oldest.
	cache := NewKVCache(4, 32)
	p1 := strings.Repeat("1", 64)
	p2 := strings.Repeat("2", 64)
	p3 := strings.Repeat("3", 64)

	cache.Put(p1)
	cache.Put(p2)
	_ = cache.LongestPrefixBytes(p1)
	cache.Put(p3)

	if cache.Len() != 4 || cache.LongestPrefixBytes(p2) != 0 || cache.LongestPrefixBytes(p1) != len(p1) {
		t.Fatalf("unexpected LRU state: len=%d p2=%d p1=%d", cache.Len(), cache.LongestPrefixBytes(p2), cache.LongestPrefixBytes(p1))
	}

	conc := NewKVCache(32, 32)
	shared := strings.Repeat("P", 64)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				prompt := fmt.Sprintf("%s-g%02d-i%03d", shared, id, i)
				_ = conc.LongestPrefixBytes(prompt)
				conc.Put(prompt)
			}
		}(g)
	}
	wg.Wait()
	if conc.Len() > 32 {
		t.Fatalf("Len() = %d, exceeds 32", conc.Len())
	}
}

func TestMockWorkerSSEStreamingAndKVCacheHit(t *testing.T) {
	w := New(Config{
		ID:               "worker-1",
		CacheCapacity:    128,
		PrefillMsPerKB:   60.0,
		CachedOverheadMs: 5.0,
		TPOTMs:           1.0,
		MaxConcurrency:   4,
	}, nil)

	srv := httptest.NewServer(w.Handler())
	defer srv.Close()

	longPrompt := strings.Repeat("A", 2048)
	reqBody, _ := json.Marshal(api.CompletionRequest{
		Model:     "test-model",
		Prompt:    longPrompt,
		MaxTokens: 4,
		Stream:    true,
	})

	measureStream := func() (ttft time.Duration, chunks int, sawDone bool) {
		t.Helper()
		start := time.Now()
		resp, err := http.Post(srv.URL+"/v1/completions", "application/json", bytes.NewReader(reqBody))
		if err != nil {
			t.Fatalf("POST /v1/completions failed: %v", err)
		}
		defer resp.Body.Close()

		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			line := scanner.Text()
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			if ttft == 0 {
				ttft = time.Since(start)
			}
			payload := strings.TrimPrefix(line, "data: ")
			if payload == "[DONE]" {
				sawDone = true
				continue
			}
			chunks++
		}
		return ttft, chunks, sawDone
	}

	firstTTFT, firstChunks, firstDone := measureStream()
	secondTTFT, secondChunks, secondDone := measureStream()
	if firstChunks != 4 || !firstDone || secondChunks != 4 || !secondDone {
		t.Fatalf("unexpected chunks/done: (%d,%v) (%d,%v)", firstChunks, firstDone, secondChunks, secondDone)
	}
	if secondTTFT >= firstTTFT/2 {
		t.Errorf("expected cache-hit TTFT (%v) << miss TTFT (%v)", secondTTFT, firstTTFT)
	}

	stats := w.Stats()
	if stats.Requests != 2 || stats.CacheHitBytes != 2048 || stats.TotalPromptBytes != 4096 || stats.Inflight != 0 {
		t.Errorf("unexpected stats: %+v", stats)
	}
}

func TestMockWorkerAdminFailAndFailRateToggle(t *testing.T) {
	w := New(Config{ID: "worker-chaos", CacheCapacity: 8, MaxConcurrency: 2}, nil)
	srv := httptest.NewServer(w.Handler())
	defer srv.Close()

	// Toggle /admin/fail -> 503 on /healthz.
	resp, err := http.Post(srv.URL+"/admin/fail", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /admin/fail: %v", err)
	}
	resp.Body.Close()

	resp, err = http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/healthz = %d, want 503", resp.StatusCode)
	}

	// Recover health, then toggle /admin/fail-rate -> 1.0 -> returns 500 on completion.
	resp, _ = http.Post(srv.URL+"/admin/fail?unhealthy=false", "application/json", nil)
	resp.Body.Close()

	resp, err = http.Post(srv.URL+"/admin/fail-rate?rate=1.0", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /admin/fail-rate: %v", err)
	}
	resp.Body.Close()

	resp, err = http.Post(srv.URL+"/v1/completions", "application/json",
		strings.NewReader(`{"model":"m","prompt":"hi","stream":true}`))
	if err != nil {
		t.Fatalf("POST completion: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status with fail_rate=1.0 = %d, want 500", resp.StatusCode)
	}
}

func TestMockWorkerMidstreamDropAndDisconnect(t *testing.T) {
	dropWorker := New(Config{
		ID:                "worker-drop",
		CacheCapacity:     8,
		MaxConcurrency:    2,
		MidstreamDropRate: 1.0,
	}, nil)
	dropSrv := httptest.NewServer(dropWorker.Handler())
	defer dropSrv.Close()

	resp, err := http.Post(dropSrv.URL+"/v1/completions", "application/json",
		strings.NewReader(`{"model":"m","prompt":"hello","max_tokens":4,"stream":true}`))
	if err != nil {
		t.Fatalf("POST drop worker: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(raw), "data: ") || strings.Contains(string(raw), "[DONE]") {
		t.Errorf("expected mid-stream drop before [DONE], got %q", string(raw))
	}

	// Client cancel during prefill releases inflight promptly.
	slow := New(Config{
		ID:               "worker-slow",
		PrefillMsPerKB:   2000.0,
		CachedOverheadMs: 500.0,
		MaxConcurrency:   1,
	}, nil)
	slowSrv := httptest.NewServer(slow.Handler())
	defer slowSrv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, slowSrv.URL+"/v1/completions",
		strings.NewReader(`{"model":"m","prompt":"`+strings.Repeat("Z", 1024)+`"}`))
	_, _ = http.DefaultClient.Do(req)

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && slow.Stats().Inflight != 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if slow.Stats().Inflight != 0 {
		t.Fatalf("inflight = %d after cancel, want 0", slow.Stats().Inflight)
	}
}
