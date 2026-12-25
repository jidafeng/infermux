package router

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"infermux/internal/config"
	"infermux/internal/pool"
	"infermux/internal/prefix"
)

func setInflight(w *pool.Worker, n int) {
	for i := 0; i < n; i++ {
		w.IncInflight()
	}
}

func TestLeastLoadedSelectionAndTieBreaking(t *testing.T) {
	ll := NewLeastLoaded()

	if _, err := ll.Select(context.Background(), RouteRequest{}, nil); !errors.Is(err, ErrNoHealthyWorkers) {
		t.Fatalf("Select(nil) err = %v, want ErrNoHealthyWorkers", err)
	}

	w1 := pool.NewWorker("worker-1", "http://127.0.0.1:9001")
	w2 := pool.NewWorker("worker-2", "http://127.0.0.1:9002")
	w3 := pool.NewWorker("worker-3", "http://127.0.0.1:9003")

	setInflight(w1, 4)
	setInflight(w2, 1)
	setInflight(w3, 3)

	dec, err := ll.Select(context.Background(), RouteRequest{}, []*pool.Worker{w1, w2, w3})
	if err != nil {
		t.Fatalf("Select failed: %v", err)
	}
	if dec.Worker.ID != "worker-2" {
		t.Fatalf("chosen = %q, want worker-2", dec.Worker.ID)
	}

	// Tie-breaking at equal load should spread across tied workers, not always pick workers[0].
	w4 := pool.NewWorker("worker-4", "http://127.0.0.1:9004")
	w5 := pool.NewWorker("worker-5", "http://127.0.0.1:9005")
	seen := map[string]int{}
	for i := 0; i < 60; i++ {
		d, err := ll.Select(context.Background(), RouteRequest{}, []*pool.Worker{w4, w5})
		if err != nil {
			t.Fatalf("Select failed: %v", err)
		}
		seen[d.Worker.ID]++
	}
	if seen["worker-4"] == 0 || seen["worker-5"] == 0 {
		t.Errorf("expected ties to break across both workers, got %v", seen)
	}
}

func TestPrefixAwareColdCacheFallsBackToLeastLoaded(t *testing.T) {
	cfg := config.DefaultConfig().Routing
	idx := prefix.NewTree(100, 5*time.Minute)
	pa := NewPrefixAware(cfg, idx)

	w1 := pool.NewWorker("worker-1", "http://127.0.0.1:9001")
	w2 := pool.NewWorker("worker-2", "http://127.0.0.1:9002")
	w3 := pool.NewWorker("worker-3", "http://127.0.0.1:9003")
	setInflight(w1, 3)
	setInflight(w2, 0)
	setInflight(w3, 2)

	dec, err := pa.Select(context.Background(), RouteRequest{Prompt: strings.Repeat("A", 256)}, []*pool.Worker{w1, w2, w3})
	if err != nil {
		t.Fatalf("Select failed: %v", err)
	}
	if dec.Worker.ID != "worker-2" {
		t.Fatalf("cold cache chose %q, want least-loaded worker-2", dec.Worker.ID)
	}
	if dec.PrefixMatchRatio != 0 {
		t.Errorf("cold cache PrefixMatchRatio = %v, want 0", dec.PrefixMatchRatio)
	}
}

func TestPrefixAwareWarmCachePicksHighestOverlap(t *testing.T) {
	cfg := config.DefaultConfig().Routing
	idx := prefix.NewTree(100, 5*time.Minute)
	pa := NewPrefixAware(cfg, idx)

	shortPrefix := strings.Repeat("S", 64) // 2 chunks
	longPrefix := shortPrefix + strings.Repeat("T", 256) // 10 chunks total
	pa.Record(shortPrefix, "worker-1")
	pa.Record(longPrefix, "worker-2")

	w1 := pool.NewWorker("worker-1", "http://127.0.0.1:9001")
	w2 := pool.NewWorker("worker-2", "http://127.0.0.1:9002")
	w3 := pool.NewWorker("worker-3", "http://127.0.0.1:9003")

	// Even with slight load on worker-2 (within max_load_skew=4), much higher overlap wins:
	// worker-2: 0.70*(10/11) - 0.30*(1/1) = 0.336
	// worker-1: 0.70*(2/11)  - 0.30*(0/1) = 0.127
	setInflight(w2, 1)

	query := longPrefix + strings.Repeat("Q", 32) // 11 chunks
	dec, err := pa.Select(context.Background(), RouteRequest{Prompt: query}, []*pool.Worker{w1, w2, w3})
	if err != nil {
		t.Fatalf("Select failed: %v", err)
	}
	if dec.Worker.ID != "worker-2" {
		t.Fatalf("warm cache chose %q, want worker-2", dec.Worker.ID)
	}
	if dec.PrefixMatchRatio < 0.85 {
		t.Errorf("PrefixMatchRatio = %v, want > 0.85", dec.PrefixMatchRatio)
	}
}

func TestPrefixAwareHotSpotGuardDivertsTraffic(t *testing.T) {
	cfg := config.DefaultConfig().Routing
	cfg.MaxLoadSkew = 4
	idx := prefix.NewTree(100, 5*time.Minute)
	pa := NewPrefixAware(cfg, idx)

	sys := strings.Repeat("S", 256)
	pa.Record(sys+strings.Repeat("A", 64), "worker-1")
	pa.Record(sys, "worker-2")

	w1 := pool.NewWorker("worker-1", "http://127.0.0.1:9001")
	w2 := pool.NewWorker("worker-2", "http://127.0.0.1:9002")
	w3 := pool.NewWorker("worker-3", "http://127.0.0.1:9003")

	// worker-1 exceeds minInflight (0) + maxLoadSkew (4) -> must be skipped by hot-spot guard!
	setInflight(w1, 5)
	setInflight(w2, 1)
	setInflight(w3, 0)

	query := sys + strings.Repeat("A", 64)
	dec, err := pa.Select(context.Background(), RouteRequest{Prompt: query}, []*pool.Worker{w1, w2, w3})
	if err != nil {
		t.Fatalf("Select failed: %v", err)
	}
	if dec.Worker.ID == "worker-1" {
		t.Fatalf("hot-spot guard failed: still routed to overloaded worker-1")
	}
	// worker-2 has 0.80 overlap and inflight 1 (within skew), beating cold worker-3 (0 overlap).
	if dec.Worker.ID != "worker-2" {
		t.Fatalf("expected fallback to warm worker-2, got %q", dec.Worker.ID)
	}
}

func TestPrefixAwareIgnoresStaleUnhealthyWorkerInIndex(t *testing.T) {
	cfg := config.DefaultConfig().Routing
	idx := prefix.NewTree(100, 5*time.Minute)
	pa := NewPrefixAware(cfg, idx)

	prompt := strings.Repeat("S", 256)
	// worker-dead is indexed, but NOT present in healthy workers passed to Select.
	pa.Record(prompt, "worker-dead")

	w1 := pool.NewWorker("worker-1", "http://127.0.0.1:9001")
	w2 := pool.NewWorker("worker-2", "http://127.0.0.1:9002")
	setInflight(w1, 2)
	setInflight(w2, 0)

	dec, err := pa.Select(context.Background(), RouteRequest{Prompt: prompt}, []*pool.Worker{w1, w2})
	if err != nil {
		t.Fatalf("Select failed: %v", err)
	}
	if dec.Worker.ID != "worker-2" {
		t.Fatalf("chose %q, want worker-2", dec.Worker.ID)
	}
	if dec.PrefixMatchRatio != 0 {
		t.Errorf("PrefixMatchRatio = %v, want 0", dec.PrefixMatchRatio)
	}
}

func TestNewFromConfigFactory(t *testing.T) {
	idx := prefix.NewTree(100, time.Minute)
	cfg := config.DefaultConfig().Routing

	cases := []string{
		config.StrategyRoundRobin,
		config.StrategyLeastLoaded,
		config.StrategyPrefixAware,
	}
	for _, strat := range cases {
		cfg.Strategy = strat
		r, err := NewFromConfig(cfg, idx)
		if err != nil {
			t.Fatalf("NewFromConfig(%q) error: %v", strat, err)
		}
		if r.Name() != strat {
			t.Errorf("r.Name() = %q, want %q", r.Name(), strat)
		}
	}

	cfg.Strategy = "unknown"
	if _, err := NewFromConfig(cfg, idx); err == nil {
		t.Fatal("NewFromConfig(unknown) succeeded, want error")
	}
}
