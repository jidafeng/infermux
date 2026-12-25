package router

import (
	"context"
	"errors"
	"sync"
	"testing"

	"infermux/internal/pool"
)

func TestRoundRobinEmptyWorkers(t *testing.T) {
	rr := NewRoundRobin()
	_, err := rr.Select(context.Background(), RouteRequest{Prompt: "hello"}, nil)
	if !errors.Is(err, ErrNoHealthyWorkers) {
		t.Fatalf("Select(nil) err = %v, want ErrNoHealthyWorkers", err)
	}
}

func TestRoundRobinCyclesAcrossWorkers(t *testing.T) {
	rr := NewRoundRobin()
	workers := []*pool.Worker{
		pool.NewWorker("worker-1", "http://127.0.0.1:9001"),
		pool.NewWorker("worker-2", "http://127.0.0.1:9002"),
		pool.NewWorker("worker-3", "http://127.0.0.1:9003"),
	}

	wantOrder := []string{"worker-1", "worker-2", "worker-3", "worker-1", "worker-2", "worker-3"}
	for i, wantID := range wantOrder {
		dec, err := rr.Select(context.Background(), RouteRequest{Prompt: "hello"}, workers)
		if err != nil {
			t.Fatalf("call %d: Select failed: %v", i, err)
		}
		if dec.Worker == nil || dec.Worker.ID != wantID {
			t.Fatalf("call %d: got worker %v, want %q", i, dec.Worker, wantID)
		}
		if dec.PrefixMatchRatio != 0 {
			t.Errorf("call %d: PrefixMatchRatio = %v, want 0", i, dec.PrefixMatchRatio)
		}
	}
}

func TestRoundRobinHandlesShrinkingPool(t *testing.T) {
	rr := NewRoundRobin()
	w1 := pool.NewWorker("worker-1", "http://127.0.0.1:9001")
	w2 := pool.NewWorker("worker-2", "http://127.0.0.1:9002")
	w3 := pool.NewWorker("worker-3", "http://127.0.0.1:9003")

	// Advance counter across 3 workers, then drop worker-2.
	for i := 0; i < 4; i++ {
		if _, err := rr.Select(context.Background(), RouteRequest{}, []*pool.Worker{w1, w2, w3}); err != nil {
			t.Fatalf("Select failed: %v", err)
		}
	}

	remaining := []*pool.Worker{w1, w3}
	counts := map[string]int{}
	for i := 0; i < 6; i++ {
		dec, err := rr.Select(context.Background(), RouteRequest{}, remaining)
		if err != nil {
			t.Fatalf("Select on shrunk pool failed: %v", err)
		}
		counts[dec.Worker.ID]++
	}
	if counts["worker-1"] != 3 || counts["worker-3"] != 3 {
		t.Errorf("expected even 3/3 distribution across remaining workers, got %v", counts)
	}
}

func TestRoundRobinConcurrentDistribution(t *testing.T) {
	rr := NewRoundRobin()
	workers := []*pool.Worker{
		pool.NewWorker("worker-1", "http://127.0.0.1:9001"),
		pool.NewWorker("worker-2", "http://127.0.0.1:9002"),
		pool.NewWorker("worker-3", "http://127.0.0.1:9003"),
	}

	const goroutines = 30
	const callsPerGoroutine = 100
	totalCalls := goroutines * callsPerGoroutine

	var mu sync.Mutex
	counts := make(map[string]int, len(workers))

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make(map[string]int, len(workers))
			for i := 0; i < callsPerGoroutine; i++ {
				dec, err := rr.Select(context.Background(), RouteRequest{}, workers)
				if err != nil {
					t.Errorf("Select error: %v", err)
					return
				}
				local[dec.Worker.ID]++
			}
			mu.Lock()
			for id, n := range local {
				counts[id] += n
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	wantEach := totalCalls / len(workers)
	for _, w := range workers {
		if counts[w.ID] != wantEach {
			t.Errorf("worker %q selected %d times, want %d", w.ID, counts[w.ID], wantEach)
		}
	}
}
