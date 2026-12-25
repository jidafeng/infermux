package resilience

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLimiterConcurrencyCapAndQueueFull(t *testing.T) {
	var maxObservedDepth atomic.Int64
	limiter := NewLimiter(2, 1, 2*time.Second, func(d int64) {
		for {
			cur := maxObservedDepth.Load()
			if d <= cur || maxObservedDepth.CompareAndSwap(cur, d) {
				break
			}
		}
	})

	// Claim both active slots.
	rel1, err := limiter.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire 1 failed: %v", err)
	}
	rel2, err := limiter.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire 2 failed: %v", err)
	}

	if limiter.Inflight() != 2 {
		t.Fatalf("Inflight() = %d, want 2", limiter.Inflight())
	}

	// Start a 3rd caller that should block in the single queue slot.
	queuedDone := make(chan func(), 1)
	go func() {
		rel, acqErr := limiter.Acquire(context.Background())
		if acqErr != nil {
			t.Errorf("queued acquire failed: %v", acqErr)
			return
		}
		queuedDone <- rel
	}()

	// Wait until the 3rd caller is sitting in the queue.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && limiter.QueueDepth() < 1 {
		time.Sleep(5 * time.Millisecond)
	}
	if limiter.QueueDepth() != 1 {
		t.Fatalf("QueueDepth() = %d, want 1", limiter.QueueDepth())
	}

	// A 4th caller must be rejected immediately with ErrQueueFull.
	if _, err := limiter.Acquire(context.Background()); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("4th acquire err = %v, want ErrQueueFull", err)
	}

	// Releasing slot 1 lets the queued caller proceed.
	rel1()
	// Calling rel1 twice must be safe (idempotent).
	rel1()

	select {
	case rel3 := <-queuedDone:
		rel3()
	case <-time.After(500 * time.Millisecond):
		t.Fatal("queued caller did not acquire slot after release")
	}

	rel2()

	if limiter.Inflight() != 0 || limiter.QueueDepth() != 0 {
		t.Fatalf("after cleanup: inflight=%d queueDepth=%d, want 0/0", limiter.Inflight(), limiter.QueueDepth())
	}
	if maxObservedDepth.Load() != 1 {
		t.Errorf("maxObservedDepth = %d, want 1", maxObservedDepth.Load())
	}
}

func TestLimiterQueueTimeoutAndContextCancel(t *testing.T) {
	limiter := NewLimiter(1, 2, 40*time.Millisecond, nil)

	rel, err := limiter.Acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire 1 failed: %v", err)
	}
	defer rel()

	// Should time out with ErrQueueTimeout.
	start := time.Now()
	_, err = limiter.Acquire(context.Background())
	if !errors.Is(err, ErrQueueTimeout) {
		t.Fatalf("err = %v, want ErrQueueTimeout", err)
	}
	if elapsed := time.Since(start); elapsed < 25*time.Millisecond {
		t.Errorf("timed out too fast: %v", elapsed)
	}

	// Cancelled client context returns context.Canceled promptly.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	_, err = limiter.Acquire(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("ctx cancel err = %v, want context.DeadlineExceeded", err)
	}

	if limiter.QueueDepth() != 0 {
		t.Fatalf("QueueDepth() = %d after timeouts, want 0", limiter.QueueDepth())
	}
}

func TestLimiterNoGoroutineLeakUnderStress(t *testing.T) {
	before := runtime.NumGoroutine()

	limiter := NewLimiter(4, 8, 25*time.Millisecond, nil)
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rel, err := limiter.Acquire(context.Background())
			if err != nil {
				return
			}
			time.Sleep(5 * time.Millisecond)
			rel()
		}()
	}
	wg.Wait()

	if limiter.Inflight() != 0 || limiter.QueueDepth() != 0 {
		t.Fatalf("inflight=%d queueDepth=%d, want 0/0", limiter.Inflight(), limiter.QueueDepth())
	}

	time.Sleep(20 * time.Millisecond)
	after := runtime.NumGoroutine()
	if after > before+4 {
		t.Errorf("possible goroutine leak: before=%d after=%d", before, after)
	}
}
