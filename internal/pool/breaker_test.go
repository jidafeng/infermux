package pool

import (
	"reflect"
	"sync"
	"testing"
	"time"

	"infermux/internal/config"
)

func TestCircuitBreakerTransitionsClosedOpenHalfOpenClosed(t *testing.T) {
	now := time.Now()
	var transitions []CircuitState

	cb := NewCircuitBreaker(config.CircuitBreakerConfig{
		FailureThreshold:  3,
		OpenTimeout:       10 * time.Second,
		HalfOpenMaxProbes: 2,
	}, func(s CircuitState) {
		transitions = append(transitions, s)
	})
	cb.nowFn = func() time.Time { return now }

	if cb.State() != StateClosed {
		t.Fatalf("initial state = %v, want closed", cb.State())
	}

	// 2 failures followed by 1 success resets consecutive failure counter.
	cb.RecordFailure()
	cb.RecordFailure()
	cb.RecordSuccess()
	if cb.State() != StateClosed {
		t.Fatalf("state after reset = %v, want closed", cb.State())
	}

	// 3 consecutive failures trip Closed -> Open.
	cb.RecordFailure()
	cb.RecordFailure()
	cb.RecordFailure()
	if cb.State() != StateOpen {
		t.Fatalf("state after 3 failures = %v, want open", cb.State())
	}
	if cb.Allow() {
		t.Fatalf("Allow() = true while open, want false")
	}

	// Advance time past openTimeout -> transitions Open -> HalfOpen.
	now = now.Add(11 * time.Second)
	if !cb.Allow() {
		t.Fatalf("first HalfOpen probe should be allowed")
	}
	if cb.State() != StateHalfOpen {
		t.Fatalf("state = %v, want half_open", cb.State())
	}
	if !cb.Allow() {
		t.Fatalf("second HalfOpen probe should be allowed")
	}
	// Third concurrent probe exceeds halfOpenMaxProbes=2 and must be rejected.
	if cb.Allow() {
		t.Fatalf("third concurrent HalfOpen probe should be rejected")
	}

	// 2 consecutive probe successes close the circuit.
	cb.RecordSuccess()
	if cb.State() != StateHalfOpen {
		t.Fatalf("state after 1 probe success = %v, want half_open", cb.State())
	}
	cb.RecordSuccess()
	if cb.State() != StateClosed {
		t.Fatalf("state after 2 probe successes = %v, want closed", cb.State())
	}

	wantTransitions := []CircuitState{StateOpen, StateHalfOpen, StateClosed}
	if !reflect.DeepEqual(transitions, wantTransitions) {
		t.Errorf("transitions = %v, want %v", transitions, wantTransitions)
	}
}

func TestCircuitBreakerHalfOpenFailureReopens(t *testing.T) {
	now := time.Now()
	cb := NewCircuitBreaker(config.CircuitBreakerConfig{
		FailureThreshold:  2,
		OpenTimeout:       5 * time.Second,
		HalfOpenMaxProbes: 2,
	}, nil)
	cb.nowFn = func() time.Time { return now }

	cb.RecordFailure()
	cb.RecordFailure()
	if cb.State() != StateOpen {
		t.Fatalf("state = %v, want open", cb.State())
	}

	// Advance past openTimeout -> HalfOpen.
	now = now.Add(6 * time.Second)
	if !cb.Allow() || cb.State() != StateHalfOpen {
		t.Fatalf("expected HalfOpen probe")
	}

	// A single failure in HalfOpen immediately trips back to Open.
	cb.RecordFailure()
	if cb.State() != StateOpen {
		t.Fatalf("state after HalfOpen failure = %v, want open", cb.State())
	}
	if cb.Allow() {
		t.Fatalf("Allow() should be false immediately after reopening")
	}
}

func TestCircuitBreakerConcurrentSafety(t *testing.T) {
	cb := NewCircuitBreaker(config.CircuitBreakerConfig{
		FailureThreshold:  3,
		OpenTimeout:       5 * time.Millisecond,
		HalfOpenMaxProbes: 2,
	}, nil)

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if cb.Allow() {
					if (id+i)%3 == 0 {
						cb.RecordFailure()
					} else {
						cb.RecordSuccess()
					}
				}
				_ = cb.State()
			}
		}(g)
	}
	wg.Wait()
}
