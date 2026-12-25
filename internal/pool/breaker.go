package pool

import (
	"sync"
	"time"

	"infermux/internal/config"
)

// CircuitState represents the state of a per-worker circuit breaker.
// Numeric values match the infermux_worker_circuit_state Prometheus gauge.
type CircuitState int

const (
	StateClosed   CircuitState = 0
	StateHalfOpen CircuitState = 1
	StateOpen     CircuitState = 2
)

func (s CircuitState) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateHalfOpen:
		return "half_open"
	case StateOpen:
		return "open"
	default:
		return "unknown"
	}
}

// CircuitBreaker tracks consecutive failures for a single worker and temporarily
// removes failing workers from routing until Half-Open probes succeed.
type CircuitBreaker struct {
	mu                sync.Mutex
	state             CircuitState
	failureThreshold  int
	openTimeout       time.Duration
	halfOpenMaxProbes int

	consecutiveFailures int
	openedAt            time.Time
	halfOpenInflight    int
	halfOpenSuccesses   int

	nowFn         func() time.Time
	onStateChange func(CircuitState)
}

// NewCircuitBreaker constructs a Closed circuit breaker using cfg.
func NewCircuitBreaker(cfg config.CircuitBreakerConfig, onStateChange func(CircuitState)) *CircuitBreaker {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.OpenTimeout <= 0 {
		cfg.OpenTimeout = 10 * time.Second
	}
	if cfg.HalfOpenMaxProbes <= 0 {
		cfg.HalfOpenMaxProbes = 2
	}
	return &CircuitBreaker{
		state:             StateClosed,
		failureThreshold:  cfg.FailureThreshold,
		openTimeout:       cfg.OpenTimeout,
		halfOpenMaxProbes: cfg.HalfOpenMaxProbes,
		nowFn:             time.Now,
		onStateChange:     onStateChange,
	}
}

// Allow reports whether a request may be sent to this worker right now.
// In Half-Open state, it limits concurrent probe requests to halfOpenMaxProbes.
func (cb *CircuitBreaker) Allow() bool {
	var changedTo *CircuitState

	cb.mu.Lock()
	cb.checkOpenTimeoutLocked(&changedTo)

	allowed := false
	switch cb.state {
	case StateClosed:
		allowed = true
	case StateOpen:
		allowed = false
	case StateHalfOpen:
		if cb.halfOpenInflight < cb.halfOpenMaxProbes {
			cb.halfOpenInflight++
			allowed = true
		}
	}
	cb.mu.Unlock()

	if changedTo != nil && cb.onStateChange != nil {
		cb.onStateChange(*changedTo)
	}
	return allowed
}

// RecordSuccess records a successful request, resetting failures in Closed state
// or closing the circuit once halfOpenMaxProbes consecutive probes succeed.
func (cb *CircuitBreaker) RecordSuccess() {
	var changedTo *CircuitState

	cb.mu.Lock()
	switch cb.state {
	case StateClosed:
		cb.consecutiveFailures = 0
	case StateHalfOpen:
		if cb.halfOpenInflight > 0 {
			cb.halfOpenInflight--
		}
		cb.halfOpenSuccesses++
		if cb.halfOpenSuccesses >= cb.halfOpenMaxProbes {
			cb.state = StateClosed
			cb.consecutiveFailures = 0
			cb.halfOpenInflight = 0
			cb.halfOpenSuccesses = 0
			next := StateClosed
			changedTo = &next
		}
	}
	cb.mu.Unlock()

	if changedTo != nil && cb.onStateChange != nil {
		cb.onStateChange(*changedTo)
	}
}

// RecordFailure records a failed request, tripping the circuit to Open when
// failureThreshold is reached or immediately on any Half-Open probe failure.
func (cb *CircuitBreaker) RecordFailure() {
	var changedTo *CircuitState

	cb.mu.Lock()
	now := cb.nowFn()
	switch cb.state {
	case StateClosed:
		cb.consecutiveFailures++
		if cb.consecutiveFailures >= cb.failureThreshold {
			cb.state = StateOpen
			cb.openedAt = now
			next := StateOpen
			changedTo = &next
		}
	case StateHalfOpen:
		cb.state = StateOpen
		cb.openedAt = now
		cb.halfOpenInflight = 0
		cb.halfOpenSuccesses = 0
		next := StateOpen
		changedTo = &next
	case StateOpen:
		cb.openedAt = now
	}
	cb.mu.Unlock()

	if changedTo != nil && cb.onStateChange != nil {
		cb.onStateChange(*changedTo)
	}
}

// State returns the current breaker state, advancing Open -> HalfOpen once openTimeout elapses.
func (cb *CircuitBreaker) State() CircuitState {
	var changedTo *CircuitState

	cb.mu.Lock()
	cb.checkOpenTimeoutLocked(&changedTo)
	st := cb.state
	cb.mu.Unlock()

	if changedTo != nil && cb.onStateChange != nil {
		cb.onStateChange(*changedTo)
	}
	return st
}

func (cb *CircuitBreaker) checkOpenTimeoutLocked(changedTo **CircuitState) {
	if cb.state == StateOpen && cb.nowFn().Sub(cb.openedAt) >= cb.openTimeout {
		cb.state = StateHalfOpen
		cb.halfOpenInflight = 0
		cb.halfOpenSuccesses = 0
		next := StateHalfOpen
		*changedTo = &next
	}
}
