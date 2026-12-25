package pool

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"infermux/internal/config"
)

// Worker represents a single upstream LLM inference server tracked by the pool.
type Worker struct {
	ID  string
	URL string

	inflight atomic.Int64
	healthy  atomic.Bool
	breaker  *CircuitBreaker
}

// NewWorker creates a Worker marked healthy with a default Closed circuit breaker.
func NewWorker(id, rawURL string) *Worker {
	w := &Worker{
		ID:      id,
		URL:     strings.TrimRight(rawURL, "/"),
		breaker: NewCircuitBreaker(config.DefaultConfig().Resilience.CircuitBreaker, nil),
	}
	w.healthy.Store(true)
	return w
}

// Inflight returns the current number of active requests assigned to this worker.
func (w *Worker) Inflight() int64 {
	return w.inflight.Load()
}

// IncInflight increments the in-flight counter and returns the new value.
func (w *Worker) IncInflight() int64 {
	return w.inflight.Add(1)
}

// DecInflight decrements the in-flight counter and returns the new value.
func (w *Worker) DecInflight() int64 {
	return w.inflight.Add(-1)
}

// IsHealthy reports whether the worker passed its latest health check.
func (w *Worker) IsHealthy() bool {
	return w.healthy.Load()
}

// SetHealthy updates the worker's health status.
func (w *Worker) SetHealthy(healthy bool) {
	w.healthy.Store(healthy)
}

// Breaker returns the worker's per-worker circuit breaker.
func (w *Worker) Breaker() *CircuitBreaker {
	return w.breaker
}

// BreakerState returns the current circuit breaker state for this worker.
func (w *Worker) BreakerState() CircuitState {
	if w.breaker == nil {
		return StateClosed
	}
	return w.breaker.State()
}

// Pool manages the configured worker list and runs periodic active health checks.
type Pool struct {
	mu              sync.RWMutex
	workers         []*Worker
	healthCfg       config.HealthCheckConfig
	cbCfg           config.CircuitBreakerConfig
	onBreakerChange func(workerID string, state CircuitState)
	client          *http.Client
	logger          *slog.Logger
}

// New constructs a Pool from worker and health check configuration.
func New(workerCfgs []config.WorkerConfig, healthCfg config.HealthCheckConfig, logger *slog.Logger) *Pool {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	workers := make([]*Worker, len(workerCfgs))
	for i, wc := range workerCfgs {
		workers[i] = NewWorker(wc.ID, wc.URL)
	}

	timeout := healthCfg.Timeout
	if timeout <= 0 {
		timeout = time.Second
	}

	return &Pool{
		workers:   workers,
		healthCfg: healthCfg,
		cbCfg:     config.DefaultConfig().Resilience.CircuitBreaker,
		client:    &http.Client{Timeout: timeout},
		logger:    logger,
	}
}

// ConfigureCircuitBreakers attaches a CircuitBreaker configured with cbCfg to every
// worker in the pool and invokes onStateChange whenever a worker's breaker transitions.
func (p *Pool) ConfigureCircuitBreakers(cbCfg config.CircuitBreakerConfig, onStateChange func(workerID string, state CircuitState)) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.cbCfg = cbCfg
	p.onBreakerChange = onStateChange
	for _, w := range p.workers {
		p.attachBreakerLocked(w)
	}
}

func (p *Pool) attachBreakerLocked(w *Worker) {
	workerID := w.ID
	cbCfg := p.cbCfg
	cbFn := p.onBreakerChange
	w.breaker = NewCircuitBreaker(cbCfg, func(state CircuitState) {
		p.logger.Info("worker circuit breaker state changed",
			"worker_id", workerID,
			"state", state.String(),
		)
		if cbFn != nil {
			cbFn(workerID, state)
		}
	})
}

// AddWorker dynamically registers a new worker in the pool with circuit breaker wiring.
func (p *Pool) AddWorker(id, rawURL string) *Worker {
	p.mu.Lock()
	defer p.mu.Unlock()

	w := NewWorker(id, rawURL)
	p.attachBreakerLocked(w)
	p.workers = append(p.workers, w)
	return w
}

// RemoveWorker removes the worker with id from the pool. Returns true if found.
func (p *Pool) RemoveWorker(id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	for i, w := range p.workers {
		if w.ID == id {
			p.workers = append(p.workers[:i], p.workers[i+1:]...)
			return true
		}
	}
	return false
}

// ResetBreakers restores every worker's circuit breaker to a fresh Closed state.
func (p *Pool) ResetBreakers() {
	p.mu.Lock()
	cbFn := p.onBreakerChange
	ids := make([]string, len(p.workers))
	for i, w := range p.workers {
		p.attachBreakerLocked(w)
		ids[i] = w.ID
	}
	p.mu.Unlock()

	if cbFn != nil {
		for _, id := range ids {
			cbFn(id, StateClosed)
		}
	}
}

// GetWorker looks up a worker by ID, or returns nil if not present.
func (p *Pool) GetWorker(id string) *Worker {
	p.mu.RLock()
	defer p.mu.RUnlock()

	for _, w := range p.workers {
		if w.ID == id {
			return w
		}
	}
	return nil
}

// Workers returns a snapshot slice of all configured workers.
func (p *Pool) Workers() []*Worker {
	p.mu.RLock()
	defer p.mu.RUnlock()

	out := make([]*Worker, len(p.workers))
	copy(out, p.workers)
	return out
}

// HealthyWorkers returns all workers that are both health-check healthy and not
// blocked by an Open circuit breaker.
func (p *Pool) HealthyWorkers() []*Worker {
	p.mu.RLock()
	defer p.mu.RUnlock()

	healthy := make([]*Worker, 0, len(p.workers))
	for _, w := range p.workers {
		if w.IsHealthy() && w.BreakerState() != StateOpen {
			healthy = append(healthy, w)
		}
	}
	return healthy
}

// Start launches the background health prober until ctx is cancelled.
// It runs an immediate check first so readiness reflects real worker status right away.
func (p *Pool) Start(ctx context.Context) {
	interval := p.healthCfg.Interval
	if interval <= 0 {
		interval = 2 * time.Second
	}

	go func() {
		p.CheckOnce(ctx)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.CheckOnce(ctx)
			}
		}
	}()
}

// CheckOnce probes every worker concurrently and updates each worker's health flag.
func (p *Pool) CheckOnce(ctx context.Context) {
	workers := p.Workers()
	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Add(1)
		go func(worker *Worker) {
			defer wg.Done()
			ok := p.probeWorker(ctx, worker)
			prev := worker.healthy.Swap(ok)
			if prev != ok {
				p.logger.Info("worker health changed",
					"worker_id", worker.ID,
					"healthy", ok,
				)
			}
		}(w)
	}
	wg.Wait()
}

func (p *Pool) probeWorker(ctx context.Context, w *Worker) bool {
	probeCtx, cancel := context.WithTimeout(ctx, p.client.Timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, w.URL+p.healthCfg.Path, nil)
	if err != nil {
		return false
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
