package demo

import (
	"context"
	"embed"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"infermux/internal/config"
	"infermux/internal/metrics"
	"infermux/internal/mockworker"
	"infermux/internal/pool"
	"infermux/internal/prefix"
	"infermux/internal/proxy"
	"infermux/internal/resilience"
)

//go:embed ui
var uiFS embed.FS

const maxRecentEvents = 30

// StrategyStats holds live aggregate metrics per routing strategy for side-by-side comparison.
type StrategyStats struct {
	Strategy      string  `json:"strategy"`
	Requests      int64   `json:"requests"`
	AvgTTFTMs     float64 `json:"avg_ttft_ms"`
	AvgMatchRatio float64 `json:"avg_match_ratio"`
	Retries       int64   `json:"retries"`
	Sheds         int64   `json:"sheds"`

	totalTTFTMs     float64
	ttftSamples     int64
	totalMatchRatio float64
}

// WorkerView combines router pool state with live worker /stats telemetry.
type WorkerView struct {
	ID               string  `json:"id"`
	URL              string  `json:"url"`
	Managed          bool    `json:"managed"`
	Healthy          bool    `json:"healthy"`
	CircuitState     string  `json:"circuit_state"`
	Inflight         int64   `json:"inflight"`
	Requests         int64   `json:"requests"`
	CacheHitBytes    int64   `json:"cache_hit_bytes"`
	TotalPromptBytes int64   `json:"total_prompt_bytes"`
	CacheHitPct      float64 `json:"cache_hit_pct"`
	FailRate         float64 `json:"fail_rate"`
	Unhealthy        bool    `json:"unhealthy"`
}

// AdmissionView summarizes live admission limiter and drift-sync counters.
type AdmissionView struct {
	Inflight      int64 `json:"inflight"`
	MaxConcurrent int   `json:"max_concurrent"`
	QueueDepth    int64 `json:"queue_depth"`
	MaxQueue      int   `json:"max_queue"`
	ShedTotal     int64 `json:"shed_total"`
	DriftEvents   int64 `json:"drift_events"`
	DriftPruned   int64 `json:"drift_pruned"`
}

// RoutingView exposes the active routing strategy and weights.
type RoutingView struct {
	Strategy          string  `json:"strategy"`
	AlphaPrefixWeight float64 `json:"alpha_prefix_weight"`
	BetaLoadWeight    float64 `json:"beta_load_weight"`
	MaxLoadSkew       int     `json:"max_load_skew"`
	CacheDriftSync    string  `json:"cache_drift_sync"`
}

// StateSnapshot is the full JSON payload served by GET /api/demo/state.
type StateSnapshot struct {
	Routing   RoutingView          `json:"routing"`
	Workers   []WorkerView         `json:"workers"`
	Admission AdmissionView        `json:"admission"`
	Radix     prefix.TreeSnapshot  `json:"radix"`
	Scorecard []StrategyStats      `json:"scorecard"`
	Events    []proxy.RequestEvent `json:"events"`
}

// Controller manages the interactive /ui demo, dynamic local mock workers, and live state API.
type Controller struct {
	mu            sync.Mutex
	pool          *pool.Pool
	proxy         *proxy.Handler
	prefixTree    *prefix.Tree
	drift         *prefix.DriftDetector
	limiter       *resilience.Limiter
	metrics       *metrics.Metrics
	routingCfg    config.RoutingConfig
	resilienceCfg config.ResilienceConfig
	logger        *slog.Logger
	httpClient    *http.Client

	localWorkers  map[string]*mockworker.LocalWorker
	nextWorkerNum int
	events        []proxy.RequestEvent
	stats         map[string]*StrategyStats
	totalSheds    int64
	driftEvents   int64
	driftPruned   int64
}

// New constructs a demo Controller and hooks into proxyHandler to record request telemetry.
func New(
	p *pool.Pool,
	proxyHandler *proxy.Handler,
	prefixTree *prefix.Tree,
	drift *prefix.DriftDetector,
	limiter *resilience.Limiter,
	m *metrics.Metrics,
	routingCfg config.RoutingConfig,
	resilienceCfg config.ResilienceConfig,
	logger *slog.Logger,
) *Controller {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	c := &Controller{
		pool:          p,
		proxy:         proxyHandler,
		prefixTree:    prefixTree,
		drift:         drift,
		limiter:       limiter,
		metrics:       m,
		routingCfg:    routingCfg,
		resilienceCfg: resilienceCfg,
		logger:        logger,
		httpClient:    &http.Client{Timeout: 400 * time.Millisecond},
		localWorkers:  make(map[string]*mockworker.LocalWorker),
		nextWorkerNum: len(p.Workers()) + 1,
		stats:         make(map[string]*StrategyStats),
	}
	c.resetCountersLocked()
	if proxyHandler != nil {
		proxyHandler.SetEventObserver(c.RecordEvent)
	}
	return c
}

func (c *Controller) resetCountersLocked() {
	c.events = nil
	c.totalSheds = 0
	c.driftEvents = 0
	c.driftPruned = 0
	c.stats = make(map[string]*StrategyStats, 3)
	for _, strat := range []string{
		config.StrategyRoundRobin,
		config.StrategyLeastLoaded,
		config.StrategyPrefixAware,
	} {
		c.stats[strat] = &StrategyStats{Strategy: strat}
	}
}

func (c *Controller) managedWorker(id string) (*mockworker.LocalWorker, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	lw, ok := c.localWorkers[id]
	return lw, ok
}

func (c *Controller) managedWorkersCopyLocked() map[string]*mockworker.LocalWorker {
	cp := make(map[string]*mockworker.LocalWorker, len(c.localWorkers))
	for id, lw := range c.localWorkers {
		cp[id] = lw
	}
	return cp
}

// StartDefaultWorkers launches n local in-process mock workers on ephemeral localhost ports.
func (c *Controller) StartDefaultWorkers(n int) error {
	for i := 0; i < n; i++ {
		if _, err := c.AddLocalWorker(); err != nil {
			return err
		}
	}
	return nil
}

// AddLocalWorker starts a new in-process mock worker and adds it to the pool.
func (c *Controller) AddLocalWorker() (WorkerView, error) {
	c.mu.Lock()
	id := fmt.Sprintf("worker-%d", c.nextWorkerNum)
	c.nextWorkerNum++
	c.mu.Unlock()

	cfg := mockworker.DefaultConfig(id, "127.0.0.1:0")
	lw, err := mockworker.StartLocal(cfg, c.logger)
	if err != nil {
		return WorkerView{}, err
	}

	c.mu.Lock()
	c.localWorkers[id] = lw
	c.mu.Unlock()

	c.pool.AddWorker(id, lw.URL)
	if c.metrics != nil {
		c.metrics.InitWorkers([]string{id})
	}
	c.logger.Info("demo worker started", "worker_id", id, "url", lw.URL)

	return WorkerView{
		ID:           id,
		URL:          lw.URL,
		Managed:      true,
		Healthy:      true,
		CircuitState: pool.StateClosed.String(),
	}, nil
}

// RemoveWorker removes id from the pool, evicts its entries from the radix tree,
// and shuts down the local mock worker if managed by the controller.
func (c *Controller) RemoveWorker(ctx context.Context, id string) bool {
	removed := c.pool.RemoveWorker(id)
	if c.prefixTree != nil {
		c.prefixTree.EvictWorker(id)
	}

	c.mu.Lock()
	lw, managed := c.localWorkers[id]
	if managed {
		delete(c.localWorkers, id)
	}
	c.mu.Unlock()

	if managed {
		shutdownCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = lw.Close(shutdownCtx)
		c.logger.Info("demo worker stopped", "worker_id", id)
	}
	return removed || managed
}

// Shutdown stops all in-process mock workers started by this controller.
func (c *Controller) Shutdown(ctx context.Context) {
	c.mu.Lock()
	workers := make([]*mockworker.LocalWorker, 0, len(c.localWorkers))
	for _, lw := range c.localWorkers {
		workers = append(workers, lw)
	}
	c.localWorkers = make(map[string]*mockworker.LocalWorker)
	c.mu.Unlock()

	for _, lw := range workers {
		_ = lw.Close(ctx)
	}
}

// RecordEvent records one completed or shed request into the rolling feed and scorecard.
func (c *Controller) RecordEvent(ev proxy.RequestEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.events = append(c.events, ev)
	if len(c.events) > maxRecentEvents {
		c.events = c.events[len(c.events)-maxRecentEvents:]
	}

	st, ok := c.stats[ev.Strategy]
	if !ok {
		st = &StrategyStats{Strategy: ev.Strategy}
		c.stats[ev.Strategy] = st
	}
	st.Requests++
	st.Retries += int64(ev.Retries)
	if ev.Shed {
		st.Sheds++
		c.totalSheds++
	}
	if ev.DriftMode != "" {
		c.driftEvents++
		c.driftPruned += int64(ev.DriftPruned)
	}
	if ev.StatusCode >= 200 && ev.StatusCode < 300 {
		st.totalTTFTMs += ev.TTFTMs
		st.ttftSamples++
		st.totalMatchRatio += ev.PrefixMatchRatio
		st.AvgTTFTMs = st.totalTTFTMs / float64(st.ttftSamples)
		st.AvgMatchRatio = st.totalMatchRatio / float64(st.ttftSamples)
	}
}
