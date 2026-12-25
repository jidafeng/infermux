package proxy

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"infermux/internal/api"
	"infermux/internal/metrics"
	"infermux/internal/pool"
	"infermux/internal/prefix"
	"infermux/internal/resilience"
	"infermux/internal/router"
)

const (
	HeaderWorker           = "X-Infermux-Worker"
	HeaderStrategy         = "X-Infermux-Strategy"
	HeaderPrefixMatchRatio = "X-Infermux-Prefix-Match-Ratio"
	HeaderCacheDrift       = "X-Infermux-Cache-Drift"

	maxRequestBodyBytes = 4 << 20 // 4 MiB
)

// RequestEvent captures key telemetry for one completed or shed inference request.
type RequestEvent struct {
	Timestamp        time.Time `json:"timestamp"`
	Strategy         string    `json:"strategy"`
	WorkerID         string    `json:"worker_id"`
	StatusCode       int       `json:"status_code"`
	PrefixMatchRatio float64   `json:"prefix_match_ratio"`
	TTFTMs           float64   `json:"ttft_ms"`
	DurationMs       float64   `json:"duration_ms"`
	Retries          int       `json:"retries"`
	PromptSnippet    string    `json:"prompt_snippet"`
	Shed             bool      `json:"shed,omitempty"`
	DriftMode        string    `json:"drift_mode,omitempty"`
	DriftPruned      int       `json:"drift_pruned,omitempty"`
}

// Handler proxies OpenAI HTTP and SSE requests to workers selected by a Router.
type Handler struct {
	pool        *pool.Pool
	routerMu    sync.RWMutex
	router      router.Router
	prefixIndex *prefix.Tree
	drift       *prefix.DriftDetector
	chunkSize   int
	limiter     *resilience.Limiter
	maxRetries  int
	onEvent     func(RequestEvent)
	metrics     *metrics.Metrics
	client      *http.Client
	logger      *slog.Logger
}

// New constructs a streaming proxy Handler backed by a pooled HTTP transport.
// prefixIndex may be nil when prefix tracking is not needed.
func New(p *pool.Pool, r router.Router, prefixIndex *prefix.Tree, chunkSize int, m *metrics.Metrics, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	if chunkSize <= 0 {
		chunkSize = prefix.DefaultChunkSize
	}

	// Shared transport with explicit connection pooling and DisableCompression so SSE
	// responses are never buffered by gzip.
	transport := &http.Transport{
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}

	return &Handler{
		pool:        p,
		router:      r,
		prefixIndex: prefixIndex,
		chunkSize:   chunkSize,
		metrics:     m,
		client:      &http.Client{Transport: transport},
		logger:      logger,
	}
}

// SetResilience configures admission control and pre-first-byte retry limits.
func (h *Handler) SetResilience(limiter *resilience.Limiter, maxRetries int) {
	if maxRetries < 0 {
		maxRetries = 0
	}
	h.limiter = limiter
	h.maxRetries = maxRetries
}

// SetDriftDetector configures closed-loop cache-drift detection and reconciliation.
func (h *Handler) SetDriftDetector(d *prefix.DriftDetector) {
	h.drift = d
}

// SetRouter swaps the active routing strategy at runtime (thread-safe).
func (h *Handler) SetRouter(r router.Router) {
	if r == nil {
		return
	}
	h.routerMu.Lock()
	h.router = r
	h.routerMu.Unlock()
}

// SetEventObserver registers an optional callback invoked after each request finishes.
func (h *Handler) SetEventObserver(fn func(RequestEvent)) {
	h.routerMu.Lock()
	h.onEvent = fn
	h.routerMu.Unlock()
}

func (h *Handler) currentRouter() router.Router {
	h.routerMu.RLock()
	defer h.routerMu.RUnlock()
	return h.router
}

func (h *Handler) emitEvent(ev RequestEvent) {
	h.routerMu.RLock()
	fn := h.onEvent
	h.routerMu.RUnlock()
	if fn != nil {
		fn(ev)
	}
}

// ServeHTTP handles POST /v1/completions and POST /v1/chat/completions.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	strat := h.currentRouter()
	strategy := strat.Name()

	// Admission control: enforce bounded concurrency + wait queue with 503 load shedding.
	if h.limiter != nil {
		release, err := h.limiter.Acquire(r.Context())
		if err != nil {
			if errors.Is(err, resilience.ErrQueueFull) || errors.Is(err, resilience.ErrQueueTimeout) {
				h.metrics.RequestsShedTotal.Inc()
				w.Header().Set("Retry-After", "1")
				writeError(w, http.StatusServiceUnavailable, err.Error(), "overloaded_error")
				h.metrics.RequestsTotal.WithLabelValues(strategy, "none", "503").Inc()
				h.emitEvent(RequestEvent{
					Timestamp:  time.Now(),
					Strategy:   strategy,
					WorkerID:   "none",
					StatusCode: http.StatusServiceUnavailable,
					DurationMs: float64(time.Since(start).Microseconds()) / 1000.0,
					Shed:       true,
				})
				return
			}
			h.metrics.RequestsTotal.WithLabelValues(strategy, "none", "499").Inc()
			return
		}
		defer release()
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes))
	if err != nil {
		writeError(w, http.StatusBadRequest, "failed to read request body", "invalid_request_error")
		h.metrics.RequestsTotal.WithLabelValues(strategy, "none", "400").Inc()
		return
	}

	parsedReq, err := api.ParseRequest(body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error(), "invalid_request_error")
		h.metrics.RequestsTotal.WithLabelValues(strategy, "none", "400").Inc()
		return
	}

	prompt := api.ExtractPrompt(parsedReq)
	h.DispatchWithRetry(w, r, strat, body, prompt, start)
}

func promptSnippet(prompt string) string {
	s := strings.TrimSpace(prompt)
	if len(s) <= 44 {
		return strings.ReplaceAll(s, "\n", " ")
	}
	head := strings.ReplaceAll(strings.TrimSpace(s[:22]), "\n", " ")
	tail := strings.ReplaceAll(strings.TrimSpace(s[len(s)-19:]), "\n", " ")
	return head + " … " + tail
}

func copyResponseHeaders(dst, src http.Header) {
	for k, vals := range src {
		if http.CanonicalHeaderKey(k) == "Transfer-Encoding" {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func writeError(w http.ResponseWriter, statusCode int, msg, errType string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(api.ErrorResponse{
		Error: api.ErrorDetail{
			Message: msg,
			Type:    errType,
		},
	})
}
