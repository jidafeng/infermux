package mockworker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"infermux/internal/api"
)

const defaultMaxTokens = 16

// Config holds timing, cache, concurrency, and chaos parameters for a mock LLM worker.
type Config struct {
	ID                string
	Addr              string
	CacheCapacity     int
	PrefillMsPerKB    float64
	CachedOverheadMs  float64
	TPOTMs            float64
	MaxConcurrency    int
	FailRate          float64
	MidstreamDropRate float64
}

// DefaultConfig returns realistic local simulation defaults for workerID.
func DefaultConfig(workerID, addr string) Config {
	return Config{
		ID:                workerID,
		Addr:              addr,
		CacheCapacity:     1024,
		PrefillMsPerKB:    120.0,
		CachedOverheadMs:  15.0,
		TPOTMs:            12.0,
		MaxConcurrency:    4,
		FailRate:          0.0,
		MidstreamDropRate: 0.0,
	}
}

// WorkerStats is the JSON payload returned by GET /stats.
type WorkerStats struct {
	WorkerID         string  `json:"worker_id"`
	Requests         int64   `json:"requests"`
	CacheHitBytes    int64   `json:"cache_hit_bytes"`
	TotalPromptBytes int64   `json:"total_prompt_bytes"`
	Inflight         int64   `json:"inflight"`
	Unhealthy        bool    `json:"unhealthy"`
	FailRate         float64 `json:"fail_rate"`
}

// Server implements an OpenAI-compatible HTTP/SSE mock LLM worker with a simulated KV cache.
type Server struct {
	cfg       Config
	cache     *KVCache
	sem       chan struct{}
	logger    *slog.Logger
	randFloat func() float64

	unhealthy        atomic.Bool
	failRateBits     atomic.Uint64
	reqSeq           atomic.Int64
	requests         atomic.Int64
	cacheHitBytes    atomic.Int64
	totalPromptBytes atomic.Int64
	inflight         atomic.Int64
}

// New creates a mock LLM worker Server.
func New(cfg Config, logger *slog.Logger) *Server {
	if cfg.MaxConcurrency <= 0 {
		cfg.MaxConcurrency = 1
	}
	if cfg.CacheCapacity <= 0 {
		cfg.CacheCapacity = 1024
	}
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s := &Server{
		cfg:       cfg,
		cache:     NewKVCache(cfg.CacheCapacity, DefaultChunkSize),
		sem:       make(chan struct{}, cfg.MaxConcurrency),
		logger:    logger,
		randFloat: rand.Float64,
	}
	s.SetFailRate(cfg.FailRate)
	return s
}

// SetFailRate updates the runtime probability [0, 1] of returning HTTP 500 before first byte.
func (s *Server) SetFailRate(rate float64) {
	if rate < 0 {
		rate = 0
	}
	if rate > 1 {
		rate = 1
	}
	s.failRateBits.Store(math.Float64bits(rate))
}

// FailRate returns the current pre-first-byte HTTP 500 failure probability.
func (s *Server) FailRate() float64 {
	return math.Float64frombits(s.failRateBits.Load())
}

// SetUnhealthy toggles whether /healthz and inference endpoints reject traffic with 503.
func (s *Server) SetUnhealthy(unhealthy bool) {
	s.unhealthy.Store(unhealthy)
}

// IsUnhealthy reports whether this worker is currently marked unhealthy.
func (s *Server) IsUnhealthy() bool {
	return s.unhealthy.Load()
}

// Stats returns a point-in-time snapshot of worker counters.
func (s *Server) Stats() WorkerStats {
	return WorkerStats{
		WorkerID:         s.cfg.ID,
		Requests:         s.requests.Load(),
		CacheHitBytes:    s.cacheHitBytes.Load(),
		TotalPromptBytes: s.totalPromptBytes.Load(),
		Inflight:         s.inflight.Load(),
		Unhealthy:        s.unhealthy.Load(),
		FailRate:         s.FailRate(),
	}
}

// Reset clears the worker's simulated KV cache, zeroes counters, and restores healthy state.
func (s *Server) Reset() {
	s.cache.Clear()
	s.requests.Store(0)
	s.cacheHitBytes.Store(0)
	s.totalPromptBytes.Store(0)
	s.unhealthy.Store(false)
	s.SetFailRate(0)
}

// ClearCache wipes only the worker's simulated KV cache to simulate silent VRAM eviction.
func (s *Server) ClearCache() {
	s.cache.Clear()
}

// Handler returns the http.Handler serving OpenAI, health, stats, and admin endpoints.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/completions", func(rw http.ResponseWriter, r *http.Request) {
		s.handleInference(rw, r, false)
	})
	mux.HandleFunc("POST /v1/chat/completions", func(rw http.ResponseWriter, r *http.Request) {
		s.handleInference(rw, r, true)
	})
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("POST /admin/fail", s.handleAdminFail)
	mux.HandleFunc("POST /admin/fail-rate", s.handleAdminFailRate)
	mux.HandleFunc("POST /admin/clear-cache", s.handleAdminClearCache)
	mux.HandleFunc("POST /admin/reset", s.handleAdminReset)
	mux.HandleFunc("GET /stats", s.handleStats)
	return mux
}

func (s *Server) handleHealthz(rw http.ResponseWriter, r *http.Request) {
	if s.unhealthy.Load() {
		writeJSON(rw, http.StatusServiceUnavailable, map[string]string{"status": "unhealthy"})
		return
	}
	writeJSON(rw, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleAdminFail(rw http.ResponseWriter, r *http.Request) {
	var next bool
	switch r.URL.Query().Get("unhealthy") {
	case "true", "1":
		s.unhealthy.Store(true)
		next = true
	case "false", "0":
		s.unhealthy.Store(false)
		next = false
	default:
		for {
			cur := s.unhealthy.Load()
			if s.unhealthy.CompareAndSwap(cur, !cur) {
				next = !cur
				break
			}
		}
	}

	s.logger.Info("worker health state updated", "worker_id", s.cfg.ID, "unhealthy", next)
	writeJSON(rw, http.StatusOK, map[string]any{
		"worker_id": s.cfg.ID,
		"unhealthy": next,
	})
}

func (s *Server) handleAdminFailRate(rw http.ResponseWriter, r *http.Request) {
	raw := r.URL.Query().Get("rate")
	var next float64
	if raw == "" {
		if s.FailRate() > 0 {
			next = 0
		} else {
			next = 1
		}
	} else {
		parsed, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			writeError(rw, http.StatusBadRequest, "invalid rate query parameter", "invalid_request_error")
			return
		}
		next = parsed
	}
	s.SetFailRate(next)
	s.logger.Info("worker fail rate updated", "worker_id", s.cfg.ID, "fail_rate", s.FailRate())
	writeJSON(rw, http.StatusOK, map[string]any{
		"worker_id": s.cfg.ID,
		"fail_rate": s.FailRate(),
	})
}

func (s *Server) handleStats(rw http.ResponseWriter, r *http.Request) {
	writeJSON(rw, http.StatusOK, s.Stats())
}

func (s *Server) handleAdminClearCache(rw http.ResponseWriter, r *http.Request) {
	s.ClearCache()
	s.logger.Info("worker KV cache wiped", "worker_id", s.cfg.ID)
	writeJSON(rw, http.StatusOK, map[string]string{"status": "cache_cleared", "worker_id": s.cfg.ID})
}

func (s *Server) handleAdminReset(rw http.ResponseWriter, r *http.Request) {
	s.Reset()
	writeJSON(rw, http.StatusOK, map[string]string{"status": "reset", "worker_id": s.cfg.ID})
}

// LocalWorker wraps a running in-process mockworker listening on a real local TCP port.
type LocalWorker struct {
	ID     string
	URL    string
	Server *Server
	http   *http.Server
}

// StartLocal starts a mock worker listening on cfg.Addr (e.g. "127.0.0.1:0" for an ephemeral port).
func StartLocal(cfg Config, logger *slog.Logger) (*LocalWorker, error) {
	if cfg.Addr == "" {
		cfg.Addr = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("listen mock worker %q on %q: %w", cfg.ID, cfg.Addr, err)
	}

	workerSrv := New(cfg, logger)
	httpSrv := &http.Server{
		Handler:           workerSrv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) && logger != nil {
			logger.Warn("local mock worker stopped unexpectedly", "worker_id", cfg.ID, "error", err)
		}
	}()

	return &LocalWorker{
		ID:     cfg.ID,
		URL:    "http://" + ln.Addr().String(),
		Server: workerSrv,
		http:   httpSrv,
	}, nil
}

// Close gracefully shuts down the local mock worker HTTP server.
func (lw *LocalWorker) Close(ctx context.Context) error {
	if lw == nil || lw.http == nil {
		return nil
	}
	return lw.http.Shutdown(ctx)
}

func writeJSON(rw http.ResponseWriter, statusCode int, v any) {
	rw.Header().Set("Content-Type", "application/json")
	rw.WriteHeader(statusCode)
	_ = json.NewEncoder(rw).Encode(v)
}

func writeError(rw http.ResponseWriter, statusCode int, msg, errType string) {
	writeJSON(rw, statusCode, api.ErrorResponse{
		Error: api.ErrorDetail{
			Message: msg,
			Type:    errType,
		},
	})
}
