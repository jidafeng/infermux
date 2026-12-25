package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"syscall"

	"infermux/internal/config"
	"infermux/internal/demo"
	"infermux/internal/metrics"
	"infermux/internal/pool"
	"infermux/internal/prefix"
	"infermux/internal/proxy"
	"infermux/internal/resilience"
	"infermux/internal/router"
)

func main() {
	configPath := flag.String("config", "configs/local.yaml", "path to YAML configuration file")
	demoMode := flag.Bool("demo", false, "auto-start 3 local mock workers for the interactive /ui demo")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg, err := config.Load(*configPath)
	if err != nil {
		logger.Error("failed to load config", "path", *configPath, "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, *demoMode, logger); err != nil {
		logger.Error("router exited with error", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg *config.Config, demoMode bool, logger *slog.Logger) error {
	m := metrics.New()
	prefixTree := prefix.NewTree(cfg.Routing.PrefixMaxEntries, cfg.Routing.PrefixTTL)

	// In -demo mode, start with an empty static pool and spin up 3 local in-process mock workers.
	initialWorkers := cfg.Workers
	if demoMode {
		initialWorkers = nil
	} else {
		workerIDs := make([]string, len(cfg.Workers))
		for i, w := range cfg.Workers {
			workerIDs[i] = w.ID
		}
		m.InitWorkers(workerIDs)
	}

	workerPool := pool.New(initialWorkers, cfg.HealthCheck, logger)
	workerPool.ConfigureCircuitBreakers(cfg.Resilience.CircuitBreaker, func(workerID string, state pool.CircuitState) {
		m.WorkerCircuitState.WithLabelValues(workerID).Set(float64(state))
		if state == pool.StateOpen {
			prefixTree.EvictWorker(workerID)
		}
	})

	strat, err := router.NewFromConfig(cfg.Routing, prefixTree)
	if err != nil {
		return fmt.Errorf("create router strategy: %w", err)
	}

	limiter := resilience.NewLimiter(
		cfg.Resilience.MaxConcurrentRequests,
		cfg.Resilience.MaxQueueSize,
		cfg.Resilience.QueueTimeout,
		func(depth int64) {
			m.QueueDepth.Set(float64(depth))
		},
	)

	driftDetector := prefix.NewDriftDetector(cfg.Routing.CacheDriftSync)

	proxyHandler := proxy.New(workerPool, strat, prefixTree, cfg.Routing.ChunkSizeBytes, m, logger)
	proxyHandler.SetResilience(limiter, cfg.Resilience.MaxRetries)
	proxyHandler.SetDriftDetector(driftDetector)

	demoCtrl := demo.New(workerPool, proxyHandler, prefixTree, driftDetector, limiter, m, cfg.Routing, cfg.Resilience, logger)
	if demoMode {
		if err := demoCtrl.StartDefaultWorkers(3); err != nil {
			demoCtrl.Shutdown(context.Background())
			return fmt.Errorf("start demo workers: %w", err)
		}
	}

	workerPool.Start(ctx)

	readyFn := func() bool {
		return len(workerPool.HealthyWorkers()) > 0
	}

	handler := buildHandler(cfg, m, readyFn, proxyHandler, demoCtrl)

	ln, err := net.Listen("tcp", cfg.Server.ListenAddr)
	if err != nil {
		demoCtrl.Shutdown(context.Background())
		return fmt.Errorf("listen %q: %w", cfg.Server.ListenAddr, err)
	}

	// WriteTimeout is intentionally omitted so long-lived SSE streams are never truncated.
	srv := &http.Server{
		Addr:              cfg.Server.ListenAddr,
		Handler:           handler,
		ReadHeaderTimeout: cfg.Server.ReadHeaderTimeout,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("router listening",
			"addr", ln.Addr().String(),
			"ui", fmt.Sprintf("http://127.0.0.1:%d/ui", ln.Addr().(*net.TCPAddr).Port),
			"strategy", strat.Name(),
			"workers", len(workerPool.Workers()),
			"demo", demoMode,
			"pprof", cfg.Server.EnablePprof,
		)
		if serveErr := srv.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		demoCtrl.Shutdown(context.Background())
		return err
	case <-ctx.Done():
		logger.Info("shutdown signal received, draining connections",
			"timeout", cfg.Server.ShutdownTimeout.String(),
		)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	defer cancel()

	if err := srv.Shutdown(shutdownCtx); err != nil {
		demoCtrl.Shutdown(shutdownCtx)
		return fmt.Errorf("graceful shutdown: %w", err)
	}
	demoCtrl.Shutdown(shutdownCtx)

	if err := <-errCh; err != nil {
		return err
	}

	logger.Info("router shutdown complete")
	return nil
}

func buildHandler(
	cfg *config.Config,
	m *metrics.Metrics,
	readyFn func() bool,
	inferenceHandler http.Handler,
	demoCtrl *demo.Controller,
) http.Handler {
	mux := http.NewServeMux()

	if inferenceHandler != nil {
		mux.Handle("POST /v1/completions", inferenceHandler)
		mux.Handle("POST /v1/chat/completions", inferenceHandler)
	}

	if demoCtrl != nil {
		demoCtrl.RegisterRoutes(mux)
		mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "/ui", http.StatusFound)
		})
	}

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSONStatus(w, http.StatusOK, `{"status":"ok"}`)
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if readyFn != nil && readyFn() {
			writeJSONStatus(w, http.StatusOK, `{"status":"ok"}`)
			return
		}
		writeJSONStatus(w, http.StatusServiceUnavailable, `{"status":"unavailable"}`)
	})

	mux.Handle("GET /metrics", m.Handler())

	if cfg.Server.EnablePprof {
		mux.HandleFunc("/debug/pprof/", pprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	}

	return mux
}

func writeJSONStatus(w http.ResponseWriter, statusCode int, payload string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_, _ = fmt.Fprintln(w, payload)
}
