package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"infermux/internal/mockworker"
)

func main() {
	cfg := mockworker.DefaultConfig("worker-1", ":9001")
	flag.StringVar(&cfg.ID, "id", cfg.ID, "unique worker identifier")
	flag.StringVar(&cfg.Addr, "addr", cfg.Addr, "TCP listen address")
	flag.IntVar(&cfg.CacheCapacity, "cache-capacity", cfg.CacheCapacity, "max cached prompt prefix entries")
	flag.Float64Var(&cfg.PrefillMsPerKB, "prefill-ms-per-kb", cfg.PrefillMsPerKB, "simulated prefill latency in ms per uncached KB")
	flag.Float64Var(&cfg.CachedOverheadMs, "cached-overhead-ms", cfg.CachedOverheadMs, "fixed TTFT floor in ms on full cache hit")
	flag.Float64Var(&cfg.TPOTMs, "tpot-ms", cfg.TPOTMs, "simulated time per output token in ms")
	flag.IntVar(&cfg.MaxConcurrency, "max-concurrency", cfg.MaxConcurrency, "max concurrent requests before queueing")
	flag.Float64Var(&cfg.FailRate, "fail-rate", cfg.FailRate, "probability [0,1] of returning HTTP 500 before first byte")
	flag.Float64Var(&cfg.MidstreamDropRate, "midstream-drop-rate", cfg.MidstreamDropRate, "probability [0,1] of dropping TCP connection mid-SSE stream")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	worker := mockworker.New(cfg, logger)
	ln, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		logger.Error("failed to listen", "addr", cfg.Addr, "error", err)
		os.Exit(1)
	}

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           worker.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("mockworker listening",
			"worker_id", cfg.ID,
			"addr", ln.Addr().String(),
			"cache_capacity", cfg.CacheCapacity,
			"max_concurrency", cfg.MaxConcurrency,
			"fail_rate", cfg.FailRate,
			"midstream_drop_rate", cfg.MidstreamDropRate,
		)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		if err != nil {
			logger.Error("mockworker exited with error", "error", err)
			os.Exit(1)
		}
	case <-ctx.Done():
		logger.Info("mockworker shutting down", "worker_id", cfg.ID)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			logger.Error("mockworker shutdown error", "error", err)
			os.Exit(1)
		}
	}
}
