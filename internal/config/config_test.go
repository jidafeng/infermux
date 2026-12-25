package config

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadLocalYAML(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "local.yaml")
	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load(%q) failed: %v", cfgPath, err)
	}

	if cfg.Server.ListenAddr != ":8080" {
		t.Errorf("ListenAddr = %q, want %q", cfg.Server.ListenAddr, ":8080")
	}
	if cfg.Server.ReadHeaderTimeout != 5*time.Second {
		t.Errorf("ReadHeaderTimeout = %v, want 5s", cfg.Server.ReadHeaderTimeout)
	}
	if cfg.Server.ShutdownTimeout != 10*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 10s", cfg.Server.ShutdownTimeout)
	}
	if !cfg.Server.EnablePprof {
		t.Errorf("EnablePprof = false, want true")
	}

	if cfg.Routing.Strategy != StrategyPrefixAware {
		t.Errorf("Strategy = %q, want %q", cfg.Routing.Strategy, StrategyPrefixAware)
	}
	if cfg.Routing.AlphaPrefixWeight != 0.70 {
		t.Errorf("AlphaPrefixWeight = %v, want 0.70", cfg.Routing.AlphaPrefixWeight)
	}
	if cfg.Routing.BetaLoadWeight != 0.30 {
		t.Errorf("BetaLoadWeight = %v, want 0.30", cfg.Routing.BetaLoadWeight)
	}
	if cfg.Routing.MaxLoadSkew != 4 {
		t.Errorf("MaxLoadSkew = %d, want 4", cfg.Routing.MaxLoadSkew)
	}
	if cfg.Routing.ChunkSizeBytes != 32 {
		t.Errorf("ChunkSizeBytes = %d, want 32", cfg.Routing.ChunkSizeBytes)
	}
	if cfg.Routing.PrefixMaxEntries != 10000 {
		t.Errorf("PrefixMaxEntries = %d, want 10000", cfg.Routing.PrefixMaxEntries)
	}
	if cfg.Routing.PrefixTTL != 5*time.Minute {
		t.Errorf("PrefixTTL = %v, want 5m", cfg.Routing.PrefixTTL)
	}

	if cfg.Resilience.MaxConcurrentRequests != 64 {
		t.Errorf("MaxConcurrentRequests = %d, want 64", cfg.Resilience.MaxConcurrentRequests)
	}
	if cfg.Resilience.MaxQueueSize != 128 {
		t.Errorf("MaxQueueSize = %d, want 128", cfg.Resilience.MaxQueueSize)
	}
	if cfg.Resilience.QueueTimeout != 2*time.Second {
		t.Errorf("QueueTimeout = %v, want 2s", cfg.Resilience.QueueTimeout)
	}
	if cfg.Resilience.MaxRetries != 2 {
		t.Errorf("MaxRetries = %d, want 2", cfg.Resilience.MaxRetries)
	}
	if cfg.Resilience.CircuitBreaker.FailureThreshold != 5 {
		t.Errorf("FailureThreshold = %d, want 5", cfg.Resilience.CircuitBreaker.FailureThreshold)
	}
	if cfg.Resilience.CircuitBreaker.OpenTimeout != 10*time.Second {
		t.Errorf("OpenTimeout = %v, want 10s", cfg.Resilience.CircuitBreaker.OpenTimeout)
	}
	if cfg.Resilience.CircuitBreaker.HalfOpenMaxProbes != 2 {
		t.Errorf("HalfOpenMaxProbes = %d, want 2", cfg.Resilience.CircuitBreaker.HalfOpenMaxProbes)
	}

	if cfg.HealthCheck.Interval != 2*time.Second || cfg.HealthCheck.Timeout != 1*time.Second || cfg.HealthCheck.Path != "/healthz" {
		t.Errorf("unexpected HealthCheck = %+v", cfg.HealthCheck)
	}

	if len(cfg.Workers) != 3 {
		t.Fatalf("len(Workers) = %d, want 3", len(cfg.Workers))
	}
	if cfg.Workers[0].ID != "worker-1" || cfg.Workers[0].URL != "http://127.0.0.1:9001" {
		t.Errorf("Workers[0] = %+v, unexpected", cfg.Workers[0])
	}
}

func TestParseDefaultsAndExplicitFalseOrZero(t *testing.T) {
	yamlData := `
server:
  enable_pprof: false
routing:
  strategy: "round-robin"
  alpha_prefix_weight: 0.0
  beta_load_weight: 0.0
  max_load_skew: 0
resilience:
  max_retries: 0
workers:
  - id: "w1"
    url: "http://127.0.0.1:9001"
`
	cfg, err := Parse([]byte(yamlData))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if cfg.Server.EnablePprof {
		t.Errorf("EnablePprof = true, want false")
	}
	if cfg.Server.ListenAddr != ":8080" {
		t.Errorf("ListenAddr default = %q, want %q", cfg.Server.ListenAddr, ":8080")
	}
	if cfg.Routing.AlphaPrefixWeight != 0 {
		t.Errorf("AlphaPrefixWeight = %v, want 0", cfg.Routing.AlphaPrefixWeight)
	}
	if cfg.Routing.BetaLoadWeight != 0 {
		t.Errorf("BetaLoadWeight = %v, want 0", cfg.Routing.BetaLoadWeight)
	}
	if cfg.Routing.MaxLoadSkew != 0 {
		t.Errorf("MaxLoadSkew = %d, want 0", cfg.Routing.MaxLoadSkew)
	}
	if cfg.Resilience.MaxRetries != 0 {
		t.Errorf("MaxRetries = %d, want 0", cfg.Resilience.MaxRetries)
	}
}

func TestParseValidationErrors(t *testing.T) {
	validWorker := "\nworkers:\n  - id: w1\n    url: http://127.0.0.1:9001\n"

	tests := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "empty workers",
			yaml:    "routing:\n  strategy: round-robin\n",
			wantErr: "workers must not be empty",
		},
		{
			name:    "invalid strategy",
			yaml:    "routing:\n  strategy: random" + validWorker,
			wantErr: "routing.strategy",
		},
		{
			name:    "negative alpha weight",
			yaml:    "routing:\n  alpha_prefix_weight: -0.1" + validWorker,
			wantErr: "alpha_prefix_weight",
		},
		{
			name:    "negative beta weight",
			yaml:    "routing:\n  beta_load_weight: -0.5" + validWorker,
			wantErr: "beta_load_weight",
		},
		{
			name:    "negative max load skew",
			yaml:    "routing:\n  max_load_skew: -1" + validWorker,
			wantErr: "max_load_skew",
		},
		{
			name:    "zero chunk size",
			yaml:    "routing:\n  chunk_size_bytes: 0" + validWorker,
			wantErr: "chunk_size_bytes",
		},
		{
			name:    "zero prefix max entries",
			yaml:    "routing:\n  prefix_max_entries: 0" + validWorker,
			wantErr: "prefix_max_entries",
		},
		{
			name:    "non-positive prefix ttl",
			yaml:    "routing:\n  prefix_ttl: 0s" + validWorker,
			wantErr: "prefix_ttl",
		},
		{
			name:    "zero max concurrent requests",
			yaml:    "resilience:\n  max_concurrent_requests: 0" + validWorker,
			wantErr: "max_concurrent_requests",
		},
		{
			name:    "zero max queue size",
			yaml:    "resilience:\n  max_queue_size: 0" + validWorker,
			wantErr: "max_queue_size",
		},
		{
			name:    "non-positive queue timeout",
			yaml:    "resilience:\n  queue_timeout: -1s" + validWorker,
			wantErr: "queue_timeout",
		},
		{
			name:    "negative max retries",
			yaml:    "resilience:\n  max_retries: -1" + validWorker,
			wantErr: "max_retries",
		},
		{
			name:    "zero circuit breaker failure threshold",
			yaml:    "resilience:\n  circuit_breaker:\n    failure_threshold: 0" + validWorker,
			wantErr: "failure_threshold",
		},
		{
			name:    "zero circuit breaker open timeout",
			yaml:    "resilience:\n  circuit_breaker:\n    open_timeout: 0s" + validWorker,
			wantErr: "open_timeout",
		},
		{
			name:    "zero circuit breaker half open max probes",
			yaml:    "resilience:\n  circuit_breaker:\n    half_open_max_probes: 0" + validWorker,
			wantErr: "half_open_max_probes",
		},
		{
			name:    "non-positive shutdown timeout",
			yaml:    "server:\n  shutdown_timeout: 0s" + validWorker,
			wantErr: "shutdown_timeout",
		},
		{
			name:    "non-positive read header timeout",
			yaml:    "server:\n  read_header_timeout: 0s" + validWorker,
			wantErr: "read_header_timeout",
		},
		{
			name:    "empty listen addr",
			yaml:    "server:\n  listen_addr: \"\"" + validWorker,
			wantErr: "listen_addr",
		},
		{
			name:    "invalid health check path",
			yaml:    "health_check:\n  path: healthz" + validWorker,
			wantErr: "health_check.path",
		},
		{
			name:    "duplicate worker ID",
			yaml:    "workers:\n  - id: w1\n    url: http://127.0.0.1:9001\n  - id: w1\n    url: http://127.0.0.1:9002\n",
			wantErr: "duplicated",
		},
		{
			name:    "empty worker ID",
			yaml:    "workers:\n  - id: \"\"\n    url: http://127.0.0.1:9001\n",
			wantErr: "id must not be empty",
		},
		{
			name:    "invalid worker URL scheme",
			yaml:    "workers:\n  - id: w1\n    url: ftp://127.0.0.1:9001\n",
			wantErr: "valid http or https URL",
		},
		{
			name:    "unknown yaml field",
			yaml:    "routing:\n  unknown_knob: 123" + validWorker,
			wantErr: "unknown_knob",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml))
			if err == nil {
				t.Fatalf("Parse succeeded, want error containing %q", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("err = %q, want substring %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestLoadMissingFile(t *testing.T) {
	_, err := Load("/nonexistent/path/config.yaml")
	if err == nil {
		t.Fatal("Load missing file succeeded, want error")
	}
}
