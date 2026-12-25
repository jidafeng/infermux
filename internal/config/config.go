package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

const (
	StrategyRoundRobin  = "round-robin"
	StrategyLeastLoaded = "least-loaded"
	StrategyPrefixAware = "prefix-aware"

	DriftSyncOff      = "off"
	DriftSyncExplicit = "explicit"
	DriftSyncBlackbox = "blackbox"
	DriftSyncAuto     = "auto"
)

// Config holds all configuration for the infermux router.
type Config struct {
	Server      ServerConfig      `yaml:"server"`
	Routing     RoutingConfig     `yaml:"routing"`
	Resilience  ResilienceConfig  `yaml:"resilience"`
	HealthCheck HealthCheckConfig `yaml:"health_check"`
	Workers     []WorkerConfig    `yaml:"workers"`
}

// ServerConfig configures the router HTTP server and lifecycle timeouts.
type ServerConfig struct {
	ListenAddr        string        `yaml:"listen_addr"`
	ReadHeaderTimeout time.Duration `yaml:"read_header_timeout"`
	ShutdownTimeout   time.Duration `yaml:"shutdown_timeout"`
	EnablePprof       bool          `yaml:"enable_pprof"`
}

// RoutingConfig configures the routing strategy, scoring weights, and prefix index limits.
type RoutingConfig struct {
	Strategy          string        `yaml:"strategy"`
	AlphaPrefixWeight float64       `yaml:"alpha_prefix_weight"`
	BetaLoadWeight    float64       `yaml:"beta_load_weight"`
	MaxLoadSkew       int           `yaml:"max_load_skew"`
	ChunkSizeBytes    int           `yaml:"chunk_size_bytes"`
	PrefixMaxEntries  int           `yaml:"prefix_max_entries"`
	PrefixTTL         time.Duration `yaml:"prefix_ttl"`
	CacheDriftSync    string        `yaml:"cache_drift_sync"`
}

// ResilienceConfig configures admission control, retries, and per-worker circuit breakers.
type ResilienceConfig struct {
	MaxConcurrentRequests int                  `yaml:"max_concurrent_requests"`
	MaxQueueSize          int                  `yaml:"max_queue_size"`
	QueueTimeout          time.Duration        `yaml:"queue_timeout"`
	MaxRetries            int                  `yaml:"max_retries"`
	CircuitBreaker        CircuitBreakerConfig `yaml:"circuit_breaker"`
}

// CircuitBreakerConfig configures failure thresholds and recovery probing for a worker.
type CircuitBreakerConfig struct {
	FailureThreshold  int           `yaml:"failure_threshold"`
	OpenTimeout       time.Duration `yaml:"open_timeout"`
	HalfOpenMaxProbes int           `yaml:"half_open_max_probes"`
}

// HealthCheckConfig configures periodic active probing of worker servers.
type HealthCheckConfig struct {
	Interval time.Duration `yaml:"interval"`
	Timeout  time.Duration `yaml:"timeout"`
	Path     string        `yaml:"path"`
}

// WorkerConfig describes a single upstream LLM worker.
type WorkerConfig struct {
	ID  string `yaml:"id"`
	URL string `yaml:"url"`
}

// DefaultConfig returns a Config pre-populated with safe defaults.
// Workers must still be configured explicitly before Validate will succeed.
func DefaultConfig() *Config {
	return &Config{
		Server: ServerConfig{
			ListenAddr:        ":8080",
			ReadHeaderTimeout: 5 * time.Second,
			ShutdownTimeout:   10 * time.Second,
			EnablePprof:       true,
		},
		Routing: RoutingConfig{
			Strategy:          StrategyPrefixAware,
			AlphaPrefixWeight: 0.70,
			BetaLoadWeight:    0.30,
			MaxLoadSkew:       4,
			ChunkSizeBytes:    32,
			PrefixMaxEntries:  10000,
			PrefixTTL:         5 * time.Minute,
			CacheDriftSync:    DriftSyncAuto,
		},
		Resilience: ResilienceConfig{
			MaxConcurrentRequests: 64,
			MaxQueueSize:          128,
			QueueTimeout:          2 * time.Second,
			MaxRetries:            2,
			CircuitBreaker: CircuitBreakerConfig{
				FailureThreshold:  5,
				OpenTimeout:       10 * time.Second,
				HalfOpenMaxProbes: 2,
			},
		},
		HealthCheck: HealthCheckConfig{
			Interval: 2 * time.Second,
			Timeout:  1 * time.Second,
			Path:     "/healthz",
		},
	}
}

// Load reads, parses, and validates a YAML configuration file from disk.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", path, err)
	}
	return Parse(data)
}

// Parse unmarshals YAML configuration bytes over DefaultConfig and validates the result.
func Parse(data []byte) (*Config, error) {
	cfg := DefaultConfig()

	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(cfg); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse config yaml: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate enforces invariants across server, routing, resilience, health check, and worker settings.
func (c *Config) Validate() error {
	if c == nil {
		return errors.New("config is nil")
	}

	// Server validation.
	if strings.TrimSpace(c.Server.ListenAddr) == "" {
		return errors.New("server.listen_addr must not be empty")
	}
	if c.Server.ReadHeaderTimeout <= 0 {
		return errors.New("server.read_header_timeout must be positive")
	}
	if c.Server.ShutdownTimeout <= 0 {
		return errors.New("server.shutdown_timeout must be positive")
	}

	// Routing validation.
	switch c.Routing.Strategy {
	case StrategyRoundRobin, StrategyLeastLoaded, StrategyPrefixAware:
	default:
		return fmt.Errorf("routing.strategy %q is invalid (must be %q, %q, or %q)",
			c.Routing.Strategy, StrategyRoundRobin, StrategyLeastLoaded, StrategyPrefixAware)
	}
	if !isNonNegativeFinite(c.Routing.AlphaPrefixWeight) {
		return errors.New("routing.alpha_prefix_weight must be a finite non-negative number")
	}
	if !isNonNegativeFinite(c.Routing.BetaLoadWeight) {
		return errors.New("routing.beta_load_weight must be a finite non-negative number")
	}
	if c.Routing.MaxLoadSkew < 0 {
		return errors.New("routing.max_load_skew must be non-negative")
	}
	if c.Routing.ChunkSizeBytes <= 0 {
		return errors.New("routing.chunk_size_bytes must be positive")
	}
	if c.Routing.PrefixMaxEntries <= 0 {
		return errors.New("routing.prefix_max_entries must be positive")
	}
	if c.Routing.PrefixTTL <= 0 {
		return errors.New("routing.prefix_ttl must be positive")
	}
	switch c.Routing.CacheDriftSync {
	case DriftSyncOff, DriftSyncExplicit, DriftSyncBlackbox, DriftSyncAuto:
	default:
		return fmt.Errorf("routing.cache_drift_sync %q is invalid (must be off, explicit, blackbox, or auto)", c.Routing.CacheDriftSync)
	}

	// Resilience validation.
	if c.Resilience.MaxConcurrentRequests <= 0 {
		return errors.New("resilience.max_concurrent_requests must be positive")
	}
	if c.Resilience.MaxQueueSize <= 0 {
		return errors.New("resilience.max_queue_size must be positive")
	}
	if c.Resilience.QueueTimeout <= 0 {
		return errors.New("resilience.queue_timeout must be positive")
	}
	if c.Resilience.MaxRetries < 0 {
		return errors.New("resilience.max_retries must be non-negative")
	}
	if c.Resilience.CircuitBreaker.FailureThreshold <= 0 {
		return errors.New("resilience.circuit_breaker.failure_threshold must be positive")
	}
	if c.Resilience.CircuitBreaker.OpenTimeout <= 0 {
		return errors.New("resilience.circuit_breaker.open_timeout must be positive")
	}
	if c.Resilience.CircuitBreaker.HalfOpenMaxProbes <= 0 {
		return errors.New("resilience.circuit_breaker.half_open_max_probes must be positive")
	}

	// Health check validation.
	if c.HealthCheck.Interval <= 0 {
		return errors.New("health_check.interval must be positive")
	}
	if c.HealthCheck.Timeout <= 0 {
		return errors.New("health_check.timeout must be positive")
	}
	if !strings.HasPrefix(c.HealthCheck.Path, "/") {
		return errors.New("health_check.path must start with '/'")
	}

	// Workers validation.
	if len(c.Workers) == 0 {
		return errors.New("workers must not be empty")
	}
	seenIDs := make(map[string]struct{}, len(c.Workers))
	for i, w := range c.Workers {
		if strings.TrimSpace(w.ID) == "" {
			return fmt.Errorf("workers[%d].id must not be empty", i)
		}
		if _, dup := seenIDs[w.ID]; dup {
			return fmt.Errorf("workers[%d].id %q is duplicated", i, w.ID)
		}
		seenIDs[w.ID] = struct{}{}

		parsed, err := url.Parse(w.URL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return fmt.Errorf("workers[%d].url %q must be a valid http or https URL with host", i, w.URL)
		}
	}

	return nil
}

func isNonNegativeFinite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
}
