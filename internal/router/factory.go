package router

import (
	"fmt"

	"infermux/internal/config"
	"infermux/internal/prefix"
)

// NewFromConfig builds the routing strategy selected in cfg.Strategy.
func NewFromConfig(cfg config.RoutingConfig, index *prefix.Tree) (Router, error) {
	switch cfg.Strategy {
	case config.StrategyRoundRobin:
		return NewRoundRobin(), nil
	case config.StrategyLeastLoaded:
		return NewLeastLoaded(), nil
	case config.StrategyPrefixAware:
		return NewPrefixAware(cfg, index), nil
	default:
		return nil, fmt.Errorf("unknown routing strategy %q", cfg.Strategy)
	}
}
