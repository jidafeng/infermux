package router

import (
	"context"
	"sync/atomic"

	"infermux/internal/config"
	"infermux/internal/pool"
)

// RoundRobin selects healthy workers in cyclic order using a lock-free atomic counter.
type RoundRobin struct {
	counter atomic.Uint64
}

// NewRoundRobin creates a new RoundRobin routing strategy.
func NewRoundRobin() *RoundRobin {
	return &RoundRobin{}
}

// Name returns the strategy name for metrics and debug headers.
func (r *RoundRobin) Name() string {
	return config.StrategyRoundRobin
}

// Select picks the next worker in round-robin order using a lock-free atomic counter.
func (r *RoundRobin) Select(ctx context.Context, req RouteRequest, workers []*pool.Worker) (Decision, error) {
	if len(workers) == 0 {
		return Decision{}, ErrNoHealthyWorkers
	}

	idx := (r.counter.Add(1) - 1) % uint64(len(workers))
	return Decision{
		Worker:           workers[idx],
		PrefixMatchRatio: 0,
	}, nil
}
