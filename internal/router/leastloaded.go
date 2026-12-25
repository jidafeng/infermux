package router

import (
	"context"
	"math/rand/v2"

	"infermux/internal/config"
	"infermux/internal/pool"
)

// LeastLoaded routes each request to the healthy worker with the fewest active
// in-flight requests, breaking ties randomly to avoid herd bias.
type LeastLoaded struct{}

// NewLeastLoaded creates a LeastLoaded routing strategy.
func NewLeastLoaded() *LeastLoaded {
	return &LeastLoaded{}
}

// Name returns the strategy name used in metrics and debug headers.
func (l *LeastLoaded) Name() string {
	return config.StrategyLeastLoaded
}

// Select picks a healthy worker with the lowest Inflight count.
func (l *LeastLoaded) Select(ctx context.Context, req RouteRequest, workers []*pool.Worker) (Decision, error) {
	if len(workers) == 0 {
		return Decision{}, ErrNoHealthyWorkers
	}

	minInflight := workers[0].Inflight()
	tied := make([]*pool.Worker, 0, len(workers))

	for _, w := range workers {
		load := w.Inflight()
		if load < minInflight {
			minInflight = load
			tied = tied[:0]
			tied = append(tied, w)
		} else if load == minInflight {
			tied = append(tied, w)
		}
	}

	chosen := tied[0]
	if len(tied) > 1 {
		chosen = tied[rand.IntN(len(tied))]
	}

	return Decision{
		Worker:           chosen,
		PrefixMatchRatio: 0,
	}, nil
}
