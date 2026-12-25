package router

import (
	"context"
	"math"
	"math/rand/v2"
	"time"

	"infermux/internal/config"
	"infermux/internal/pool"
	"infermux/internal/prefix"
)

// PrefixAware routes requests by combining KV-cache prefix overlap with normalized
// worker load, guarded by a max_load_skew hot-spot threshold.
type PrefixAware struct {
	index       *prefix.Tree
	alpha       float64
	beta        float64
	maxLoadSkew int64
	chunkSize   int
	nowFn       func() time.Time
}

// NewPrefixAware constructs a PrefixAware strategy backed by index.
func NewPrefixAware(cfg config.RoutingConfig, index *prefix.Tree) *PrefixAware {
	chunkSize := cfg.ChunkSizeBytes
	if chunkSize <= 0 {
		chunkSize = prefix.DefaultChunkSize
	}
	return &PrefixAware{
		index:       index,
		alpha:       cfg.AlphaPrefixWeight,
		beta:        cfg.BetaLoadWeight,
		maxLoadSkew: int64(cfg.MaxLoadSkew),
		chunkSize:   chunkSize,
		nowFn:       time.Now,
	}
}

// Name returns the strategy name used in metrics and debug headers.
func (p *PrefixAware) Name() string {
	return config.StrategyPrefixAware
}

// Select scores healthy workers using:
//
//	score_w = alpha * overlapRatio_w - beta * (inflight_w / max(1, maxInflight))
//
// Workers whose inflight count exceeds minInflight + maxLoadSkew are excluded to
// prevent hot-spotting a single worker on popular prefixes.
func (p *PrefixAware) Select(ctx context.Context, req RouteRequest, workers []*pool.Worker) (Decision, error) {
	if len(workers) == 0 {
		return Decision{}, ErrNoHealthyWorkers
	}

	var match prefix.MatchResult
	if p.index != nil && req.Prompt != "" {
		chunks := prefix.ChunkPrompt(req.Prompt, p.chunkSize)
		match = p.index.Match(chunks, p.nowFn())
	}

	// Snapshot each worker's inflight count once so min/max/scoring are consistent.
	loads := make([]int64, len(workers))
	minInflight := workers[0].Inflight()
	maxInflight := minInflight
	for i, w := range workers {
		load := w.Inflight()
		loads[i] = load
		if load < minInflight {
			minInflight = load
		}
		if load > maxInflight {
			maxInflight = load
		}
	}

	loadDenom := float64(max(int64(1), maxInflight))
	skewLimit := minInflight + p.maxLoadSkew

	type candidate struct {
		worker  *pool.Worker
		overlap float64
	}

	bestScore := math.Inf(-1)
	var tied []candidate

	for i, w := range workers {
		// Hot-spot guard: skip workers significantly busier than the least loaded worker.
		if loads[i] > skewLimit {
			continue
		}

		overlap := match.OverlapRatio(w.ID)
		normLoad := float64(loads[i]) / loadDenom
		score := p.alpha*overlap - p.beta*normLoad

		const eps = 1e-9
		if score > bestScore+eps {
			bestScore = score
			tied = tied[:0]
			tied = append(tied, candidate{worker: w, overlap: overlap})
		} else if math.Abs(score-bestScore) <= eps {
			tied = append(tied, candidate{worker: w, overlap: overlap})
		}
	}

	chosen := tied[0]
	if len(tied) > 1 {
		chosen = tied[rand.IntN(len(tied))]
	}

	return Decision{
		Worker:           chosen.worker,
		PrefixMatchRatio: chosen.overlap,
		MatchedLastSeen:  match.WorkerLastSeen[chosen.worker.ID],
	}, nil
}

// Record stores prompt in the prefix index for workerID after dispatch succeeds.
func (p *PrefixAware) Record(prompt, workerID string) {
	if p.index == nil || prompt == "" || workerID == "" {
		return
	}
	chunks := prefix.ChunkPrompt(prompt, p.chunkSize)
	p.index.Insert(chunks, workerID, p.nowFn())
}
