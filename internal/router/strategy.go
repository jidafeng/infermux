package router

import (
	"context"
	"errors"
	"time"

	"infermux/internal/pool"
)

// ErrNoHealthyWorkers is returned when no healthy workers are available to route to.
var ErrNoHealthyWorkers = errors.New("no healthy workers available")

// RouteRequest holds request fields needed by routing strategies.
type RouteRequest struct {
	Prompt string
}

// Decision is the worker selected by a Router along with its matched prefix ratio [0, 1].
type Decision struct {
	Worker           *pool.Worker
	PrefixMatchRatio float64
	MatchedLastSeen  time.Time
}

// Router chooses an upstream worker for an incoming inference request.
type Router interface {
	Name() string
	Select(ctx context.Context, req RouteRequest, workers []*pool.Worker) (Decision, error)
}
