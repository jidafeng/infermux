package resilience

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrQueueFull is returned immediately when both active slots and the wait queue are full.
	ErrQueueFull = errors.New("admission queue is full")
	// ErrQueueTimeout is returned when a queued request waits longer than queue_timeout.
	ErrQueueTimeout = errors.New("timed out waiting in admission queue")
)

// Limiter bounds both active concurrent requests and queued waiting requests.
// Requests that cannot enter the queue or wait past queueTimeout are shed cleanly.
type Limiter struct {
	execSem      chan struct{}
	queueSem     chan struct{}
	queueTimeout time.Duration
	onQueueDepth func(int64)

	inflight   atomic.Int64
	queueDepth atomic.Int64
}

// NewLimiter creates an admission controller with maxConcurrent active slots,
// maxQueue waiting slots, and queueTimeout max wait time.
// onQueueDepth is optional and called whenever the queued count changes.
func NewLimiter(maxConcurrent, maxQueue int, queueTimeout time.Duration, onQueueDepth func(int64)) *Limiter {
	if maxConcurrent <= 0 {
		maxConcurrent = 1
	}
	if maxQueue < 0 {
		maxQueue = 0
	}
	return &Limiter{
		execSem:      make(chan struct{}, maxConcurrent),
		queueSem:     make(chan struct{}, maxQueue),
		queueTimeout: queueTimeout,
		onQueueDepth: onQueueDepth,
	}
}

// Acquire claims an execution slot, queueing up to maxQueue waiters for at most
// queueTimeout. The returned release function is idempotent and must be deferred.
func (l *Limiter) Acquire(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// Fast path: claim an execution slot immediately without queueing.
	select {
	case l.execSem <- struct{}{}:
		return l.makeRelease(), nil
	default:
	}

	// Slow path: try to enter the bounded wait queue.
	select {
	case l.queueSem <- struct{}{}:
	default:
		return nil, ErrQueueFull
	}

	depth := l.queueDepth.Add(1)
	l.notifyQueueDepth(depth)

	defer func() {
		<-l.queueSem
		nextDepth := l.queueDepth.Add(-1)
		l.notifyQueueDepth(nextDepth)
	}()

	var timeoutCh <-chan time.Time
	if l.queueTimeout > 0 {
		timer := time.NewTimer(l.queueTimeout)
		defer timer.Stop()
		timeoutCh = timer.C
	}

	select {
	case l.execSem <- struct{}{}:
		return l.makeRelease(), nil
	case <-timeoutCh:
		return nil, ErrQueueTimeout
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Inflight returns the number of currently executing requests.
func (l *Limiter) Inflight() int64 {
	return l.inflight.Load()
}

// QueueDepth returns the number of requests currently waiting in the queue.
func (l *Limiter) QueueDepth() int64 {
	return l.queueDepth.Load()
}

func (l *Limiter) makeRelease() func() {
	l.inflight.Add(1)
	var once sync.Once
	return func() {
		once.Do(func() {
			l.inflight.Add(-1)
			<-l.execSem
		})
	}
}

func (l *Limiter) notifyQueueDepth(depth int64) {
	if l.onQueueDepth != nil {
		l.onQueueDepth(depth)
	}
}
