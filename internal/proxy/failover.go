package proxy

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"infermux/internal/pool"
	"infermux/internal/prefix"
	"infermux/internal/router"
)

type attemptResult struct {
	statusCode   int
	ttftMs       float64
	driftMode    string
	driftPruned  int
	retryReason  string
	streamFailed bool
}

// DispatchWithRetry routes a request to a healthy worker and retries pre-first-byte
// failures (connection errors or HTTP 5xx) on different workers up to h.maxRetries times.
// Once the first byte has been flushed to w (firstByteSent == true), retries are never attempted.
func (h *Handler) DispatchWithRetry(w http.ResponseWriter, r *http.Request, strat router.Router, body []byte, prompt string, start time.Time) {
	strategy := strat.Name()
	tried := make(map[string]bool)
	firstByteSent := false
	retries := 0

	var lastWorkerID string
	var lastErrMsg string

	for attempt := 0; attempt <= h.maxRetries; attempt++ {
		if r.Context().Err() != nil {
			h.metrics.RequestsTotal.WithLabelValues(strategy, workerLabel(lastWorkerID), "499").Inc()
			return
		}

		decision, err := h.selectEligibleWorker(r, strat, prompt, tried)
		if err != nil {
			if attempt == 0 {
				h.failRequest(w, strategy, "none", http.StatusServiceUnavailable, "no healthy workers available", prompt, start, retries)
				return
			}
			msg := lastErrMsg
			if msg == "" {
				msg = "all candidate workers failed"
			}
			h.failRequest(w, strategy, workerLabel(lastWorkerID), http.StatusBadGateway, msg, prompt, start, retries)
			return
		}

		worker := decision.Worker
		tried[worker.ID] = true
		lastWorkerID = worker.ID

		res := h.tryWorker(w, r, strat, worker, decision, body, prompt, start, &firstByteSent)
		if res.retryReason == "" {
			h.recordCompletedAttempt(r, strategy, worker.ID, decision.PrefixMatchRatio, prompt, start, retries, res)
			return
		}

		// Never retry once any response byte has been flushed to the client.
		if firstByteSent {
			return
		}

		lastErrMsg = "upstream worker request failed"
		if attempt < h.maxRetries {
			retries++
			h.metrics.RetriesTotal.WithLabelValues(res.retryReason).Inc()
			h.logger.Warn("retrying request on another worker",
				"failed_worker", worker.ID,
				"reason", res.retryReason,
				"attempt", attempt+1,
				"max_retries", h.maxRetries,
			)
			continue
		}

		h.failRequest(w, strategy, worker.ID, http.StatusBadGateway, lastErrMsg, prompt, start, retries)
		return
	}
}

func (h *Handler) failRequest(w http.ResponseWriter, strategy, workerID string, statusCode int, msg, prompt string, start time.Time, retries int) {
	writeError(w, statusCode, msg, "server_error")
	h.metrics.RequestsTotal.WithLabelValues(strategy, workerID, strconv.Itoa(statusCode)).Inc()
	h.emitEvent(RequestEvent{
		Timestamp:     time.Now(),
		Strategy:      strategy,
		WorkerID:      workerID,
		StatusCode:    statusCode,
		DurationMs:    elapsedMs(start),
		Retries:       retries,
		PromptSnippet: promptSnippet(prompt),
	})
}

func (h *Handler) recordCompletedAttempt(r *http.Request, strategy, workerID string, matchRatio float64, prompt string, start time.Time, retries int, res attemptResult) {
	if res.statusCode > 0 {
		durSec := time.Since(start).Seconds()
		h.metrics.RequestDurationSeconds.WithLabelValues(strategy).Observe(durSec)
		h.metrics.PrefixMatchRatio.WithLabelValues(strategy).Observe(matchRatio)
		h.metrics.RequestsTotal.WithLabelValues(strategy, workerID, strconv.Itoa(res.statusCode)).Inc()
		h.emitEvent(RequestEvent{
			Timestamp:        time.Now(),
			Strategy:         strategy,
			WorkerID:         workerID,
			StatusCode:       res.statusCode,
			PrefixMatchRatio: matchRatio,
			TTFTMs:           res.ttftMs,
			DurationMs:       durSec * 1000.0,
			Retries:          retries,
			PromptSnippet:    promptSnippet(prompt),
			DriftMode:        res.driftMode,
			DriftPruned:      res.driftPruned,
		})
		return
	}
	if res.streamFailed && r.Context().Err() != nil {
		h.metrics.RequestsTotal.WithLabelValues(strategy, workerID, "499").Inc()
	}
}

func (h *Handler) selectEligibleWorker(r *http.Request, strat router.Router, prompt string, tried map[string]bool) (router.Decision, error) {
	for {
		healthy := h.pool.HealthyWorkers()
		candidates := make([]*pool.Worker, 0, len(healthy))
		for _, w := range healthy {
			if !tried[w.ID] {
				candidates = append(candidates, w)
			}
		}
		if len(candidates) == 0 {
			return router.Decision{}, router.ErrNoHealthyWorkers
		}

		decision, err := strat.Select(r.Context(), router.RouteRequest{Prompt: prompt}, candidates)
		if err != nil {
			return router.Decision{}, err
		}

		// Verify the chosen worker's circuit breaker allows this request (e.g., Half-Open probe limit).
		if decision.Worker.Breaker() != nil && !decision.Worker.Breaker().Allow() {
			tried[decision.Worker.ID] = true
			continue
		}

		return decision, nil
	}
}

// tryWorker sends one request attempt to worker. It returns a non-empty retryReason only
// when the attempt failed BEFORE any response headers or bytes were written to w.
func (h *Handler) tryWorker(
	w http.ResponseWriter,
	r *http.Request,
	strat router.Router,
	worker *pool.Worker,
	decision router.Decision,
	body []byte,
	prompt string,
	start time.Time,
	firstByteSent *bool,
) attemptResult {
	strategy := strat.Name()

	inflight := worker.IncInflight()
	h.metrics.WorkerInflight.WithLabelValues(worker.ID).Set(float64(inflight))
	defer func() {
		remaining := worker.DecInflight()
		h.metrics.WorkerInflight.WithLabelValues(worker.ID).Set(float64(remaining))
	}()

	upReq, err := buildUpstreamRequest(r, worker.URL+r.URL.Path, body)
	if err != nil {
		recordWorkerFailure(worker)
		return attemptResult{retryReason: "request_error"}
	}

	resp, err := h.client.Do(upReq)
	if err != nil {
		if r.Context().Err() != nil {
			// Client disconnected before upstream replied; do not retry or penalize worker.
			return attemptResult{streamFailed: true}
		}
		h.logger.Warn("upstream request failed", "worker_id", worker.ID, "error", err)
		recordWorkerFailure(worker)
		return attemptResult{retryReason: "connection_error"}
	}
	defer resp.Body.Close()

	// Pre-first-byte 5xx from upstream: drain/close body and retry another worker.
	if resp.StatusCode >= http.StatusInternalServerError {
		_, _ = io.Copy(io.Discard, resp.Body)
		recordWorkerFailure(worker)
		return attemptResult{retryReason: "upstream_5xx"}
	}

	res := attemptResult{statusCode: resp.StatusCode}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 && h.prefixIndex != nil && prompt != "" {
		res.driftMode, res.driftPruned = h.reconcilePrefixCache(worker.ID, decision, resp.Header, prompt, inflight, start)
	}

	copyResponseHeaders(w.Header(), resp.Header)
	w.Header().Set(HeaderWorker, worker.ID)
	w.Header().Set(HeaderStrategy, strategy)
	w.Header().Set(HeaderPrefixMatchRatio, fmt.Sprintf("%.2f", decision.PrefixMatchRatio))
	if res.driftMode != "" {
		w.Header().Set(HeaderCacheDrift, res.driftMode)
	}
	w.WriteHeader(resp.StatusCode)

	streamErr := CopyStream(r.Context(), w, resp.Body, func() {
		*firstByteSent = true
		elapsed := time.Since(start)
		res.ttftMs = float64(elapsed.Microseconds()) / 1000.0
		h.metrics.TTFTSeconds.WithLabelValues(strategy).Observe(elapsed.Seconds())
	})
	if streamErr != nil {
		if r.Context().Err() == nil {
			h.logger.Warn("mid-stream copy error (not retrying after headers sent)",
				"worker_id", worker.ID,
				"first_byte_sent", *firstByteSent,
				"error", streamErr,
			)
			recordWorkerFailure(worker)
		}
		res.streamFailed = true
		return res
	}

	if worker.Breaker() != nil {
		worker.Breaker().RecordSuccess()
	}
	return res
}

func (h *Handler) reconcilePrefixCache(
	workerID string,
	decision router.Decision,
	respHeader http.Header,
	prompt string,
	inflightAtDispatch int64,
	start time.Time,
) (driftMode string, driftPruned int) {
	if h.drift != nil {
		prefillMs := elapsedMs(start)
		hasExplicit := false
		actualCached := 0
		if rawCached := respHeader.Get("X-Worker-Cached-Bytes"); rawCached != "" {
			if parsed, err := strconv.Atoi(rawCached); err == nil {
				hasExplicit = true
				actualCached = parsed
			}
		}

		driftRes := h.drift.Observe(prefix.DriftObservation{
			WorkerID:           workerID,
			PromptBytes:        len(prompt),
			PredictedRatio:     decision.PrefixMatchRatio,
			InflightAtDispatch: inflightAtDispatch,
			TTFTMs:             prefillMs,
			HasExplicitCache:   hasExplicit,
			ActualCachedBytes:  actualCached,
		})
		if driftRes.Drifted {
			cutoff := decision.MatchedLastSeen
			if cutoff.IsZero() {
				cutoff = start
			}
			driftMode = driftRes.Mode
			driftPruned = h.prefixIndex.EvictWorkerOlderThan(workerID, cutoff)
			h.metrics.CacheDriftEventsTotal.WithLabelValues(workerID, driftMode).Inc()
			if driftPruned > 0 {
				h.metrics.CacheDriftPrunedTotal.WithLabelValues(workerID).Add(float64(driftPruned))
			}
			h.logger.Info("cache drift detected; pruned stale radix entries",
				"worker_id", workerID,
				"mode", driftMode,
				"pruned_entries", driftPruned,
				"predicted_ratio", decision.PrefixMatchRatio,
				"prefill_ms", prefillMs,
			)
		}
	}

	chunks := prefix.ChunkPrompt(prompt, h.chunkSize)
	h.prefixIndex.InsertWithPreview(chunks, prompt, h.chunkSize, workerID, time.Now())
	return driftMode, driftPruned
}

func buildUpstreamRequest(r *http.Request, upstreamURL string, body []byte) (*http.Request, error) {
	upReq, err := http.NewRequestWithContext(r.Context(), r.Method, upstreamURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		upReq.Header.Set("Content-Type", ct)
	} else {
		upReq.Header.Set("Content-Type", "application/json")
	}
	if accept := r.Header.Get("Accept"); accept != "" {
		upReq.Header.Set("Accept", accept)
	}
	return upReq, nil
}

func recordWorkerFailure(w *pool.Worker) {
	if w.Breaker() != nil {
		w.Breaker().RecordFailure()
	}
}

func elapsedMs(start time.Time) float64 {
	return float64(time.Since(start).Microseconds()) / 1000.0
}

func workerLabel(workerID string) string {
	if workerID == "" {
		return "none"
	}
	return workerID
}
