package demo

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"time"

	"infermux/internal/config"
	"infermux/internal/mockworker"
	"infermux/internal/prefix"
	"infermux/internal/proxy"
	"infermux/internal/router"
)

// RegisterRoutes attaches /ui, static UI assets, and /api/demo/* endpoints onto mux.
func (c *Controller) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /ui", c.handleUI)
	if sub, err := fs.Sub(uiFS, "ui"); err == nil {
		mux.Handle("GET /ui/", http.StripPrefix("/ui/", http.FileServer(http.FS(sub))))
	}
	mux.HandleFunc("GET /api/demo/state", c.handleState)
	mux.HandleFunc("POST /api/demo/routing", c.handleUpdateRouting)
	mux.HandleFunc("POST /api/demo/workers/add", c.handleAddWorker)
	mux.HandleFunc("POST /api/demo/workers/remove", c.handleRemoveWorker)
	mux.HandleFunc("POST /api/demo/workers/health", c.handleToggleHealth)
	mux.HandleFunc("POST /api/demo/workers/fail-rate", c.handleToggleFailRate)
	mux.HandleFunc("POST /api/demo/workers/wipe-cache", c.handleWipeCache)
	mux.HandleFunc("POST /api/demo/prefix/clear", c.handleClearPrefix)
	mux.HandleFunc("POST /api/demo/stats/reset", c.handleResetStats)
	mux.HandleFunc("POST /api/demo/reset", c.handleResetAll)
}

func (c *Controller) handleUI(w http.ResponseWriter, r *http.Request) {
	data, err := uiFS.ReadFile("ui/index.html")
	if err != nil {
		http.Error(w, "ui asset missing", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (c *Controller) handleState(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	poolWorkers := c.pool.Workers()

	c.mu.Lock()
	driftMode := c.routingCfg.CacheDriftSync
	if c.drift != nil {
		driftMode = c.drift.Mode()
	}
	routing := RoutingView{
		Strategy:          c.routingCfg.Strategy,
		AlphaPrefixWeight: c.routingCfg.AlphaPrefixWeight,
		BetaLoadWeight:    c.routingCfg.BetaLoadWeight,
		MaxLoadSkew:       c.routingCfg.MaxLoadSkew,
		CacheDriftSync:    driftMode,
	}
	managedCopy := c.managedWorkersCopyLocked()
	events := make([]proxy.RequestEvent, len(c.events))
	for i := range c.events {
		events[len(c.events)-1-i] = c.events[i] // newest first
	}
	scorecard := []StrategyStats{
		*c.stats[config.StrategyRoundRobin],
		*c.stats[config.StrategyLeastLoaded],
		*c.stats[config.StrategyPrefixAware],
	}
	totalSheds := c.totalSheds
	driftEvents := c.driftEvents
	driftPruned := c.driftPruned
	c.mu.Unlock()

	workers := make([]WorkerView, 0, len(poolWorkers))
	for _, pw := range poolWorkers {
		view := WorkerView{
			ID:           pw.ID,
			URL:          pw.URL,
			Healthy:      pw.IsHealthy(),
			CircuitState: pw.BreakerState().String(),
			Inflight:     pw.Inflight(),
		}

		var wStats mockworker.WorkerStats
		var haveStats bool
		if lw, ok := managedCopy[pw.ID]; ok {
			view.Managed = true
			wStats = lw.Server.Stats()
			haveStats = true
		} else if fetched, err := c.fetchExternalStats(r.Context(), pw.URL); err == nil {
			wStats = fetched
			haveStats = true
		}
		if haveStats {
			view.Requests = wStats.Requests
			view.CacheHitBytes = wStats.CacheHitBytes
			view.TotalPromptBytes = wStats.TotalPromptBytes
			view.Unhealthy = wStats.Unhealthy
			view.FailRate = wStats.FailRate
			if wStats.TotalPromptBytes > 0 {
				view.CacheHitPct = (float64(wStats.CacheHitBytes) / float64(wStats.TotalPromptBytes)) * 100.0
			}
		}
		workers = append(workers, view)
	}

	admission := AdmissionView{
		MaxConcurrent: c.resilienceCfg.MaxConcurrentRequests,
		MaxQueue:      c.resilienceCfg.MaxQueueSize,
		ShedTotal:     totalSheds,
		DriftEvents:   driftEvents,
		DriftPruned:   driftPruned,
	}
	if c.limiter != nil {
		admission.Inflight = c.limiter.Inflight()
		admission.QueueDepth = c.limiter.QueueDepth()
	}

	var radixSnap prefix.TreeSnapshot
	if c.prefixTree != nil {
		radixSnap = c.prefixTree.Snapshot(now)
	}

	writeJSON(w, http.StatusOK, StateSnapshot{
		Routing:   routing,
		Workers:   workers,
		Admission: admission,
		Radix:     radixSnap,
		Scorecard: scorecard,
		Events:    events,
	})
}

func (c *Controller) handleUpdateRouting(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Strategy          string   `json:"strategy"`
		AlphaPrefixWeight *float64 `json:"alpha_prefix_weight"`
		BetaLoadWeight    *float64 `json:"beta_load_weight"`
		MaxLoadSkew       *int     `json:"max_load_skew"`
		CacheDriftSync    string   `json:"cache_drift_sync"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}

	c.mu.Lock()
	nextCfg := c.routingCfg
	if body.Strategy != "" {
		nextCfg.Strategy = body.Strategy
	}
	if body.AlphaPrefixWeight != nil && *body.AlphaPrefixWeight >= 0 {
		nextCfg.AlphaPrefixWeight = *body.AlphaPrefixWeight
	}
	if body.BetaLoadWeight != nil && *body.BetaLoadWeight >= 0 {
		nextCfg.BetaLoadWeight = *body.BetaLoadWeight
	}
	if body.MaxLoadSkew != nil && *body.MaxLoadSkew >= 0 {
		nextCfg.MaxLoadSkew = *body.MaxLoadSkew
	}
	if body.CacheDriftSync != "" {
		switch body.CacheDriftSync {
		case config.DriftSyncOff, config.DriftSyncExplicit, config.DriftSyncBlackbox, config.DriftSyncAuto:
			nextCfg.CacheDriftSync = body.CacheDriftSync
		default:
			c.mu.Unlock()
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid cache_drift_sync mode"})
			return
		}
	}
	c.mu.Unlock()

	strat, err := router.NewFromConfig(nextCfg, c.prefixTree)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	c.mu.Lock()
	c.routingCfg = nextCfg
	c.mu.Unlock()

	if c.drift != nil && nextCfg.CacheDriftSync != "" {
		c.drift.SetMode(nextCfg.CacheDriftSync)
	}
	c.proxy.SetRouter(strat)
	c.logger.Info("routing configuration updated",
		"strategy", nextCfg.Strategy,
		"alpha", nextCfg.AlphaPrefixWeight,
		"beta", nextCfg.BetaLoadWeight,
		"max_load_skew", nextCfg.MaxLoadSkew,
		"cache_drift_sync", nextCfg.CacheDriftSync,
	)

	writeJSON(w, http.StatusOK, RoutingView{
		Strategy:          nextCfg.Strategy,
		AlphaPrefixWeight: nextCfg.AlphaPrefixWeight,
		BetaLoadWeight:    nextCfg.BetaLoadWeight,
		MaxLoadSkew:       nextCfg.MaxLoadSkew,
		CacheDriftSync:    nextCfg.CacheDriftSync,
	})
}

func (c *Controller) handleAddWorker(w http.ResponseWriter, r *http.Request) {
	view, err := c.AddLocalWorker()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (c *Controller) handleRemoveWorker(w http.ResponseWriter, r *http.Request) {
	id, ok := decodeWorkerID(w, r)
	if !ok {
		return
	}
	if !c.RemoveWorker(r.Context(), id) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "worker not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"removed": id})
}

func (c *Controller) handleToggleHealth(w http.ResponseWriter, r *http.Request) {
	id, ok := decodeWorkerID(w, r)
	if !ok {
		return
	}
	if lw, managed := c.managedWorker(id); managed {
		next := !lw.Server.IsUnhealthy()
		lw.Server.SetUnhealthy(next)
		c.pool.CheckOnce(r.Context())
		writeJSON(w, http.StatusOK, map[string]any{"id": id, "unhealthy": next})
		return
	}
	if c.proxyExternalWorkerAdmin(w, r, id, "/admin/fail") {
		c.pool.CheckOnce(r.Context())
		writeJSON(w, http.StatusOK, map[string]any{"id": id})
	}
}

func (c *Controller) handleToggleFailRate(w http.ResponseWriter, r *http.Request) {
	id, ok := decodeWorkerID(w, r)
	if !ok {
		return
	}
	if lw, managed := c.managedWorker(id); managed {
		next := 1.0
		if lw.Server.FailRate() > 0 {
			next = 0.0
		}
		lw.Server.SetFailRate(next)
		writeJSON(w, http.StatusOK, map[string]any{"id": id, "fail_rate": next})
		return
	}
	if c.proxyExternalWorkerAdmin(w, r, id, "/admin/fail-rate") {
		writeJSON(w, http.StatusOK, map[string]any{"id": id})
	}
}

func (c *Controller) handleWipeCache(w http.ResponseWriter, r *http.Request) {
	id, ok := decodeWorkerID(w, r)
	if !ok {
		return
	}
	if lw, managed := c.managedWorker(id); managed {
		lw.Server.ClearCache()
		writeJSON(w, http.StatusOK, map[string]any{"id": id, "cache_cleared": true})
		return
	}
	if c.proxyExternalWorkerAdmin(w, r, id, "/admin/clear-cache") {
		writeJSON(w, http.StatusOK, map[string]any{"id": id, "cache_cleared": true})
	}
}

func (c *Controller) handleClearPrefix(w http.ResponseWriter, r *http.Request) {
	if c.prefixTree != nil {
		c.prefixTree.Clear()
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "cleared"})
}

func (c *Controller) handleResetStats(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	c.resetCountersLocked()
	c.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}

func (c *Controller) handleResetAll(w http.ResponseWriter, r *http.Request) {
	if c.prefixTree != nil {
		c.prefixTree.Clear()
	}
	if c.drift != nil {
		c.drift.Reset()
	}

	c.mu.Lock()
	c.resetCountersLocked()
	managedCopy := c.managedWorkersCopyLocked()
	c.mu.Unlock()

	for _, pw := range c.pool.Workers() {
		if lw, ok := managedCopy[pw.ID]; ok {
			lw.Server.Reset()
		} else {
			_ = c.postExternalAdmin(r.Context(), pw.URL, "/admin/reset")
		}
	}

	c.pool.ResetBreakers()
	c.pool.CheckOnce(r.Context())
	writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
}

func (c *Controller) proxyExternalWorkerAdmin(w http.ResponseWriter, r *http.Request, id, path string) bool {
	pw := c.pool.GetWorker(id)
	if pw == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "worker not found"})
		return false
	}
	if err := c.postExternalAdmin(r.Context(), pw.URL, path); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return false
	}
	return true
}

func (c *Controller) postExternalAdmin(ctx context.Context, baseURL, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+path, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return nil
}

func (c *Controller) fetchExternalStats(ctx context.Context, baseURL string) (mockworker.WorkerStats, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/stats", nil)
	if err != nil {
		return mockworker.WorkerStats{}, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return mockworker.WorkerStats{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return mockworker.WorkerStats{}, fmt.Errorf("stats status %d", resp.StatusCode)
	}
	var st mockworker.WorkerStats
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return mockworker.WorkerStats{}, err
	}
	return st, nil
}

func decodeWorkerID(w http.ResponseWriter, r *http.Request) (string, bool) {
	var body struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body); err != nil || body.ID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "worker id is required"})
		return "", false
	}
	return body.ID, true
}

func writeJSON(w http.ResponseWriter, statusCode int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(v)
}
