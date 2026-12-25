package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Summary holds aggregated benchmark metrics for one run.
type Summary struct {
	Strategy             string  `json:"strategy"`
	Requests             int     `json:"requests"`
	Concurrency          int     `json:"concurrency"`
	Tenants              int     `json:"tenants"`
	Seed                 uint64  `json:"seed"`
	DurationSec          float64 `json:"duration_sec"`
	ThroughputRPS        float64 `json:"throughput_rps"`
	TTFTP50Ms            float64 `json:"ttft_p50_ms"`
	TTFTP95Ms            float64 `json:"ttft_p95_ms"`
	TTFTP99Ms            float64 `json:"ttft_p99_ms"`
	TPOTP50Ms            float64 `json:"tpot_p50_ms"`
	TPOTP95Ms            float64 `json:"tpot_p95_ms"`
	MeanPrefixMatchRatio float64 `json:"mean_prefix_match_ratio"`
	WorkerCacheHitPct    float64 `json:"worker_cache_hit_pct"`
	SuccessCount         int     `json:"success_count"`
	SuccessRatePct       float64 `json:"success_rate_pct"`
	Shed503Count         int     `json:"shed_503_count"`
	ErrorCount           int     `json:"error_count"`
	ChaosTriggered       bool    `json:"chaos_triggered"`
}

func summarize(cfg benchConfig, samples []requestSample, elapsed time.Duration, cacheHitPct float64, chaosTriggered bool) Summary {
	ttfts := make([]float64, 0, len(samples))
	tpots := make([]float64, 0, len(samples))

	var matchSum float64
	var successCount, shedCount, errCount int
	detectedStrategy := cfg.StrategyLabel

	for _, s := range samples {
		if detectedStrategy == "" && s.strategy != "" {
			detectedStrategy = s.strategy
		}
		if s.err != nil {
			errCount++
			continue
		}
		if s.statusCode == http.StatusServiceUnavailable {
			shedCount++
			continue
		}
		if s.statusCode != http.StatusOK {
			errCount++
			continue
		}

		successCount++
		ttfts = append(ttfts, s.ttftMs)
		if s.hasTPOT {
			tpots = append(tpots, s.tpotMs)
		}
		matchSum += s.prefixMatchRatio
	}

	if detectedStrategy == "" {
		detectedStrategy = "unknown"
	}

	durSec := elapsed.Seconds()
	var throughput float64
	if durSec > 0 {
		throughput = float64(successCount) / durSec
	}

	var meanMatch float64
	if successCount > 0 {
		meanMatch = matchSum / float64(successCount)
	}

	var successRate float64
	if len(samples) > 0 {
		successRate = (float64(successCount) / float64(len(samples))) * 100.0
	}

	sort.Float64s(ttfts)
	sort.Float64s(tpots)

	return Summary{
		Strategy:             detectedStrategy,
		Requests:             len(samples),
		Concurrency:          cfg.Concurrency,
		Tenants:              cfg.Tenants,
		Seed:                 cfg.Seed,
		DurationSec:          durSec,
		ThroughputRPS:        throughput,
		TTFTP50Ms:            percentile(ttfts, 50),
		TTFTP95Ms:            percentile(ttfts, 95),
		TTFTP99Ms:            percentile(ttfts, 99),
		TPOTP50Ms:            percentile(tpots, 50),
		TPOTP95Ms:            percentile(tpots, 95),
		MeanPrefixMatchRatio: meanMatch,
		WorkerCacheHitPct:    cacheHitPct,
		SuccessCount:         successCount,
		SuccessRatePct:       successRate,
		Shed503Count:         shedCount,
		ErrorCount:           errCount,
		ChaosTriggered:       chaosTriggered,
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}
	idx := int(math.Ceil((p/100.0)*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func formatMarkdownTable(rows []Summary) string {
	var b strings.Builder
	b.WriteString("| Strategy | TTFT p50 (ms) | TTFT p95 (ms) | TTFT p99 (ms) | TPOT p50 (ms) | TPOT p95 (ms) | Throughput (req/s) | Mean Prefix Match | Worker Cache Hit % | Success % | 503 Shed |\n")
	b.WriteString("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, r := range rows {
		fmt.Fprintf(&b, "| %s | %.1f | %.1f | %.1f | %.1f | %.1f | %.1f | %.2f | %.1f%% | %.1f%% | %d |\n",
			r.Strategy,
			r.TTFTP50Ms,
			r.TTFTP95Ms,
			r.TTFTP99Ms,
			r.TPOTP50Ms,
			r.TPOTP95Ms,
			r.ThroughputRPS,
			r.MeanPrefixMatchRatio,
			r.WorkerCacheHitPct,
			r.SuccessRatePct,
			r.Shed503Count,
		)
	}
	return strings.TrimRight(b.String(), "\n")
}

func writeJSONSummary(path string, s Summary) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

func appendCSVSummary(path string, s Summary) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	_, statErr := os.Stat(path)
	writeHeader := os.IsNotExist(statErr)

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	if writeHeader {
		if err := w.Write([]string{
			"strategy", "requests", "concurrency", "tenants", "seed",
			"ttft_p50_ms", "ttft_p95_ms", "ttft_p99_ms",
			"tpot_p50_ms", "tpot_p95_ms", "throughput_rps",
			"mean_prefix_match_ratio", "worker_cache_hit_pct",
			"success_rate_pct", "shed_503_count",
		}); err != nil {
			return err
		}
	}
	if err := w.Write([]string{
		s.Strategy,
		strconv.Itoa(s.Requests),
		strconv.Itoa(s.Concurrency),
		strconv.Itoa(s.Tenants),
		strconv.FormatUint(s.Seed, 10),
		fmt.Sprintf("%.2f", s.TTFTP50Ms),
		fmt.Sprintf("%.2f", s.TTFTP95Ms),
		fmt.Sprintf("%.2f", s.TTFTP99Ms),
		fmt.Sprintf("%.2f", s.TPOTP50Ms),
		fmt.Sprintf("%.2f", s.TPOTP95Ms),
		fmt.Sprintf("%.2f", s.ThroughputRPS),
		fmt.Sprintf("%.4f", s.MeanPrefixMatchRatio),
		fmt.Sprintf("%.2f", s.WorkerCacheHitPct),
		fmt.Sprintf("%.2f", s.SuccessRatePct),
		strconv.Itoa(s.Shed503Count),
	}); err != nil {
		return err
	}
	w.Flush()
	return w.Error()
}
