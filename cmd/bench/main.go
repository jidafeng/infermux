package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"infermux/internal/api"
)

type benchConfig struct {
	URL            string
	WorkerStatsRaw string
	StrategyLabel  string
	Requests       int
	Concurrency    int
	Tenants        int
	MaxTokens      int
	Seed           uint64
	ChaosKillURL   string
	OutJSON        string
	OutCSV         string
}

type workerStats struct {
	WorkerID         string `json:"worker_id"`
	Requests         int64  `json:"requests"`
	CacheHitBytes    int64  `json:"cache_hit_bytes"`
	TotalPromptBytes int64  `json:"total_prompt_bytes"`
}

type requestSample struct {
	statusCode       int
	ttftMs           float64
	tpotMs           float64
	hasTPOT          bool
	prefixMatchRatio float64
	strategy         string
	err              error
}

func main() {
	var cfg benchConfig
	flag.StringVar(&cfg.URL, "url", "http://127.0.0.1:8080", "infermux router base URL")
	flag.StringVar(&cfg.WorkerStatsRaw, "worker-stats", "", "comma-separated worker /stats URLs")
	flag.StringVar(&cfg.StrategyLabel, "strategy", "", "optional label for the strategy column in reports")
	flag.IntVar(&cfg.Requests, "requests", 600, "total number of requests to send")
	flag.IntVar(&cfg.Concurrency, "concurrency", 24, "number of concurrent worker goroutines")
	flag.IntVar(&cfg.Tenants, "tenants", 12, "number of simulated multi-tenant system prompts")
	flag.IntVar(&cfg.MaxTokens, "max-tokens", 16, "max output tokens per streaming request")
	flag.Uint64Var(&cfg.Seed, "seed", 42, "deterministic RNG seed for reproducible workloads")
	flag.StringVar(&cfg.ChaosKillURL, "chaos-kill-url", "", "optional POST URL triggered halfway through the run (e.g. http://127.0.0.1:9002/admin/fail)")
	flag.StringVar(&cfg.OutJSON, "out-json", "", "optional file path to write JSON summary")
	flag.StringVar(&cfg.OutCSV, "out-csv", "", "optional file path to write/append CSV summary row")
	flag.Parse()

	summary, err := runBenchmark(context.Background(), cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Println(formatMarkdownTable([]Summary{summary}))

	if cfg.OutJSON != "" {
		if err := writeJSONSummary(cfg.OutJSON, summary); err != nil {
			fmt.Fprintf(os.Stderr, "write json summary: %v\n", err)
			os.Exit(1)
		}
	}
	if cfg.OutCSV != "" {
		if err := appendCSVSummary(cfg.OutCSV, summary); err != nil {
			fmt.Fprintf(os.Stderr, "write csv summary: %v\n", err)
			os.Exit(1)
		}
	}
}

func runBenchmark(ctx context.Context, cfg benchConfig) (Summary, error) {
	if cfg.Requests <= 0 {
		return Summary{}, fmt.Errorf("requests must be positive")
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.Tenants <= 0 {
		cfg.Tenants = 1
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = 16
	}

	baseURL := strings.TrimRight(cfg.URL, "/")
	workerStatURLs := parseCSVList(cfg.WorkerStatsRaw)

	client := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        cfg.Concurrency * 2,
			MaxIdleConnsPerHost: cfg.Concurrency * 2,
			IdleConnTimeout:     60 * time.Second,
			DisableCompression:  true,
		},
	}

	beforeHit, beforeTotal := scrapeWorkerStats(ctx, client, workerStatURLs)

	prompts := buildWorkload(cfg.Seed, cfg.Requests, cfg.Tenants)
	jobs := make(chan string, cfg.Requests)
	for _, p := range prompts {
		jobs <- p
	}
	close(jobs)

	samples := make([]requestSample, 0, cfg.Requests)
	var samplesMu sync.Mutex

	var completed atomic.Int64
	var chaosOnce sync.Once
	var chaosTriggered atomic.Bool
	chaosAt := max(int64(1), int64(cfg.Requests/2))

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < cfg.Concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for prompt := range jobs {
				sample := sendStreamingRequest(ctx, client, baseURL+"/v1/completions", prompt, cfg.MaxTokens)

				samplesMu.Lock()
				samples = append(samples, sample)
				samplesMu.Unlock()

				if cfg.ChaosKillURL != "" && completed.Add(1) >= chaosAt {
					chaosOnce.Do(func() {
						if triggerChaos(ctx, client, cfg.ChaosKillURL) {
							chaosTriggered.Store(true)
						}
					})
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	afterHit, afterTotal := scrapeWorkerStats(ctx, client, workerStatURLs)
	var cacheHitPct float64
	if deltaTotal := afterTotal - beforeTotal; deltaTotal > 0 {
		cacheHitPct = (float64(afterHit-beforeHit) / float64(deltaTotal)) * 100.0
	}

	return summarize(cfg, samples, elapsed, cacheHitPct, chaosTriggered.Load()), nil
}

func sendStreamingRequest(ctx context.Context, client *http.Client, endpoint, prompt string, maxTokens int) requestSample {
	payload, err := json.Marshal(api.CompletionRequest{
		Model:     "bench-model",
		Prompt:    prompt,
		MaxTokens: maxTokens,
		Stream:    true,
	})
	if err != nil {
		return requestSample{err: err}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return requestSample{err: err}
	}
	req.Header.Set("Content-Type", "application/json")

	start := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return requestSample{err: err}
	}
	defer resp.Body.Close()

	sample := requestSample{
		statusCode: resp.StatusCode,
		strategy:   resp.Header.Get("X-Infermux-Strategy"),
	}
	if ratioStr := resp.Header.Get("X-Infermux-Prefix-Match-Ratio"); ratioStr != "" {
		if r, parseErr := strconv.ParseFloat(ratioStr, 64); parseErr == nil {
			sample.prefixMatchRatio = r
		}
	}

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return sample
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 16*1024), 256*1024)

	var firstTokenAt, lastTokenAt time.Time
	tokenChunks := 0

	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		if strings.TrimSpace(strings.TrimPrefix(line, "data: ")) == "[DONE]" {
			break
		}
		now := time.Now()
		if tokenChunks == 0 {
			sample.ttftMs = float64(now.Sub(start).Microseconds()) / 1000.0
			firstTokenAt = now
		}
		lastTokenAt = now
		tokenChunks++
	}
	if err := scanner.Err(); err != nil {
		sample.err = err
		return sample
	}
	if tokenChunks == 0 {
		sample.ttftMs = float64(time.Since(start).Microseconds()) / 1000.0
	}
	if tokenChunks > 1 {
		sample.tpotMs = float64(lastTokenAt.Sub(firstTokenAt).Microseconds()) / 1000.0 / float64(tokenChunks-1)
		sample.hasTPOT = true
	}

	return sample
}

func triggerChaos(ctx context.Context, client *http.Client, killURL string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, killURL, nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}

func scrapeWorkerStats(ctx context.Context, client *http.Client, urls []string) (hitBytes, totalBytes int64) {
	for _, u := range urls {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			continue
		}
		resp, err := client.Do(req)
		if err != nil {
			continue
		}
		var st workerStats
		if resp.StatusCode == http.StatusOK && json.NewDecoder(resp.Body).Decode(&st) == nil {
			hitBytes += st.CacheHitBytes
			totalBytes += st.TotalPromptBytes
		}
		resp.Body.Close()
	}
	return hitBytes, totalBytes
}

func parseCSVList(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
