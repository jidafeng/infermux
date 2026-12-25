package prefix

import (
	"sync"
)

// DriftMode controls how the router detects silent worker-side KV-cache evictions.
const (
	DriftModeOff      = "off"
	DriftModeExplicit = "explicit"
	DriftModeBlackbox = "blackbox"
	DriftModeAuto     = "auto"
)

// DriftObservation captures telemetry from a completed 2xx request for drift analysis.
type DriftObservation struct {
	WorkerID           string
	PromptBytes        int
	PredictedRatio     float64
	InflightAtDispatch int64
	TTFTMs             float64

	// Explicit worker-reported cache hit telemetry (optional; zero/false for black-box workers).
	HasExplicitCache bool
	ActualCachedBytes int
}

// DriftResult describes whether router-worker KV-cache drift was detected.
type DriftResult struct {
	Drifted bool
	Mode    string // "explicit" or "ttft_anomaly"
}

type workerLatencyModel struct {
	warmTTFTMs  float64
	warmSamples int
	coldMsPerKB float64
	coldSamples int
}

// DriftDetector tracks per-worker online TTFT baselines (EWMA) and detects silent
// worker-side KV-cache evictions either via explicit cache-hit headers or via
// black-box TTFT anomaly detection on low-load workers.
type DriftDetector struct {
	mu      sync.Mutex
	mode    string
	workers map[string]*workerLatencyModel
}

// NewDriftDetector creates a DriftDetector using mode ("off", "explicit", "blackbox", or "auto").
func NewDriftDetector(mode string) *DriftDetector {
	if mode == "" {
		mode = DriftModeAuto
	}
	return &DriftDetector{
		mode:    mode,
		workers: make(map[string]*workerLatencyModel),
	}
}

// Mode returns the current drift detection mode.
func (d *DriftDetector) Mode() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.mode
}

// SetMode changes the drift detection mode at runtime.
func (d *DriftDetector) SetMode(mode string) {
	if mode == "" {
		return
	}
	d.mu.Lock()
	d.mode = mode
	d.mu.Unlock()
}

// Reset clears all learned per-worker latency models.
func (d *DriftDetector) Reset() {
	d.mu.Lock()
	d.workers = make(map[string]*workerLatencyModel)
	d.mu.Unlock()
}

// Observe evaluates a completed 2xx request, updates online per-worker EWMA latency
// baselines, and reports whether cache drift was detected.
func (d *DriftDetector) Observe(obs DriftObservation) DriftResult {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.mode == DriftModeOff || obs.WorkerID == "" || obs.PromptBytes <= 0 {
		return DriftResult{}
	}

	// 1. Explicit cache-hit telemetry path (exact ground truth when worker reports it).
	if obs.HasExplicitCache && (d.mode == DriftModeExplicit || d.mode == DriftModeAuto) {
		actualRatio := float64(obs.ActualCachedBytes) / float64(obs.PromptBytes)
		if actualRatio < 0 {
			actualRatio = 0
		}
		if actualRatio > 1 {
			actualRatio = 1
		}
		if obs.PredictedRatio >= 0.50 && (obs.PredictedRatio-actualRatio) >= 0.35 {
			return DriftResult{Drifted: true, Mode: "explicit"}
		}
		// Keep latency model warm too in case mode switches to blackbox later.
		d.updateBaselineLocked(obs)
		return DriftResult{}
	}

	if d.mode == DriftModeExplicit {
		return DriftResult{}
	}

	// 2. Black-box TTFT anomaly path (works with zero worker cooperation).
	m := d.getOrCreateLocked(obs.WorkerID)
	drifted := false

	// Only flag TTFT anomalies when the worker was lightly loaded at dispatch time
	// so GPU queueing delay is not mistaken for a KV-cache eviction.
	const (
		minPromptBytesForAnomaly = 1024
		maxLowLoadInflight       = 2
	)
	if obs.PredictedRatio >= 0.70 &&
		obs.PromptBytes >= minPromptBytesForAnomaly &&
		obs.InflightAtDispatch <= maxLowLoadInflight &&
		m.coldSamples >= 1 &&
		obs.TTFTMs > 0 {

		warmBaseline := m.warmTTFTMs
		if m.warmSamples == 0 {
			// Conservative floor before observing first warm hit.
			warmBaseline = max(15.0, m.coldMsPerKB*0.20)
		}
		promptKB := float64(obs.PromptBytes) / 1024.0
		expectedColdTTFT := warmBaseline + promptKB*m.coldMsPerKB

		// Observed TTFT is far above a warm hit and close to a full cold prefill.
		if obs.TTFTMs > warmBaseline*3.0 && obs.TTFTMs >= expectedColdTTFT*0.55 {
			drifted = true
		}
	}

	if !drifted {
		d.updateBaselineLocked(obs)
	}
	if drifted {
		return DriftResult{Drifted: true, Mode: "ttft_anomaly"}
	}
	return DriftResult{}
}

func (d *DriftDetector) getOrCreateLocked(workerID string) *workerLatencyModel {
	m, ok := d.workers[workerID]
	if !ok {
		m = &workerLatencyModel{}
		d.workers[workerID] = m
	}
	return m
}

func (d *DriftDetector) updateBaselineLocked(obs DriftObservation) {
	// Only learn clean latency baselines when the worker isn't heavily queued.
	if obs.InflightAtDispatch > 2 || obs.TTFTMs <= 0 {
		return
	}

	const ewmaAlpha = 0.25
	m := d.getOrCreateLocked(obs.WorkerID)

	// Learn cold prefill cost (ms/KB) from cold misses on prompts >= 1 KB.
	if obs.PredictedRatio <= 0.10 && obs.PromptBytes >= 1024 {
		kb := float64(obs.PromptBytes) / 1024.0
		msPerKB := obs.TTFTMs / kb
		if m.coldSamples == 0 {
			m.coldMsPerKB = msPerKB
		} else {
			m.coldMsPerKB = ewmaAlpha*msPerKB + (1-ewmaAlpha)*m.coldMsPerKB
		}
		m.coldSamples++
		return
	}

	// Learn warm hit TTFT floor from high-overlap hits.
	if obs.PredictedRatio >= 0.70 {
		if m.warmSamples == 0 {
			m.warmTTFTMs = obs.TTFTMs
		} else {
			m.warmTTFTMs = ewmaAlpha*obs.TTFTMs + (1-ewmaAlpha)*m.warmTTFTMs
		}
		m.warmSamples++
	}
}
