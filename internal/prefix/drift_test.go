package prefix

import (
	"strings"
	"testing"
	"time"
)

func TestRadixEvictWorkerOlderThan(t *testing.T) {
	tree := NewTree(100, 5*time.Minute)
	t0 := time.Now()

	p1 := ChunkPrompt(strings.Repeat("A", 128), 32)
	p2 := ChunkPrompt(strings.Repeat("B", 128), 32)
	p3 := ChunkPrompt(strings.Repeat("C", 128), 32)

	// worker-1 caches p1 at t0, p2 at t0+1s, p3 at t0+5s.
	tree.Insert(p1, "worker-1", t0)
	tree.Insert(p2, "worker-1", t0.Add(1*time.Second))
	tree.Insert(p3, "worker-1", t0.Add(5*time.Second))
	// worker-2 also holds p1 at t0 (must NOT be touched).
	tree.Insert(p1, "worker-2", t0)

	// Match records WorkerLastSeen for cutoff calculation.
	match := tree.Match(p2, t0.Add(6*time.Second))
	cutoff, ok := match.WorkerLastSeen["worker-1"]
	if !ok || !cutoff.Equal(t0.Add(1*time.Second)) {
		t.Fatalf("WorkerLastSeen[worker-1] = %v (ok=%v), want t0+1s", cutoff, ok)
	}

	// Evict all worker-1 entries <= t0+1s -> removes p1 and p2 on worker-1, preserves p3 on worker-1 and p1 on worker-2.
	pruned := tree.EvictWorkerOlderThan("worker-1", cutoff)
	if pruned != 2 {
		t.Fatalf("EvictWorkerOlderThan pruned %d entries, want 2", pruned)
	}

	if res := tree.Match(p1, t0.Add(6*time.Second)); len(res.CandidateWorkers) != 1 || res.CandidateWorkers[0] != "worker-2" {
		t.Errorf("p1 candidates after prune = %v, want [worker-2]", res.CandidateWorkers)
	}
	if res := tree.Match(p2, t0.Add(6*time.Second)); res.MatchedChunks != 0 {
		t.Errorf("p2 should be pruned from worker-1, got %+v", res)
	}
	if res := tree.Match(p3, t0.Add(6*time.Second)); len(res.CandidateWorkers) != 1 || res.CandidateWorkers[0] != "worker-1" {
		t.Errorf("fresh p3 on worker-1 should survive prune, got %+v", res)
	}
}

func TestDriftDetectorExplicitAndBlackbox(t *testing.T) {
	// 1. Explicit header detection.
	exp := NewDriftDetector(DriftModeExplicit)
	// Warm hit: predicted 0.95, actual 0.95 -> no drift.
	if res := exp.Observe(DriftObservation{
		WorkerID:          "worker-1",
		PromptBytes:       4096,
		PredictedRatio:    0.95,
		HasExplicitCache:  true,
		ActualCachedBytes: 3900,
	}); res.Drifted {
		t.Fatalf("expected no drift on warm hit, got %+v", res)
	}

	// Silent eviction: predicted 0.95, actual 0 -> drift!
	res := exp.Observe(DriftObservation{
		WorkerID:          "worker-1",
		PromptBytes:       4096,
		PredictedRatio:    0.95,
		HasExplicitCache:  true,
		ActualCachedBytes: 0,
	})
	if !res.Drifted || res.Mode != "explicit" {
		t.Fatalf("expected explicit drift, got %+v", res)
	}

	// 2. Black-box TTFT anomaly detection (zero headers).
	bb := NewDriftDetector(DriftModeBlackbox)

	// Train cold baseline (~120ms/KB -> 495ms on 4 KB) and warm baseline (~18ms).
	bb.Observe(DriftObservation{WorkerID: "worker-1", PromptBytes: 4096, PredictedRatio: 0.0, InflightAtDispatch: 1, TTFTMs: 495})
	bb.Observe(DriftObservation{WorkerID: "worker-1", PromptBytes: 4096, PredictedRatio: 0.98, InflightAtDispatch: 1, TTFTMs: 18})

	// High TTFT on an overloaded worker (inflight=5) must NOT trigger false-positive drift!
	if res := bb.Observe(DriftObservation{
		WorkerID:           "worker-1",
		PromptBytes:        4096,
		PredictedRatio:     0.98,
		InflightAtDispatch: 5,
		TTFTMs:             520,
	}); res.Drifted {
		t.Fatalf("queueing delay on busy worker caused false-positive drift: %+v", res)
	}

	// High TTFT on an idle worker (inflight=1) when predicted 98% warm -> black-box drift!
	res = bb.Observe(DriftObservation{
		WorkerID:           "worker-1",
		PromptBytes:        4096,
		PredictedRatio:     0.98,
		InflightAtDispatch: 1,
		TTFTMs:             490,
	})
	if !res.Drifted || res.Mode != "ttft_anomaly" {
		t.Fatalf("expected ttft_anomaly drift, got %+v", res)
	}
}
