package prefix

import (
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestChunkPromptDeterministicAndAligned(t *testing.T) {
	if got := ChunkPrompt("", 32); len(got) != 0 {
		t.Fatalf("empty prompt produced %d chunks, want 0", len(got))
	}

	shared := strings.Repeat("S", 128) // 4 exact 32-byte chunks
	a := ChunkPrompt(shared+"user question A", 32)
	b := ChunkPrompt(shared+"user question B", 32)

	if len(a) != 5 || len(b) != 5 {
		t.Fatalf("chunk counts = (%d, %d), want (5, 5)", len(a), len(b))
	}
	for i := 0; i < 4; i++ {
		if a[i] != b[i] {
			t.Fatalf("shared chunk %d differed: %v vs %v", i, a[i], b[i])
		}
	}
	if a[4] == b[4] {
		t.Fatalf("divergent trailing chunk matched unexpectedly")
	}

	// Deterministic across repeated calls.
	a2 := ChunkPrompt(shared+"user question A", 32)
	if !reflect.DeepEqual(a, a2) {
		t.Fatalf("ChunkPrompt was not deterministic")
	}
}

func TestRadixExactAndPartialEdgeSplit(t *testing.T) {
	tree := NewTree(100, 5*time.Minute)
	now := time.Now()

	shared := strings.Repeat("S", 128) // 4 chunks
	promptA := ChunkPrompt(shared+strings.Repeat("A", 64), 32) // 6 chunks
	promptB := ChunkPrompt(shared+strings.Repeat("B", 64), 32) // 6 chunks
	promptC := ChunkPrompt(shared+strings.Repeat("C", 64), 32) // 6 chunks

	// Cold cache.
	cold := tree.Match(promptA, now)
	if cold.MatchedChunks != 0 || len(cold.CandidateWorkers) != 0 {
		t.Fatalf("cold match = %+v, want 0 matches", cold)
	}

	// Insert A on worker-1 (single compressed edge from root -> nodeA: 2 nodes total).
	tree.Insert(promptA, "worker-1", now)
	if tree.NodeCount() != 2 {
		t.Fatalf("NodeCount after 1 insert = %d, want 2 (root + compressed leaf)", tree.NodeCount())
	}

	// Exact match for A.
	exact := tree.Match(promptA, now)
	if exact.MatchedChunks != 6 || !reflect.DeepEqual(exact.CandidateWorkers, []string{"worker-1"}) {
		t.Fatalf("exact match = %+v, want 6 chunks on [worker-1]", exact)
	}

	// Partial match halfway through A's compressed edge (before any split exists).
	partial := tree.Match(promptB, now)
	if partial.MatchedChunks != 4 || !reflect.DeepEqual(partial.CandidateWorkers, []string{"worker-1"}) {
		t.Fatalf("partial match before split = %+v, want 4 chunks on [worker-1]", partial)
	}

	// Insert B on worker-2 -> splits edge at chunk 4 into root -> mid -> {nodeA, nodeB} (4 nodes).
	tree.Insert(promptB, "worker-2", now)
	if tree.NodeCount() != 4 {
		t.Fatalf("NodeCount after split = %d, want 4", tree.NodeCount())
	}

	// Query C shares the 4-chunk prefix with BOTH worker-1 and worker-2.
	sharedMatch := tree.Match(promptC, now)
	if sharedMatch.MatchedChunks != 4 {
		t.Fatalf("sharedMatch.MatchedChunks = %d, want 4", sharedMatch.MatchedChunks)
	}
	if !reflect.DeepEqual(sharedMatch.CandidateWorkers, []string{"worker-1", "worker-2"}) {
		t.Fatalf("sharedMatch.CandidateWorkers = %v, want [worker-1 worker-2]", sharedMatch.CandidateWorkers)
	}

	// Inserting a strict prefix of an existing edge splits at the exact prefix endpoint.
	shortPrefix := ChunkPrompt(strings.Repeat("S", 64), 32) // 2 chunks
	tree.Insert(shortPrefix, "worker-3", now)
	resShort := tree.Match(shortPrefix, now)
	if resShort.MatchedChunks != 2 || !reflect.DeepEqual(resShort.CandidateWorkers, []string{"worker-1", "worker-2", "worker-3"}) {
		t.Fatalf("shortPrefix match = %+v, want 2 chunks on all 3 workers", resShort)
	}
}

func TestRadixMultiWorkerDifferentDepths(t *testing.T) {
	tree := NewTree(100, 5*time.Minute)
	now := time.Now()

	sys := strings.Repeat("S", 128)    // 4 chunks
	turn1 := strings.Repeat("1", 64)   // 2 chunks
	turn2 := strings.Repeat("2", 64)   // 2 chunks

	tree.Insert(ChunkPrompt(sys, 32), "worker-2", now)
	tree.Insert(ChunkPrompt(sys+turn1, 32), "worker-1", now)

	query := ChunkPrompt(sys+turn1+turn2, 32) // 8 chunks total
	res := tree.Match(query, now)

	if res.TotalChunks != 8 {
		t.Fatalf("TotalChunks = %d, want 8", res.TotalChunks)
	}
	if res.MatchedChunks != 6 {
		t.Fatalf("MatchedChunks = %d, want 6", res.MatchedChunks)
	}
	if !reflect.DeepEqual(res.CandidateWorkers, []string{"worker-1"}) {
		t.Fatalf("CandidateWorkers = %v, want [worker-1]", res.CandidateWorkers)
	}
	// Per-worker overlaps let Step 5 fall back to worker-2 if worker-1 is overloaded.
	if res.WorkerMatches["worker-1"] != 6 || res.WorkerMatches["worker-2"] != 4 {
		t.Fatalf("WorkerMatches = %v, want worker-1:6, worker-2:4", res.WorkerMatches)
	}
	if got := res.OverlapRatio("worker-1"); got != 0.75 {
		t.Errorf("OverlapRatio(worker-1) = %v, want 0.75", got)
	}
	if got := res.OverlapRatio("worker-2"); got != 0.50 {
		t.Errorf("OverlapRatio(worker-2) = %v, want 0.50", got)
	}
	if got := res.OverlapRatio("worker-3"); got != 0 {
		t.Errorf("OverlapRatio(worker-3) = %v, want 0", got)
	}
}

func TestRadixLRUEvictionAndBoundedMemory(t *testing.T) {
	tree := NewTree(2, 5*time.Minute)
	now := time.Now()

	p1 := ChunkPrompt(strings.Repeat("1", 64), 32)
	p2 := ChunkPrompt(strings.Repeat("2", 64), 32)
	p3 := ChunkPrompt(strings.Repeat("3", 64), 32)

	tree.Insert(p1, "worker-1", now)
	tree.Insert(p2, "worker-1", now.Add(time.Second))
	// Refresh p1 so p2 becomes the least recently used entry.
	tree.Insert(p1, "worker-1", now.Add(2*time.Second))
	// Inserting p3 must evict p2.
	tree.Insert(p3, "worker-1", now.Add(3*time.Second))

	if tree.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", tree.Len())
	}
	if res := tree.Match(p2, now.Add(4*time.Second)); res.MatchedChunks != 0 {
		t.Errorf("evicted p2 still matched %d chunks", res.MatchedChunks)
	}
	if res := tree.Match(p1, now.Add(4*time.Second)); res.MatchedChunks != 2 {
		t.Errorf("retained p1 matched %d chunks, want 2", res.MatchedChunks)
	}
	if res := tree.Match(p3, now.Add(4*time.Second)); res.MatchedChunks != 2 {
		t.Errorf("retained p3 matched %d chunks, want 2", res.MatchedChunks)
	}

	// Bounded memory constraint: inserting 100,000 unique prompts with maxEntries=1000
	// must cap both active entries and radix tree nodes.
	const maxEntries = 1000
	bounded := NewTree(maxEntries, 5*time.Minute)
	for i := 0; i < 100000; i++ {
		prompt := fmt.Sprintf("tenant-%02d-prefix-%06d-%s", i%10, i, strings.Repeat("x", 64))
		bounded.Insert(ChunkPrompt(prompt, 32), "worker-1", now)
	}

	if bounded.Len() != maxEntries {
		t.Fatalf("bounded.Len() = %d, want %d", bounded.Len(), maxEntries)
	}
	// A compressed radix tree with N leaves has at most 2*N + 1 nodes.
	if bounded.NodeCount() > 2*maxEntries+1 {
		t.Fatalf("bounded.NodeCount() = %d, exceeds bound %d", bounded.NodeCount(), 2*maxEntries+1)
	}
}

func TestRadixTTLExpiration(t *testing.T) {
	ttl := 30 * time.Second
	tree := NewTree(100, ttl)
	t0 := time.Now()

	p := ChunkPrompt(strings.Repeat("T", 128), 32)
	tree.Insert(p, "worker-1", t0)
	tree.Insert(p, "worker-2", t0.Add(20*time.Second))

	// At t0 + 25s both are still valid.
	res := tree.Match(p, t0.Add(25*time.Second))
	if !reflect.DeepEqual(res.CandidateWorkers, []string{"worker-1", "worker-2"}) {
		t.Fatalf("at t0+25s candidates = %v, want both workers", res.CandidateWorkers)
	}

	// At t0 + 35s worker-1 has expired, worker-2 is still valid.
	res = tree.Match(p, t0.Add(35*time.Second))
	if !reflect.DeepEqual(res.CandidateWorkers, []string{"worker-2"}) {
		t.Fatalf("at t0+35s candidates = %v, want [worker-2]", res.CandidateWorkers)
	}

	// At t0 + 55s both have expired.
	res = tree.Match(p, t0.Add(55*time.Second))
	if res.MatchedChunks != 0 || len(res.CandidateWorkers) != 0 {
		t.Fatalf("at t0+55s expected empty match, got %+v", res)
	}
}

func TestRadixEvictWorker(t *testing.T) {
	tree := NewTree(100, 5*time.Minute)
	now := time.Now()

	shared := strings.Repeat("S", 128)
	pA := ChunkPrompt(shared+strings.Repeat("A", 32), 32)
	pB := ChunkPrompt(shared+strings.Repeat("B", 32), 32)

	tree.Insert(pA, "worker-1", now)
	tree.Insert(pB, "worker-2", now)

	tree.EvictWorker("worker-1")

	if tree.Len() != 1 {
		t.Fatalf("Len() after EvictWorker = %d, want 1", tree.Len())
	}
	// Edge should re-compress back to 2 nodes (root + leaf for pB).
	if tree.NodeCount() != 2 {
		t.Fatalf("NodeCount() after EvictWorker = %d, want 2 (re-compressed)", tree.NodeCount())
	}

	resA := tree.Match(pA, now)
	if resA.MatchedChunks != 4 || !reflect.DeepEqual(resA.CandidateWorkers, []string{"worker-2"}) {
		t.Fatalf("match pA after evicting worker-1 = %+v, want 4 shared chunks on [worker-2]", resA)
	}

	tree.EvictWorker("worker-2")
	if tree.Len() != 0 || tree.NodeCount() != 1 {
		t.Fatalf("after evicting all workers: Len=%d NodeCount=%d, want 0 and 1", tree.Len(), tree.NodeCount())
	}
}

func TestRadixConcurrentStress(t *testing.T) {
	tree := NewTree(512, 5*time.Minute)
	now := time.Now()

	tenants := make([]string, 8)
	for i := range tenants {
		tenants[i] = fmt.Sprintf("tenant-%02d-%s", i, strings.Repeat("P", 120))
	}

	workers := []string{"worker-1", "worker-2", "worker-3", "worker-4"}

	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				prompt := fmt.Sprintf("%s-g%02d-i%03d", tenants[(id+i)%len(tenants)], id, i)
				chunks := ChunkPrompt(prompt, 32)
				workerID := workers[(id+i)%len(workers)]

				switch i % 10 {
				case 0:
					tree.Insert(chunks, workerID, now.Add(time.Duration(i)*time.Millisecond))
				case 9:
					if id%8 == 0 {
						tree.EvictWorker(workerID)
					} else {
						_ = tree.Match(chunks, now.Add(time.Duration(i)*time.Millisecond))
					}
				default:
					_ = tree.Match(chunks, now.Add(time.Duration(i)*time.Millisecond))
				}
			}
		}(g)
	}
	wg.Wait()

	if tree.Len() > 512 {
		t.Fatalf("Len() = %d, exceeds maxEntries 512", tree.Len())
	}
}

func TestRadixSnapshotAndClear(t *testing.T) {
	tree := NewTree(100, 5*time.Minute)
	now := time.Now()

	shared := "Tenant A: You are a helpful assistant. " + strings.Repeat("S", 128)
	p1 := shared + " Question 1"
	p2 := shared + " Question 2"

	tree.InsertWithPreview(ChunkPrompt(p1, 32), p1, 32, "worker-1", now)
	tree.InsertWithPreview(ChunkPrompt(p2, 32), p2, 32, "worker-2", now)

	snap := tree.Snapshot(now)
	if snap.Entries != 2 || snap.NodeCount != 4 {
		t.Fatalf("snapshot entries=%d nodes=%d, want 2 and 4", snap.Entries, snap.NodeCount)
	}
	if len(snap.Root.Children) != 1 {
		t.Fatalf("expected 1 shared prefix child under root, got %d", len(snap.Root.Children))
	}
	sharedNode := snap.Root.Children[0]
	if !strings.HasPrefix(sharedNode.Preview, "Tenant A:") {
		t.Errorf("sharedNode.Preview = %q, want prefix 'Tenant A:'", sharedNode.Preview)
	}
	if len(sharedNode.Children) != 2 {
		t.Fatalf("expected 2 split branches under shared prefix, got %d", len(sharedNode.Children))
	}

	// Repeated snapshots must produce identical stable node IDs (independent of Go map order).
	for i := 0; i < 20; i++ {
		if !reflect.DeepEqual(snap, tree.Snapshot(now)) {
			t.Fatalf("Snapshot() node IDs or ordering changed across calls on iteration %d", i)
		}
	}

	tree.Clear()
	if tree.Len() != 0 || tree.NodeCount() != 1 {
		t.Fatalf("after Clear: Len=%d NodeCount=%d, want 0 and 1", tree.Len(), tree.NodeCount())
	}
}

func TestRadixSplitPreservesExactLeafContent(t *testing.T) {
	tree := NewTree(64, time.Minute)
	now := time.Now()

	shared := "Prefix A: " + strings.Repeat("S", 4096-len("Prefix A: "))
	q1 := " User Question #1: summarize clause 1 briefly."
	q2 := " User Question #2: summarize clause 2 briefly."

	tree.InsertWithPreview(ChunkPrompt(shared+q1, 32), shared+q1, 32, "worker-1", now)
	tree.InsertWithPreview(ChunkPrompt(shared+q2, 32), shared+q2, 32, "worker-1", now)

	snap := tree.Snapshot(now)
	if len(snap.Root.Children) != 1 || len(snap.Root.Children[0].Children) != 2 {
		t.Fatalf("unexpected tree shape: root children=%d", len(snap.Root.Children))
	}

	leaves := snap.Root.Children[0].Children
	for i, want := range []string{q1, q2} {
		if leaves[i].Content != want {
			t.Errorf("leaf[%d].Content = %q, want %q", i, leaves[i].Content, want)
		}
		if !strings.HasPrefix(leaves[i].Preview, fmt.Sprintf("User Question #%d:", i+1)) {
			t.Errorf("leaf[%d].Preview = %q, want prefix 'User Question #%d:'", i, leaves[i].Preview, i+1)
		}
	}
}

func BenchmarkLongestPrefixMatch(b *testing.B) {
	const (
		numIndexed = 10000
		numTenants = 50
	)

	tree := NewTree(numIndexed, 5*time.Minute)
	now := time.Now()

	// Build 50 shared ~1.5 KB system prompts and populate 10,000 ~2 KB prompts across 3 workers.
	sysPrompts := make([]string, numTenants)
	for i := range sysPrompts {
		sysPrompts[i] = fmt.Sprintf("system-tenant-%03d-%s", i, strings.Repeat("S", 1500))
	}

	workers := []string{"worker-1", "worker-2", "worker-3"}
	queries := make([][]ChunkKey, 64)
	for i := 0; i < numIndexed; i++ {
		sys := sysPrompts[i%numTenants]
		prompt := fmt.Sprintf("%s-conv-%05d-%s", sys, i, strings.Repeat("U", 500))
		chunks := ChunkPrompt(prompt, 32)
		tree.Insert(chunks, workers[i%len(workers)], now)
		if i < len(queries) {
			// Query shares the 1.5 KB system prefix with a fresh 500-byte ending (~2 KB total).
			qPrompt := fmt.Sprintf("%s-query-%05d-%s", sys, i, strings.Repeat("Q", 500))
			queries[i] = ChunkPrompt(qPrompt, 32)
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res := tree.Match(queries[i%len(queries)], now)
		if res.MatchedChunks == 0 {
			b.Fatal("expected non-zero prefix match")
		}
	}
}
