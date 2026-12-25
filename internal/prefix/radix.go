package prefix

import (
	"container/list"
	"sort"
	"sync"
	"time"
)

// MatchResult describes the longest cached prefix matches found for a prompt.
type MatchResult struct {
	// MatchedChunks is the deepest non-expired chunk overlap across all workers.
	MatchedChunks int
	// TotalChunks is the number of chunks in the queried prompt.
	TotalChunks int
	// CandidateWorkers lists the worker IDs that achieved MatchedChunks (sorted).
	CandidateWorkers []string
	// WorkerMatches maps every worker with any non-expired prefix overlap to its
	// deepest matched chunk count. Used by PrefixAware when the top worker is hot.
	WorkerMatches map[string]int
	// WorkerLastSeen records the lastSeen timestamp of each worker's deepest match,
	// used by closed-loop cache-drift reconciliation to prune stale older entries.
	WorkerLastSeen map[string]time.Time
}

// OverlapRatio returns the matched prefix ratio in [0, 1] for workerID.
func (m MatchResult) OverlapRatio(workerID string) float64 {
	if m.TotalChunks <= 0 {
		return 0
	}
	matched := m.WorkerMatches[workerID]
	if matched <= 0 {
		return 0
	}
	return float64(matched) / float64(m.TotalChunks)
}

type workerRef struct {
	count    int
	lastSeen time.Time
}

type lruEntry struct {
	node     *radixNode
	workerID string
	lastSeen time.Time
	elem     *list.Element
}

type radixNode struct {
	id          uint64
	edge        []ChunkKey
	preview     string
	tailContent string
	content     string
	byteLen     int
	parent      *radixNode
	children    map[ChunkKey]*radixNode
	// workers tracks every worker that has at least one active cached prompt
	// passing through this node (reference-counted for exact eviction).
	workers map[string]*workerRef
	// entries tracks prompts whose exact endpoint is this node (one per worker).
	entries map[string]*lruEntry
}

func newRadixNode(id uint64, edge []ChunkKey, parent *radixNode) *radixNode {
	return &radixNode{
		id:       id,
		edge:     edge,
		parent:   parent,
		children: make(map[ChunkKey]*radixNode),
		workers:  make(map[string]*workerRef),
		entries:  make(map[string]*lruEntry),
	}
}

// Tree is a thread-safe compressed radix tree mapping prompt prefixes to worker IDs,
// with bounded LRU capacity and TTL expiration.
//
// Locking trade-off: Match takes a shared RLock and does NOT mutate the LRU list on
// reads so concurrent lookups scale without lock contention. Active prefixes still
// stay hot in the LRU because the router calls Insert whenever a request is dispatched
// to a worker.
type Tree struct {
	mu         sync.RWMutex
	root       *radixNode
	maxEntries int
	ttl        time.Duration

	lru        *list.List
	byWorker   map[string]map[*lruEntry]struct{}
	nodeCount  int
	nextNodeID uint64
}

// NewTree creates a compressed radix tree capped at maxEntries cached (prefix, worker)
// pairs, treating entries older than ttl as expired.
func NewTree(maxEntries int, ttl time.Duration) *Tree {
	if maxEntries <= 0 {
		maxEntries = 10000
	}
	return &Tree{
		root:       newRadixNode(1, nil, nil),
		maxEntries: maxEntries,
		ttl:        ttl,
		lru:        list.New(),
		byWorker:   make(map[string]map[*lruEntry]struct{}),
		nodeCount:  1,
		nextNodeID: 2,
	}
}

func (t *Tree) allocNodeLocked(edge []ChunkKey, parent *radixNode) *radixNode {
	id := t.nextNodeID
	t.nextNodeID++
	t.nodeCount++
	return newRadixNode(id, edge, parent)
}

// Insert records that workerID holds the cached prefix chunks at timestamp now.
// It splits compressed edges as needed and evicts the least recently used entry
// whenever the total entry count exceeds maxEntries.
func (t *Tree) Insert(chunks []ChunkKey, workerID string, now time.Time) {
	t.InsertWithPreview(chunks, "", 0, workerID, now)
}

// InsertWithPreview behaves like Insert and additionally stores bounded edge snippets
// from prompt for observability/UI inspection without affecting Match.
func (t *Tree) InsertWithPreview(chunks []ChunkKey, prompt string, chunkSize int, workerID string, now time.Time) {
	if len(chunks) == 0 || workerID == "" {
		return
	}
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	leaf := t.insertPath(chunks, prompt, chunkSize)

	if existing, ok := leaf.entries[workerID]; ok {
		if now.After(existing.lastSeen) {
			existing.lastSeen = now
		}
		t.lru.MoveToFront(existing.elem)
		t.refreshAncestors(leaf, workerID, now, false)
		return
	}

	entry := &lruEntry{
		node:     leaf,
		workerID: workerID,
		lastSeen: now,
	}
	entry.elem = t.lru.PushFront(entry)
	leaf.entries[workerID] = entry

	if t.byWorker[workerID] == nil {
		t.byWorker[workerID] = make(map[*lruEntry]struct{})
	}
	t.byWorker[workerID][entry] = struct{}{}

	t.refreshAncestors(leaf, workerID, now, true)

	for t.lru.Len() > t.maxEntries {
		oldest := t.lru.Back()
		if oldest == nil {
			break
		}
		t.removeEntryLocked(oldest.Value.(*lruEntry))
	}
}

// Match walks the compressed radix tree from the root under a shared RLock,
// ignoring entries older than ttl, and returns the deepest matched prefix and
// per-worker overlap counts.
func (t *Tree) Match(chunks []ChunkKey, now time.Time) MatchResult {
	res := MatchResult{
		TotalChunks: len(chunks),
	}
	if len(chunks) == 0 {
		return res
	}

	t.mu.RLock()
	defer t.mu.RUnlock()

	cur := t.root
	pos := 0
	var workerDepth map[string]int
	var workerSeen map[string]time.Time

	for pos < len(chunks) {
		child, ok := cur.children[chunks[pos]]
		if !ok {
			break
		}

		common := commonPrefixLen(child.edge, chunks[pos:])
		matchedDepth := pos + common

		for workerID, ref := range child.workers {
			if t.isExpired(ref.lastSeen, now) {
				continue
			}
			if workerDepth == nil {
				workerDepth = make(map[string]int, len(child.workers))
				workerSeen = make(map[string]time.Time, len(child.workers))
			}
			// matchedDepth strictly increases down the path, so deeper nodes overwrite.
			workerDepth[workerID] = matchedDepth
			workerSeen[workerID] = ref.lastSeen
		}

		if common < len(child.edge) {
			break
		}
		pos += common
		cur = child
	}

	if len(workerDepth) == 0 {
		return res
	}

	bestDepth := 0
	for _, depth := range workerDepth {
		if depth > bestDepth {
			bestDepth = depth
		}
	}

	candidates := make([]string, 0, len(workerDepth))
	for workerID, depth := range workerDepth {
		if depth == bestDepth {
			candidates = append(candidates, workerID)
		}
	}
	sort.Strings(candidates)

	res.MatchedChunks = bestDepth
	res.CandidateWorkers = candidates
	res.WorkerMatches = workerDepth
	res.WorkerLastSeen = workerSeen
	return res
}

// EvictWorker removes all cached prefix entries belonging to workerID and prunes
// any empty radix nodes left behind.
func (t *Tree) EvictWorker(workerID string) {
	if workerID == "" {
		return
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	entries := t.byWorker[workerID]
	if len(entries) == 0 {
		return
	}

	toRemove := make([]*lruEntry, 0, len(entries))
	for e := range entries {
		toRemove = append(toRemove, e)
	}
	for _, e := range toRemove {
		t.removeEntryLocked(e)
	}
	delete(t.byWorker, workerID)
}

// EvictWorkerOlderThan removes every cached prefix entry for workerID whose lastSeen
// timestamp is at or before cutoff, pruning and re-compressing any dead branches.
func (t *Tree) EvictWorkerOlderThan(workerID string, cutoff time.Time) int {
	if workerID == "" || cutoff.IsZero() {
		return 0
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	entries := t.byWorker[workerID]
	if len(entries) == 0 {
		return 0
	}

	var toRemove []*lruEntry
	for e := range entries {
		if !e.lastSeen.After(cutoff) {
			toRemove = append(toRemove, e)
		}
	}
	for _, e := range toRemove {
		t.removeEntryLocked(e)
	}
	return len(toRemove)
}

// Clear resets the entire radix tree back to an empty root node.
func (t *Tree) Clear() {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.root = newRadixNode(1, nil, nil)
	t.lru = list.New()
	t.byWorker = make(map[string]map[*lruEntry]struct{})
	t.nodeCount = 1
	t.nextNodeID = 2
}

// Len returns the number of active (prefix, worker) entries currently stored.
func (t *Tree) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.lru.Len()
}

// NodeCount returns the number of nodes in the compressed radix tree.
func (t *Tree) NodeCount() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.nodeCount
}

// insertPath ensures a node exists for chunks, splitting an edge if chunks diverges
// midway through an existing compressed edge.
func (t *Tree) insertPath(chunks []ChunkKey, prompt string, chunkSize int) *radixNode {
	cur := t.root
	pos := 0

	for pos < len(chunks) {
		firstKey := chunks[pos]
		child, ok := cur.children[firstKey]
		if !ok {
			edge := append([]ChunkKey(nil), chunks[pos:]...)
			leaf := t.allocNodeLocked(edge, cur)
			setLeafMetadata(leaf, prompt, pos*chunkSize)
			cur.children[firstKey] = leaf
			return leaf
		}

		common := commonPrefixLen(child.edge, chunks[pos:])
		if common == len(child.edge) {
			pos += common
			cur = child
			continue
		}

		// Split child's compressed edge at common into: cur -> split -> child.
		splitEdge := append([]ChunkKey(nil), child.edge[:common]...)
		split := t.allocNodeLocked(splitEdge, cur)
		split.preview = child.preview
		split.content, split.byteLen = edgeContentSlice(prompt, pos*chunkSize, (pos+common)*chunkSize, 512)

		for wID, ref := range child.workers {
			split.workers[wID] = &workerRef{
				count:    ref.count,
				lastSeen: ref.lastSeen,
			}
		}

		child.edge = append([]ChunkKey(nil), child.edge[common:]...)
		if child.byteLen > split.byteLen {
			child.byteLen -= split.byteLen
		} else {
			child.byteLen = len(child.edge) * chunkSize
		}
		applySplitChildMetadata(child)
		child.parent = split
		split.children[child.edge[0]] = child
		cur.children[firstKey] = split

		pos += common
		if pos == len(chunks) {
			return split
		}

		newEdge := append([]ChunkKey(nil), chunks[pos:]...)
		leaf := t.allocNodeLocked(newEdge, split)
		setLeafMetadata(leaf, prompt, pos*chunkSize)
		split.children[newEdge[0]] = leaf
		return leaf
	}

	return cur
}

func (t *Tree) refreshAncestors(leaf *radixNode, workerID string, now time.Time, increment bool) {
	for n := leaf; n != nil && n != t.root; n = n.parent {
		ref, ok := n.workers[workerID]
		if !ok {
			ref = &workerRef{lastSeen: now}
			n.workers[workerID] = ref
		}
		if increment {
			ref.count++
		}
		if now.After(ref.lastSeen) {
			ref.lastSeen = now
		}
	}
}

func (t *Tree) removeEntryLocked(entry *lruEntry) {
	t.lru.Remove(entry.elem)
	delete(entry.node.entries, entry.workerID)
	if workerSet := t.byWorker[entry.workerID]; workerSet != nil {
		delete(workerSet, entry)
		if len(workerSet) == 0 {
			delete(t.byWorker, entry.workerID)
		}
	}

	for n := entry.node; n != nil && n != t.root; n = n.parent {
		if ref, ok := n.workers[entry.workerID]; ok {
			ref.count--
			if ref.count <= 0 {
				delete(n.workers, entry.workerID)
			}
		}
	}

	t.pruneUpward(entry.node)
}

func (t *Tree) pruneUpward(n *radixNode) {
	for n != nil && n != t.root {
		parent := n.parent

		if len(n.children) == 0 && len(n.entries) == 0 {
			delete(parent.children, n.edge[0])
			n.parent = nil
			t.nodeCount--
			n = parent
			continue
		}

		if len(n.children) == 1 && len(n.entries) == 0 {
			var onlyChild *radixNode
			for _, c := range n.children {
				onlyChild = c
			}
			mergedEdge := make([]ChunkKey, 0, len(n.edge)+len(onlyChild.edge))
			mergedEdge = append(mergedEdge, n.edge...)
			mergedEdge = append(mergedEdge, onlyChild.edge...)
			onlyChild.edge = mergedEdge
			onlyChild.byteLen = n.byteLen + onlyChild.byteLen
			if n.preview != "" {
				onlyChild.preview = n.preview
			}
			if n.content != "" {
				onlyChild.content = n.content
			}
			onlyChild.parent = parent
			parent.children[mergedEdge[0]] = onlyChild
			n.parent = nil
			t.nodeCount--
			n = parent
			continue
		}

		break
	}
}

func (t *Tree) isExpired(lastSeen, now time.Time) bool {
	if t.ttl <= 0 {
		return false
	}
	return now.Sub(lastSeen) > t.ttl
}

func commonPrefixLen(a, b []ChunkKey) int {
	limit := min(len(a), len(b))
	i := 0
	for i < limit && a[i] == b[i] {
		i++
	}
	return i
}
