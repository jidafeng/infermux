package mockworker

import (
	"container/list"
	"sync"
)

const DefaultChunkSize = 32

// KVCache simulates a worker's bounded block-level LRU KV cache (matching real
// PagedAttention / RadixAttention prefix caching). Each 32-byte chunk is keyed by
// its cumulative prefix hash so identical prompt prefixes share blocks instead of
// duplicating memory across repeated requests.
type KVCache struct {
	mu        sync.Mutex
	capacity  int // max number of cached 32-byte KV blocks
	chunkSize int
	lru       *list.List
	byKey     map[uint64]*list.Element
}

// NewKVCache returns a thread-safe block-level LRU cache holding up to capacity blocks.
func NewKVCache(capacity, chunkSize int) *KVCache {
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	return &KVCache{
		capacity:  capacity,
		chunkSize: chunkSize,
		lru:       list.New(),
		byKey:     make(map[uint64]*list.Element),
	}
}

// LongestPrefixBytes returns the number of leading bytes of prompt whose KV blocks
// are already cached on this worker, touching matched blocks as recently used.
func (c *KVCache) LongestPrefixBytes(prompt string) int {
	if prompt == "" {
		return 0
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.lru.Len() == 0 {
		return 0
	}

	matched := 0
	var prefixHash uint64 = 14695981039346656037
	for start := 0; start < len(prompt); start += c.chunkSize {
		end := min(start+c.chunkSize, len(prompt))
		prefixHash = extendBlockHash(prefixHash, prompt[start:end])

		elem, ok := c.byKey[prefixHash]
		if !ok {
			// Causal attention requires contiguous prefix blocks from byte 0.
			break
		}
		c.lru.MoveToFront(elem)
		matched += end - start
	}
	return matched
}

// Put inserts all cumulative prefix blocks of prompt into the LRU cache, sharing
// already-cached blocks and evicting the least recently used blocks past capacity.
func (c *KVCache) Put(prompt string) {
	if prompt == "" || c.capacity <= 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	var prefixHash uint64 = 14695981039346656037
	for start := 0; start < len(prompt); start += c.chunkSize {
		end := min(start+c.chunkSize, len(prompt))
		prefixHash = extendBlockHash(prefixHash, prompt[start:end])

		if elem, ok := c.byKey[prefixHash]; ok {
			c.lru.MoveToFront(elem)
			continue
		}

		elem := c.lru.PushFront(prefixHash)
		c.byKey[prefixHash] = elem

		for c.lru.Len() > c.capacity {
			oldest := c.lru.Back()
			if oldest == nil {
				break
			}
			c.lru.Remove(oldest)
			delete(c.byKey, oldest.Value.(uint64))
		}
	}
}

// Len returns the current number of cached KV blocks.
func (c *KVCache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lru.Len()
}

// Clear empties all cached KV blocks.
func (c *KVCache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lru = list.New()
	c.byKey = make(map[uint64]*list.Element)
}

// extendBlockHash chains FNV-1a 64-bit over the previous prefix hash and the current
// chunk bytes (plus chunk length) so each block uniquely identifies its full prefix.
func extendBlockHash(prev uint64, chunk string) uint64 {
	const prime64 uint64 = 1099511628211
	h := prev
	for i := 0; i < len(chunk); i++ {
		h ^= uint64(chunk[i])
		h *= prime64
	}
	h ^= uint64(len(chunk))
	h *= prime64
	return h
}
