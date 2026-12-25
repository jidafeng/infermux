package prefix

// DefaultChunkSize is the default byte width for each prompt chunk.
const DefaultChunkSize = 32

// ChunkKey is a deterministic 64-bit FNV-1a fingerprint of a prompt chunk.
// Using uint64 keeps radix tree edges compact and makes map lookups fast.
type ChunkKey uint64

// ChunkPrompt splits prompt into fixed-size byte chunks and hashes each chunk
// into a comparable ChunkKey. A trailing partial chunk (< chunkSize bytes) is
// included so short prompts still produce a key.
func ChunkPrompt(prompt string, chunkSize int) []ChunkKey {
	if prompt == "" {
		return nil
	}
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}

	numChunks := (len(prompt) + chunkSize - 1) / chunkSize
	keys := make([]ChunkKey, 0, numChunks)

	for start := 0; start < len(prompt); start += chunkSize {
		end := min(start+chunkSize, len(prompt))
		keys = append(keys, hashChunk(prompt[start:end]))
	}
	return keys
}

// hashChunk computes a 64-bit FNV-1a hash of s, mixing in len(s) so chunks of
// different lengths never collide even with trailing zero bytes.
func hashChunk(s string) ChunkKey {
	const (
		offset64 uint64 = 14695981039346656037
		prime64  uint64 = 1099511628211
	)
	h := offset64
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	h ^= uint64(len(s))
	h *= prime64
	return ChunkKey(h)
}
