package prefix

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// NodeSnapshot is a JSON-serializable view of a single radix tree node for inspection/UI.
type NodeSnapshot struct {
	ID         string         `json:"id"`
	EdgeChunks int            `json:"edge_chunks"`
	Depth      int            `json:"depth"`
	ByteLen    int            `json:"byte_len"`
	Preview    string         `json:"preview,omitempty"`
	Content    string         `json:"content,omitempty"`
	Workers    []string       `json:"workers,omitempty"`
	IsEndpoint bool           `json:"is_endpoint"`
	Children   []NodeSnapshot `json:"children,omitempty"`
}

// TreeSnapshot is a JSON-serializable point-in-time snapshot of the compressed radix tree.
type TreeSnapshot struct {
	Entries    int          `json:"entries"`
	MaxEntries int          `json:"max_entries"`
	NodeCount  int          `json:"node_count"`
	Root       NodeSnapshot `json:"root"`
}

// Snapshot returns a read-only snapshot of the compressed radix tree for inspection or UI.
func (t *Tree) Snapshot(now time.Time) TreeSnapshot {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var build func(n *radixNode, depth int) NodeSnapshot
	build = func(n *radixNode, depth int) NodeSnapshot {
		workers := make([]string, 0, len(n.workers))
		for wID, ref := range n.workers {
			if !t.isExpired(ref.lastSeen, now) {
				workers = append(workers, wID)
			}
		}
		sort.Strings(workers)

		snap := NodeSnapshot{
			ID:         fmt.Sprintf("n%d", n.id),
			EdgeChunks: len(n.edge),
			Depth:      depth,
			ByteLen:    n.byteLen,
			Preview:    n.preview,
			Content:    n.content,
			Workers:    workers,
			IsEndpoint: len(n.entries) > 0,
		}

		if len(n.children) > 0 {
			snap.Children = make([]NodeSnapshot, 0, len(n.children))
			for _, child := range n.children {
				snap.Children = append(snap.Children, build(child, depth+len(child.edge)))
			}
			sort.Slice(snap.Children, func(i, j int) bool {
				if snap.Children[i].Preview != snap.Children[j].Preview {
					return snap.Children[i].Preview < snap.Children[j].Preview
				}
				if snap.Children[i].EdgeChunks != snap.Children[j].EdgeChunks {
					return snap.Children[i].EdgeChunks > snap.Children[j].EdgeChunks
				}
				return snap.Children[i].ID < snap.Children[j].ID
			})
		}
		return snap
	}

	rootSnap := build(t.root, 0)
	rootSnap.Preview = "root"

	return TreeSnapshot{
		Entries:    t.lru.Len(),
		MaxEntries: t.maxEntries,
		NodeCount:  t.nodeCount,
		Root:       rootSnap,
	}
}

const maxEdgeTextBytes = 512

func setLeafMetadata(leaf *radixNode, prompt string, byteStart int) {
	leaf.preview = edgePreviewAt(prompt, byteStart, 30)
	leaf.content, leaf.byteLen = edgeContentSlice(prompt, byteStart, len(prompt), maxEdgeTextBytes)
	leaf.tailContent = tailBytes(prompt, byteStart, maxEdgeTextBytes)
}

func applySplitChildMetadata(child *radixNode) {
	if child.tailContent == "" {
		child.preview = fmt.Sprintf("+%d chunks", len(child.edge))
		return
	}
	if child.byteLen > 0 && len(child.tailContent) >= child.byteLen {
		exact := strings.Clone(child.tailContent[len(child.tailContent)-child.byteLen:])
		child.preview = edgePreviewAt(exact, 0, 30)
		child.content = exact
		child.tailContent = exact
		return
	}
	child.preview = tailSnippet(child.tailContent, 30)
	child.content = fmt.Sprintf("… (%d earlier bytes omitted)\n%s", max(0, child.byteLen-len(child.tailContent)), child.tailContent)
}

func tailBytes(prompt string, start, maxBytes int) string {
	if prompt == "" || start >= len(prompt) {
		return ""
	}
	span := prompt[start:]
	if len(span) <= maxBytes {
		return strings.Clone(span)
	}
	return strings.Clone(span[len(span)-maxBytes:])
}

func edgeContentSlice(prompt string, start, end, maxChars int) (string, int) {
	if prompt == "" || start >= len(prompt) {
		return "", 0
	}
	if end > len(prompt) || end < start {
		end = len(prompt)
	}
	span := prompt[start:end]
	byteLen := len(span)
	if len(span) <= maxChars {
		return strings.Clone(span), byteLen
	}
	return span[:maxChars] + fmt.Sprintf("\n… (%d more bytes in this compressed edge)", byteLen-maxChars), byteLen
}

func edgePreviewAt(prompt string, byteOffset, maxChars int) string {
	if prompt == "" || byteOffset >= len(prompt) {
		return ""
	}
	// Bound the slice before normalizing whitespace so large prompts never allocate via strings.Fields.
	window := prompt[byteOffset:]
	if len(window) > maxChars*2 {
		window = window[:maxChars*2]
	}
	s := collapseSpaces(window, maxChars)
	if len(prompt)-byteOffset > maxChars && len(s) == maxChars {
		return s[:maxChars-1] + "…"
	}
	return s
}

func tailSnippet(prompt string, maxChars int) string {
	if prompt == "" {
		return ""
	}
	window := prompt
	truncated := false
	if len(window) > maxChars*2 {
		window = window[len(window)-maxChars*2:]
		truncated = true
	}
	s := collapseSpaces(window, maxChars*2)
	if len(s) > maxChars {
		return "…" + s[len(s)-(maxChars-1):]
	}
	if truncated && len(s) > 0 {
		return "…" + s
	}
	return s
}

func collapseSpaces(s string, limit int) string {
	buf := make([]byte, 0, min(len(s), limit))
	inSpace := true
	for i := 0; i < len(s) && len(buf) < limit; i++ {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			if !inSpace {
				buf = append(buf, ' ')
				inSpace = true
			}
			continue
		}
		buf = append(buf, c)
		inSpace = false
	}
	if len(buf) > 0 && buf[len(buf)-1] == ' ' {
		buf = buf[:len(buf)-1]
	}
	return string(buf)
}
