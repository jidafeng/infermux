package main

import (
	"fmt"
	"math/rand/v2"
	"strings"
)

// buildWorkload generates numRequests deterministic multi-tenant prompts using a
// Zipfian popularity distribution (3–6 KB shared system prompts + multi-turn history
// + short unique user query).
func buildWorkload(seed uint64, numRequests, numTenants int) []string {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))

	type tenantState struct {
		systemPrompt string
		threads      []string
	}

	tenants := make([]tenantState, numTenants)
	for t := 0; t < numTenants; t++ {
		targetBytes := 3072 + rng.IntN(3073) // 3–6 KB
		tenants[t] = tenantState{
			systemPrompt: makeTenantSystemPrompt(t, targetBytes),
			threads: []string{
				fmt.Sprintf("Conversation A (tenant %d): Previously discussed KV-cache reuse, latency SLOs, and streaming protocols. ", t),
				fmt.Sprintf("Conversation B (tenant %d): Previously discussed circuit breakers, bounded admission queues, and failover invariants. ", t),
				fmt.Sprintf("Conversation C (tenant %d): Previously discussed radix tree edge compression, LRU bounds, and lock contention. ", t),
			},
		}
	}

	var zipf *rand.Zipf
	if numTenants > 1 {
		zipf = rand.NewZipf(rng, 1.25, 1.0, uint64(numTenants-1))
	}

	prompts := make([]string, numRequests)
	for i := 0; i < numRequests; i++ {
		tenantIdx := 0
		if zipf != nil {
			tenantIdx = int(zipf.Uint64())
		}
		ts := tenants[tenantIdx]
		thread := ts.threads[rng.IntN(len(ts.threads))]
		prompts[i] = fmt.Sprintf("%s%sUser query #%d: explain step %d briefly.", ts.systemPrompt, thread, i+1, (i%17)+1)
	}
	return prompts
}

func makeTenantSystemPrompt(tenantID, targetBytes int) string {
	header := fmt.Sprintf("Tenant-%02d system instructions: act as a precise domain expert for tenant %02d. ", tenantID, tenantID)
	block := fmt.Sprintf("[tenant-%02d-policy: maintain consistent formatting and deterministic reasoning across turns.] ", tenantID)

	var b strings.Builder
	b.Grow(targetBytes + len(block))
	b.WriteString(header)
	for b.Len() < targetBytes {
		b.WriteString(block)
	}
	return b.String()[:targetBytes]
}
