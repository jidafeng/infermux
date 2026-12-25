package mockworker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"infermux/internal/api"
)

func (s *Server) handleInference(rw http.ResponseWriter, r *http.Request, isChat bool) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err != nil {
		writeError(rw, http.StatusBadRequest, "failed to read request body", "invalid_request_error")
		return
	}

	req, err := api.ParseRequest(body)
	if err != nil {
		writeError(rw, http.StatusBadRequest, err.Error(), "invalid_request_error")
		return
	}

	if s.unhealthy.Load() {
		writeError(rw, http.StatusServiceUnavailable, "worker is marked unhealthy", "server_error")
		return
	}

	failRate := s.FailRate()
	if failRate > 0 && s.randFloat() < failRate {
		writeError(rw, http.StatusInternalServerError, "injected pre-first-byte failure", "server_error")
		return
	}

	s.inflight.Add(1)
	defer s.inflight.Add(-1)

	select {
	case s.sem <- struct{}{}:
		defer func() { <-s.sem }()
	case <-r.Context().Done():
		return
	}

	prompt := api.ExtractPrompt(req)
	cachedBytes := s.cache.LongestPrefixBytes(prompt)
	uncachedBytes := len(prompt) - cachedBytes

	s.requests.Add(1)
	s.totalPromptBytes.Add(int64(len(prompt)))
	s.cacheHitBytes.Add(int64(cachedBytes))

	prefillDelay := s.prefillDuration(uncachedBytes)
	if !sleepContext(r.Context(), prefillDelay) {
		return
	}

	s.cache.Put(prompt)

	numTokens := req.MaxTokens
	if numTokens <= 0 {
		numTokens = defaultMaxTokens
	}
	model := req.Model
	if model == "" {
		model = "mock-llm"
	}

	rw.Header().Set("X-Worker-Cached-Bytes", strconv.Itoa(cachedBytes))
	rw.Header().Set("X-Worker-Prompt-Bytes", strconv.Itoa(len(prompt)))

	if req.Stream {
		s.serveStream(rw, r, model, numTokens, isChat)
		return
	}
	s.serveNonStream(rw, r, model, len(prompt), numTokens, isChat)
}

func (s *Server) prefillDuration(uncachedBytes int) time.Duration {
	ms := s.cfg.CachedOverheadMs + (float64(uncachedBytes)/1024.0)*s.cfg.PrefillMsPerKB
	if ms <= 0 {
		return 0
	}
	return time.Duration(ms * float64(time.Millisecond))
}

func (s *Server) tpotDuration() time.Duration {
	if s.cfg.TPOTMs <= 0 {
		return 0
	}
	return time.Duration(s.cfg.TPOTMs * float64(time.Millisecond))
}

func (s *Server) serveStream(rw http.ResponseWriter, r *http.Request, model string, numTokens int, isChat bool) {
	rw.Header().Set("Content-Type", "text/event-stream")
	rw.Header().Set("Cache-Control", "no-cache")
	rw.Header().Set("Connection", "keep-alive")
	rw.WriteHeader(http.StatusOK)

	flusher, _ := rw.(http.Flusher)
	reqID := fmt.Sprintf("cmpl-%s-%d", s.cfg.ID, s.reqSeq.Add(1))
	created := time.Now().Unix()
	tpot := s.tpotDuration()

	shouldDrop := s.cfg.MidstreamDropRate > 0 && s.randFloat() < s.cfg.MidstreamDropRate
	dropAfter := max(0, numTokens/2-1)

	for i := 0; i < numTokens; i++ {
		if i > 0 && !sleepContext(r.Context(), tpot) {
			return
		}

		tokenText := fmt.Sprintf("tok%d ", i)
		var finishReason *string
		if i == numTokens-1 {
			reason := "stop"
			finishReason = &reason
		}

		var payload any
		if isChat {
			delta := api.ChatDelta{Content: tokenText}
			if i == 0 {
				delta.Role = "assistant"
			}
			payload = api.ChatCompletionChunk{
				ID:      reqID,
				Object:  "chat.completion.chunk",
				Created: created,
				Model:   model,
				Choices: []api.ChatCompletionChunkChoice{
					{Index: 0, Delta: delta, FinishReason: finishReason},
				},
			}
		} else {
			payload = api.CompletionResponse{
				ID:      reqID,
				Object:  "text_completion",
				Created: created,
				Model:   model,
				Choices: []api.CompletionChoice{
					{Text: tokenText, Index: 0, FinishReason: finishReason},
				},
			}
		}

		data, err := json.Marshal(payload)
		if err != nil {
			return
		}
		if _, err := fmt.Fprintf(rw, "data: %s\n\n", data); err != nil {
			return
		}
		if flusher != nil {
			flusher.Flush()
		}

		if shouldDrop && i == dropAfter {
			if conn, _, err := http.NewResponseController(rw).Hijack(); err == nil {
				_ = conn.Close()
			}
			return
		}
	}

	_, _ = io.WriteString(rw, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}
}

func (s *Server) serveNonStream(rw http.ResponseWriter, r *http.Request, model string, promptBytes, numTokens int, isChat bool) {
	if numTokens > 1 {
		decodeTime := time.Duration(numTokens-1) * s.tpotDuration()
		if !sleepContext(r.Context(), decodeTime) {
			return
		}
	}

	var b strings.Builder
	for i := 0; i < numTokens; i++ {
		if i > 0 {
			b.WriteByte(' ')
		}
		fmt.Fprintf(&b, "tok%d", i)
	}
	text := b.String()
	reason := "stop"
	reqID := fmt.Sprintf("cmpl-%s-%d", s.cfg.ID, s.reqSeq.Add(1))
	created := time.Now().Unix()

	promptTokens := (promptBytes + 3) / 4
	usage := &api.Usage{
		PromptTokens:     promptTokens,
		CompletionTokens: numTokens,
		TotalTokens:      promptTokens + numTokens,
	}

	if isChat {
		writeJSON(rw, http.StatusOK, api.ChatCompletionResponse{
			ID:      reqID,
			Object:  "chat.completion",
			Created: created,
			Model:   model,
			Choices: []api.ChatCompletionChoice{
				{
					Index:        0,
					Message:      api.ChatMessage{Role: "assistant", Content: text},
					FinishReason: &reason,
				},
			},
			Usage: usage,
		})
		return
	}

	writeJSON(rw, http.StatusOK, api.CompletionResponse{
		ID:      reqID,
		Object:  "text_completion",
		Created: created,
		Model:   model,
		Choices: []api.CompletionChoice{
			{Text: text, Index: 0, FinishReason: &reason},
		},
		Usage: usage,
	})
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}
