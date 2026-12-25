package api

import (
	"encoding/json"
	"fmt"
	"strings"
)

// CompletionRequest represents an OpenAI /v1/completions request body.
type CompletionRequest struct {
	Model       string   `json:"model"`
	Prompt      string   `json:"prompt"`
	MaxTokens   int      `json:"max_tokens,omitempty"`
	Stream      bool     `json:"stream,omitempty"`
	Temperature *float64 `json:"temperature,omitempty"`
}

// ChatMessage represents a single role/content turn in an OpenAI chat request.
type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// ChatCompletionRequest represents an OpenAI /v1/chat/completions request body.
type ChatCompletionRequest struct {
	Model       string        `json:"model"`
	Messages    []ChatMessage `json:"messages"`
	MaxTokens   int           `json:"max_tokens,omitempty"`
	Stream      bool          `json:"stream,omitempty"`
	Temperature *float64      `json:"temperature,omitempty"`
}

// Request is a unified OpenAI inference request supporting both /v1/completions
// and /v1/chat/completions payloads.
type Request struct {
	Model       string        `json:"model"`
	Prompt      string        `json:"prompt,omitempty"`
	Messages    []ChatMessage `json:"messages,omitempty"`
	MaxTokens   int           `json:"max_tokens,omitempty"`
	Stream      bool          `json:"stream,omitempty"`
	Temperature *float64      `json:"temperature,omitempty"`
}

// Usage reports token counts in non-streaming OpenAI responses.
type Usage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

// CompletionChoice is a single completion candidate in CompletionResponse.
type CompletionChoice struct {
	Text         string  `json:"text"`
	Index        int     `json:"index"`
	FinishReason *string `json:"finish_reason"`
}

// CompletionResponse represents an OpenAI /v1/completions response (streaming or non-streaming).
type CompletionResponse struct {
	ID      string             `json:"id"`
	Object  string             `json:"object"`
	Created int64              `json:"created"`
	Model   string             `json:"model"`
	Choices []CompletionChoice `json:"choices"`
	Usage   *Usage             `json:"usage,omitempty"`
}

// ChatCompletionChoice is a single choice in a non-streaming ChatCompletionResponse.
type ChatCompletionChoice struct {
	Index        int         `json:"index"`
	Message      ChatMessage `json:"message"`
	FinishReason *string     `json:"finish_reason"`
}

// ChatCompletionResponse represents a non-streaming OpenAI /v1/chat/completions response.
type ChatCompletionResponse struct {
	ID      string                 `json:"id"`
	Object  string                 `json:"object"`
	Created int64                  `json:"created"`
	Model   string                 `json:"model"`
	Choices []ChatCompletionChoice `json:"choices"`
	Usage   *Usage                 `json:"usage,omitempty"`
}

// ChatDelta represents an incremental token delta in an SSE chat completion chunk.
type ChatDelta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
}

// ChatCompletionChunkChoice is a single choice in a streaming ChatCompletionChunk.
type ChatCompletionChunkChoice struct {
	Index        int       `json:"index"`
	Delta        ChatDelta `json:"delta"`
	FinishReason *string   `json:"finish_reason"`
}

// ChatCompletionChunk represents a single SSE payload for /v1/chat/completions.
type ChatCompletionChunk struct {
	ID      string                      `json:"id"`
	Object  string                      `json:"object"`
	Created int64                       `json:"created"`
	Model   string                      `json:"model"`
	Choices []ChatCompletionChunkChoice `json:"choices"`
}

// ErrorDetail matches OpenAI's JSON error schema.
type ErrorDetail struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code,omitempty"`
}

// ErrorResponse wraps ErrorDetail in an OpenAI-compatible error envelope.
type ErrorResponse struct {
	Error ErrorDetail `json:"error"`
}

// PromptSource is implemented by OpenAI request structs that carry a prompt.
type PromptSource interface {
	extractPrompt() string
}

func (r CompletionRequest) extractPrompt() string {
	return r.Prompt
}

func (r ChatCompletionRequest) extractPrompt() string {
	return FormatChatMessages(r.Messages)
}

func (r Request) extractPrompt() string {
	if len(r.Messages) > 0 {
		return FormatChatMessages(r.Messages)
	}
	return r.Prompt
}

// ExtractPrompt returns the canonical prompt string used for KV-cache prefix matching.
// For completions, it returns Prompt directly. For chat completions, it formats each
// message in exact byte order as `role + ": " + content + "\n"`.
func ExtractPrompt(req PromptSource) string {
	if req == nil {
		return ""
	}
	switch v := req.(type) {
	case *CompletionRequest:
		if v == nil {
			return ""
		}
		return v.Prompt
	case *ChatCompletionRequest:
		if v == nil {
			return ""
		}
		return FormatChatMessages(v.Messages)
	case *Request:
		if v == nil {
			return ""
		}
		return v.extractPrompt()
	default:
		return req.extractPrompt()
	}
}

// FormatChatMessages serializes chat messages deterministically in order using
// `role + ": " + content + "\n"` so shared system/conversation prefixes match byte-for-byte.
func FormatChatMessages(messages []ChatMessage) string {
	if len(messages) == 0 {
		return ""
	}
	totalLen := 0
	for _, m := range messages {
		// len(role) + len(": ") + len(content) + len("\n")
		totalLen += len(m.Role) + 2 + len(m.Content) + 1
	}
	var b strings.Builder
	b.Grow(totalLen)
	for _, m := range messages {
		b.WriteString(m.Role)
		b.WriteString(": ")
		b.WriteString(m.Content)
		b.WriteByte('\n')
	}
	return b.String()
}

// ParseRequest unmarshals an OpenAI /v1/completions or /v1/chat/completions JSON body.
func ParseRequest(body []byte) (Request, error) {
	var req Request
	if err := json.Unmarshal(body, &req); err != nil {
		return Request{}, fmt.Errorf("decode inference request: %w", err)
	}
	return req, nil
}
