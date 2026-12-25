package api

import (
	"strings"
	"testing"
)

func TestExtractPromptCompletion(t *testing.T) {
	req := CompletionRequest{
		Model:     "qwen-0.5b",
		Prompt:    "Explain compressed radix trees in Go.",
		MaxTokens: 64,
		Stream:    true,
	}

	if got := ExtractPrompt(req); got != req.Prompt {
		t.Errorf("ExtractPrompt(value) = %q, want %q", got, req.Prompt)
	}
	if got := ExtractPrompt(&req); got != req.Prompt {
		t.Errorf("ExtractPrompt(ptr) = %q, want %q", got, req.Prompt)
	}
}

func TestExtractPromptChatExactByteOrder(t *testing.T) {
	req := ChatCompletionRequest{
		Model: "qwen-0.5b",
		Messages: []ChatMessage{
			{Role: "system", Content: "You are a concise assistant."},
			{Role: "user", Content: "What is TTFT?"},
			{Role: "assistant", Content: "Time to first token."},
			{Role: "user", Content: "And TPOT?"},
		},
	}

	want := "system: You are a concise assistant.\n" +
		"user: What is TTFT?\n" +
		"assistant: Time to first token.\n" +
		"user: And TPOT?\n"

	if got := ExtractPrompt(req); got != want {
		t.Errorf("ExtractPrompt(value) = %q, want %q", got, want)
	}
	if got := ExtractPrompt(&req); got != want {
		t.Errorf("ExtractPrompt(ptr) = %q, want %q", got, want)
	}
}

func TestExtractPromptSharedSystemPrefixConsistency(t *testing.T) {
	systemPrompt := "You are a helpful coding assistant with strict guidelines."

	reqA := ChatCompletionRequest{
		Messages: []ChatMessage{
			{Role: "system", Content: systemPrompt},
			{Role: "user", Content: "Question A"},
		},
	}
	reqB := ChatCompletionRequest{
		Messages: []ChatMessage{
			{Role: "system", Content: systemPrompt},
			{Role: "user", Content: "Question B"},
		},
	}

	pA := ExtractPrompt(reqA)
	pB := ExtractPrompt(reqB)
	expectedSharedPrefix := "system: " + systemPrompt + "\nuser: "

	if !strings.HasPrefix(pA, expectedSharedPrefix) {
		t.Errorf("pA = %q missing prefix %q", pA, expectedSharedPrefix)
	}
	if !strings.HasPrefix(pB, expectedSharedPrefix) {
		t.Errorf("pB = %q missing prefix %q", pB, expectedSharedPrefix)
	}
	if pA == pB {
		t.Errorf("expected distinct full prompts, both were %q", pA)
	}
}

func TestExtractPromptUnifiedRequestAndNilSafety(t *testing.T) {
	// Completion via unified Request
	compBody := []byte(`{"model":"m","prompt":"hello world","max_tokens":16,"stream":true}`)
	compReq, err := ParseRequest(compBody)
	if err != nil {
		t.Fatalf("ParseRequest completion failed: %v", err)
	}
	if got := ExtractPrompt(compReq); got != "hello world" {
		t.Errorf("ExtractPrompt(compReq) = %q, want %q", got, "hello world")
	}

	// Chat via unified Request
	chatBody := []byte(`{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hi"}]}`)
	chatReq, err := ParseRequest(chatBody)
	if err != nil {
		t.Fatalf("ParseRequest chat failed: %v", err)
	}
	wantChat := "system: sys\nuser: hi\n"
	if got := ExtractPrompt(&chatReq); got != wantChat {
		t.Errorf("ExtractPrompt(&chatReq) = %q, want %q", got, wantChat)
	}

	// Nil safety
	var nilComp *CompletionRequest
	var nilChat *ChatCompletionRequest
	var nilReq *Request
	if got := ExtractPrompt(nil); got != "" {
		t.Errorf("ExtractPrompt(nil) = %q, want empty", got)
	}
	if got := ExtractPrompt(nilComp); got != "" {
		t.Errorf("ExtractPrompt(nilComp) = %q, want empty", got)
	}
	if got := ExtractPrompt(nilChat); got != "" {
		t.Errorf("ExtractPrompt(nilChat) = %q, want empty", got)
	}
	if got := ExtractPrompt(nilReq); got != "" {
		t.Errorf("ExtractPrompt(nilReq) = %q, want empty", got)
	}

	// Invalid JSON
	if _, err := ParseRequest([]byte(`{invalid`)); err == nil {
		t.Error("ParseRequest invalid JSON succeeded, want error")
	}
}
