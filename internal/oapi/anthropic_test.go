package oapi

import "testing"

func TestNormalizeAnthropicMessageText(t *testing.T) {
	raw := []byte(`{
		"id": "msg_01",
		"type": "message",
		"role": "assistant",
		"model": "claude-3",
		"content": [
			{"type": "text", "text": "Hello"},
			{"type": "text", "text": " there"}
		],
		"stop_reason": "end_turn",
		"usage": {"input_tokens": 10, "output_tokens": 2}
	}`)
	got, err := NormalizeAnthropicMessage(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.Object != "chat.completion" || got.ID != "msg_01" || got.Model != "claude-3" {
		t.Fatalf("header=%+v", got)
	}
	if len(got.Choices) != 1 {
		t.Fatalf("choices=%d", len(got.Choices))
	}
	msg := got.Choices[0].Message
	if msg.Role != "assistant" || msg.Content != "Hello there" {
		t.Fatalf("message=%+v", msg)
	}
	if got.Choices[0].FinishReason != "stop" {
		t.Fatalf("finish=%q", got.Choices[0].FinishReason)
	}
	if got.Usage.PromptTokens != 10 || got.Usage.CompletionTokens != 2 || got.Usage.TotalTokens != 12 {
		t.Fatalf("usage=%+v", got.Usage)
	}
}

func TestNormalizeAnthropicMessageNoText(t *testing.T) {
	raw := []byte(`{
		"id": "msg_02",
		"model": "claude-3",
		"content": [{"type": "tool_use", "text": "ignored"}],
		"stop_reason": "tool_use"
	}`)
	got, err := NormalizeAnthropicMessage(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Choices) != 1 || got.Choices[0].Message.Content != "" {
		t.Fatalf("content=%q", got.Choices[0].Message.Content)
	}
	if got.Choices[0].FinishReason != "tool_calls" {
		t.Fatalf("finish=%q", got.Choices[0].FinishReason)
	}
}

func TestNormalizeAnthropicMessageRejectsBadJSON(t *testing.T) {
	if _, err := NormalizeAnthropicMessage([]byte(`{`)); err == nil {
		t.Fatal("expected error")
	}
}
