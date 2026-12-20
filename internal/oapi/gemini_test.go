package oapi

import "testing"

func TestNormalizeGeminiGenerateContentText(t *testing.T) {
	raw := []byte(`{
		"responseId": "resp_1",
		"modelVersion": "gemini-2.0-flash",
		"candidates": [{
			"finishReason": "STOP",
			"content": {"role": "model", "parts": [{"text": "Hello"}, {"text": " there"}]}
		}],
		"usageMetadata": {
			"promptTokenCount": 10,
			"candidatesTokenCount": 2,
			"totalTokenCount": 12
		}
	}`)
	got, err := NormalizeGeminiGenerateContent(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got.Object != "chat.completion" || got.ID != "resp_1" || got.Model != "gemini-2.0-flash" {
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

func TestNormalizeGeminiGenerateContentEmptyCandidate(t *testing.T) {
	cases := []string{
		`{"candidates": []}`,
		`{"candidates": [{"content": {"parts": []}, "finishReason": "STOP"}]}`,
		`{"candidates": [{"content": {"parts": [{"text": ""}]}}]}`,
	}
	for _, raw := range cases {
		if _, err := NormalizeGeminiGenerateContent([]byte(raw)); err == nil {
			t.Fatalf("expected error for %s", raw)
		}
	}
}
