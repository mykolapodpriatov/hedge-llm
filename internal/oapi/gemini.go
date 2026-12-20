package oapi

import (
	"encoding/json"
	"fmt"
	"strings"
)

// geminiGenerate is the subset of a generateContent response this adapter reads.
// Live HTTP is out of scope: callers pass a fixture.
type geminiGenerate struct {
	ResponseID   string `json:"responseId"`
	ModelVersion string `json:"modelVersion"`
	Candidates   []struct {
		FinishReason string `json:"finishReason"`
		Content      struct {
			Parts []struct {
				Text string `json:"text"`
			} `json:"parts"`
		} `json:"content"`
	} `json:"candidates"`
	UsageMetadata struct {
		PromptTokenCount     int `json:"promptTokenCount"`
		CandidatesTokenCount int `json:"candidatesTokenCount"`
		TotalTokenCount      int `json:"totalTokenCount"`
	} `json:"usageMetadata"`
}

// NormalizeGeminiGenerateContent turns one Gemini generateContent body into
// the non-streaming chat completion the proxy already returns. Text parts of
// the first candidate are joined in order. No candidates, or a candidate with
// no text, is an error so the engine can treat the backend as failed.
func NormalizeGeminiGenerateContent(data []byte) (Response, error) {
	var msg geminiGenerate
	if err := json.Unmarshal(data, &msg); err != nil {
		return Response{}, fmt.Errorf("hedge-llm: gemini generateContent: %w", err)
	}
	if len(msg.Candidates) == 0 {
		return Response{}, fmt.Errorf("hedge-llm: gemini generateContent: empty candidates")
	}
	var text strings.Builder
	for _, part := range msg.Candidates[0].Content.Parts {
		text.WriteString(part.Text)
	}
	if text.Len() == 0 {
		return Response{}, fmt.Errorf("hedge-llm: gemini generateContent: empty candidate")
	}
	total := msg.UsageMetadata.TotalTokenCount
	if total == 0 {
		total = msg.UsageMetadata.PromptTokenCount + msg.UsageMetadata.CandidatesTokenCount
	}
	return Response{
		ID:     msg.ResponseID,
		Object: "chat.completion",
		Model:  msg.ModelVersion,
		Choices: []Choice{{
			Index: 0,
			Message: ResponseMessage{
				Role:    "assistant",
				Content: text.String(),
			},
			FinishReason: geminiFinish(msg.Candidates[0].FinishReason),
		}},
		Usage: Usage{
			PromptTokens:     msg.UsageMetadata.PromptTokenCount,
			CompletionTokens: msg.UsageMetadata.CandidatesTokenCount,
			TotalTokens:      total,
		},
	}, nil
}

func geminiFinish(reason string) string {
	switch reason {
	case "MAX_TOKENS":
		return "length"
	case "SAFETY":
		return "content_filter"
	default:
		return "stop"
	}
}
