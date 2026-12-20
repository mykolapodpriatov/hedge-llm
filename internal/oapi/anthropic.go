package oapi

import (
	"encoding/json"
	"fmt"
	"strings"
)

// anthropicMessage is the subset of a Messages API response this adapter reads.
// Live HTTP is out of scope: callers pass a fixture.
type anthropicMessage struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StopReason string `json:"stop_reason"`
	Usage      struct {
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
}

// NormalizeAnthropicMessage turns one Anthropic Messages response into the
// non-streaming chat completion the proxy already returns. Text blocks are
// joined in order. A body with no text block still returns a completion whose
// message content is empty. Invalid JSON is an error.
func NormalizeAnthropicMessage(data []byte) (Response, error) {
	var msg anthropicMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return Response{}, fmt.Errorf("hedge-llm: anthropic message: %w", err)
	}
	var text strings.Builder
	for _, block := range msg.Content {
		if block.Type == "text" {
			text.WriteString(block.Text)
		}
	}
	return Response{
		ID:     msg.ID,
		Object: "chat.completion",
		Model:  msg.Model,
		Choices: []Choice{{
			Index: 0,
			Message: ResponseMessage{
				Role:    "assistant",
				Content: text.String(),
			},
			FinishReason: anthropicFinish(msg.StopReason),
		}},
		Usage: Usage{
			PromptTokens:     msg.Usage.InputTokens,
			CompletionTokens: msg.Usage.OutputTokens,
			TotalTokens:      msg.Usage.InputTokens + msg.Usage.OutputTokens,
		},
	}, nil
}

func anthropicFinish(reason string) string {
	switch reason {
	case "end_turn", "stop_sequence", "":
		return "stop"
	case "max_tokens":
		return "length"
	case "tool_use":
		return "tool_calls"
	default:
		return "stop"
	}
}
