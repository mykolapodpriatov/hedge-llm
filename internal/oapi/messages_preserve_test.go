package oapi

import (
	"encoding/json"
	"reflect"
	"testing"
)

// Messages must reach the upstream exactly as the client sent them: the
// typed Message view only models role/content/name, so structured content
// parts (vision), assistant tool_calls, and tool-result messages would
// otherwise be rejected or silently stripped on the way through.
func TestDecodeEncodePreservesMessageShapes(t *testing.T) {
	body := []byte(`{
		"model": "client-model",
		"messages": [
			{"role":"user","content":[
				{"type":"text","text":"what is in this image?"},
				{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}}
			]},
			{"role":"assistant","content":null,"tool_calls":[
				{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{}"}}
			]},
			{"role":"tool","tool_call_id":"call_1","content":"result"}
		]
	}`)
	req, err := DecodeRequest(body)
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}
	if len(req.Messages) != 3 {
		t.Fatalf("Messages=%+v, want 3", req.Messages)
	}
	if req.Messages[2].Role != "tool" || req.Messages[2].Content != "result" {
		t.Errorf("typed view of tool message=%+v", req.Messages[2])
	}

	out, err := req.EncodeUpstream("upstream-model")
	if err != nil {
		t.Fatalf("EncodeUpstream: %v", err)
	}
	var got struct {
		Messages []json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	var want struct {
		Messages []json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(body, &want); err != nil {
		t.Fatal(err)
	}
	// Compare semantically: key order/whitespace may differ, values may not.
	decode := func(raws []json.RawMessage) []any {
		vals := make([]any, len(raws))
		for i, raw := range raws {
			if err := json.Unmarshal(raw, &vals[i]); err != nil {
				t.Fatal(err)
			}
		}
		return vals
	}
	if !reflect.DeepEqual(decode(got.Messages), decode(want.Messages)) {
		t.Errorf("upstream messages=%s, want %s", out, body)
	}
}
