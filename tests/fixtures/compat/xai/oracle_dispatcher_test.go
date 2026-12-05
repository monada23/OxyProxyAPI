package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
	auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	ex "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestOxyDispatcherFinishExport(t *testing.T) {
	root := os.Getenv("OXY_FIXTURE_ROOT")
	if root == "" {
		t.Fatal("OXY_FIXTURE_ROOT required")
	}
	request := map[string]any{"model": "grok-4.6", "input": []any{}, "tools": []any{map[string]any{"type": "namespace", "name": "n", "tools": []any{map[string]any{"type": "custom", "name": "apply_patch"}, map[string]any{"type": "function", "name": "lookup", "parameters": map[string]any{"type": "object"}}}}}}
	tools := request["tools"].([]any)
	for i := 0; i < 201; i++ {
		tools = append(tools, map[string]any{"type": "function", "name": fmt.Sprintf("pad_%d", i), "parameters": map[string]any{"type": "object"}})
	}
	request["tools"] = tools
	patch := `{"name":"apply_patch","arguments":{"input":"p"}}`
	ordinary := `{"name":"lookup","arguments":{"q":"x"}}`
	added := `{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"i","call_id":"c","name":"n","arguments":""}}`
	done := func(args string) string {
		b, _ := json.Marshal(args)
		return fmt.Sprintf(`{"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","id":"i","call_id":"c","name":"n","arguments":%s}}`, b)
	}
	snapshot := func(args string) string {
		b, _ := json.Marshal(args)
		return fmt.Sprintf(`{"type":"response.function_call_arguments.done","item_id":"i","arguments":%s}`, b)
	}
	terminal := `{"type":"response.completed","sequence_number":20,"response":{"id":"r","object":"response","status":"completed","output":[]}}`
	cases := []struct {
		name   string
		events []string
	}{
		{"valid_patch", []string{added, snapshot(patch), done(patch), terminal}},
		{"patch_then_ordinary", []string{added, snapshot(patch), snapshot(ordinary), done(ordinary), terminal}},
		{"ordinary_then_patch", []string{added, snapshot(ordinary), snapshot(patch), done(patch), terminal}},
		{"conflicting_inputs", []string{added, snapshot(patch), done(`{"name":"apply_patch","arguments":{"input":"q"}}`), terminal}},
		{"malformed_delta", []string{added, `{"type":"response.function_call_arguments.delta","item_id":"i","delta":"{"}`, done(patch), terminal}},
		{"missing_arguments", []string{added, done(`{"name":"apply_patch"}`), terminal}},
		{"bad_patch_wrapper", []string{added, done(`{"name":"apply_patch","arguments":{"input":"p","extra":true}}`), terminal}},
		{"unfinished_dispatcher", []string{added}},
		{"completed_patch_without_response", []string{added, done(patch)}},
		{"premature_sentinel", []string{added, done(patch), `[DONE]`}},
		{"ordinary_child", []string{added, done(ordinary), terminal}},
		{"late_identity", []string{`{"type":"response.output_item.added","output_index":0,"item":{"type":"function_call","id":"i"}}`, snapshot(patch), done(patch), terminal}},
		{"identity_conflict", []string{added, `{"type":"response.function_call_arguments.done","item_id":"different","call_id":"c","arguments":"{\"name\":\"apply_patch\",\"arguments\":{\"input\":\"p\"}}"}`, done(patch), terminal}},
	}
	var output []any
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				for _, event := range tc.events {
					fmt.Fprintf(w, "data: %s\n\n", event)
				}
			}))
			defer server.Close()
			payload, _ := json.Marshal(request)
			executor := NewXAIExecutor(&config.Config{})
			result, err := executor.ExecuteStream(context.Background(), &auth.Auth{ID: "fixture", Attributes: map[string]string{"api_key": "key", "base_url": server.URL + "/v1"}}, ex.Request{Model: "grok-4.6", Payload: payload}, ex.Options{SourceFormat: tr.FormatOpenAIResponse, OriginalRequest: payload})
			if err != nil {
				t.Fatal(err)
			}
			var chunks []json.RawMessage
			var streamError string
			for chunk := range result.Chunks {
				if chunk.Err != nil {
					streamError = chunk.Err.Error()
					continue
				}
				raw := chunk.Payload
				if len(raw) > 5 && string(raw[:5]) == "data:" {
					raw = raw[5:]
				}
				var value json.RawMessage
				if json.Unmarshal(raw, &value) == nil {
					chunks = append(chunks, value)
				}
			}
			output = append(output, map[string]any{"name": tc.name, "upstream": tc.events, "output": chunks, "error": streamError})
		})
	}
	b, err := json.MarshalIndent(map[string]any{"source_revision": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "request": request, "cases": output}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, "xai", "dispatcher_edges.json"), b, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestOxyMetaPatchFailureExport(t *testing.T) {
	root := os.Getenv("OXY_FIXTURE_ROOT")
	if root == "" {
		t.Fatal("OXY_FIXTURE_ROOT required")
	}
	request := json.RawMessage(`{"model":"muse-ember-1.0","input":[],"tools":[{"type":"custom","name":"apply_patch"}]}`)
	cases := []struct {
		name   string
		events []string
	}{
		{"invalid_wrapper", []string{`{"type":"response.created","sequence_number":5,"response":{"id":"r"}}`, `{"type":"response.output_item.done","output_index":0,"item":{"type":"function_call","id":"i","call_id":"c","name":"apply_patch","arguments":"{\"input\":\"p\",\"extra\":true}"}}`}},
		{"unfinished_patch", []string{`{"type":"response.output_item.added","sequence_number":4,"output_index":0,"item":{"type":"function_call","id":"i","call_id":"c","name":"apply_patch","arguments":""}}`}},
		{"complete_arguments_without_response", []string{`{"type":"response.output_item.done","sequence_number":9,"output_index":0,"item":{"type":"function_call","id":"i","call_id":"c","name":"apply_patch","arguments":"{\"input\":\"p\"}"}}`}},
		{"premature_sentinel", []string{`{"type":"response.created","sequence_number":2,"response":{"id":"r"}}`, `[DONE]`}},
	}
	var output []any
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				for _, event := range tc.events {
					fmt.Fprintf(w, "data: %s\n\n", event)
				}
			}))
			defer server.Close()
			result, err := NewMetaExecutor(&config.Config{}).ExecuteStream(context.Background(), &auth.Auth{ID: "fixture", Attributes: map[string]string{"api_key": "key", "base_url": server.URL + "/v1"}}, ex.Request{Model: "muse-ember-1.0", Payload: request}, ex.Options{SourceFormat: tr.FormatOpenAIResponse, OriginalRequest: request})
			if err != nil {
				t.Fatal(err)
			}
			var chunks []json.RawMessage
			var streamError string
			for chunk := range result.Chunks {
				if chunk.Err != nil {
					streamError = chunk.Err.Error()
					continue
				}
				raw := chunk.Payload
				if len(raw) > 5 && string(raw[:5]) == "data:" {
					raw = raw[5:]
				}
				var value json.RawMessage
				if json.Unmarshal(raw, &value) == nil {
					chunks = append(chunks, value)
				}
			}
			output = append(output, map[string]any{"name": tc.name, "upstream": tc.events, "output": chunks, "error": streamError})
		})
	}
	b, err := json.MarshalIndent(map[string]any{"source_revision": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "request": request, "cases": output}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, "meta", "patch_failures.json"), b, 0600); err != nil {
		t.Fatal(err)
	}
}
