package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/auth/copilot"
	x "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestOxyCopilotEdgesExport(t *testing.T) {
	out := os.Getenv("OXY_FIXTURE_OUT")
	if out == "" {
		t.Fatal("OXY_FIXTURE_OUT required")
	}
	var edges []map[string]any
	for _, input := range []string{
		`{"max_tokens":32,"prompt_cache_options":{"mode":"explicit"},"messages":[{"role":"user","content":"hello"}]}`,
		`{"max_tokens":32,"system":"policy","tools":[{"name":"eager","input_schema":{"type":"object"}},{"name":"late","defer_loading":true,"input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"},{"role":"assistant","content":[{"type":"thinking","thinking":"private","signature":"sig"}]}]}`,
		`{"max_tokens":32,"messages":[{"role":"user","content":"hello"}],"metadata":{"cache_read":"caller-data"},"cache_control":{"type":"ephemeral"}}`,
	} {
		a := copilotTestAuth(t, "fixture", "claude-opus-5", copilot.Messages)
		e := NewCopilotExecutor(nil)
		p, err := e.prepare(t.Context(), a, x.Request{Model: "copilot/claude-opus-5", Payload: []byte(input)}, x.Options{SourceFormat: tr.FormatClaude}, false, false)
		if err != nil {
			t.Fatal(err)
		}
		edges = append(edges, map[string]any{"input": json.RawMessage(input), "wire": json.RawMessage(p.body)})
	}
	var hooks []map[string]any
	for _, tc := range []struct {
		format                  tr.Format
		endpoint, input, frames string
	}{
		{tr.FormatClaude, copilot.Messages, `{"max_tokens":16,"messages":[{"role":"user","content":"hi"}]}`, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"original\"}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"},
		{tr.FormatOpenAIResponse, copilot.Responses, `{"input":"hi"}`, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"original\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[]}}\n\n"},
	} {
		h := &copilotStreamHooks{}
		tr.SetPluginHooks(h)
		a := copilotTestAuth(t, "fixture", "claude-opus-5", tc.endpoint)
		ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(tc.frames)), Request: r}, nil
		}))
		r, err := NewCopilotExecutor(nil).ExecuteStream(ctx, a, x.Request{Model: "copilot/claude-opus-5", Payload: []byte(tc.input)}, x.Options{SourceFormat: tc.format, Stream: true})
		if err != nil {
			t.Fatal(err)
		}
		var delivered strings.Builder
		for chunk := range r.Chunks {
			if chunk.Err != nil {
				t.Fatal(chunk.Err)
			}
			delivered.Write(chunk.Payload)
		}
		hooks = append(hooks, map[string]any{"source": tc.format.String(), "endpoint": tc.endpoint, "input": json.RawMessage(tc.input), "upstream": tc.frames, "output": delivered.String(), "before": h.before, "after": h.after})
		tr.SetPluginHooks(nil)
	}
	const first = `{"id":"chat-first","model":"gemini-4-neon","choices":[{"index":0,"message":{"role":"assistant","content":null,"reasoning_text":"visible trace","reasoning_opaque":"OPAQUE-ONLY","tool_calls":[{"id":"a","type":"function","function":{"name":"sample","arguments":"{}"},"extra_content":{"google":{"thought_signature":"SIGNATURE-ONLY"}}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`
	const replayInput = `{"messages":[{"role":"user","content":"sample"}]}`
	const continuation = `{"messages":[{"role":"user","content":"sample"},{"role":"assistant","content":[{"type":"tool_use","id":"a","name":"sample","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"done"}]}]}`
	a := copilotTestAuth(t, "fixture", "gemini-4-neon", copilot.Chat)
	e := NewCopilotExecutor(nil)
	opts := x.Options{SourceFormat: tr.FormatClaude, Metadata: map[string]any{x.CanonicalSessionIDMetadataKey: "session", x.CallerScopeMetadataKey: "caller"}}
	ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(first)), Request: r}, nil
	}))
	delivered, err := e.Execute(ctx, a, x.Request{Model: "gemini-4-neon", Payload: []byte(replayInput)}, opts)
	if err != nil {
		t.Fatal(err)
	}
	next, err := e.prepare(ctx, a, x.Request{Model: "gemini-4-neon", Payload: []byte(continuation)}, opts, false, false)
	if err != nil {
		t.Fatal(err)
	}
	replay := map[string]any{"model": "gemini-4-neon", "source": "claude", "endpoint": copilot.Chat, "input": json.RawMessage(replayInput), "upstream": first, "output": string(delivered.Payload), "continuation": json.RawMessage(continuation), "wire": json.RawMessage(next.body)}
	var phases []map[string]any
	for _, verdict := range []string{`{"assessment":"approve","feedback":"Correct","defect":null}`, `{"assessment":"revise","feedback":"Fix the defect","defect":{"target":"draft","evidence":"missing correction"}}`} {
		a := copilotTestAuth(t, "fixture", "claude-opus-5", copilot.Chat)
		var meta copilot.AutoMetadata
		if err := json.Unmarshal([]byte(`{"tiers":[{"id":"hydrafusion-max","enabled":true}]}`), &meta); err != nil {
			t.Fatal(err)
		}
		a.CopilotCatalog = a.CopilotCatalog.WithAuto(meta)
		var wire []json.RawMessage
		var upstream []string
		var paths []string
		ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", roundTripFunc(func(r *http.Request) (*http.Response, error) {
			b, _ := io.ReadAll(r.Body)
			wire = append(wire, json.RawMessage(b))
			paths = append(paths, r.URL.Path)
			var reply string
			if r.URL.Path == "/model/fusion" {
				reply = fmt.Sprintf(`{"fusion_mode":"hydrafusion-max","fusion_pattern":"critique","plan_version":"2","session":{"token":"fixture-private","expires_at":%d},"steps":[{"role":"draft","model_id":"claude-opus-5"},{"role":"critic","model_id":"claude-opus-5"},{"role":"revision","model_id":"claude-opus-5"}]}`, time.Now().Add(time.Hour).Unix())
			} else {
				text := "draft"
				if len(wire) == 3 {
					text = verdict
				}
				if len(wire) == 4 {
					text = "revision"
				}
				reply = fmt.Sprintf(`{"id":"phase-%d","model":"claude-opus-5","choices":[{"index":0,"message":{"role":"assistant","content":%q},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`, len(wire), text)
			}
			upstream = append(upstream, reply)
			return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(reply)), Request: r}, nil
		}))
		input := `{"messages":[{"role":"user","content":"hello"}]}`
		result, err := NewCopilotExecutor(nil).WithClock(func() time.Time { return time.Unix(1700000000, 0) }).Execute(ctx, a, x.Request{Model: copilot.FusionMaxModel, Payload: []byte(input)}, x.Options{SourceFormat: tr.FormatOpenAI})
		if err != nil {
			t.Fatal(err)
		}
		phases = append(phases, map[string]any{"input": json.RawMessage(input), "verdict": verdict, "wire": wire, "paths": paths, "upstream": upstream, "output": string(result.Payload)})
	}
	var errors []map[string]any
	for _, input := range []string{`{"error":{"code":"rate_limit_exceeded"}}`, `{"type":"response.failed","response":{"error":{"message":"failed"}}}`, `{"status":"failed"}`, `{"choices":[]}`} {
		item := map[string]any{"input": json.RawMessage(input), "status": 0}
		if err := copilotResponseError([]byte(input)); err != nil {
			item["message"] = err.Error()
			if s, ok := err.(x.StatusError); ok {
				item["status"] = s.StatusCode()
			}
		}
		errors = append(errors, item)
	}
	data, err := json.MarshalIndent(map[string]any{"source_sha": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "cache": edges, "hooks": hooks, "replay": replay, "phases": phases, "errors": errors}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(out, "edges.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
