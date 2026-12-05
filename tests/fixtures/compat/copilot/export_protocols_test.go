package executor

import (
	"context"
	"encoding/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/auth/copilot"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
	x "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOxyProxyCopilotFixtureExport(t *testing.T) {
	out := os.Getenv("OXY_FIXTURE_OUT")
	if out == "" {
		t.Fatal("OXY_FIXTURE_OUT required")
	}
	type protocol struct {
		Format                    tr.Format
		Path, Input, Flat, Stream string
	}
	protocols := []protocol{
		{tr.FormatOpenAI, copilot.Chat, `{"messages":[{"role":"user","content":"hello"}]}`, `{"id":"chat-1","model":"claude-opus-5","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"success"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`, "data: {\"id\":\"chat-1\",\"model\":\"claude-opus-5\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"success\"},\"finish_reason\":null}]}\n\ndata: {\"id\":\"chat-1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":1,\"total_tokens\":4}}\n\ndata: [DONE]\n\n"},
		{tr.FormatClaude, copilot.Messages, `{"max_tokens":128,"messages":[{"role":"user","content":"hello"}]}`, `{"id":"msg_1","type":"message","model":"claude-opus-5","role":"assistant","content":[{"type":"text","text":"success"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":1}}`, "data: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-opus-5\",\"role\":\"assistant\",\"content\":[],\"usage\":{\"input_tokens\":3}}}\n\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"success\"}}\n\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":1}}\n\ndata: {\"type\":\"message_stop\"}\n\n"},
		{tr.FormatOpenAIResponse, copilot.Responses, `{"input":"hello"}`, `{"id":"resp_1","object":"response","model":"claude-opus-5","status":"completed","output":[{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"output_text","text":"success"}]}],"usage":{"input_tokens":3,"output_tokens":1,"total_tokens":4}}`, "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"model\":\"claude-opus-5\",\"status\":\"in_progress\"}}\n\ndata: {\"type\":\"response.output_text.delta\",\"output_index\":0,\"content_index\":0,\"delta\":\"success\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"model\":\"claude-opus-5\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":1}}}\n\n"},
	}
	var fixtures []map[string]any
	for _, source := range protocols {
		for _, target := range protocols {
			for _, stream := range []bool{false, true} {
				e := NewCopilotExecutor(nil)
				auth := copilotTestAuth(t, "fixture", "claude-opus-5", target.Path)
				req := x.Request{Model: "copilot/claude-opus-5", Payload: []byte(source.Input)}
				opts := x.Options{SourceFormat: source.Format, OriginalRequest: req.Payload, Stream: stream}
				var wire json.RawMessage
				var headers http.Header
				upstream := target.Flat
				if stream {
					upstream = target.Stream
				}
				ctx := context.WithValue(t.Context(), "cliproxy.roundtripper", roundTripFunc(func(r *http.Request) (*http.Response, error) {
					b, err := io.ReadAll(r.Body)
					if err != nil {
						return nil, err
					}
					wire = json.RawMessage(b)
					headers = r.Header.Clone()
					return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(upstream)), Request: r}, nil
				}))
				var output strings.Builder
				if stream {
					res, err := e.ExecuteStream(ctx, auth, req, opts)
					if err != nil {
						t.Fatal(err)
					}
					for chunk := range res.Chunks {
						if chunk.Err != nil {
							t.Fatal(chunk.Err)
						}
						output.Write(chunk.Payload)
					}
				} else {
					res, err := e.Execute(ctx, auth, req, opts)
					if err != nil {
						t.Fatal(err)
					}
					output.Write(res.Payload)
				}
				for _, name := range []string{"X-Interaction-Id", "X-Agent-Task-Id", "X-Client-Session-Id"} {
					headers.Del(name)
				}
				fixtures = append(fixtures, map[string]any{"source": source.Format.String(), "target": target.Format.String(), "endpoint": target.Path, "input": json.RawMessage(source.Input), "stream": stream, "wire": wire, "headers": headers, "upstream": upstream, "output": output.String()})
			}
		}
	}
	data, err := json.MarshalIndent(map[string]any{"source_sha": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "cases": fixtures}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(out, 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(out, "protocols.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
