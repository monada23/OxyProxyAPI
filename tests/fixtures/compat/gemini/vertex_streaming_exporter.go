package executor

import (
	"context"
	"encoding/json"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	exec "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/MoeForge/moego/ojson"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
	common "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/common"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	"strings"
)

func TestOxyVertexStreamingExport(t *testing.T) {
	inputPath := os.Getenv("OXY_VERTEX_CASES")
	var cases []struct {
		Name       string            `json:"name"`
		Chunks     []json.RawMessage `json:"chunks"`
		Original   json.RawMessage   `json:"original"`
		Translated json.RawMessage   `json:"translated"`
	}
	data, err := os.ReadFile(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	var outputs []map[string]any
	for _, c := range cases {
		asm := common.NewVertexPartialArgsAssembler()
		if len(c.Original) > 0 {
			asm.SetArgumentCleaner(func(raw string) string {
				return util.CleanClaudeToolArgumentsWithTranslated(raw, "fn", c.Original, c.Translated)
			})
		}
		var deltas []string
		var dones, accepts []bool
		for _, chunk := range c.Chunks {
			accepts = append(accepts, asm.CanAcceptContinuation(ojson.ParseBytes(chunk)))
			delta, done := asm.PushFunctionCall(ojson.ParseBytes(chunk))
			if asm.Err() != nil {
				t.Fatalf("%s: %v", c.Name, asm.Err())
			}
			deltas = append(deltas, delta)
			dones = append(dones, done)
		}
		rawChunks := make([]string, len(c.Chunks))
		for i, chunk := range c.Chunks {
			rawChunks[i] = string(chunk)
		}
		outputs = append(outputs, map[string]any{"name": c.Name, "chunks": c.Chunks, "raw_chunks": rawChunks, "deltas": deltas, "done": dones, "accepts": accepts, "full": asm.FullArguments(), "original": c.Original, "translated": c.Translated})
	}
	original := []byte(`{"model":"gemini-2.5-flash","messages":[{"role":"user","content":"hello"}],"max_tokens":64,"tools":[{"name":"fn","input_schema":{"type":"object","properties":{"city":{"type":"string"}},"additionalProperties":false}}]}`)
	sig := "EhgKFgEBAQEBAQEBAQEBAQEBAQEBAQEBAQE="
	frames := []string{
		`{"responseId":"vertex-fixture","modelVersion":"gemini-2.5-flash","candidates":[{"index":0,"content":{"parts":[{"functionCall":{"id":"call_1","name":"fn","partialArgs":[{"jsonPath":"$.city","stringValue":"New ","willContinue":true}],"willContinue":true},"thoughtSignature":"` + sig + `"}]}}]}`,
		`{"responseId":"vertex-fixture","candidates":[{"index":0,"content":{"parts":[{"functionCall":{"name":"fn","partialArgs":[{"jsonPath":"$.city","stringValue":"York"}],"willContinue":false}}]}}]}`,
		`{"responseId":"vertex-fixture","candidates":[{"index":0,"content":{"parts":[{"functionCall":{"id":"call_2","name":"fn","partialArgs":[{"jsonPath":"$.city","stringValue":"Paris"}],"willContinue":false}}]}}]}`,
		`{"responseId":"vertex-fixture","candidates":[{"index":0,"finishReason":"STOP","content":{"parts":[]}}],"usageMetadata":{"promptTokenCount":11,"candidatesTokenCount":4,"totalTokenCount":15}}`,
	}
	var pairs []map[string]any
	for _, target := range []tr.Format{tr.FormatGemini, tr.FormatAntigravity} {
		for _, source := range []tr.Format{tr.FormatClaude, tr.FormatOpenAI, tr.FormatOpenAIResponse, tr.FormatInteractions} {
			if target == tr.FormatGemini && source == tr.FormatInteractions {
				continue
			}
			input := original
			if source == tr.FormatOpenAI {
				input = []byte(`{"model":"gemini-2.5-flash","messages":[{"role":"user","content":"hello"}],"tools":[{"type":"function","function":{"name":"fn","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}]}`)
			}
			if source == tr.FormatOpenAIResponse {
				input = []byte(`{"model":"gemini-2.5-flash","input":"hello","tools":[{"type":"function","name":"fn","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}]}`)
			}
			if source == tr.FormatInteractions {
				input = []byte(`{"model":"gemini-2.5-flash","input":[{"type":"user_input","content":[{"type":"text","text":"hello"}]}],"tools":[{"type":"function","name":"fn","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}]}`)
			}
			req := tr.Default().TranslateRequestEnvelope(context.Background(), source, target, tr.RequestEnvelope{Format: source, Model: "gemini-2.5-flash", Body: input})
			if req.Err != nil {
				t.Fatal(req.Err)
			}
			var state any
			var events []string
			var wrapped []json.RawMessage
			for _, frame := range frames {
				if target == tr.FormatAntigravity {
					frame = `{"response":` + frame + `}`
				}
				wrapped = append(wrapped, json.RawMessage(frame))
				for _, event := range tr.TranslateStream(context.Background(), target, source, "gemini-2.5-flash", input, req.Body, []byte("data: "+frame), &state) {
					events = append(events, string(event))
				}
			}
			for _, event := range tr.TranslateStream(context.Background(), target, source, "gemini-2.5-flash", input, req.Body, []byte("data: [DONE]"), &state) {
				events = append(events, string(event))
			}
			replay := vertexReplay(t, source, input, events)
			replayReq := tr.Default().TranslateRequestEnvelope(context.Background(), source, target, tr.RequestEnvelope{Format: source, Model: "gemini-2.5-flash", Body: replay})
			if replayReq.Err != nil {
				t.Fatal(replayReq.Err)
			}
			nativeEvents, nativeCalls := vertexNative(t, target, source, input, replay, wrapped)
			pairs = append(pairs, map[string]any{"name": string(source) + "->" + string(target), "source": source, "target": target, "original": json.RawMessage(input), "translated": json.RawMessage(req.Body), "frames": wrapped, "events": events, "native_events": nativeEvents, "native_calls": nativeCalls, "replay": json.RawMessage(replay), "translated_replay": json.RawMessage(replayReq.Body)})
		}
	}
	var replayCases []map[string]any
	for _, c := range []struct {
		name  string
		steps string
	}{
		{"pending-next", `[{"type":"thought","signature":"sig-one"},{"type":"function_call","id":"one","name":"fn","arguments":{}}]`},
		{"pending-replacement", `[{"type":"thought","signature":"sig-one"},{"type":"thought","signature":"sig-two"},{"type":"function_call","id":"one","name":"fn","arguments":{}}]`},
		{"pending-model-output", `[{"type":"thought","signature":"sig-one"},{"type":"model_output","content":[{"type":"text","text":"answer"}]}]`},
		{"pending-end", `[{"type":"thought","signature":"sig-one"}]`},
		{"pending-result", `[{"type":"thought","signature":"sig-one"},{"type":"function_result","call_id":"one","name":"fn","result":{}},{"type":"function_call","id":"two","name":"fn","arguments":{}}]`},
		{"pending-explicit-call", `[{"type":"thought","signature":"sig-one"},{"type":"function_call","id":"one","name":"fn","arguments":{},"signature":"sig-two"}]`},
	} {
		input := []byte(`{"model":"gemini-2.5-flash","input":` + c.steps + `}`)
		result := tr.Default().TranslateRequestEnvelope(context.Background(), tr.FormatInteractions, tr.FormatAntigravity, tr.RequestEnvelope{Format: tr.FormatInteractions, Model: "gemini-2.5-flash", Body: input})
		if result.Err != nil {
			t.Fatal(result.Err)
		}
		replayCases = append(replayCases, map[string]any{"name": c.name, "original": json.RawMessage(input), "translated": json.RawMessage(result.Body)})
	}
	result := map[string]any{"sha": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "assemblers": outputs, "pairs": pairs, "interaction_replays": replayCases}
	result["sources"] = []string{"internal/translator/common/vertex_partial_args.go", "internal/translator/gemini/claude/gemini_claude_response.go", "internal/translator/gemini/openai/chat-completions/gemini_openai_response.go", "internal/translator/gemini/openai/responses/gemini_openai-responses_response.go", "internal/translator/antigravity/claude/antigravity_claude_response.go", "internal/translator/antigravity/interactions/interactions_antigravity_request.go", "internal/runtime/executor/gemini_executor.go", "internal/runtime/executor/antigravity_reasoning_replay.go"}
	data, err = json.MarshalIndent(result, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(os.Getenv("OXY_FIXTURE_OUT"), "vertex-streaming.json"), append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
}

func vertexReplay(t *testing.T, source tr.Format, input []byte, events []string) []byte {
	var root map[string]any
	if err := json.Unmarshal(input, &root); err != nil {
		t.Fatal(err)
	}
	blocks := map[int]map[string]any{}
	args := map[int]string{}
	var items []any
	calls := map[int]map[string]any{}
	for _, frame := range events {
		lines := strings.Split(frame, "\n")
		if strings.HasPrefix(strings.TrimSpace(frame), "{") {
			lines = []string{"data: " + frame}
		}
		for _, line := range lines {
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			var event map[string]any
			if json.Unmarshal([]byte(line[6:]), &event) != nil {
				continue
			}
			ty, _ := event["type"].(string)
			idx := int(ojson.Get(line[6:], "index").Int())
			if ty == "content_block_start" {
				blocks[idx] = event["content_block"].(map[string]any)
			}
			if ty == "content_block_delta" {
				delta := event["delta"].(map[string]any)
				if s, ok := delta["partial_json"].(string); ok {
					args[idx] += s
				}
				if s, ok := delta["signature"].(string); ok {
					blocks[idx]["signature"] = s
				}
			}
			if source == tr.FormatInteractions {
				eventType, _ := event["event_type"].(string)
				if eventType == "step.start" {
					blocks[idx] = event["step"].(map[string]any)
				}
				if eventType == "step.delta" {
					delta := event["delta"].(map[string]any)
					if s, ok := delta["arguments"].(string); ok {
						args[idx] += s
					}
					if s, ok := delta["signature"].(string); ok {
						blocks[idx]["signature"] = s
					}
				}
			}
			if ty == "response.output_item.done" {
				items = append(items, event["item"])
			}
			for _, c := range ojson.Get(line[6:], "choices.0.delta.tool_calls").Array() {
				i := int(c.Get("index").Int())
				if calls[i] == nil {
					calls[i] = map[string]any{"id": c.Get("id").String(), "type": "function", "function": map[string]any{"name": c.Get("function.name").String(), "arguments": ""}}
				}
				fn := calls[i]["function"].(map[string]any)
				fn["arguments"] = fn["arguments"].(string) + c.Get("function.arguments").String()
				if extra := c.Get("extra_content"); extra.Exists() {
					var v any
					_ = json.Unmarshal([]byte(extra.Raw), &v)
					calls[i]["extra_content"] = v
				}
			}
		}
	}
	if source == tr.FormatClaude {
		var content []any
		for i := 0; i < len(blocks); i++ {
			b := blocks[i]
			if b["type"] == "tool_use" {
				var value any = map[string]any{}
				if args[i] != "" {
					if err := json.Unmarshal([]byte(args[i]), &value); err != nil {
						t.Fatal(err)
					}
				}
				b["input"] = value
			}
			content = append(content, b)
		}
		root["messages"] = []any{map[string]any{"role": "assistant", "content": content}, map[string]any{"role": "user", "content": "continue"}}
	}
	if source == tr.FormatOpenAI {
		var ordered []any
		for i := 0; i < len(calls); i++ {
			ordered = append(ordered, calls[i])
		}
		root["messages"] = []any{map[string]any{"role": "assistant", "tool_calls": ordered}, map[string]any{"role": "user", "content": "continue"}}
	}
	if source == tr.FormatOpenAIResponse {
		root["input"] = append(items, map[string]any{"type": "message", "role": "user", "content": "continue"})
	}
	if source == tr.FormatInteractions {
		var steps []any
		for i := 0; i < len(blocks); i++ {
			step := blocks[i]
			if step["type"] == "function_call" {
				var value any
				if err := json.Unmarshal([]byte(args[i]), &value); err != nil {
					t.Fatal(err)
				}
				step["arguments"] = value
			}
			steps = append(steps, step)
		}
		root["input"] = append(steps, map[string]any{"type": "user_input", "content": []any{map[string]any{"type": "text", "text": "continue"}}})
	}
	b, err := json.Marshal(root)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func vertexNative(t *testing.T, target, source tr.Format, input, replay []byte, frames []json.RawMessage) ([]string, []json.RawMessage) {
	var calls []json.RawMessage
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		calls = append(calls, json.RawMessage(body))
		w.Header().Set("Content-Type", "text/event-stream")
		for _, frame := range frames {
			_, _ = io.WriteString(w, "data: "+string(frame)+"\n\n")
		}
	}))
	defer peer.Close()
	credential := &auth.Auth{ID: "vertex-native", Provider: string(target), Attributes: map[string]string{"base_url": peer.URL}, Metadata: map[string]any{"access_token": "native-token", "project_id": "fixture-project", "expired": "2099-01-01T00:00:00Z"}}
	var executor interface {
		ExecuteStream(context.Context, *auth.Auth, exec.Request, exec.Options) (*exec.StreamResult, error)
	}
	if target == tr.FormatGemini {
		executor = NewGeminiExecutor(&config.Config{})
	} else {
		executor = NewAntigravityExecutor(&config.Config{})
	}
	var events []string
	for i, payload := range [][]byte{input, replay} {
		result, err := executor.ExecuteStream(context.Background(), credential, exec.Request{Model: "gemini-2.5-flash", Payload: payload}, exec.Options{SourceFormat: source, ResponseFormat: source})
		if err != nil {
			t.Fatal(err)
		}
		for chunk := range result.Chunks {
			if chunk.Err != nil {
				t.Fatal(chunk.Err)
			}
			if i == 0 {
				events = append(events, string(chunk.Payload))
			}
		}
	}
	return events, calls
}
