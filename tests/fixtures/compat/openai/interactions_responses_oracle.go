package responses

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// Run with go test -overlay mapping this file into the pinned Responses translator package.
func TestOxyOpenAIResponsesInteractionsExport(t *testing.T) {
	out := os.Getenv("OXY_FIXTURE_OUT")
	if out == "" {
		t.Fatal("OXY_FIXTURE_OUT required")
	}
	input := `{"model":"m","system_instruction":{"parts":[{"text":"system"},{"text":" rules"}]},"input":[{"type":"user_input","content":"hello"},{"type":"thought","content":[{"text":"consider"}]},{"type":"function_call","call_id":"call_1","name":"lookup","arguments":{"q":"x"}},{"type":"function_result","call_id":"call_1","name":"lookup","result":{"ok":true}},{"type":"model_output","content":"ready"}],"tools":[{"function_declarations":[{"name":"lookup","description":"Find","parameters":{"type":"object"}}]}],"unknown":{"keep":true}}`
	requestCases := make([]any, 0, 2)
	for _, stream := range []bool{false, true} {
		body := tr.TranslateRequestByFormatName(tr.FromString("interactions"), tr.FromString("openai-response"), "m", []byte(input), stream)
		requestCases = append(requestCases, map[string]any{
			"stream": stream,
			"request": json.RawMessage(body),
		})
	}
	response := `{"id":"resp_1","status":"completed","model":"response-model","service_tier":"priority","output":[{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]},{"id":"reason_1","type":"reasoning","summary":[{"type":"summary_text","text":"deliberate"}]},{"id":"item_1","type":"function_call","call_id":"call_1","name":"lookup","arguments":"{\"q\":\"x\"}"},{"type":"future_item","unknown":{"keep":true}}],"usage":{"input_tokens":11,"output_tokens":7,"total_tokens":18,"input_tokens_details":{"cached_tokens":3},"output_tokens_details":{"reasoning_tokens":2}}}`
	frames := []string{
		`data: {"type":"response.created","response":{"id":"resp_1","model":"response-model","created_at":1700000000}}`,
		`data: {"type":"response.output_item.added","output_index":0,"item":{"id":"msg_1","type":"message","role":"assistant","content":[]}}`,
		`data: {"type":"response.output_text.delta","item_id":"msg_1","output_index":0,"content_index":0,"delta":"answer"}`,
		`data: {"type":"response.output_item.done","output_index":0,"item":{"id":"msg_1","type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}}`,
		`data: {"type":"response.output_item.added","output_index":1,"item":{"id":"reason_1","type":"reasoning","summary":[]}}`,
		`data: {"type":"response.reasoning_summary_text.delta","item_id":"reason_1","output_index":1,"delta":"deliberate"}`,
		`data: {"type":"response.output_item.done","output_index":1,"item":{"id":"reason_1","type":"reasoning","summary":[{"type":"summary_text","text":"deliberate"}]}}`,
		`data: {"type":"response.output_item.added","output_index":2,"item":{"id":"item_1","type":"function_call","call_id":"call_1","name":"lookup","arguments":""}}`,
		`data: {"type":"response.function_call_arguments.delta","item_id":"item_1","output_index":2,"delta":"{\"q\":"}`,
		`data: {"type":"response.function_call_arguments.delta","item_id":"item_1","output_index":2,"delta":"\"x\"}"}`,
		`data: {"type":"response.output_item.done","output_index":2,"item":{"id":"item_1","type":"function_call","call_id":"call_1","name":"lookup","arguments":"{\"q\":\"x\"}"}}`,
		`data: {"type":"response.completed","response":{"id":"resp_1","status":"completed","model":"response-model","service_tier":"priority","output":[{"id":"msg_1","type":"message","content":[{"type":"output_text","text":"answer"}]},{"id":"reason_1","type":"reasoning","summary":[{"type":"summary_text","text":"deliberate"}]},{"id":"item_1","type":"function_call","call_id":"call_1","name":"lookup","arguments":"{\"q\":\"x\"}"}],"usage":{"input_tokens":11,"output_tokens":7,"total_tokens":18,"input_tokens_details":{"cached_tokens":3},"output_tokens_details":{"reasoning_tokens":2}}}}`,
		`data: [DONE]`,
	}
	request := tr.TranslateRequestByFormatName(tr.FromString("interactions"), tr.FromString("openai-response"), "m", []byte(input), true)
	nonstream := tr.TranslateNonStreamByFormatName(context.Background(), tr.FromString("openai-response"), tr.FromString("interactions"), "m", []byte(input), request, []byte(response), nil)
	var streamState any
	var chunks []json.RawMessage
	var rawChunks []string
	for _, frame := range frames {
		for _, chunk := range tr.TranslateStreamByFormatName(context.Background(), tr.FromString("openai-response"), tr.FromString("interactions"), "m", []byte(input), request, []byte(frame), &streamState) {
			rawChunks = append(rawChunks, string(chunk))
			payload := interactionsSSEPayload(chunk)
			if string(bytes.TrimSpace(payload)) == "[DONE]" {
				chunks = append(chunks, json.RawMessage(`"[DONE]"`))
				continue
			}
			var event json.RawMessage
			if err := json.Unmarshal(payload, &event); err != nil {
				t.Fatalf("decode Responses SSE data frame: %v; payload=%q", err, payload)
			}
			chunks = append(chunks, event)
		}
	}
	countInput := `{"usage":{"prompt_tokens":13,"completion_tokens":0,"total_tokens":13},"unknown":{"keep":true}}`
	count := tr.TranslateTokenCountByFormatName(context.Background(), tr.FromString("openai-response"), tr.FromString("interactions"), 13, []byte(countInput))
	fixture := map[string]any{
		"revision": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd",
		"input": json.RawMessage(input),
		"requests": requestCases,
		"response_input": json.RawMessage(response),
		"nonstream": json.RawMessage(nonstream),
		"frames": frames,
		"events": chunks,
		"raw_events": rawChunks,
		"count_input": json.RawMessage(countInput),
		"count": json.RawMessage(count),
	}
	data, err := json.MarshalIndent(fixture, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(out, "interactions_responses.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
