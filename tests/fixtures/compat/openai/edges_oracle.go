package executor

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/signature/signaturetest"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
	exec "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestOxyOpenAiEdgesExport(t *testing.T) {
	out := os.Getenv("OXY_FIXTURE_OUT")
	if out == "" {
		t.Fatal("OXY_FIXTURE_OUT required")
	}
	gptBytes := make([]byte, 73)
	gptBytes[0] = 0x80
	gpt := base64.RawURLEncoding.EncodeToString(gptBytes)
	metaBytes := make([]byte, 1069)
	copy(metaBytes, []byte{0x43, 0xe3, 0xda, 0x0e, 0x01})
	meta := base64.RawURLEncoding.EncodeToString(metaBytes)
	gemini := signaturetest.GeminiTinkEnvelope(7)
	claude := signaturetest.AntigravityCAQS()
	opaque := make([]byte, 3255)
	for i := range opaque {
		opaque[i] = byte((i*73 + 19) % 256)
	}
	kimi := base64.RawStdEncoding.EncodeToString(opaque)
	grok := base64.RawStdEncoding.EncodeToString(opaque[:64])
	var cases []any
	var reasoningInput json.RawMessage
	for _, tc := range []struct{ name, model, base string }{
		{"unknown_direct", "m", "https://example.com/v1"},
		{"gpt_direct", "gpt-test", "https://example.com/v1"},
		{"gpt_router", "gpt-test", "https://api.openrouter.ai/v1"},
		{"meta_direct", "muse-test", "https://example.com/v1"},
		{"meta_native", "muse-test", "https://api.meta.ai/v1"},
		{"meta_router", "muse-test", "https://openrouter.ai/api/v1"},
		{"grok_direct", "grok-test", "https://example.com/v1"},
		{"claude_direct", "claude-test", "https://example.com/v1"},
		{"gemini_direct", "gemini-test", "https://example.com/v1"},
		{"swe_direct", "swe-test", "https://example.com/v1"},
		{"kimi_direct", "kimi-test", "https://example.com/v1"},
	} {
		items := []any{map[string]any{"type": "message", "role": "user", "content": "keep", "encrypted_content": nil}}
		for _, sig := range []any{nil, 12, "", " ", " opaque ", "opaque-unknown", gpt, gpt + ".Router9", "gpt#" + gpt + ".Router9", "gpt#" + gpt + "." + strings.Repeat("a", 65), meta, meta + ".Router9", "sealed.v1.example", "skip_thought_signature_validator", "gAAAAinvalid", claude, "claude#" + claude, gemini, "gemini#" + gemini, kimi, grok, grok + ".Router9"} {
			items = append(items, map[string]any{"type": " reasoning ", "id": "preserved-id", "content": []any{map[string]any{"type": "reasoning_text", "text": "cleartext"}}, "summary": []any{}, "encrypted_content": sig, "unknown": map[string]any{"keep": true}})
		}
		items = append(items, map[string]any{"type": "reasoning", "id": "no-encrypted-content", "content": []any{map[string]any{"type": "reasoning_text", "text": "keep"}}})
		input, _ := json.Marshal(map[string]any{"model": "alias", "stream": true, "unknown": true, "input": items})
		doc := ojson.NewDoc(input)
		doc.Set("model", tc.model)
		doc.Delete("stream")
		sanitizeOpenAIResponsesReasoningEncryptedContentWithCompatModelAndBaseURLDoc(context.Background(), "fixture", doc, true, tc.model, tc.base)
		alias := ojson.NewDoc(input)
		alias.Set("model", "upstream-alias")
		alias.Delete("stream")
		requested := exec.Options{Metadata: map[string]any{exec.RequestedModelMetadataKey: tc.model}}
		target := resolveResponsesSignatureTargetModel("upstream-alias", exec.Request{Model: "upstream-alias"}, requested)
		sanitizeOpenAIResponsesReasoningEncryptedContentWithCompatModelAndBaseURLDoc(context.Background(), "fixture", alias, true, target, tc.base)
		reasoningInput = input
		cases = append(cases, map[string]any{"name": tc.name, "model": tc.model, "base_url": tc.base, "request": json.RawMessage(doc.Bytes()), "alias_request": json.RawMessage(alias.Bytes())})
	}
	var translations []any
	for _, input := range []string{
		`{"input":[{"role":"user","content":[{"type":"input_image","image_url":"img","detail":" Original "},{"type":"input_image","image_url":"img2","detail":" LOW "},{"type":"input_image","image_url":"img3","detail":3}]}]}`,
		`{"input":[{"role":"user","content":[{"type":"input_audio","input_audio":{},"data":"AA==","format":"wav"},{"type":"input_audio","input_audio":{"data":"AQ=="},"data":"AA==","format":"mp3"},{"type":"input_audio","input_audio":{"data":"Ag==","format":"wav"},"format":"mp3"}]}]}`,
		`{"input":[{"role":"user","content":[{"type":"input_video"},{"type":"input_video","video_url":null},{"type":"video_url","video_url":{"url":"https://example.com/v","unknown":true},"processing":"agentic"}]}]}`,
		`{"input":[{"type":"function_call","call_id":"a","name":"f","arguments":"{}"},{"type":"function_call_output","call_id":"a","output":[{"type":"input_image","image_url":"  img  ","detail":" Original "},{"type":"image_url","image_url":{"url":"img2","detail":" LOW "}}]}]}`,
		`{"input":[{"type":"function_call","call_id":"a","name":"f","arguments":"{}"},{"type":"function_call_output","call_id":"a","output":[{"type":"input_image","image_url":"img","detail":3}]}]}`,
		`{"input":[{"type":"function_call_output","call_id":"a","output":{"type":"image_url","image_url":{"url":"img","detail":" HIGH "}}}]}`,
		`{"input":[{"type":"function_call","call_id":"a","name":"f","arguments":"{}"},{"type":"function_call_output","call_id":"a","output":[{"type":"input_file","file_id":"file_x"},{"type":"text","text":"after file"},{"unknown":true},{"type":"input_image","image_url":"img"}]}]}`,
		`{"input":[{"type":"function_call_output","call_id":"a","output":[{"type":"input_file","file_id":"file_x"},{"type":"text","text":"after file"},{"unknown":true},{"type":"input_image","image_url":"img"}]}]}`,
		`{"input":[{"type":"function_call_output","call_id":"a","output":{"type":"input_image","image_url":"img","detail":3}}]}`,
		`{"input":[{"type":"function_call_output","call_id":"a","output":[{"type":"input_image","image_url":"img","detail":3},{"type":"input_file","file_id":"file_x"}]}]}`,
	} {
		env := tr.TranslateRequestEnvelope(context.Background(), tr.FormatOpenAIResponse, tr.FormatOpenAI, tr.RequestEnvelope{Model: "m", Body: []byte(input), Stream: true})
		if env.Err != nil {
			translations = append(translations, map[string]any{"input": json.RawMessage(input), "error": env.Err.Error()})
		} else {
			translations = append(translations, map[string]any{"input": json.RawMessage(input), "request": json.RawMessage(env.Body)})
		}
	}
	data, err := json.MarshalIndent(map[string]any{"revision": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "input": reasoningInput, "reasoning": cases, "translations": translations}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(out, "edges.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
