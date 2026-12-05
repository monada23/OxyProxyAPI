package executor

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
	auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	exec "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// Run with go test -overlay mapping this file into internal/runtime/executor.
func TestOxyOpenAiToolsExport(t *testing.T) {
	out := os.Getenv("OXY_FIXTURE_OUT")
	if out == "" {
		t.Fatal("OXY_FIXTURE_OUT required")
	}
	var translations []any
	for _, input := range []string{
		`{"tools":[{"type":"shell","environment":{"type":"local"},"unknown":true}],"tool_choice":{"type":"shell"},"input":"run pwd"}`,
		`{"tools":[{"type":"shell","environment":{"type":"local"}},{"type":"function","name":"__cpa_local_shell","parameters":{}},{"type":"custom","name":"__cpa_local_shell_1"}],"tool_choice":{"type":"shell"}}`,
		`{"tools":[{"type":"shell"},{"type":"shell","environment":{"type":"container"}},{"type":"shell","environment":{"type":" local "}},{"type":"namespace","name":"ns","tools":[{"type":"shell","environment":{"type":"local"}}]}],"tool_choice":{"type":"shell"}}`,
		`{"tools":[{"type":"tool_search","execution":"client","unknown":true}],"tool_choice":{"type":"tool_search"}}`,
		`{"tools":[{"type":"tool_search","execution":" client ","description":"find tools","parameters":{"type":"object","properties":{"q":{"type":"string"}},"unknown":true}},{"type":"function","name":"tool_search"},{"type":"namespace","name":"ns","tools":[{"type":"custom","name":"tool_search_1"}]}],"tool_choice":{"type":"tool_search"}}`,
		`{"tools":[{"type":"tool_search"},{"type":"tool_search","execution":"server"},{"type":"namespace","name":"ns","tools":[{"type":"tool_search","execution":"client"}]}],"tool_choice":{"type":"tool_search"}}`,
		`{"tools":[{"type":"tool_search","execution":"client","function":{"description":"nested","parameters":{"type":"object","properties":{"query":{"type":"string"}}}}}],"input":[{"type":"tool_search_output","execution":"server","tools":[{"type":"function","name":"hidden"}]},{"type":"tool_search_output","execution":"client","tools":[{"type":"namespace","name":"ns","tools":[{"type":"custom","name":"edit","description":"edit files"}]}]}],"tool_choice":{"type":"custom","custom":{"name":"edit","namespace":" ns "}}}`,
		`{"tools":[{"type":"namespace","name":"editor","tools":[{"type":"custom","name":"edit","description":"freeform","unknown":true}]}],"tool_choice":{"type":"custom","custom":{"name":"edit","namespace":" editor "},"unknown":true}}`,
		`{"tools":[{"type":"namespace","name":"editor","tools":[{"type":"function","name":"edit","parameters":{}}]}],"tool_choice":{"type":"custom","name":"wrong","custom":{"name":"wrong2","namespace":"wrong3"},"function":{"name":"edit","namespace":" editor "},"namespace":" "}}`,
		`{"tools":[{"type":"custom","name":"edit"}],"tool_choice":{"type":"custom","custom":{"name":""},"unknown":true}}`,
		`{"tools":[{"type":"custom","name":"edit"}],"tool_choice":{"type":"custom","custom":{"name":"edit"}}}`,
		`{"tools":[{"type":"function","name":"ordinary"}],"tool_choice":{"type":"shell","unknown":true}}`,
		`{"tools":[{"type":"function","name":"ordinary"}],"tool_choice":{"type":"tool_search","unknown":true}}`,
		`{"tools":[{"type":"shell","environment":{"type":"local"}}],"input":[{"type":"shell_call","call_id":"s1","action":{"commands":["pwd"]}}]}`,
		`{"tools":[{"type":"function","name":"__cpa_local_shell"}],"input":[{"type":"shell_call","call_id":"s1","action":{"commands":["pwd"]}},{"type":"shell_call","call_id":"s2","environment":{"type":"container"},"action":{"commands":["ignore"]}}]}`,
		`{"tools":[{"type":"tool_search","execution":"client"}],"input":[{"type":"tool_search_call","call_id":"t1","execution":"client","arguments":{"query":"edit"}},{"type":"tool_search_output","call_id":"t1","tools":[{"type":"function","name":"edit","parameters":{}}]}]}`,
		`{"tools":[{"type":"function","name":"tool_search"}],"input":[{"type":"tool_search_call","call_id":"t1","arguments":"{\"query\":\"edit\"}"},{"type":"tool_search_output","call_id":"t1","status":" loaded ","tools":[{"type":"function","name":"edit"},{"type":"function","name":"edit"}]},{"type":"tool_search_call","call_id":"ignored","execution":"server","arguments":{}}]}`,
		`{"tools":[{"type":"tool_search","execution":"client","parameters":null}],"tool_choice":"auto"}`,
	} {
		env := tr.TranslateRequestEnvelope(context.Background(), tr.FormatOpenAIResponse, tr.FormatOpenAI, tr.RequestEnvelope{Model: "m", Body: []byte(input), Stream: true})
		if env.Err != nil {
			t.Fatal(env.Err)
		}
		translations = append(translations, map[string]any{"input": json.RawMessage(input), "request": json.RawMessage(env.Body)})
	}
	var responses []any
	for _, tc := range []struct{ model, input string }{
		{"m", `{"model":"alias","system_instruction":"rules","input":"hi","previous_interaction_id":"first","previous_response_id":"second","environment_id":"env","environment":{"id":"other"},"agent_config":{"keep":true},"generation_config":{"tool_choice":{"type":"function","name":"f"},"thinking_level":" HIGH ","thinking_summaries":"auto"},"tool_choice":"none","response_modalities":["text","image"],"service_tier":"priority","response_format":{"type":"json_object"},"unknown":true}`},
		{"m", `{"system_instruction":{"parts":[{"text":"one"},{"text":"two"}]},"input":[{"type":"user_input","content":[{"text":"plain"},{"type":"image","image_url":"https://example/image","data":"ignored"},{"type":"video","url":"https://example/video","filename":"v.mp4"},{"type":"document","data":"AA==","mime_type":"application/pdf","filename":"a.pdf"}]},{"type":"model_output","content":[{"type":"text","text":"answer"},{"type":"image","data":"AQ==","mime_type":"image/png"},{"type":"audio","mime_type":"audio/wav"},{"type":"video"},{"type":"document","file_data":"file-data"},{"type":"audio"}]}]}`},
		{"m", `{"system_instruction":{"text":"direct","parts":[{"text":"ignored"}]},"input":{"type":"user_input","content":{"type":"text","text":"object-values-not-a-part"}},"generation_config":{"thinkingConfig":{"thinkingLevel":" LOW "}},"previous_response_id":"fallback","environment":{"id":"fallback-env"}}`},
		{"m", `{"input":["literal",{"type":"thought","content":"think"},{"type":"thought","content":[{"text":"first"},{"content":{"text":"second"}}]},{"type":"function_call","call_id":"call","id":"ignored","name":"f","arguments":{"b":1,"a":"<tag>"}},{"type":"function_result","id":"call","name":"f","result":{"ok":true}},{"type":"function_call","name":"g","arguments":"raw"},{"type":"function_result","output":null},{"type":"unknown","unknown":true}],"tools":[{"name":"f","description":"desc","parameters":null},{"function":{"name":"g","description":"nested","parameters":{"type":"object"}}},{"function_declarations":[{"name":"h","parametersJsonSchema":{"type":"object","unknown":true}}]}]}`},
		{"antigravity-model", `{"input":[{"type":"function_call","name":"external_read_file","arguments":null},{"type":"function_result","name":"external_external_write_file","result":"ok"},{"type":"function_call","name":"external_other"}],"tools":[{"name":"external_execute_code"},{"name":"external_external_read_file"},{"name":"external_other"}],"generation_config":{"thinking_config":{"thinking_level":"MEDIUM"}}}`},
		{"m", `{"stream":true,"input":[{"type":"user_input","content":"user"},{"type":"model_output","content":"assistant"}],"generation_config":{"tool_choice":null,"thinking_level":" ","thinkingConfig":{"thinkingLevel":"ignored"},"thinking_summaries":""},"tool_choice":"auto"}`},
	} {
		for _, stream := range []bool{false, true} {
			env := tr.TranslateRequestEnvelope(context.Background(), tr.FormatInteractions, tr.FormatOpenAIResponse, tr.RequestEnvelope{Model: tc.model, Body: []byte(tc.input), Stream: stream})
			if env.Err != nil {
				t.Fatal(env.Err)
			}
			responses = append(responses, map[string]any{"input": json.RawMessage(tc.input), "model": tc.model, "stream": stream, "request": json.RawMessage(env.Body)})
		}
	}
	var compact []any
	for _, source := range []string{"openai", "claude", "gemini", "interactions", "codex", "openai-response"} {
		original := `{"model":"client-alias","stream":true,"unknown":{"keep":true},"messages":[{"role":"user","content":"original"}],"input":"original","contents":[{"role":"user","parts":[{"text":"original"}]}],"baseline_only":"present"}`
		current := `{"model":"current-alias","stream":true,"unknown":{"keep":"current"},"messages":[{"role":"user","content":"current"}],"input":"current","contents":[{"role":"user","parts":[{"text":"current"}]}]}`
		var seen []byte
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/responses/compact" {
				t.Errorf("path: %s", r.URL.Path)
			}
			seen, _ = io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, `{"object":"response.compaction","usage":{"input_tokens":1,"output_tokens":2,"total_tokens":3}}`)
		}))
		cfg := &config.Config{Payload: config.PayloadConfig{Default: []config.PayloadRule{{Models: []config.PayloadModelRule{{Name: "m", Protocol: "openai-response"}}, Params: map[string]any{"baseline_only": "default", "new_default": "applied"}}}}}
		e := NewOpenAICompatExecutor("named", cfg)
		_, err := e.Execute(context.Background(), &auth.Auth{ID: "fixed", Provider: "named", Attributes: map[string]string{"base_url": server.URL + "/v1"}}, exec.Request{Model: "m", Payload: []byte(current)}, exec.Options{SourceFormat: tr.FromString(source), OriginalRequest: []byte(original), Alt: "responses/compact"})
		server.Close()
		if err != nil {
			t.Fatal(err)
		}
		compact = append(compact, map[string]any{"source": source, "original": json.RawMessage(original), "input": json.RawMessage(current), "request": json.RawMessage(seen)})
	}
	data, err := json.MarshalIndent(map[string]any{"revision": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "translations": translations, "compact": compact, "responses": responses}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(out, "tools.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
