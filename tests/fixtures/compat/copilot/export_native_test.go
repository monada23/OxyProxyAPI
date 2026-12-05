package helps

import (
	"encoding/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/auth/copilot"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestOxyProxyCopilotFixtureExport(t *testing.T) {
	out := os.Getenv("OXY_FIXTURE_OUT")
	if out == "" {
		t.Fatal("OXY_FIXTURE_OUT required")
	}
	cases := []struct {
		ID, Source string
		Payload    string
		Entry      string
		Stream     bool
	}{
		{"chat-normalize", "openai", `{"model":"gemini-4-neon","messages":[{"role":"developer","content":"policy"},{"role":"assistant","content":[{"type":"text","text":"one"},{"type":"text","text":"two"}]}],"tools":[{"type":"function","function":{"name":"f"}}]}`, `{"id":"gemini-4-neon","supported_endpoints":["/chat/completions"],"capabilities":{"supports":{"reasoning_effort":["low","medium","high"],"vision":true}}}`, true},
		{"responses-normalize", "openai", `{"model":"gpt-5.3-codex","input":[{"type":"function_call","call_id":"call_1","name":"f","arguments":"{}"}],"reasoning":{"effort":"high"},"tools":[{"type":"function","name":"f"}]}`, `{"id":"gpt-5.3-codex","supported_endpoints":["/responses"],"capabilities":{"supports":{"reasoning_effort":["low","medium","high"]}}}`, false},
		{"messages-normalize", "claude", `{"model":"claude-sonnet-5.5","messages":[{"role":"user","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"abc"}}]}],"thinking":{"type":"adaptive"}}`, `{"id":"claude-sonnet-5.5","supported_endpoints":["/v1/messages"],"capabilities":{"supports":{"adaptive_thinking":"adaptive_only","reasoning_effort":["low","medium","high"]}}}`, true},
	}
	var fixtures []map[string]any
	for _, c := range cases {
		catalog, err := copilot.ParseCatalog([]byte(`{"data":[`+c.Entry+`]}`), time.Unix(1700000000, 0))
		if err != nil {
			t.Fatal(err)
		}
		route, ok := catalog.Route(ojson.Get(c.Entry, "id").String())
		if !ok {
			t.Fatalf("route %s", c.ID)
		}
		doc := ojson.NewDocString(c.Payload)
		NormalizeCopilotRequest(doc, route, translator.Format(c.Source), ojson.Parse(c.Payload), c.Stream)
		turn := CopilotTurn{}
		headers := make(http.Header)
		SetCopilotInferenceHeaders(headers, route, ojson.ParseBytes(doc.Bytes()), "user", turn)
		var body any
		if err := json.Unmarshal(doc.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		fixtures = append(fixtures, map[string]any{"id": c.ID, "source": c.Source, "stream": c.Stream, "entry": json.RawMessage(c.Entry), "input": json.RawMessage(c.Payload), "output": body, "endpoint": route.Endpoint, "format": string(route.Format), "headers": headers})
	}
	data, err := json.MarshalIndent(map[string]any{"source_sha": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "cases": fixtures}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(out, 0700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(out, "native.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
