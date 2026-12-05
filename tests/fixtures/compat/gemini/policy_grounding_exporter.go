package helps

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestOxyGeminiPolicyGroundingExport(t *testing.T) {
	decode := func(raw string) any {
		var value any
		if err := json.Unmarshal([]byte(raw), &value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	var policy []map[string]any
	for _, raw := range []string{
		`{"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"AI_POLICY_REQUIRED"}]}}`,
		`{"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"INSUFFICIENT_G1_CREDITS_BALANCE"}]}}`,
		`[{"response":{"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"ACCESS_TOKEN_EXPIRED"}]}}},{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"TOS_VIOLATION"}]}]`,
		`{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":" capacity ","metadata":{"service_suspended_enforcement_id":" enforced "}}]}`,
		`{"error":{"details":[{"reason":"TOS_VIOLATION"},{"@type":"attacker/google.rpc.ErrorInfo","reason":"ACCOUNT_SUSPENDED"}]}}`,
		`{"response":{"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":" ai_policy_soft_block_cli "},{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"USER_DISABLED"}]}}}`,
		`{"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"MODEL_CAPACITY_EXHAUSTED"}]}}`,
	} {
		reason, cred, req := ParseAntigravityPolicyError([]byte(raw))
		policy = append(policy, map[string]any{"input": decode(raw), "reason": reason, "credential_terminal": cred, "request_terminal": req})
	}
	var grounding []map[string]any
	for _, test := range []struct{ input, response string }{
		{`{"response":{"candidates":[{"groundingMetadata":{"groundingChunks":[{"web":{"uri":" https://vertexaisearch.cloud.google.com/grounding-api-redirect/fixture "}},{"web":{"uri":"https://vertexaisearch.cloud.google.com/grounding-api-redirect/fixture"}}]},"content":{"parts":[{"rawThought":{"text":"unchanged"}}]}}]}}`, `{"redirectUri":" https://example.com/target "}`},
		{`{"response":{},"candidates":[{"groundingMetadata":{"groundingChunks":[{"web":{"uri":"https://vertexaisearch.cloud.google.com/grounding-api-redirect/fallback"}}]}}]}`, `{"redirectUri":"","redirect_uri":"https://example.com/fallback"}`},
		{`{"candidates":[{"groundingMetadata":{"groundingChunks":[{"web":{"uri":"https://vertexaisearch.cloud.google.com/grounding-api-redirect/reject"}}]}}]}`, `{"redirectUri":"http://example.com/insecure"}`},
	} {
		resetAntigravityGroundingURLCache()
		var calls []map[string]any
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			calls = append(calls, map[string]any{"method": r.Method, "path": r.URL.Path, "authorization": r.Header.Get("Authorization"), "user_agent": r.UserAgent(), "protocol": r.Proto, "body": decode(string(body))})
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, test.response)
		}))
		auth := &cliproxyauth.Auth{ID: "fixture", Attributes: map[string]string{"user_agent": "antigravity/hub/2.37.0 custom google-api-nodejs-client/9.0"}}
		output := ResolveAntigravityGroundingURLsWithToken(t.Context(), &config.Config{}, auth, server.URL, "fixture-token", []byte(test.input))
		server.Close()
		grounding = append(grounding, map[string]any{"input": decode(test.input), "response": decode(test.response), "output": decode(string(output)), "calls": calls})
	}
	out := map[string]any{"sha": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "policy": policy, "grounding": grounding}
	data, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(os.Getenv("OXY_FIXTURE_OUT"), "policy-grounding.json"), append(data, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
}
