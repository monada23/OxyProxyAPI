package management

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/watcher/synthesizer"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

type oxyConfigCase struct {
	Method      string          `json:"method"`
	Path        string          `json:"path"`
	Request     json.RawMessage `json:"request"`
	Status      int             `json:"status"`
	ContentType string          `json:"content_type"`
	Response    json.RawMessage `json:"response"`
}

func TestOxyConfigOperationsExport(t *testing.T) {
	gin.SetMode(gin.TestMode)
	directory := t.TempDir()
	file := filepath.Join(directory, "config.yaml")
	initial := "port: 8317\napi-keys: [old-key]\ndebug: false\nrouting: {strategy: round-robin}\n"
	if err := os.WriteFile(file, []byte(initial), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(file)
	if err != nil {
		t.Fatal(err)
	}
	manager := coreauth.NewManager(nil, nil, nil)
	h := NewHandler(cfg, file, manager)
	handlers := map[string]gin.HandlerFunc{}
	add := func(path string, methods ...gin.HandlerFunc) {
		for i, m := range []string{"GET", "PUT", "PATCH", "DELETE"} {
			if i < len(methods) && methods[i] != nil {
				handlers[m+" "+path] = methods[i]
			}
		}
	}
	add("debug", h.GetDebug, h.PutDebug)
	add("logging-to-file", h.GetLoggingToFile, h.PutLoggingToFile)
	add("logs-max-total-size-mb", h.GetLogsMaxTotalSizeMB, h.PutLogsMaxTotalSizeMB)
	add("error-logs-max-files", h.GetErrorLogsMaxFiles, h.PutErrorLogsMaxFiles)
	add("usage-statistics-enabled", h.GetUsageStatisticsEnabled, h.PutUsageStatisticsEnabled)
	add("request-log", h.GetRequestLog, h.PutRequestLog)
	add("ws-auth", h.GetWebsocketAuth, h.PutWebsocketAuth)
	add("request-retry", h.GetRequestRetry, h.PutRequestRetry)
	add("max-retry-credentials", h.GetMaxRetryCredentials, h.PutMaxRetryCredentials)
	add("max-retry-interval", h.GetMaxRetryInterval, h.PutMaxRetryInterval)
	add("force-model-prefix", h.GetForceModelPrefix, h.PutForceModelPrefix)
	add("routing/strategy", h.GetRoutingStrategy, h.PutRoutingStrategy)
	add("proxy-url", h.GetProxyURL, h.PutProxyURL, nil, h.DeleteProxyURL)
	add("quota-exceeded/switch-project", h.GetSwitchProject, h.PutSwitchProject)
	add("quota-exceeded/switch-preview-model", h.GetSwitchPreviewModel, h.PutSwitchPreviewModel)
	add("api-keys", h.GetAPIKeys, h.PutAPIKeys, h.PatchAPIKeys, h.DeleteAPIKeys)
	add("gemini-api-key", h.GetGeminiKeys, h.PutGeminiKeys, h.PatchGeminiKey, h.DeleteGeminiKey)
	add("interactions-api-key", h.GetInteractionsKeys, h.PutInteractionsKeys, h.PatchInteractionsKey, h.DeleteInteractionsKey)
	add("claude-api-key", h.GetClaudeKeys, h.PutClaudeKeys, h.PatchClaudeKey, h.DeleteClaudeKey)
	add("codex-api-key", h.GetCodexKeys, h.PutCodexKeys, h.PatchCodexKey, h.DeleteCodexKey)
	add("xai-api-key", h.GetXAIKeys, h.PutXAIKeys, h.PatchXAIKey, h.DeleteXAIKey)
	add("meta-api-key", h.GetMetaKeys, h.PutMetaKeys, h.PatchMetaKey, h.DeleteMetaKey)
	add("vertex-api-key", h.GetVertexCompatKeys, h.PutVertexCompatKeys, h.PatchVertexCompatKey, h.DeleteVertexCompatKey)
	add("openai-compatibility", h.GetOpenAICompat, h.PutOpenAICompat, h.PatchOpenAICompat, h.DeleteOpenAICompat)
	add("oauth-excluded-models", h.GetOAuthExcludedModels, h.PutOAuthExcludedModels, h.PatchOAuthExcludedModels, h.DeleteOAuthExcludedModels)
	add("oauth-model-alias", h.GetOAuthModelAlias, h.PutOAuthModelAlias, h.PatchOAuthModelAlias, h.DeleteOAuthModelAlias)
	add("oauth-request-scoped-errors", h.GetOAuthRequestScopedErrors, h.PutOAuthRequestScopedErrors, h.PatchOAuthRequestScopedErrors, h.DeleteOAuthRequestScopedErrors)
	for _, path := range []string{"debug", "logging-to-file", "logs-max-total-size-mb", "error-logs-max-files", "usage-statistics-enabled", "proxy-url", "quota-exceeded/switch-project", "quota-exceeded/switch-preview-model", "request-log", "ws-auth", "request-retry", "max-retry-credentials", "max-retry-interval", "force-model-prefix", "routing/strategy"} {
		handlers["PATCH "+path] = handlers["PUT "+path]
	}
	router := gin.New()
	for route, handler := range handlers {
		parts := strings.SplitN(route, " ", 2)
		router.Handle(parts[0], "/v0/management/"+parts[1], handler)
	}
	cases := []oxyConfigCase{}
	run := func(method, path, body string) {
		manager = coreauth.NewManager(nil, nil, nil)
		h.authManager = manager
		auths, err := synthesizer.NewConfigSynthesizer().Synthesize(&synthesizer.SynthesisContext{Config: h.cfg, Now: time.Unix(1, 0), IDGenerator: synthesizer.NewStableIDGenerator()})
		if err != nil {
			t.Fatal(err)
		}
		for _, auth := range auths {
			if _, err := manager.Register(context.Background(), auth); err != nil {
				t.Fatal(err)
			}
		}
		recorder := httptest.NewRecorder()
		requestHTTP := httptest.NewRequest(method, "/v0/management/"+path, strings.NewReader(body))
		requestHTTP.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(recorder, requestHTTP)
		request := json.RawMessage(body)
		if len(request) == 0 {
			request = json.RawMessage("null")
		}
		cases = append(cases, oxyConfigCase{method, "/v0/management/" + path, request, recorder.Code, recorder.Header().Get("Content-Type"), json.RawMessage(recorder.Body.Bytes())})
	}
	for _, path := range []string{"debug", "logging-to-file", "usage-statistics-enabled", "request-log", "ws-auth", "force-model-prefix", "quota-exceeded/switch-project", "quota-exceeded/switch-preview-model"} {
		run("GET", path, "")
		run("PUT", path, `{"value":true}`)
		run("GET", path, "")
		run("PUT", path, `{"value":false}`)
		run("PUT", path, `true`)
		run("PUT", path, `{"value":"true"}`)
	}
	for _, path := range []string{"logs-max-total-size-mb", "error-logs-max-files", "request-retry", "max-retry-credentials", "max-retry-interval"} {
		run("GET", path, "")
		run("PUT", path, `{"value":7}`)
		run("GET", path, "")
		run("PUT", path, `{"value":-2}`)
		run("GET", path, "")
		run("PUT", path, `{"value":1.5}`)
	}
	for _, value := range []string{`" WRR "`, `"ff"`, `"rr"`, `"arbitrary"`} {
		run("PUT", "routing/strategy", `{"value":`+value+`}`)
		run("GET", "routing/strategy", "")
	}
	run("PUT", "proxy-url", `{"value":" socks5://localhost:8080 "}`)
	run("GET", "proxy-url", "")
	run("DELETE", "proxy-url", "")
	run("GET", "proxy-url", "")
	for _, path := range []string{"debug", "logging-to-file", "usage-statistics-enabled", "request-log", "ws-auth", "force-model-prefix", "quota-exceeded/switch-project", "quota-exceeded/switch-preview-model"} {
		for _, body := range []string{`{"value":true}`, `{"value":false}`, `{"ignored":true}`, `{"value":null}`, `{"value":{}}`} {
			run("PATCH", path, body)
			run("GET", path, "")
		}
	}
	for _, path := range []string{"logs-max-total-size-mb", "error-logs-max-files", "request-retry", "max-retry-credentials", "max-retry-interval"} {
		for _, body := range []string{`{"value":7}`, `{"value":0}`, `{"value":-2}`, `{"ignored":true}`, `{"value":null}`, `{"value":{}}`} {
			run("PATCH", path, body)
			run("GET", path, "")
		}
	}
	for _, path := range []string{"proxy-url", "routing/strategy"} {
		values := []string{`{"value":" socks5://localhost:8080 "}`, `{"value":""}`, `{"ignored":true}`, `{"value":null}`, `{"value":{}}`}
		if path == "routing/strategy" {
			values = []string{`{"value":" WRR "}`, `{"value":"ff"}`, `{"value":"rr"}`, `{"value":""}`, `{"value":"arbitrary"}`, `{"ignored":true}`, `{"value":null}`, `{"value":{}}`}
		}
		for _, body := range values {
			run("PATCH", path, body)
			run("GET", path, "")
		}
	}
	run("PUT", "api-keys", `[" a ","b"]`)
	run("PATCH", "api-keys", `{"old":"absent","new":"c"}`)
	run("PATCH", "api-keys", `{"index":0,"value":"replaced"}`)
	run("GET", "api-keys", "")
	run("DELETE", "api-keys?value=%20b%20", "")
	run("GET", "api-keys", "")
	run("PUT", "api-keys", `{"items":[]}`)
	for _, path := range []string{"gemini-api-key", "interactions-api-key", "claude-api-key", "codex-api-key", "xai-api-key", "meta-api-key", "vertex-api-key"} {
		run("PUT", path, `[{"api-key":" key ","base-url":" https://one.invalid/v1 ","proxy-url":" none ","prefix":" /team/ ","headers":{" X-Test ":" value ","empty":" "},"excluded-models":[" M ","m",""],"models":[{"name":" upstream ","alias":" alias "},{"name":"","alias":""}],"weight":0},{"api-key":"key","base-url":"https://two.invalid/v1"}]`)
		run("GET", path, "")
		run("PATCH", path, `{"match":"key","value":{"priority":3,"weight":null,"disable-cooling":false,"models":[{"name":" changed ","alias":" public "}]}}`)
		run("PATCH", path+"?base-url=https%3A%2F%2Fone.invalid%2Fv1", `{"match":"key","value":{"priority":3,"weight":null,"disable-cooling":false,"models":[{"name":" changed ","alias":" public "}]}}`)
		run("GET", path, "")
		run("PATCH", path, `{"index":0,"value":{"disable-cooling":null,"request-retry":0,"ignored":true}}`)
		run("GET", path, "")
		run("DELETE", path+"?api-key=key", "")
		run("DELETE", path+"?api-key=key&base-url=https%3A%2F%2Fone.invalid%2Fv1", "")
		run("GET", path, "")
		run("PATCH", path, `{"index":0,"value":{"base-url":""}}`)
		run("GET", path, "")
		run("PUT", path, `[{"api-key":"standalone"}]`)
		run("GET", path, "")
		run("PUT", path, `[{"api-key":"bad","base-url":"https://one.invalid","weight":1000001}]`)
	}
	run("PUT", "claude-api-key", `[{"api-key":"cloak","base-url":"https://one.invalid","cloak":{"mode":"always","strict-mode":true},"fingerprint-profile":" OAUTH-CLI "}]`)
	run("PUT", "claude-api-key", `[{"api-key":"cloak","base-url":"https://one.invalid"}]`)
	run("GET", "claude-api-key", "")
	run("PATCH", "claude-api-key", `{"index":0,"value":{"cloak":{"strict-mode":true}}}`)
	run("GET", "claude-api-key", "")
	run("PATCH", "claude-api-key", `{"index":0,"value":{"api-key":"changed","cloak":{"sensitive-words":[" x ",""]}}}`)
	run("GET", "claude-api-key", "")
	run("PUT", "openai-compatibility", `[{"name":" Compat ","base-url":" https://compat.invalid/v1 ","api-key-entries":[{"api-key":" one ","weight":0}],"models":[{"name":"m","alias":"a"}]},{"name":"removed"}]`)
	run("GET", "openai-compatibility", "")
	run("PATCH", "openai-compatibility", `{"name":"Compat","value":{"disabled":true,"support-prompt-cache-key":true}}`)
	run("GET", "openai-compatibility", "")
	run("DELETE", "openai-compatibility?name=Compat", "")
	run("GET", "openai-compatibility", "")
	for _, path := range []string{"oauth-excluded-models", "oauth-model-alias", "oauth-request-scoped-errors"} {
		list := `[" M ","m",""]`
		field := "models"
		if path == "oauth-model-alias" {
			list = `[{"name":" upstream ","alias":" public ","fork":true},{"name":"other","alias":"PUBLIC"},{"name":"same","alias":"same"}]`
			field = "aliases"
		}
		if path == "oauth-request-scoped-errors" {
			list = `[{"status":429,"match":[" billing ",""],"action":" STOP "},{"status":0,"action":"stop"}]`
			field = "rules"
		}
		run("PUT", path, `{" Claude ":`+list+`}`)
		run("GET", path, "")
		run("PATCH", path, `{"provider":" XAI ","`+field+`":`+list+`}`)
		run("GET", path, "")
		run("PATCH", path, `{"provider":"claude","`+field+`":[]}`)
		run("GET", path, "")
		run("DELETE", path+"?provider=XAI", "")
		run("GET", path, "")
	}
	output := map[string]any{"source_commit": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "initial_yaml": initial, "cases": cases}
	data, err := json.MarshalIndent(output, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("OXY_CONFIG_ORACLE_OUT"), data, 0600); err != nil {
		t.Fatal(err)
	}
	// Reflection records required JSON fields without replacing handler observations.
	types := map[string]any{}
	var visit func(reflect.Type)
	visit = func(kind reflect.Type) {
		for kind.Kind() == reflect.Pointer || kind.Kind() == reflect.Slice || kind.Kind() == reflect.Array || kind.Kind() == reflect.Map {
			kind = kind.Elem()
		}
		if kind.Kind() != reflect.Struct {
			return
		}
		if _, ok := types[kind.Name()]; ok {
			return
		}
		types[kind.Name()] = []string{}
		required := []string{}
		for i := 0; i < kind.NumField(); i++ {
			field := kind.Field(i)
			tag := strings.Split(field.Tag.Get("json"), ",")
			if len(tag) == 1 && tag[0] != "" && tag[0] != "-" {
				required = append(required, tag[0])
			}
			visit(field.Type)
		}
		types[kind.Name()] = required
	}
	for _, v := range []any{config.GeminiKey{}, config.ClaudeKey{}, config.CodexKey{}, config.VertexCompatKey{}, config.OpenAICompatibility{}, config.OAuthModelAlias{}, config.RequestScopedErrorRule{}} {
		visit(reflect.TypeOf(v))
	}
	data, err = json.MarshalIndent(types, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(os.Getenv("OXY_CONFIG_FIELDS_OUT"), data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestOxyConfigV8OperationsExport(t *testing.T) {
	gin.SetMode(gin.TestMode)
	file := filepath.Join(t.TempDir(), "config.yaml")
	initial := `# retained Ω
config-version: 8
server:
  port: 8317
  server-id: 11111111-1111-4111-8111-111111111111
access: {api-keys: [old-key]}
api-keys:
  gemini:
    - name: team
      base-url: https://one.invalid/v1
      prefix: /team/
      headers: {X-Team: one}
      connection-pool: {enabled: true, idle-conn-timeout: 30s}
      keys:
        - api-key: one
          prefix: null
          connection-pool: {max-idle-conns-per-host: 3}
        - api-key: one
          prefix: null
          connection-pool: {max-idle-conns-per-host: 3}
  interactions:
    - name: native
      base-url: https://interactions.invalid
      keys: [{api-key: interaction}]
  claude:
    - name: claude
      base-url: https://claude.invalid
      keys: [{api-key: claude}]
  codex:
    - name: codex
      base-url: https://codex.invalid
      keys: [{api-key: codex}]
  xai:
    - name: xai
      base-url: https://xai.invalid
      keys: [{api-key: xai}]
  meta:
    - name: meta
      keys: [{api-key: meta}]
  vertex:
    - name: vertex
      base-url: https://vertex.invalid
      keys: [{api-key: vertex}]
  openai-compatibility:
    - name: Compat
      base-url: https://compat.invalid
      keys: [{api-key: compat}]
    - name: Empty
      base-url: https://empty.invalid
      keys: []
plugins:
  configs:
    custom:
      config: {auth_index: plugin-owned, auth-index: also-plugin-owned}
---
# suffix stays byte-for-byte
opaque: "second Ω"
`
	if err := os.WriteFile(file, []byte(initial), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(file)
	if err != nil {
		t.Fatal(err)
	}
	h := NewHandler(cfg, file, coreauth.NewManager(nil, nil, nil))
	router := gin.New()
	for _, method := range []string{"GET", "PUT", "PATCH", "DELETE"} {
		router.Handle(method, "/v8/management/config", h.ConfigV8)
		router.Handle(method, "/v8/management/config/*path", h.ConfigV8)
		router.Handle(method, "/v8/management/config.yaml", h.ConfigV8)
	}
	router.PUT("/v0/management/config.yaml", h.PutConfigYAML)
	latestETag := ""
	cases := []map[string]any{}
	run := func(method, path, body string, ifMatch ...string) {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(method, path, strings.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		ifMatchCurrent := false
		if len(ifMatch) > 0 {
			onDisk, err := config.ReadConfigFileSnapshot(file)
			if err != nil {
				t.Fatal(err)
			}
			ifMatchCurrent = ifMatchSatisfied(ifMatch, onDisk.SourceHash())
			request.Header.Set("If-Match", ifMatch[0])
		}
		router.ServeHTTP(recorder, request)
		contentType := recorder.Header().Get("Content-Type")
		var response any
		if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
			t.Fatal(err)
		}
		persisted, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		latestETag = recorder.Header().Get("ETag")
		document, err := config.DecodeFirstConfigDocument(persisted)
		if err != nil {
			t.Fatal(err)
		}
		var persistedJSON any
		if err := document.Content[0].Decode(&persistedJSON); err != nil {
			t.Fatal(err)
		}
		cases = append(cases, map[string]any{"method": method, "path": path, "request_text": body, "status": recorder.Code, "response": response, "persisted": persistedJSON, "suffix_retained": strings.HasSuffix(string(persisted), "---\n# suffix stays byte-for-byte\nopaque: \"second Ω\"\n"), "comment_retained": strings.Contains(string(persisted), "# retained Ω")})
		cases[len(cases)-1]["content_type"] = contentType
		cases[len(cases)-1]["etag"] = latestETag
		if len(ifMatch) > 0 {
			cases[len(cases)-1]["if_match_current"] = ifMatchCurrent
		}
	}
	run("GET", "/v8/management/config/api-keys", "")
	run("GET", "/v8/management/config/api-keys/gemini", "")
	run("PATCH", "/v8/management/config/api-keys/gemini", `[{"name":"updated","base-url":"https://changed.invalid","auth_index":"fake-group","keys":[{"api-key":"changed","auth-index":"fake-key","headers":{"X-Team":"two"}}]}]`)
	run("GET", "/v8/management/config/api-keys", "")
	run("PUT", "/v8/management/config/api-keys/claude", `[{"name":"updated","base-url":"https://claude.invalid","keys":[{"api-key":"new","auth_index":"fake-key"}]}]`)
	run("GET", "/v8/management/config/api-keys/claude", "")
	run("PATCH", "/v8/management/config/plugins/configs/custom/config", `{"obsolete":{"only":"remove"},"keep":{"name":"kept"},"empty":{}}`)
	beforeDeleteETag := latestETag
	run("DELETE", "/v8/management/config/plugins/configs/custom/config/obsolete/only", "ignored, not JSON", beforeDeleteETag)
	afterDeleteETag := latestETag
	run("DELETE", "/v8/management/config/plugins/configs/custom/config/obsolete/only", "", beforeDeleteETag)
	run("DELETE", "/v8/management/config/plugins/configs/custom/config/obsolete/only", "", afterDeleteETag)
	run("DELETE", "/v8/management/config/plugins/configs/custom/config/empty/missing", "")
	run("DELETE", "/v8/management/config/access/api-keys/0", "")
	run("DELETE", "/v8/management/config/", "")
	run("DELETE", "/v8/management/config/plugins/configs/custom/config/keep", "")
	replacement := `# retained Ω
config-version: 8
server: {port: 8317, server-id: 11111111-1111-4111-8111-111111111111}
access: {api-keys: [old-key]}
api-keys:
  gemini:
    - name: new
      auth_index: group-runtime
      base-url: https://new.invalid
      keys:
        - api-key: new
          auth_index: runtime-one
          auth-index: runtime-two
plugins: {configs: {custom: {config: {auth_index: plugin-owned}}}}
---
# suffix stays byte-for-byte
opaque: "second Ω"
`
	run("PUT", "/v8/management/config.yaml", replacement)
	run("GET", "/v8/management/config/api-keys", "")
	legacyReplacement := "# retained Ω\nport: 8317\napi-keys: [client]\nclaude-api-key: [{api-key: new, base-url: 'https://claude.invalid'}]\n---\n# suffix stays byte-for-byte\nopaque: \"second Ω\"\n"
	run("PUT", "/v0/management/config.yaml", legacyReplacement, `"stale"`)
	output := map[string]any{"source_commit": "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd", "initial_yaml": initial, "cases": cases}
	data, err := json.MarshalIndent(output, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("OXY_CONFIG_V8_ORACLE_OUT"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
