package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/gin-gonic/gin"
	configaccess "github.com/router-for-me/CLIProxyAPI/v8/internal/access/config_access"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	sdkaccess "github.com/router-for-me/CLIProxyAPI/v8/sdk/access"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers/gemini"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

// Read-only overlay for CLIProxyAPI 1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd.
func TestOxyGeminiModelListExport(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const apiKey = "oxy-fixture-gemini-key"
	type scenario struct {
		Name   string                `json:"name"`
		Models []*registry.ModelInfo `json:"models"`
	}
	// One model per scenario preserves Go's exact output without sorting its map-backed catalog.
	scenarios := []scenario{
		{Name: "minimal", Models: []*registry.ModelInfo{{ID: "fixture-minimal"}}},
		{Name: "explicit_metadata", Models: []*registry.ModelInfo{{
			ID: "fixture-internal-id", Name: "models/fixture-published", Version: "001",
			DisplayName: "Fixture multimodal", Description: "Deterministic model metadata",
			Object: "model", Created: 1700000000, OwnedBy: "fixture-owner", Type: "gemini",
			InputTokenLimit: 10000, OutputTokenLimit: 900, ContextLength: 12000, MaxCompletionTokens: 1024,
			SupportedGenerationMethods: []string{"generateContent", "countTokens"},
			SupportedInputModalities: []string{"TEXT", "IMAGE", "AUDIO", "VIDEO"},
			SupportedOutputModalities: []string{"TEXT", "IMAGE"},
			Thinking: &registry.ThinkingSupport{Levels: []string{"low", "medium", "high"}},
		}}},
		{Name: "context_fallback", Models: []*registry.ModelInfo{{
			ID: "fixture-context", DisplayName: "Context fallback",
			InputTokenLimit: -1, OutputTokenLimit: -1, ContextLength: 32768, MaxCompletionTokens: 2048,
			SupportedInputModalities: []string{"TEXT"},
		}}},
		{Name: "name_fallback", Models: []*registry.ModelInfo{{
			ID: "fixture-alias-id", Name: "team/fixture-alias",
			SupportedGenerationMethods: []string{}, SupportedOutputModalities: []string{"IMAGE"},
		}}},
		{Name: "empty", Models: []*registry.ModelInfo{}},
	}
	sdkcfg := sdkconfig.SDKConfig{APIKeys: []string{apiKey}}
	configaccess.Register(&sdkcfg)
	t.Cleanup(func() { configaccess.Register(nil) })
	manager := sdkaccess.NewManager()
	manager.SetProviders(sdkaccess.RegisteredProviders())
	if len(manager.Providers()) != 1 {
		t.Fatal("export requires only the configured API-key provider")
	}
	server := &Server{cfg: &config.Config{SDKConfig: sdkcfg}, accessManager: manager}
	handler := gemini.NewGeminiAPIHandler(handlers.NewBaseAPIHandlers(&sdkcfg, nil))
	router := gin.New()
	v1beta := router.Group("/v1beta")
	v1beta.Use(AuthMiddleware(server.accessManager))
	v1beta.GET("/models", server.geminiModelsHandler(handler))

	type requestCase struct {
		Name    string            `json:"name"`
		Path    string            `json:"path"`
		Headers map[string]string `json:"headers"`
		Status  int               `json:"-"`
	}
	type observation struct {
		Name        string            `json:"name"`
		Scenario    string            `json:"scenario"`
		Method      string            `json:"method"`
		Path        string            `json:"path"`
		Headers     map[string]string `json:"headers"`
		Status      int               `json:"status"`
		ContentType string            `json:"content_type"`
		Body        json.RawMessage   `json:"body"`
		BodyRaw     string            `json:"body_raw"`
	}
	cases := make([]observation, 0)
	r := registry.GetGlobalRegistry()
	if len(r.GetAvailableModelInfos()) != 0 {
		t.Fatal("export requires an initially empty model registry")
	}
	for _, input := range scenarios {
		if len(input.Models) > 0 {
			r.RegisterClient("oxy-gemini-model-list", "gemini", input.Models)
		}
		requests := []requestCase{{Name: "authenticated_bearer_" + input.Name, Path: "/v1beta/models", Headers: map[string]string{"Authorization": "Bearer " + apiKey}, Status: http.StatusOK}}
		if input.Name == "minimal" {
			requests = append(requests,
				requestCase{Name: "authenticated_google_api_key", Path: "/v1beta/models", Headers: map[string]string{"X-Goog-Api-Key": apiKey}, Status: http.StatusOK},
				requestCase{Name: "authenticated_x_api_key", Path: "/v1beta/models", Headers: map[string]string{"X-Api-Key": apiKey}, Status: http.StatusOK},
				requestCase{Name: "authenticated_query_key", Path: "/v1beta/models?key=" + apiKey, Headers: map[string]string{}, Status: http.StatusOK},
				requestCase{Name: "authenticated_query_auth_token", Path: "/v1beta/models?auth_token=" + apiKey, Headers: map[string]string{}, Status: http.StatusOK},
				requestCase{Name: "invalid_bearer_valid_google_api_key", Path: "/v1beta/models", Headers: map[string]string{"Authorization": "Bearer invalid-fixture-key", "X-Goog-Api-Key": apiKey}, Status: http.StatusOK},
				requestCase{Name: "pagination_query_ignored", Path: "/v1beta/models?pageSize=1&pageToken=fixture-token", Headers: map[string]string{"Authorization": "Bearer " + apiKey}, Status: http.StatusOK},
				requestCase{Name: "missing_api_key", Path: "/v1beta/models", Headers: map[string]string{}, Status: http.StatusUnauthorized},
				requestCase{Name: "invalid_api_key", Path: "/v1beta/models", Headers: map[string]string{"X-Goog-Api-Key": "invalid-fixture-key"}, Status: http.StatusUnauthorized},
			)
		}
		for _, request := range requests {
			req := httptest.NewRequest(http.MethodGet, request.Path, nil)
			for name, value := range request.Headers {
				req.Header.Set(name, value)
			}
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			if response.Code != request.Status || !json.Valid(response.Body.Bytes()) {
				t.Fatalf("%s: status=%d body=%s", request.Name, response.Code, response.Body.String())
			}
			if response.Code == http.StatusOK {
				var catalog struct {
					Models []json.RawMessage `json:"models"`
				}
				if err := json.Unmarshal(response.Body.Bytes(), &catalog); err != nil {
					t.Fatal(err)
				}
				if catalog.Models == nil || len(catalog.Models) != len(input.Models) {
					t.Fatalf("%s: unexpected catalog: %s", request.Name, response.Body.String())
				}
			}
			cases = append(cases, observation{
				Name: request.Name, Scenario: input.Name, Method: http.MethodGet, Path: request.Path, Headers: request.Headers,
				Status: response.Code, ContentType: response.Header().Get("Content-Type"),
				Body: append(json.RawMessage(nil), response.Body.Bytes()...), BodyRaw: response.Body.String(),
			})
		}
		r.UnregisterClient("oxy-gemini-model-list")
	}
	data, err := json.MarshalIndent(struct {
		Source string `json:"source"`
		Input struct {
			APIKeys   []string   `json:"api_keys"`
			Provider  string     `json:"provider"`
			Scenarios []scenario `json:"scenarios"`
		} `json:"input"`
		Cases []observation `json:"cases"`
	}{
		Source: "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd",
		Input: struct {
			APIKeys   []string   `json:"api_keys"`
			Provider  string     `json:"provider"`
			Scenarios []scenario `json:"scenarios"`
		}{APIKeys: sdkcfg.APIKeys, Provider: "gemini", Scenarios: scenarios},
		Cases: cases,
	}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("OXY_GEMINI_MODEL_LIST_OUT"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
