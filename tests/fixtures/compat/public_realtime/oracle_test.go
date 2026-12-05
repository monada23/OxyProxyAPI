// Pinned CLIProxyAPI 1c0d1cd5 handler oracle; run using Go's -overlay without modifying the reference clone.
package live

import (
    "encoding/json"
    "io"
    "net/http/httptest"
    "os"
    "strings"
    "testing"

    "github.com/gin-gonic/gin"
    "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestOxyRealtimeDeliveryOracle(t *testing.T) {
    gin.SetMode(gin.TestMode)
    cases := []struct { Method, Path, Body string }{
        {"POST", "/v1/realtime/transcription_sessions", `{}`},
        {"POST", "/v1/realtime/translations", `{}`},
        {"GET", "/v1/realtime/translations", ``},
        {"POST", "/v1/realtime/translations/client_secrets", `{}`},
        {"POST", "/v1/realtime/calls/call-123/accept", `{}`},
        {"POST", "/v1/realtime/calls/call-123/reject", `{}`},
        {"POST", "/v1/realtime/calls/call-123/refer", `{}`},
        {"POST", "/v1/realtime/client_secrets", `{}`},
        {"POST", "/v1/realtime/client_secrets", `{"session":{"model":"gpt-realtime","voice":"alloy"},"expires_after":{"anchor":"created_at","seconds":10}}`},
        {"POST", "/v1/realtime/client_secrets", `{"session":{"type":"transcription"}}`},
        {"POST", "/v1/realtime/client_secrets", `{"session":[]}`},
        {"POST", "/v1/realtime/client_secrets", `{"expires_after":{"seconds":9}}`},
        {"POST", "/v1/realtime/client_secrets", `{"expires_after":{"anchor":"other","seconds":60}}`},
        {"POST", "/v1/realtime/sessions", `{"model":"gpt-realtime","voice":"alloy"}`},
        {"POST", "/v1/realtime/calls", `{"sdp":"v=0\r\ns=real-offer\r\n","session":{"model":"gpt-realtime","voice":"alloy"}}`},
        {"POST", "/v1/live", `{"sdp":"v=0\r\ns=real-offer\r\n","session":{"model":"gpt-realtime","voice":"alloy"}}`},
        {"POST", "/v1/realtime", `{"sdp":"v=0\r\ns=real-offer\r\n","session":{"model":"gpt-realtime","voice":"alloy"}}`},
        {"GET", "/v1/live/call-123", ``},
    }
    var result []map[string]any
    for _, item := range cases {
        manager := auth.NewManager(nil, nil, nil)
        executor := &captureExecutor{responseBody: io.NopCloser(strings.NewReader("v=0\r\ns=answer\r\n"))}
        manager.RegisterExecutor(executor)
        registerCredential(t, manager, &auth.Auth{ID: "codex-oauth", Provider: "codex", Status: auth.StatusActive, Metadata: map[string]any{"access_token":"local-oauth"}})
        handler := NewHandler(manager, nil)
        router := gin.New()
        router.Use(func(c *gin.Context) { c.Set("userApiKey", "downstream-a"); c.Set("accessProvider", "static"); c.Next() })
        router.POST("/v1/realtime/transcription_sessions", handler.HandleTranscriptionSession)
        router.GET("/v1/realtime/translations", handler.HandleTranslation)
        router.POST("/v1/realtime/translations", handler.HandleTranslation)
        router.POST("/v1/realtime/translations/client_secrets", handler.HandleTranslation)
        router.POST("/v1/realtime/calls/:call_id/accept", handler.HandleSIPControl)
        router.POST("/v1/realtime/calls/:call_id/reject", handler.HandleSIPControl)
        router.POST("/v1/realtime/calls/:call_id/refer", handler.HandleSIPControl)
        router.POST("/v1/realtime/client_secrets", handler.CreateClientSecret)
        router.POST("/v1/realtime/sessions", handler.CreateLegacySession)
        router.POST("/v1/realtime/calls", handler.Handle)
        router.POST("/v1/live", handler.Handle)
        router.POST("/v1/realtime", handler.Handle)
        router.GET("/v1/live/:call_id", handler.HandleSideband)
        request := httptest.NewRequest(item.Method, item.Path, strings.NewReader(item.Body))
        request.Header.Set("Content-Type", "application/json")
        recorder := httptest.NewRecorder()
        router.ServeHTTP(recorder, request)
        var body any
        if json.Unmarshal(recorder.Body.Bytes(), &body) != nil { body = map[string]any{"raw":recorder.Body.String()} }
        normalize := func(object map[string]any) {
            if token, ok := object["value"].(string); ok { if !strings.HasPrefix(token, "ek_") { t.Fatal("invalid token prefix") }; object["value"] = "ek_<random>" }
            if _, ok := object["expires_at"]; ok { object["expires_at"] = 0 }
            if _, ok := object["id"]; ok { object["id"] = "sess_<random>" }
        }
        if object, ok := body.(map[string]any); ok {
            normalize(object)
            if session, ok := object["session"].(map[string]any); ok { normalize(session) }
            if secret, ok := object["client_secret"].(map[string]any); ok { normalize(secret) }
        }
        record := map[string]any{"method":item.Method,"path":item.Path,"body":item.Body,"status":recorder.Code,"response":body,"cache_control":recorder.Header().Get("Cache-Control")}
        record["location"] = recorder.Header().Get("Location")
        record["upgrade"] = recorder.Header().Get("Upgrade")
        if executor.request != nil { var payload any; if err := json.Unmarshal(executor.body, &payload); err != nil { t.Fatal(err) }; record["upstream_payload"] = payload }
        result = append(result, record)
        handler.Close()
    }
    bytes, err := json.MarshalIndent(map[string]any{"source_sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":result}, "", "  ")
    if err != nil { t.Fatal(err) }
    if err = os.WriteFile(os.Getenv("OXY_REALTIME_ORACLE"), append(bytes, '\n'), 0600); err != nil { t.Fatal(err) }
}
