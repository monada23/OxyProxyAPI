package auth

import (
 "context"
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "os"
 "path/filepath"
 "testing"
)

func TestOxyFamilyConfigExport(t *testing.T) {
 payload := `{"experimentConfig":{"enabledExperimentIds":[101],"experimentFlags":[{"name":"use-aicode-jetski-endpoint","boolValue":true},{"name":"use-aicode-fetch-licenses","stringValue":"true"}]},"agySurfaceConfig":{"agentExperiences":{"defaultExperience":"chat-test","experienceNames":["chat-test"]}},"availableExperiences":[{"name":"chat-test","model":{"modelId":"gemini-test","supportsThoughtCirculation":true},"surfaceConfig":{"clientModelEnumName":"MODEL_PLACEHOLDER_M37"}}],"availableModels":[{"modelId":"gemini-test","displayName":"Test model","outputTokenLimit":65536}]}`
 inputs := []string{payload, `{}`, `{"experimentConfig":{"experimentFlags":[{"name":"x","boolValue":true},{"name":"x","boolValue":false}]}}`, `{"experimentConfig":{"experimentFlags":[{"name":"x","boolValue":"true"}]}}`, `{"experimentConfig":{"experimentFlags":[]},"experiment_config":{"experiment_flags":[{"name":"x","bool_value":true}]}}`}
 var cases []map[string]any
 for _, input := range inputs {
  parsed, ok := ParseAICodeConfig([]byte(input))
  item := map[string]any{"input":json.RawMessage(input),"parse_ok":ok,"publish_ok":false}
  if ok {
   hints, err := BuildAICodeCatalogHints(parsed,nil)
   item["publish_ok"] = err == nil
   if err == nil { item["models"] = hints.ModelEnums; item["experiences"] = hints.AICodeExperiences; item["flags"] = hints.AICodeExperimentFlags }
  }
  cases=append(cases,item)
 }
 var wire map[string]any
 peer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request) {
  wire=map[string]any{"method":r.Method,"path":r.URL.Path,"authorization":r.Header.Get("Authorization")}
  w.Header().Set("Content-Type","application/json"); _,_ = w.Write([]byte(payload))
 }))
 defer peer.Close()
 result,status,err := FetchAICodeConfig(context.Background(), AICodeProbeRequest{HTTPClient:peer.Client(),BaseURL:peer.URL,AccessToken:"fixture-aicode-token"})
 if err != nil || result == nil { t.Fatalf("probe: %v %v",status,err) }
 data,err:=json.MarshalIndent(map[string]any{"source_sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":cases,"wire":wire},"","  "); if err!=nil {t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(os.Getenv("OXY_FIXTURE_OUT"),"aicode-config.json"),append(data,'\n'),0600);err!=nil{t.Fatal(err)}
}
