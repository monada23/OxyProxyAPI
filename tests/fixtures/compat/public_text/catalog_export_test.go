package openai

import (
 "encoding/json"
 "net/http/httptest"
 "os"
 "testing"

 "github.com/gin-gonic/gin"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
 "github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
)

// Read-only overlay exporter for pinned CLIProxyAPI 1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd.
func TestOxyPublicTextCatalogExport(t *testing.T) {
 gin.SetMode(gin.TestMode)
 input := []*registry.ModelInfo{
  {ID:"public", DisplayName:"Display public", ContextLength:8192, MaxCompletionTokens:512},
  {ID:"gpt-5.6-sol", DisplayName:"Sol source"},
  {ID:"team/gpt-5.6-sol", DisplayName:"Alias source", SupportedInputModalities:[]string{"TEXT","IMAGE"}, Thinking:&registry.ThinkingSupport{Levels:[]string{"low","medium","ultra"}}},
  {ID:"custom-reasoner", DisplayName:"Custom reasoner", Thinking:&registry.ThinkingSupport{Levels:[]string{"none","LOW","medium","max","ultra","bogus"}}},
  {ID:"gpt-image-2", Type:registry.OpenAIImageModelType},
  {ID:"devin/custom", DisplayName:"Custom (devin)"},
 }
 r := registry.GetGlobalRegistry()
 r.RegisterClient("oxy-catalog", "openai-compatibility", input)
 defer r.UnregisterClient("oxy-catalog")
 h := NewOpenAIAPIHandler(handlers.NewBaseAPIHandlers(&config.SDKConfig{}, nil))
 router := gin.New()
 router.GET("/v1/models",h.OpenAIModels)
 cases:=[]map[string]any{}
 for _,version:=range []string{"0.137.0","0.144.0","v0.149.1-preview","","cpa","unknown"} {
  response:=httptest.NewRecorder()
  router.ServeHTTP(response,httptest.NewRequest("GET","/v1/models?client_version="+version,nil))
  var body any
  if err:=json.Unmarshal(response.Body.Bytes(),&body);err!=nil{t.Fatal(err)}
  cases=append(cases,map[string]any{"version":version,"status":response.Code,"content_type":response.Header().Get("Content-Type"),"body":body})
 }
 data,err:=json.MarshalIndent(map[string]any{"source":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","input":input,"cases":cases},"","  ")
 if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(os.Getenv("OXY_PUBLIC_CATALOG_OUT"),data,0600);err!=nil{t.Fatal(err)}
}
