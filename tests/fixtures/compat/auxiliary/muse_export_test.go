package musecode
import (
 "encoding/json"
 "io"
 "net/http"
 "net/http/httptest"
 "os"
 "strings"
 "testing"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor"
 "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)
func TestAuxiliaryFixtureExport(t *testing.T) {
 inputs:=[]*registry.ModelInfo{
  {ID:"muse-wonder-test",OwnedBy:"meta",Type:"meta",Created:1794096000,DisplayName:"Wonder",ContextLength:100000,MaxCompletionTokens:8000,Thinking:&registry.ThinkingSupport{Levels:[]string{"low","medium","high"}},SupportedInputModalities:[]string{"text","image"},SupportedOutputModalities:[]string{"text"}},
  {ID:"muse-spark-1.3",OwnedBy:"meta",Type:"meta",DisplayName:"Spark",Thinking:&registry.ThinkingSupport{Min:1024,Max:32768}},
  {ID:"custom-audio",Type:"audio",Description:"Audio only"},
  {ID:"unknown-test",DisplayName:"Unknown"},
 }
 expected,err:=MarshalCompact(BuildModelsResponse(ModelInputsFromRegistry(inputs)));if err!=nil{t.Fatal(err)}
 reg:=registry.GetGlobalRegistry();reg.RegisterClient("muse-catalog-fixture","meta",inputs);defer reg.UnregisterClient("muse-catalog-fixture")
 routed,err:=MarshalCompact(BuildModelsResponse(ModelInputsFromGlobalRegistry(reg)));if err!=nil{t.Fatal(err)}
 captures:=[]map[string]any{}
 upstream:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){body,_:=io.ReadAll(r.Body);captures=append(captures,map[string]any{"method":r.Method,"path":r.URL.Path,"query":r.URL.RawQuery,"body":string(body),"authorization":r.Header.Get("Authorization"),"cookie":r.Header.Get("Cookie"),"custom":r.Header.Get("X-Tbh-Test")});w.Header().Set("Content-Type","application/json");w.Header().Set("Etag",`"fixture"`);w.Header().Set("Set-Cookie","private");_,_=io.WriteString(w,`{"ok":true}`)}));defer upstream.Close()
 cfg:=&config.Config{};manager:=auth.NewManager(nil,nil,nil);manager.RegisterExecutor(executor.NewMetaExecutor(cfg));registerMetaTestCred(t,manager,&auth.Auth{ID:"fixture",Provider:"meta",Status:auth.StatusActive,Attributes:map[string]string{"api_key":"meta-fixture","base_url":upstream.URL+"/nested/v1"}},"muse-wonder-test")
 router:=newTestRouter(NewHandler(manager,cfg));responses:=[]map[string]any{}
 for _,tc:=range []struct{method,path,body string}{{"GET","/muse-code/config?z=2&key=downstream&a=1",""},{"POST","/muse-code/search","{\"q\":\"test\"}"},{"POST","/muse-code/browser_open","{\"url\":\"http://127.0.0.1/controlled\"}"}}{rec:=httptest.NewRecorder();req:=httptest.NewRequest(tc.method,tc.path,strings.NewReader(tc.body));req.Header.Set("Authorization","Bearer downstream");req.Header.Set("Cookie","secret");req.Header.Set("X-Tbh-Test","allowed");router.ServeHTTP(rec,req);responses=append(responses,map[string]any{"status":rec.Code,"body":rec.Body.String(),"etag":rec.Header().Get("Etag"),"set_cookie":rec.Header().Get("Set-Cookie")})}
 output:=map[string]any{"source":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","models":inputs,"expected_models":json.RawMessage(expected),"expected_routed_models":json.RawMessage(routed),"requests":captures,"responses":responses};raw,err:=json.MarshalIndent(output,"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(os.Getenv("OXY_AUX_FIXTURE"),raw,0600);err!=nil{t.Fatal(err)}
}
