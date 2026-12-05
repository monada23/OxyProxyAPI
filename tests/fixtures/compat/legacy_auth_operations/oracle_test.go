package management
import (
 "bytes"
 "context"
 "time"
 internallogging "github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "os"
 "path/filepath"
 "testing"
 "github.com/gin-gonic/gin"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)
func TestOxyLegacyAuthFixture(t *testing.T) {
 gin.SetMode(gin.TestMode)
 dir:=t.TempDir()
 h:=NewHandler(&config.Config{AuthDir:dir},"",coreauth.NewManager(nil,nil,nil))
 h.tokenStore=nil
 router:=gin.New()
 router.POST("/auth-files",h.UploadAuthFile)
 router.GET("/download",h.DownloadAuthFile)
 router.PATCH("/fields",h.PatchAuthFileFields)
 router.PATCH("/status",h.PatchAuthFileStatus)
 router.DELETE("/auth-files",h.DeleteAuthFile)
 type item struct {Method string `json:"method"`;Path string `json:"path"`;Input string `json:"input"`;Status int `json:"status"`;Body json.RawMessage `json:"body"`}
 cases:=[]item{
  {Method:"POST",Path:"/auth-files?name=fixture.json",Input:`{ "type":"codex", "email":"fixture@example.invalid", "access_token":"private-token", "refresh_token":"private-refresh", "unknown":{"precise":1.2300}, "models":["fixture-model"] }`},
  {Method:"GET",Path:"/download?name=fixture.json"},
  {Method:"PATCH",Path:"/fields",Input:`{"name":"fixture.json","note":"retained","headers":{"X-Fixture":"yes"},"unknown.next":true}`},
  {Method:"PATCH",Path:"/status",Input:`{"name":"fixture.json","disabled":true}`},
  {Method:"DELETE",Path:"/auth-files?name=fixture.json"},
 }
 for i:=range cases { c:=&cases[i];w:=httptest.NewRecorder();r:=httptest.NewRequest(c.Method,c.Path,bytes.NewBufferString(c.Input));r.Header.Set("Content-Type","application/json");router.ServeHTTP(w,r);c.Status=w.Code;c.Body=append([]byte(nil),w.Body.Bytes()...);if w.Code!=http.StatusOK { t.Fatalf("%s: %d %s",c.Path,w.Code,w.Body.String()) } }
 output,err:=json.MarshalIndent(cases,"","  ");if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(os.Getenv("OXY_AUTH_FIXTURE_OUT"),"source.json"),output,0600);err!=nil{t.Fatal(err)}
}
func TestOxyAuthProjectionFixture(t *testing.T) {
 gin.SetMode(gin.TestMode)
 dir:=t.TempDir()
 h:=NewHandler(&config.Config{AuthDir:dir},"",coreauth.NewManager(nil,nil,nil));h.tokenStore=nil
 router:=gin.New();router.POST("/auth-files",h.UploadAuthFile);router.GET("/auth-files",h.ListAuthFiles)
 input:=`{"type":"codex","email":"projection@example.invalid","access_token":"private","refresh_token":"refresh","priority":7,"weight":3,"websockets":true,"request_retry":2,"note":"operator note"}`
 w:=httptest.NewRecorder();r:=httptest.NewRequest("POST","/auth-files?name=projection.json",bytes.NewBufferString(input));r.Header.Set("Content-Type","application/json");router.ServeHTTP(w,r);if w.Code!=200{t.Fatal(w.Body.String())}
 w=httptest.NewRecorder();router.ServeHTTP(w,httptest.NewRequest("GET","/auth-files?name=projection.json&page=1&page_size=1",nil));if w.Code!=200{t.Fatal(w.Body.String())}
 var list map[string]any;if err:=json.Unmarshal(w.Body.Bytes(),&list);err!=nil{t.Fatal(err)}
 files:=list["files"].([]any);for _,raw:=range files{entry:=raw.(map[string]any);for key:=range entry{keep:=false;for _,name:=range []string{"name","type","provider","disabled","runtime_only","source","size","email","account_type","account","priority","weight","websockets","request_retry","note","quota"}{if key==name{keep=true;break}};if !keep{delete(entry,key)}}}
 delete(list,"observed_at");out,err:=json.MarshalIndent(map[string]any{"input":input,"list":list},"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(filepath.Join(os.Getenv("OXY_AUTH_FIXTURE_OUT"),"projection.json"),out,0600);err!=nil{t.Fatal(err)}
}
func TestOxyAuthObservationsFixture(t *testing.T) {
 gin.SetMode(gin.TestMode)
 manager:=coreauth.NewManager(nil,nil,nil)
 auth,err:=manager.Register(context.Background(), &coreauth.Auth{ID:"observation.json",Provider:"codex",Attributes:map[string]string{"runtime_only":"true","api_key":"fixture-key","base_url":"http://loopback"}});if err!=nil{t.Fatal(err)}
 ctx:=internallogging.WithResponseHeadersHolder(context.Background())
 internallogging.SetResponseHeaders(ctx,http.Header{"X-Codex-Primary-Used-Percent":[]string{"91"},"Authorization":[]string{"must-not-appear"}})
 manager.MarkResult(ctx,coreauth.Result{AuthID:auth.ID,Provider:"codex",Model:"gpt-5.4",Success:true,CompletedResponse:true})
 delay:=time.Minute
 internallogging.SetResponseHeaders(ctx,http.Header{"Retry-After":[]string{"60"},"X-Codex-Primary-Used-Percent":[]string{"100"}})
 manager.MarkResult(ctx,coreauth.Result{AuthID:auth.ID,Provider:"codex",Model:"gpt-5.4",Error:&coreauth.Error{HTTPStatus:429,Message:"quota exhausted"},RetryAfter:&delay})
 h:=NewHandler(&config.Config{AuthDir:t.TempDir()},"",manager);h.tokenStore=nil
 w:=httptest.NewRecorder();c,_:=gin.CreateTestContext(w);c.Request=httptest.NewRequest("GET","/v8/management/auth/files",nil);c.Set(ConfigV8ContextKey,true);h.ListAuthFiles(c)
 var list map[string]any;if err=json.Unmarshal(w.Body.Bytes(),&list);err!=nil{t.Fatal(err)}
 entry:=list["files"].([]any)[0].(map[string]any)
 keep:=map[string]bool{};for _,key:=range []string{"success","failed","recent_requests","quota","model_quotas","cooldowns","quota_blocked","unavailable","status","recovery_stage","renewal_state"}{keep[key]=true};for key:=range entry{if !keep[key]{delete(entry,key)}}
 for _,raw:=range entry["recent_requests"].([]any){delete(raw.(map[string]any),"time")}
 delete(entry["quota"].(map[string]any),"observed_at")
 for _,raw:=range entry["model_quotas"].(map[string]any){delete(raw.(map[string]any),"observed_at")}
 for _,raw:=range entry["cooldowns"].([]any){view:=raw.(map[string]any);delete(view,"retry_at");delete(view,"remaining_seconds")}
 output,err:=json.MarshalIndent(entry,"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(filepath.Join(os.Getenv("OXY_AUTH_FIXTURE_OUT"),"observations.json"),output,0600);err!=nil{t.Fatal(err)}
}
