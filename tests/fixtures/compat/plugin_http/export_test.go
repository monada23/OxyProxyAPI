package pluginhost

import (
 "context"
 "encoding/base64"
 "encoding/json"
 "fmt"
 "net/http/httptest"
 "os"
 "os/exec"
 "path/filepath"
 "runtime"
 "strings"
 "testing"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 "gopkg.in/yaml.v3"
)

// Run in pinned internal/pluginhost with go test -overlay, Go 1.26.10.
func TestOxyPluginHTTPExport(t *testing.T) {
 out := os.Getenv("OXY_PLUGIN_HTTP_FIXTURE_DIR")
 root := t.TempDir()
 args := []string{"-shared", "-fPIC"}
 if runtime.GOOS == "darwin" { args=[]string{"-dynamiclib","-fPIC"} }
 args=append(args, "-DID=\"high\"", filepath.Join(out,"native.c"), "-o",filepath.Join(root,"high-v1.0.0"+PluginExtension(runtime.GOOS)))
 if b,e:=exec.Command("cc",args...).CombinedOutput();e!=nil {t.Fatalf("%s: %v",b,e)}
 var cfg config.Config
 source:=fmt.Sprintf("plugins:\n  enabled: true\n  dir: %q\n  configs:\n    high: {enabled: true, priority: 10}\n",root)
 if e:=yaml.Unmarshal([]byte(source),&cfg);e!=nil {t.Fatal(e)}
 host:=New();host.ApplyConfig(context.Background(),&cfg)
 if !host.PluginRegistered("high") {t.Fatal("native fixture did not register")}
 host.RegisterManagementRoutes(context.Background(),map[string]struct{}{"GET /v0/management/config":{},"GET /v0/management/plugins/fixture/config":{}})
 results:=map[string]any{}
 for _,c:=range []struct{name,method,path string;resource bool}{
  {"status","GET","/v0/management/status",false},
  {"run","POST","/v0/management/plugins/shared/run?a=one&a=two&plus=a+b&bad=%gg&semi=a;b",false},
  {"config_reserved","GET","/v0/management/config",false},
  {"legacy_management","GET","/v0/management/legacy",false},
  {"dashboard","GET","/v0/resource/plugins/high/dashboard",true},
  {"binary","GET","/v0/resource/plugins/high/binary",true},
  {"legacy","GET","/v0/resource/plugins/high/legacy",true},
  {"legacy_prefix","GET","/v0/resource/plugins/high/legacy-prefix",true},
  {"head","HEAD","/v0/resource/plugins/high/dashboard",true},
  {"error","GET","/v0/management/error",false},
 } {
  req:=httptest.NewRequest(c.method,c.path,strings.NewReader(string([]byte{0,1,255})))
  req.Header.Add("X-Example","one");req.Header.Add("X-Example","two")
  req.Header.Set("Authorization","Bearer secret")
  rec:=httptest.NewRecorder();handled:=false
  if c.resource {handled=host.ServeResourceHTTP(rec,req)} else {handled=host.ServeManagementHTTP(rec,req)}
  if !handled {rec.Code=404}
  body:=rec.Body.Bytes()
  if c.name=="run" {
   var echo map[string]any
   if e:=json.Unmarshal(body,&echo);e!=nil {t.Fatal(e)}
   delete(echo,"host_callback_id")
   body,_=json.Marshal(echo)
  }
  results[c.name]=map[string]any{"status":rec.Code,"headers":rec.Header(),"body_base64":base64.StdEncoding.EncodeToString(body)}
 }
 data,e:=json.MarshalIndent(map[string]any{"source":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","responses":results},"","  ");if e!=nil {t.Fatal(e)}
 if e=os.WriteFile(filepath.Join(out,"oracle.json"),append(data,'\n'),0600);e!=nil {t.Fatal(e)}
}
