package logging

import (
 "bytes"
 "encoding/json"
 "errors"
 "net/http"
 "os"
 "path/filepath"
 "regexp"
 "testing"
 "time"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/buildinfo"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/util"
)

func TestOxyProxyFixtureExport(t *testing.T) {
 out := os.Getenv("OXY_FIXTURE_OUT")
 if out == "" { t.Fatal("missing OXY_FIXTURE_OUT") }
 if err := os.MkdirAll(out,0755); err != nil {t.Fatal(err)}
 fixtures := map[string]any{"source_sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd"}
 diagnostics := []string{
 "dial https://user:password@example.com: token=very-private\naccess token expired",
 "upstream replied ya29.secret-token and 1//refresh_token and sk-0123456789abcdefghijkl",
 "GET https://example.com/?plt=appeal-secret&ok=1", "status code 502: connection reset", "Authorization: Bearer abcdefghijklmnop",
 }
 pairs := []map[string]string{}
 for _, input := range diagnostics { pairs=append(pairs,map[string]string{"input":input,"safe":SafeDiagnosticForLog(input),"redacted":RedactCredentialSecrets(input),"signals":SafeErrorDiagnostic(errors.New(input))}) }
 fixtures["diagnostics"] = pairs
 headers:=[]map[string]string{}
 for _, pair := range [][2]string{{"Authorization","Bearer abcdefghijklmnop"},{"X-Api-Key","123456"},{"Copilot-Session-Token","not-for-logs"},{"Cookie","foo=123456789"},{"Content-Type","text/plain"},{"X-Secret","ab"}} {headers=append(headers,map[string]string{"key":pair[0],"value":pair[1],"masked":util.MaskSensitiveHeaderValue(pair[0],pair[1])})}
 fixtures["headers"]=headers
 logger:=NewFileRequestLogger(true,t.TempDir(),"",0)
 names:=[]map[string]string{}
 for _, input := range []string{"/v1/responses",`/../../a\b`,"/你好///a:*?q=1","/"} {name:=logger.generateFilename(input,"12345678"); name=regexp.MustCompile(`\d{4}-\d{2}-\d{2}T\d{6}`).ReplaceAllString(name,"2026-12-03T000000"); names=append(names,map[string]string{"url":input,"filename":name})}
 fixtures["filenames"]=names
 buildinfo.Version="fixture-version"
 at:=time.Date(2026,12,3,0,0,0,0,time.UTC)
 var text bytes.Buffer
 if err := logger.writeNonStreamingLog(&text,"/v1/chat/completions","POST",http.Header{"Authorization":{"Bearer abcdefghijklmnop"}},[]byte(`{"hello":"world"}`),"",nil,nil,nil,nil,nil,nil,nil,nil,nil,200,nil,[]byte("ok"),nil,at,time.Time{}); err != nil { t.Fatal(err) }
 fixtures["plain_log"]=text.String()
 c:=NewDeferredAPICapture()
 c.RecordRequest([]byte("hello"),func(index int,at time.Time,body []byte,empty,truncated bool) DeferredAPIRequest{return func()[]byte{return []byte("unused")}})
 c.RecordResponseMetadata(502,http.Header{"Authorization":{"Bearer abcdefghijklmnop"}})
 c.AppendResponseChunk([]byte("event: error"));c.AppendResponseChunk([]byte("data: {\"error\":true}"))
 c.RecordResponseError(errors.New("dial https://user:password@localhost token=secret"))
 response:=regexp.MustCompile(`Timestamp: [^\n]+`).ReplaceAllString(string(c.RenderAPIResponse()),"Timestamp: <TIME>")
 fixtures["deferred_response"]=response
 raw,err:=json.MarshalIndent(fixtures,"","  ");if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(out,"logging.json"),raw,0644);err!=nil{t.Fatal(err)}
}
