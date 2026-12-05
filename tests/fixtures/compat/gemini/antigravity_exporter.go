package executor

import (
 "context"
 "encoding/json"
 "io"
 "net/http"
 "net/http/httptest"
 "os"
 "path/filepath"
 "testing"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
 auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
 exec "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
 tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestOxyAntigravityNativeExport(t *testing.T) {
 out:=os.Getenv("OXY_FIXTURE_OUT");if out==""{t.Fatal("OXY_FIXTURE_OUT required")}
 var calls []map[string]any
 upstream:=`{"response":{"responseId":"native-fixture","modelVersion":"gemini-2.5-flash","candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"Hello."}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":11,"candidatesTokenCount":4,"totalTokenCount":15}}}`
 server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){raw,err:=io.ReadAll(r.Body);if err!=nil{t.Error(err)};var body any;if err=json.Unmarshal(raw,&body);err!=nil{t.Error(err)};calls=append(calls,map[string]any{"path":r.URL.RequestURI(),"body":body,"authorization":r.Header.Get("Authorization")});w.Header().Set("Content-Type","application/json");if r.URL.Path=="/v1internal:countTokens"{io.WriteString(w,`{"totalTokens":15}`)}else{io.WriteString(w,upstream)}}));defer server.Close()
 credential:=&auth.Auth{ID:"native-fixture",Provider:"antigravity",Attributes:map[string]string{"base_url":server.URL},Metadata:map[string]any{"access_token":"native-token","project_id":"fixture-project","expired":"2099-01-01T00:00:00Z"}}
 executor:=NewAntigravityExecutor(&config.Config{})
 var results []map[string]any
 for _,source:=range []tr.Format{tr.FormatGemini,tr.FormatOpenAI,tr.FormatClaude}{
  input:=`{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`;if source==tr.FormatOpenAI{input=`{"messages":[{"role":"user","content":"hello"}]}`}else if source==tr.FormatClaude{input=`{"messages":[{"role":"user","content":"hello"}],"max_tokens":64}`}
  req:=exec.Request{Model:"gemini-2.5-flash",Payload:[]byte(input)};opts:=exec.Options{SourceFormat:source,ResponseFormat:source}
  resp,err:=executor.Execute(context.Background(),credential,req,opts);if err!=nil{t.Fatal(err)};var body any;if err=json.Unmarshal(resp.Payload,&body);err!=nil{t.Fatal(err)}
  count,err:=executor.CountTokens(context.Background(),credential,req,opts);if err!=nil{t.Fatal(err)};var n any;if err=json.Unmarshal(count.Payload,&n);err!=nil{t.Fatal(err)}
  results=append(results,map[string]any{"source":source,"input":json.RawMessage(input),"response":body,"count":n})
 }
 data,err:=json.MarshalIndent(map[string]any{"sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","upstream":json.RawMessage(upstream),"calls":calls,"results":results},"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(filepath.Join(out,"antigravity-loopback.json"),append(data,'\n'),0600);err!=nil{t.Fatal(err)}
}
