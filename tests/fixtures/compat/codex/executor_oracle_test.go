package executor
import(
 "context"
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "os"
 "path/filepath"
 "testing"
 "time"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
 ex "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
 tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/codex/openai/chat-completions"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/codex/openai/responses"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/codex/gemini"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/codex/claude"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/codex/interactions"
 "io"
)
func TestOxyCodexFixtureExport(t *testing.T){
 time.Local=time.UTC
 dir:=os.Getenv("OXY_FIXTURE_OUT");if dir==""{t.Fatal("OXY_FIXTURE_OUT required")}
 inputs:=[]json.RawMessage{json.RawMessage(`{"instructions":"  be precise  ","input":[{"role":"user","content":[{"type":"input_text","text":"你好 世界 👩🏽‍💻 <|endoftext|>"}]},{"type":"function_call","name":"  calculate ","arguments":" {\"n\":9007199254740993} "},{"type":"function_call_output","output":" done "}],"tools":[{"name":"f","description":"多语言","parameters": { "type":"object", "properties":{"x":{"const":123456789012345678901234567890}}}}],"text":{"format":{"name":"answer","schema": {"type":"string"}}}}`),json.RawMessage(`{"input":"こんにちは مرحبا café é <|fim_suffix|> 🐳","instructions":"\nhi\n"}`),json.RawMessage(`{"input":[{"type":"message","content":"   "},{"type":"function_call_output","output":{"n":123456789012345678901234567890}}]}`)}
 var counts []map[string]any
 for _,model:=range []string{"gpt-5.4","gpt-4.1-mini","gpt-4o","gpt-4-turbo","gpt-3.5-turbo","custom",""}{enc,err:=tokenizerForCodexModel(model);if err!=nil{t.Fatal(err)};for _,body:=range inputs{count,err:=countCodexInputTokens(enc,body);if err!=nil{t.Fatal(err)};counts=append(counts,map[string]any{"model":model,"body":string(body),"count":count})}}
 write:=func(name string,v any){b,err:=json.MarshalIndent(v,"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(filepath.Join(dir,name),append(b,'\n'),0600);err!=nil{t.Fatal(err)}}
 write("tokens-oracle.json",map[string]any{"source_sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":counts})
 var requests []struct{Name string `json:"name"`;Format string `json:"format"`;Model string `json:"model"`;Stream bool `json:"stream"`;Request json.RawMessage `json:"request"`};b,err:=os.ReadFile(filepath.Join(dir,"inputs.json"));if err!=nil{t.Fatal(err)};if err=json.Unmarshal(b,&requests);err!=nil{t.Fatal(err)}
 var prepared []map[string]any
 for _,c:=range requests{var body []byte;var headers http.Header
 server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){body,_=io.ReadAll(r.Body);headers=r.Header.Clone();w.Header().Set("Content-Type","text/event-stream");_,_=io.WriteString(w,"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_fixed\",\"model\":\"gpt-5.4\",\"created_at\":1700000000,\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n")}))
 executor:=NewCodexExecutor(&config.Config{});a:=&auth.Auth{ID:"credential-fixed",Provider:"codex",Attributes:map[string]string{"api_key":"fixture-key","base_url":server.URL}}
 _,err:=executor.Execute(context.Background(),a,ex.Request{Model:c.Model,Payload:c.Request},ex.Options{SourceFormat:tr.Format(c.Format),Headers:http.Header{}});server.Close()
 row:=map[string]any{"name":c.Name};if err!=nil{row["error"]=err.Error()};if len(body)>0{row["body"]=json.RawMessage(body)};selectHeaders:=map[string]string{};for _,key:=range []string{"Authorization","User-Agent","Accept","Content-Type","Connection","Originator","X-Codex-Routing-Hint"}{if value:=headers.Get(key);value!=""{selectHeaders[key]=value}};row["headers"]=selectHeaders;prepared=append(prepared,row)
 }
 write("prepare-oracle.json",map[string]any{"source_sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":prepared})
}
