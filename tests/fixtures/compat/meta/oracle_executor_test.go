package executor

import (
 "context"
 "encoding/json"
 "io"
 "net/http"
 "net/http/httptest"
 "os"
 "path/filepath"
 "strings"
 "testing"

 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
 auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
 exec "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
 translator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)
func TestOxyProxyMetaFixtureExport(t *testing.T) {
 out:=os.Getenv("OXY_FIXTURE_OUT");if out=="" {t.Fatal("OXY_FIXTURE_OUT required")};if err:=os.MkdirAll(out,0700);err!=nil{t.Fatal(err)}
 const completed=`{"type":"response.completed","sequence_number":2,"response":{"id":"resp_fixture","object":"response","created_at":1710000000,"status":"completed","model":"muse-ember-1.0","output":[{"id":"msg_fixture","type":"message","role":"assistant","status":"completed","content":[{"type":"output_text","text":"hello","annotations":[]}]}],"usage":{"input_tokens":12,"output_tokens":3,"total_tokens":15,"input_tokens_details":{"cached_tokens":2},"output_tokens_details":{"reasoning_tokens":1}}}}`
 const created=`{"type":"response.created","sequence_number":0,"response":{"id":"resp_fixture","object":"response","created_at":1710000000,"model":"muse-ember-1.0","status":"in_progress","output":[]}}`
 sse:="event: response.created\ndata: "+created+"\n\nevent: response.subscription_usage\ndata: {\"subscription\":{\"tier\":\"test\"}}\n\nevent: response.completed\ndata: "+completed+"\n\n"
 refusal:=strings.ReplaceAll(strings.ReplaceAll(sse,`"type":"output_text","text":"hello","annotations":[]`,`"type":"refusal","refusal":"I cannot help."`),"response.completed","response.done")
 cases:=[]struct{Name,Format,Request,Wire string;Stream bool;Status int}{
 {"chat","openai",`{"model":"muse-ember-1.0","messages":[{"role":"user","content":"hello"}]}`,sse,false,200},
 {"tools","openai-response",`{"model":"muse-ember-1.0","input":"hello","tools":[{"type":"web_search","search_content_types":["text"]},{"type":"function","name":"exec_command","parameters":{"type":"object","properties":{"yield_time_ms":{"type":"number"}}}}],"include":["output.encrypted_content","web_search_call.results"],"prompt_cache_retention":" 24h ","safety_identifier":"x","client_metadata":{"x":1},"stream_options":{"include_usage":true}}`,sse,false,200},
 {"audio","openai",`{"model":"muse-ember-1.0","messages":[{"role":"user","content":[{"type":"text","text":"Transcribe."},{"type":"input_audio","input_audio":{"data":"YXVkaW8=","format":"wav"}},{"type":"image_url","image_url":{"url":"data:image/png;base64,YQ=="}}]}]}`,sse,false,200},
 {"native_done","openai-response",`{"model":"muse-ember-1.0","input":"hello","previous_response_id":"resp_parent"}`,refusal,true,200},
 {"refusal_chat","openai",`{"model":"muse-ember-1.0","messages":[{"role":"user","content":"hello"}]}`,refusal,true,200},
 {"refusal_claude","claude",`{"model":"muse-ember-1.0","max_tokens":100,"messages":[{"role":"user","content":"hello"}]}`,refusal,true,200},
 {"raw_json","openai-response",`{"model":"muse-ember-1.0","input":"hello"}`,strings.TrimSuffix(strings.TrimPrefix(completed,`{"type":"response.completed","sequence_number":2,"response":`),"}"),false,200},
 {"incomplete","openai-response",`{"model":"muse-ember-1.0","input":"hello"}`,strings.ReplaceAll(strings.ReplaceAll(sse,"response.completed","response.incomplete"),`"status":"completed"`,`"status":"incomplete"`),false,200},
 {"truncated","openai-response",`{"model":"muse-ember-1.0","input":"hello"}`,"data: "+created+"\n\n",false,200},
 {"stream_truncated","openai-response",`{"model":"muse-ember-1.0","input":"hello"}`,"data: "+created+"\n\n",true,200},
 {"quota","openai-response",`{"model":"muse-ember-1.0","input":"hello"}`,`{"error":{"code":"rate_limit_exceeded","message":"subscription quota exhausted","resets_at":4102444800}}`,false,429},
 {"not_found","openai-response",`{"model":"muse-ember-1.0","input":"hello"}`,`{"error":{"message":"not found"}}`,false,404},
 {"event_error","openai-response",`{"model":"muse-ember-1.0","input":"hello"}`,"data: {\"type\":\"error\",\"error\":{\"code\":429,\"message\":\"busy\"}}\n\n",false,200},
 {"patch","openai-response",`{"model":"muse-ember-1.0","input":"edit","tools":[{"type":"custom","name":"apply_patch","description":"Patch files."}]}`,"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_patch\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"muse-ember-1.0\",\"output\":[{\"type\":\"function_call\",\"id\":\"item_patch\",\"call_id\":\"call_patch\",\"name\":\"apply_patch\",\"arguments\":\"{\\\"input\\\":\\\"*** Begin Patch\\\\n*** End Patch\\\"}\"}],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n",false,200},
 }
 for _,c:=range cases{
  t.Run(c.Name,func(t *testing.T){
   var got json.RawMessage;var headers http.Header
   server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){headers=r.Header.Clone();got,_=io.ReadAll(r.Body);w.Header().Set("Content-Type","text/event-stream");w.Header().Add("X-Meta-Fixture","one");w.Header().Add("X-Meta-Fixture","two");w.WriteHeader(c.Status);_,_=io.WriteString(w,c.Wire)}));defer server.Close()
   provider:=NewMetaExecutor(&config.Config{});credential:=&auth.Auth{ID:"meta-fixture",Provider:"meta",Attributes:map[string]string{"api_key":"fixture-key","base_url":server.URL}}
   req:=exec.Request{Model:"muse-ember-1.0",Payload:[]byte(c.Request)};opts:=exec.Options{SourceFormat:translator.FromString(c.Format),Headers:http.Header{"User-Agent":[]string{"codex fixture"}}}
   var output []byte;var chunks []string;var failure error
   if c.Stream {result,err:=provider.ExecuteStream(context.Background(),credential,req,opts);failure=err;if err==nil{for chunk:=range result.Chunks{chunks=append(chunks,string(chunk.Payload));output=append(output,chunk.Payload...);if chunk.Err!=nil{failure=chunk.Err}}}}else{result,err:=provider.Execute(context.Background(),credential,req,opts);failure=err;output=result.Payload}
   for _,name:=range []string{"X-Tbh-Session-Id","X-Meta-Ai-Gateway-Session-Id","X-Tbh-Thread-Id","X-Tbh-Root-Session-Id"}{if headers.Get(name)!=""{headers.Set(name,"<session>")}}
   record:=map[string]any{"revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","name":c.Name,"format":c.Format,"request":json.RawMessage(c.Request),"stream":c.Stream,"upstream_status":c.Status,"upstream_body":c.Wire,"outbound_body":got,"outbound_headers":headers,"output":string(output)}
   record["chunks"]=chunks
   if failure!=nil{record["error"]=failure.Error();if status,ok:=failure.(interface{StatusCode()int});ok{record["error_status"]=status.StatusCode()}}
   bytes,err:=json.MarshalIndent(record,"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(filepath.Join(out,c.Name+".json"),bytes,0600);err!=nil{t.Fatal(err)}
  })
 }
}
