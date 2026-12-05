package executor
import(
 "context"
 "encoding/json"
 "os"
 "path/filepath"
 "testing"
 "bytes"
 "fmt"
 "io"
 "net/http"
 "net/http/httptest"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
 auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
 exec "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
 tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)
func TestOxyProxyFixtureExport(t *testing.T){
 out:=os.Getenv("OXY_FIXTURE_OUT");if out==""{t.Fatal("OXY_FIXTURE_OUT required")};if err:=os.MkdirAll(out,0700);err!=nil{t.Fatal(err)}
 inputs:=map[string][]string{
 "openai":{`{"model":"m","messages":[{"role":"user","content":"hello"}],"unknown":{"keep":true}}`,`{"model":"alias","messages":[{"role":"user","content":[{"type":"video_url","video_url":{"url":"data:video/mp4;base64,AAE="}},{"type":"text","text":"watch"}]}],"max_completion_tokens":20}`},
 "claude":{`{"model":"m","max_tokens":100,"temperature":0.2,"top_p":0.8,"system":"rules","messages":[{"role":"user","content":"hello"}],"stream":true}`,`{"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"a","name":"lookup","input":{"q":"x"}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"a","content":"ok"},{"type":"text","text":"continue"}]}],"tools":[{"name":"lookup","input_schema":{"type":"object"}}],"tool_choice":{"type":"any","disable_parallel_tool_use":true},"thinking":{"type":"enabled","budget_tokens":1024}}`,`{"messages":[{"role":"user","content":[{"type":"container_upload","file_id":"file_x"}]}]}`},
 "gemini":{`{"contents":[{"role":"user","parts":[{"text":"hello"}]}],"generationConfig":{"maxOutputTokens":20,"thinkingConfig":{"thinkingBudget":1024}},"stream":true}`,`{"contents":[{"role":"model","parts":[{"functionCall":{"id":"a","name":"f","args":{"q":1}}}]},{"role":"user","parts":[{"functionResponse":{"id":"a","name":"f","response":{"ok":true}}}]}],"tools":[{"functionDeclarations":[{"name":"f","parameters":{"type":"object"}}]}],"toolConfig":{"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["f"]}}}`},
 "openai-response":{`{"instructions":"rules","input":"hello","max_output_tokens":10,"reasoning":{"effort":"high"}}`,`{"input":[{"role":"developer","content":"rules"},{"role":"user","content":[{"type":"input_text","text":"watch"},{"type":"input_video","video_url":"https://example.com/v.mp4","processing":"agentic"}]}],"tools":[{"type":"function","name":"f","parameters":{"type":"object"}}],"tool_choice":{"type":"function","name":"f"}}`,`{"input":[{"type":"function_call","call_id":"a","name":"f","arguments":"{}"},{"type":"function_call_output","call_id":"a","output":"ok"}]}`},
 "interactions":{`{"system_instruction":"rules","input":"hello","generation_config":{"max_output_tokens":20}}`,`{"input":[{"type":"thought","content":"think"},{"type":"function_call","call_id":"a","name":"f","arguments":{"x":1}},{"type":"function_result","call_id":"a","result":{"ok":true}}],"tools":[{"type":"function","name":"f","parameters":{"type":"object"}}]}`},
 }
 response:=[]byte(`{"id":"chatcmpl-fixed","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","reasoning_content":"think","content":"answer","tool_calls":[{"id":"a","type":"function","function":{"name":"f","arguments":"{\"x\":1}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":120,"completion_tokens":40,"total_tokens":160,"prompt_tokens_details":{"cached_tokens":20},"completion_tokens_details":{"reasoning_tokens":4}}}`)
 frames:=[]string{`data: {"id":"chatcmpl-fixed","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}`,`data: {"id":"chatcmpl-fixed","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"reasoning_content":"think"},"finish_reason":null}]}`,`data: {"id":"chatcmpl-fixed","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"answer"},"finish_reason":null}]}`,`data: {"id":"chatcmpl-fixed","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,`data: {"id":"chatcmpl-fixed","object":"chat.completion.chunk","created":1,"model":"m","choices":[],"usage":{"prompt_tokens":120,"completion_tokens":40,"total_tokens":160,"prompt_tokens_details":{"cached_tokens":20}}}`,`data: [DONE]`}
 var cases []map[string]any
 for _,source:=range []string{"openai","claude","gemini","openai-response","interactions"}{for i,input:=range inputs[source]{from:=tr.FromString(source);env:=tr.TranslateRequestEnvelope(context.Background(),from,tr.FormatOpenAI,tr.RequestEnvelope{Model:"m",Body:[]byte(input),Stream:true});c:=map[string]any{"source":source,"input":json.RawMessage(input),"stream":true,"model":"m","request":json.RawMessage(env.Body)};if env.Err!=nil{c["error"]=env.Err.Error()}else{var p any;c["response_input"]=json.RawMessage(response);c["response"]=json.RawMessage(tr.TranslateNonStream(context.Background(),tr.FormatOpenAI,from,"m",[]byte(input),env.Body,response,&p));c["count"]=json.RawMessage(tr.TranslateTokenCount(context.Background(),tr.FormatOpenAI,from,17,helps.BuildOpenAIUsageJSON(17)));if i==0{var p any;var chunks []string;for _,frame:=range frames{for _,chunk:=range tr.TranslateStream(context.Background(),tr.FormatOpenAI,from,"m",[]byte(input),env.Body,[]byte(frame),&p){chunks=append(chunks,string(chunk))}};c["frames"]=frames;c["chunks"]=chunks}}
 cases=append(cases,c)}}
 data,err:=json.MarshalIndent(map[string]any{"revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":cases},"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(filepath.Join(out,"translation.json"),data,0600);err!=nil{t.Fatal(err)}
 var wire []map[string]any
 for _,streaming:=range []bool{false,true}{var captured []byte;var requestHeader http.Header;var path string;server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){captured,_=io.ReadAll(r.Body);requestHeader=r.Header.Clone();path=r.URL.Path;if streaming{w.Header().Set("Content-Type","text/event-stream");for _,f:=range frames{fmt.Fprint(w,f+"\n\n")}}else{w.Header().Set("Content-Type","application/json");w.Write(response)}}));e:=NewOpenAICompatExecutor("named",&config.Config{});a:=&auth.Auth{ID:"fixed",Provider:"named",Attributes:map[string]string{"base_url":server.URL+"/v1","api_key":"key","header:X-Custom":"static"}};input:=[]byte(inputs["openai"][0]);req:=exec.Request{Model:"m",Payload:input};opts:=exec.Options{SourceFormat:tr.FormatOpenAI,Stream:streaming};var result bytes.Buffer;if streaming{s,err:=e.ExecuteStream(context.Background(),a,req,opts);if err!=nil{t.Fatal(err)};for c:=range s.Chunks{if c.Err!=nil{t.Fatal(c.Err)};result.Write(c.Payload)}}else{r,err:=e.Execute(context.Background(),a,req,opts);if err!=nil{t.Fatal(err)};result.Write(r.Payload)};server.Close();wire=append(wire,map[string]any{"stream":streaming,"input":json.RawMessage(input),"path":path,"request":json.RawMessage(captured),"authorization":requestHeader.Get("Authorization"),"user_agent":requestHeader.Get("User-Agent"),"custom":requestHeader.Get("X-Custom"),"response":result.String()})}
 data,err=json.MarshalIndent(wire,"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(filepath.Join(out,"wire.json"),data,0600);err!=nil{t.Fatal(err)}
}
