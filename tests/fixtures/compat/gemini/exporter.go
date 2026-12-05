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

// TestOxyGeminiFixtureExport captures the pinned production translators and executors.
func TestOxyGeminiFixtureExport(t *testing.T) {
 out := os.Getenv("OXY_FIXTURE_OUT"); if out == "" { t.Fatal("OXY_FIXTURE_OUT required") }
 if err := os.MkdirAll(out,0700); err != nil {t.Fatal(err)}
 write := func(name string, value any) { b,e:=json.MarshalIndent(value,"","  ");if e!=nil{t.Fatal(e)};if e=os.WriteFile(filepath.Join(out,name),append(b,'\n'),0600);e!=nil{t.Fatal(e)} }
 inputs := map[tr.Format]string{
  tr.FormatGemini:`{"model":"alias","contents":[{"parts":[{"text":"hello"}]}],"x_unknown":{"keep":true}}`,
  tr.FormatOpenAI:`{"model":"alias","messages":[{"role":"system","content":"Be precise."},{"role":"user","content":"hello"}],"temperature":0.4,"max_tokens":64,"x_unknown":{"keep":true}}`,
  tr.FormatOpenAIResponse:`{"model":"alias","instructions":"Be precise.","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"hello"}]}],"max_output_tokens":64,"x_unknown":{"keep":true}}`,
  tr.FormatClaude:`{"model":"alias","system":"Be precise.","messages":[{"role":"user","content":"hello"}],"max_tokens":64,"x_unknown":{"keep":true}}`,
  tr.FormatInteractions:`{"model":"alias","input":[{"type":"user_input","content":[{"type":"text","text":"hello"}]}],"system_instruction":"Be precise.","x_unknown":{"keep":true}}`,
  tr.FormatAntigravity:`{"model":"alias","request":{"contents":[{"role":"user","parts":[{"text":"hello"}]}]},"x_unknown":{"keep":true}}`,
 }
 geminiResponse:=`{"responseId":"fixture-response","modelVersion":"gemini-2.5-flash","candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"Hello."}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":11,"candidatesTokenCount":4,"totalTokenCount":15,"cachedContentTokenCount":2}}`
 interactionResponse:=`{"id":"fixture-response","object":"interaction","model":"gemini-2.5-flash","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"Hello."}]}],"usage":{"total_input_tokens":11,"total_output_tokens":4,"total_tokens":15}}`
 interactionStreamFrames := [][]byte{
  []byte("event: interaction.created\ndata: {\"interaction\":{\"id\":\"fixture-response\",\"model\":\"gemini-2.5-flash\"},\"event_type\":\"interaction.created\"}\n\n"),
  []byte("event: step.start\ndata: {\"index\":0,\"step\":{\"id\":\"msg_fixture-response_0\",\"type\":\"model_output\"},\"event_type\":\"step.start\"}\n\n"),
  []byte("event: step.delta\ndata: {\"index\":0,\"delta\":{\"type\":\"text\",\"text\":\"Hello.\"},\"event_type\":\"step.delta\"}\n\n"),
  []byte("event: step.stop\ndata: {\"index\":0,\"event_type\":\"step.stop\"}\n\n"),
  []byte("event: interaction.completed\ndata: {\"interaction\":{\"id\":\"fixture-response\",\"model\":\"gemini-2.5-flash\",\"status\":\"completed\",\"usage\":{\"total_input_tokens\":11,\"total_output_tokens\":4,\"total_tokens\":15}},\"event_type\":\"interaction.completed\"}\n\n"),
  []byte("event: done\ndata: [DONE]\n\n"),
 }
 var pairs []map[string]any
 appendPair := func(target, source tr.Format, inputRaw, scenario string) {
  input:=[]byte(inputRaw);request:=tr.Default().TranslateRequestEnvelope(context.Background(),source,target,tr.RequestEnvelope{Format:source,Model:"gemini-2.5-flash",Body:input})
  if request.Err!=nil{t.Fatalf("%s->%s: %v",source,target,request.Err)}
  response:=[]byte(geminiResponse); if target==tr.FormatAntigravity {response=[]byte(`{"response":`+geminiResponse+`}`)}; if target==tr.FormatInteractions{response=[]byte(interactionResponse)}
  var state any
  nonstream:=tr.TranslateNonStream(context.Background(),target,source,"gemini-2.5-flash",input,request.Body,response,&state)
  var events [][]byte
  if target==tr.FormatInteractions {if len(interactionStreamFrames)==0{t.Fatal("Interactions stream frames are empty")};var state any;for _,frame:=range interactionStreamFrames{events=append(events,tr.TranslateStream(context.Background(),target,source,"gemini-2.5-flash",input,request.Body,frame,&state)...)} } else {state=nil;events=tr.TranslateStream(context.Background(),target,source,"gemini-2.5-flash",input,request.Body,append([]byte("data: "),response...),&state)}
  var decoded any; if len(nonstream)>0{if e:=json.Unmarshal(nonstream,&decoded);e!=nil{t.Fatal(e)}}
  var reqJSON any;if e:=json.Unmarshal(request.Body,&reqJSON);e!=nil{t.Fatal(e)}
  stringEvents:=make([]string,len(events));for i,e:=range events{stringEvents[i]=string(e)}
  var count any; if e:=json.Unmarshal(tr.TranslateTokenCount(context.Background(),target,source,15,[]byte(`{"totalTokens":15}`)),&count);e!=nil{t.Fatal(e)}
  pair:=map[string]any{"source":source,"target":target,"input":json.RawMessage(input),"request":reqJSON,"upstream":json.RawMessage(response),"nonstream":decoded,"stream":stringEvents,"count":count}
  if scenario!=""{pair["scenario"]=scenario}
  pairs=append(pairs,pair)
 }
 for _,target:=range []tr.Format{tr.FormatGemini,tr.FormatAntigravity,tr.FormatInteractions} { for _,source:=range []tr.Format{tr.FormatGemini,tr.FormatOpenAI,tr.FormatOpenAIResponse,tr.FormatClaude,tr.FormatInteractions,tr.FormatAntigravity} {
  if !tr.HasRequestTransformer(source,target) && source!=target {continue}
  appendPair(target,source,inputs[source],"")
 } }
 appendPair(tr.FormatInteractions,tr.FormatOpenAIResponse,`{"model":"alias","input":"next","previous_response_id":"resp_9","environment_id":"env_7","agent_config":{"x":1}}`,"responses-chaining")
 write("translators.json",map[string]any{"sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","pairs":pairs})
 var calls []map[string]any
 server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){b,e:=io.ReadAll(r.Body);if e!=nil{t.Error(e)};var body any;_ = json.Unmarshal(b,&body);calls=append(calls,map[string]any{"path":r.URL.RequestURI(),"method":r.Method,"body":body,"api_key":r.Header.Get("X-Goog-Api-Key")});w.Header().Set("Content-Type","application/json");if r.URL.Path[len(r.URL.Path)-11:]=="countTokens"{_,_=io.WriteString(w,`{"totalTokens":15}`)}else{_,_=io.WriteString(w,geminiResponse)}}));defer server.Close()
 executor:=NewGeminiExecutor(&config.Config{});credential:=&auth.Auth{ID:"gemini-fixture",Provider:"gemini",Attributes:map[string]string{"api_key":"loopback-key","base_url":server.URL}}
 var results []map[string]any
 for _,source:=range []tr.Format{tr.FormatGemini,tr.FormatOpenAI,tr.FormatOpenAIResponse,tr.FormatClaude} {
  req:=exec.Request{Model:"gemini-2.5-flash",Payload:[]byte(inputs[source])};opts:=exec.Options{SourceFormat:source,ResponseFormat:source}
  resp,e:=executor.Execute(context.Background(),credential,req,opts);if e!=nil{t.Fatal(e)};var body any;if e=json.Unmarshal(resp.Payload,&body);e!=nil{t.Fatal(e)}
  count,e:=executor.CountTokens(context.Background(),credential,req,opts);if e!=nil{t.Fatal(e)};var n any;if e=json.Unmarshal(count.Payload,&n);e!=nil{t.Fatal(e)}
  results=append(results,map[string]any{"source":source,"response":body,"count":n})
 }
 write("loopback.json",map[string]any{"sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","calls":calls,"results":results})
}
