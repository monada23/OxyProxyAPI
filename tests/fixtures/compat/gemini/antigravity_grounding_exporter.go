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
 "github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
 ag "github.com/router-for-me/CLIProxyAPI/v8/internal/translator/antigravity/claude"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
 auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
 exec "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
 tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func groundingEvents(chunks [][]byte) []json.RawMessage {
 var out []json.RawMessage
 for _, chunk := range chunks { for _, line := range strings.Split(string(chunk), "\n") { if strings.HasPrefix(line,"data:") { b:=strings.TrimSpace(strings.TrimPrefix(line,"data:")); if json.Valid([]byte(b)) {out=append(out,json.RawMessage(b))} } } }
 return out
}
func TestOxyAntigravityGroundingExport(t *testing.T) {
 out:=os.Getenv("OXY_FIXTURE_OUT");if out=="" {t.Fatal("OXY_FIXTURE_OUT required")}
 model:="gemini-3.1-flash-lite"
 registry.GetGlobalRegistry().RegisterClient("grounding-fixture","antigravity",[]*registry.ModelInfo{{ID:model,SupportsWebSearch:true}})
 original:=[]byte(`{"model":"gemini-3.1-flash-lite","max_tokens":128,"tools":[{"type":"web_search_20260209","name":"web_search","max_uses":3,"allowed_domains":[" example.com ",42]}],"messages":[{"role":"user","content":" Search news "}]}`)
 translated,err:=ag.ConvertClaudeRequestToAntigravity(model,original,false);if err!=nil{t.Fatal(err)}
 meta:=`"groundingMetadata":{"webSearchQueries":[" "," Search news "],"groundingChunks":[{"web":{"uri":" https://example.com/a ","title":"A"}},{"web":{"uri":"https://example.com/a","title":"duplicate"}},{"retrievedContext":{"uri":"ignored"}},{"web":{"uri":"https://example.com/b"}}],"groundingSupports":[{"segment":{"startIndex":0,"endIndex":5},"groundingChunkIndices":[0]},{"segment":{"startIndex":3,"endIndex":8},"groundingChunkIndices":[3,0]},{"segment":{"startIndex":8,"endIndex":12},"groundingChunkIndices":[]}]}`
 raw:=[]byte(`{"response":{"responseId":"grounding-response","modelVersion":"gemini-3.1-flash-lite","candidates":[{"content":{"parts":[{"text":"Alpha βeta! End."}]},"finishReason":"STOP",`+meta+`}],"usageMetadata":{"promptTokenCount":20,"cachedContentTokenCount":4,"candidatesTokenCount":7,"thoughtsTokenCount":2,"totalTokenCount":29}}}`)
 prefix:=[]byte(`{"response":{"responseId":"grounding-response","modelVersion":"gemini-3.1-flash-lite","candidates":[{"content":{"parts":[{"text":"Alpha "},{"thought":true,"text":"private","thoughtSignature":"opaque+/=="}]}}],"cpaUsageMetadata":{"promptTokenCount":20,"cachedContentTokenCount":4,"candidatesTokenCount":1}}}`)
 suffix:=[]byte(strings.Replace(string(raw),`Alpha βeta! End.`,`βeta! End.`,1))
 var root map[string]any;if err=json.Unmarshal(raw,&root);err!=nil{t.Fatal(err)}
 flat,_:=json.Marshal(root["response"])
 cases:=[]struct{Name string; Original,Translated,Raw []byte; Frames [][]byte}{
  {"grounded",original,translated,raw,[][]byte{prefix,suffix}},
  {"root",original,translated,flat,[][]byte{raw}},
  {"typed_only",original,[]byte(`{"model":"gemini-3.1-flash-lite","request":{"tools":[]}}`),raw,[][]byte{raw}},
  {"native_only",[]byte(`{"messages":[{"role":"user","content":"Search"}]}`),translated,raw,[][]byte{raw}},
  {"fallback",original,translated,[]byte(strings.Replace(string(raw),meta,`"groundingMetadata":{"searchEntryPoint":{"renderedContent":"unsupported"}}`,1)),[][]byte{prefix,[]byte(`{"response":{"candidates":[{"content":{"parts":[{"text":"βeta! End."}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":20,"cachedContentTokenCount":4,"candidatesTokenCount":7,"thoughtsTokenCount":2,"totalTokenCount":29}}}`)}},
  {"queries_only",original,translated,[]byte(`{"response":{"responseId":"query","modelVersion":"gemini-3.1-flash-lite","candidates":[{"groundingMetadata":{"webSearchQueries":["query"]},"finishReason":"STOP"}]}}`),nil},
  {"no_candidate",original,translated,[]byte(`{"response":{"responseId":"empty","modelVersion":"gemini-3.1-flash-lite","usageMetadata":{"promptTokenCount":2}}}`),nil},
 }
 var results []map[string]any
 var middle map[string]any
 if err=json.Unmarshal(suffix,&middle);err!=nil{t.Fatal(err)}
 middleResponse:=middle["response"].(map[string]any)
 delete(middleResponse,"usageMetadata")
 delete(middleResponse["candidates"].([]any)[0].(map[string]any),"finishReason")
 middleRaw,_:=json.Marshal(middle)
 cases=append(cases,struct{Name string; Original,Translated,Raw []byte; Frames [][]byte}{"following_text",original,translated,raw,[][]byte{prefix,middleRaw,[]byte(`{"response":{"candidates":[{"content":{"parts":[{"text":" tail"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":20,"cachedContentTokenCount":4,"candidatesTokenCount":8,"thoughtsTokenCount":2,"totalTokenCount":30}}}`)}})
 for _,c:=range cases {
  if c.Frames==nil { c.Frames=[][]byte{c.Raw} }
  var p any
  response:=ag.ConvertAntigravityResponseToClaudeNonStream(context.Background(),model,c.Original,c.Translated,c.Raw,&p)
  var stream [][]byte;p=nil
  for _,frame:=range c.Frames {stream=append(stream,ag.ConvertAntigravityResponseToClaude(context.Background(),model,c.Original,c.Translated,frame,&p)...)}
  stream=append(stream,ag.ConvertAntigravityResponseToClaude(context.Background(),model,c.Original,c.Translated,[]byte("[DONE]"),&p)...)
  results=append(results,map[string]any{"name":c.Name,"original":json.RawMessage(c.Original),"translated":json.RawMessage(c.Translated),"raw":json.RawMessage(c.Raw),"frames":c.Frames,"response":json.RawMessage(response),"events":groundingEvents(stream)})
 }
 var calls []json.RawMessage
 server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){body,_:=io.ReadAll(r.Body);calls=append(calls,json.RawMessage(body));if strings.Contains(r.URL.Path,"streamGenerateContent"){w.Header().Set("Content-Type","text/event-stream");io.WriteString(w,"data: "+string(prefix)+"\n\ndata: "+string(suffix)+"\n\n")}else{w.Header().Set("Content-Type","application/json");w.Write(raw)}}));defer server.Close()
 executor:=NewAntigravityExecutor(&config.Config{})
 credential:=&auth.Auth{ID:"grounding-fixture",Provider:"antigravity",Attributes:map[string]string{"base_url":server.URL},Metadata:map[string]any{"access_token":"fixture-token","project_id":"fixture-project","expired":"2099-01-01T00:00:00Z"}}
 opts:=exec.Options{SourceFormat:tr.FormatClaude,ResponseFormat:tr.FormatClaude}
 resp,err:=executor.Execute(context.Background(),credential,exec.Request{Model:model,Payload:original},opts);if err!=nil{t.Fatal(err)}
 streamed,err:=executor.ExecuteStream(context.Background(),credential,exec.Request{Model:model,Payload:original},opts);if err!=nil{t.Fatal(err)}
 var chunks [][]byte;for chunk:=range streamed.Chunks{if chunk.Err!=nil{t.Fatal(chunk.Err)};chunks=append(chunks,chunk.Payload)}
 data,err:=json.MarshalIndent(map[string]any{"sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":results,"original":json.RawMessage(original),"translated":json.RawMessage(translated),"raw":json.RawMessage(raw),"frames":[]json.RawMessage{prefix,suffix},"native_response":json.RawMessage(resp.Payload),"native_events":groundingEvents(chunks),"calls":calls},"","  ");if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(out,"antigravity-grounding.json"),append(data,'\n'),0600);err!=nil{t.Fatal(err)}
}
