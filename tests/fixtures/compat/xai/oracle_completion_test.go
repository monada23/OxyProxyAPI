package executor

import (
 "context"
 "encoding/json"
 "net/http"
 "net/http/httptest"
 "os"
 "path/filepath"
 "testing"
 "time"

 "github.com/gorilla/websocket"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
 auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
 ex "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
 tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestOxyMetaXaiCompletionFixtureExport(t *testing.T) {
 root:=os.Getenv("OXY_FIXTURE_ROOT");if root=="" {t.Fatal("OXY_FIXTURE_ROOT required")}
 save:=func(dir,name string,value any) {b,e:=json.MarshalIndent(value,"","  ");if e!=nil {t.Fatal(e)};if e=os.WriteFile(filepath.Join(root,dir,name),b,0600);e!=nil {t.Fatal(e)}}
 var usages []any
 for _,raw:=range []string{
  `{"usage":{"input_tokens":1,"output_tokens":2}}`,
  `{"response":{"usage":{"input_tokens_details":null,"output_tokens_details":3}}}`,
  `{"response":{"usage":{"input_tokens_details":{"cached_tokens":null,"other":true},"output_tokens_details":{"reasoning_tokens":null}}}}`,
  `{"usage":{"input_tokens_details":{"cached_tokens":7},"output_tokens_details":{"reasoning_tokens":2}}}`,
  `{"object":"response.compaction","usage":{"input_tokens":1}}`,
 } {usages=append(usages,map[string]any{"input":json.RawMessage(raw),"output":json.RawMessage(helps.EnsureResponsesUsageDetails([]byte(raw)))})}
 save("meta","usage_defaults.json",map[string]any{"source_revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":usages})
 request:=[]byte(`{"tools":[{"type":"namespace","name":"namespace","tools":[{"type":"custom","name":"apply_patch"}]}]}`)
 event:=[]byte(`{"type":"response.completed","response":{"output":[{"type":"function_call","id":"i","call_id":"c","name":"namespace__apply_patch","arguments":"{\"input\":\"patch\"}"}]}}`)
 patch:=helps.NewApplyPatchResponsesState(tr.FormatOpenAIResponse,request,request)
 events,err:=patch.Transform(event);if err!=nil {t.Fatal(err)};var outputs []json.RawMessage;for _,e:=range events {outputs=append(outputs,json.RawMessage(e))}
 save("meta","namespace_patch.json",map[string]any{"source_revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","request":json.RawMessage(request),"input":json.RawMessage(event),"output":outputs})
 var errors []any
 for _,raw:=range []string{
  `{"type":"error","status":429,"headers":{"Retry-After":"99"},"error":{"type":"usage_limit_reached","code":"websocket_connection_limit_reached","resets_in_seconds":7}}`,
  `{"type":"error","status":429,"headers":{"Retry-After":"99"},"error":{"code":"websocket_connection_limit_reached"}}`,
  `{"type":"error","status":503,"headers":{"Retry-After":"99"},"error":{"message":"busy"}}`,
  `{"type":"error","status":500,"headers":{"Retry-After":"99"},"error":{"code":"insufficient_quota"}}`,
  `{"type":"error","headers":{"Retry-After":"17"},"error":{"code":"model_at_capacity","message":"model is at capacity"}}`,
  `{"type":"error","status":429,"headers":{"Retry-After":" "},"body":{"headers":{"Retry-After":"33"},"error":{"message":"nested"}},"error":{"message":"outer"}}`,
  `{"type":"error","status":400,"error":{"code":"bio_policy"}}`,
  `{"type":"error","error":{"code":"bad-credentials"}}`,
  `{"type":"error","status":403,"error":{"code":"bad-credentials"}}`,
 } {
  e,ok:=parseXAIWebsocketError([]byte(raw));if !ok {t.Fatalf("unhandled %s",raw)}
  status:=e.(interface{StatusCode() int}).StatusCode();var body any;json.Unmarshal([]byte(e.Error()),&body)
  var retry any;if hint,ok:=e.(interface{RetryAfter() *time.Duration});ok {if d:=hint.RetryAfter();d!=nil {retry=int64(*d/time.Second)}}
  headers:=http.Header{};if h,ok:=e.(interface{Headers() http.Header});ok {headers=h.Headers()}
  scoped:=false;if s,ok:=e.(interface{IsCredentialScoped() bool});ok {scoped=s.IsCredentialScoped()}
  transient:=false;if s,ok:=e.(interface{IsTransientRateLimit() bool});ok {transient=s.IsTransientRateLimit()}
  errors=append(errors,map[string]any{"input":json.RawMessage(raw),"status":status,"body":body,"retry_after":retry,"headers":headers,"credential_scoped":scoped,"transient":transient})
 }
 save("xai","websocket_errors.json",map[string]any{"source_revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":errors})
 frames:=[]string{
  `{"type":"response.incomplete","response":{"id":"native","status":"incomplete","output":[],"usage":{"input_tokens":2,"output_tokens":1,"cost_in_usd_ticks":100}}}`,
  `{"type":"response.in_progress","response":{"id":"native","status":"in_progress","usage":{"input_tokens":3,"output_tokens":2,"cost_in_usd_ticks":200}}}`,
  `{"type":"response.completed","response":{"id":"native","status":"completed","output":[],"usage":{"input_tokens":4,"output_tokens":3,"cost_in_usd_ticks":101}}}`,
 }
 received:=make(chan struct{})
 server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){socket,e:=(&websocket.Upgrader{}).Upgrade(w,r,nil);if e!=nil {t.Error(e);return};defer socket.Close();if _,_,e=socket.ReadMessage();e!=nil {t.Error(e);return};if e=socket.WriteMessage(websocket.TextMessage,[]byte(frames[0]));e!=nil {t.Error(e);return};<-received}));defer server.Close()
 executor:=NewXAIAutoExecutor(&config.Config{});defer executor.CloseExecutionSession("completion")
 credential:=&auth.Auth{ID:"fixture",Attributes:map[string]string{"base_url":server.URL+"/v1","api_key":"key","websockets":"true"}}
 result,e:=executor.ExecuteStream(ex.WithDownstreamWebsocket(context.Background()),credential,ex.Request{Model:"grok-4.6",Payload:[]byte(`{"input":"hello"}`)},ex.Options{SourceFormat:tr.FormatOpenAIResponse,Metadata:map[string]any{ex.ExecutionSessionMetadataKey:"completion"}});if e!=nil {t.Fatal(e)}
 var chunks []json.RawMessage;var streamError string;for chunk:=range result.Chunks {if chunk.Err!=nil {streamError=chunk.Err.Error();continue};if len(chunk.Payload)>0 {chunks=append(chunks,json.RawMessage(chunk.Payload));if len(chunks)==1 {close(received)}}}
 usage:=&helps.StreamUsageBuffer{};for _,frame:=range frames {usage.ObserveResponsesStream([]byte(frame))};detail,_:=usage.Detail()
 save("xai","incomplete_running.json",map[string]any{"source_revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","upstream":frames[:1],"snapshots":frames,"output":chunks,"usage":detail,"stream_error":streamError})
}
