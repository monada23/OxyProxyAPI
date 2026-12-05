package executor

import (
 "bytes"
 "context"
 "encoding/base64"
 "encoding/json"
 "io"
 "mime"
 "mime/multipart"
 "net/http"
 "net/http/httptest"
 "os"
 "path/filepath"
 "testing"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
 auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
 exec "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
 tr "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func oxyMediaView(body []byte,ct string) any {
 _,p,e:=mime.ParseMediaType(ct);if e!=nil||p["boundary"]==""{var v any;if json.Unmarshal(body,&v)==nil{return v};return base64.StdEncoding.EncodeToString(body)}
 r:=multipart.NewReader(bytes.NewReader(body),p["boundary"]);var parts []any
 for {part,e:=r.NextPart();if e==io.EOF{break};if e!=nil{panic(e)};data,e:=io.ReadAll(part);if e!=nil{panic(e)};parts=append(parts,map[string]any{"name":part.FormName(),"filename":part.FileName(),"content_type":part.Header.Get("Content-Type"),"data":base64.StdEncoding.EncodeToString(data)})};return parts
}
func oxyNormalize(v any) any {
 switch v:=v.(type){case map[string]any:for k,x:=range v{if k=="id" {if s,ok:=x.(string);ok&&(len(s)>16&&(s[:16]=="resp_ag_compact_"||s[:15]=="cmp_ag_compact_")){v[k]="<random-id>";continue}};if k=="created_at"||k=="completed_at"{v[k]=float64(0);continue};if k=="encrypted_content"{if s,ok:=x.(string);ok&&helps.RecognizedAntigravityCompactionCapsule(s){text,e:=helps.UnsealAntigravityCompaction(s);if e!=nil{panic(e)};v[k]="<capsule:"+text+">";continue}};v[k]=oxyNormalize(x)};return v;case []any:for i:=range v{v[i]=oxyNormalize(v[i])};return v};return v
}
func TestOxyOpenAiNativeExport(t *testing.T){
 out:=os.Getenv("OXY_FIXTURE_OUT");if out==""{t.Fatal("OXY_FIXTURE_OUT required")}
 summary:=`{"id":"chatcmpl-summary","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"Summary retaining COBALT-731."},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":6,"total_tokens":18,"prompt_tokens_details":{"cached_tokens":4},"completion_tokens_details":{"reasoning_tokens":2}}}`
 native:=`{"object":"response.compaction","status":"completed","output":[{"type":"compaction","encrypted_content":"foreign"}],"usage":{"input_tokens":5,"output_tokens":3,"total_tokens":8}}`
 trigger:=`{"model":"m","stream":true,"tools":[{"type":"function","name":"f","parameters":{"type":"object"}}],"input":[{"type":"message","role":"user","content":"COBALT-731"},{"type":"compaction_trigger"}]}`
 capsule,e:=helps.SealAntigravityCompaction("portable history","m");if e!=nil{t.Fatal(e)}
 var cases []any
 for _,tc:=range []struct{name,input,original,alt string;stream bool}{
  {"trigger",trigger,"","",false}, {"trigger_stream",trigger,"","",true},
  {"trigger_original_only",`{"model":"m","input":"current"}`,trigger,"",false},
  {"native_compact",`{"model":"alias","stream":true,"input":[{"type":"compaction","encrypted_content":"foreign"}]}`,"","responses/compact",false},
  {"capsule_replay",`{"input":[{"type":"compaction","encrypted_content":"`+capsule+`"},{"type":"compaction","encrypted_content":"foreign"},{"role":"user","content":"continue"}]}`,"","",false},
  {"invalid_capsule",`{"input":[{"type":"compaction","id":"cmp_ag_compact_invalid","encrypted_content":"foreign"}]}`,"","",false},
 }{
  var seen []byte;var path string
  server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){seen,_=io.ReadAll(r.Body);path=r.URL.Path;w.Header().Set("Content-Type","application/json");if path=="/v1/responses/compact"{io.WriteString(w,native)}else{io.WriteString(w,summary)}}))
  a:=&auth.Auth{ID:"fixed",Provider:"named",Attributes:map[string]string{"base_url":server.URL+"/v1","api_key":"key"}}
  executor:=NewOpenAICompatExecutor("named",&config.Config{})
  opts:=exec.Options{SourceFormat:tr.FormatOpenAIResponse,ResponseFormat:tr.FormatOpenAIResponse,Stream:tc.stream,Alt:tc.alt,OriginalRequest:[]byte(tc.original)}
  c:=map[string]any{"name":tc.name,"input":json.RawMessage(tc.input),"original":tc.original,"stream":tc.stream,"alt":tc.alt,"upstream":json.RawMessage(summary)}
  var output []byte;var err error
  if tc.stream {var result *exec.StreamResult;result,err=executor.ExecuteStream(context.Background(),a,exec.Request{Model:"m",Payload:[]byte(tc.input)},opts);if err==nil{var events []any;for chunk:=range result.Chunks{if chunk.Err!=nil{err=chunk.Err;break};lines:=bytes.Split(chunk.Payload,[]byte("\n"));for _,line:=range lines{if bytes.HasPrefix(line,[]byte("data: ")){var v any;if json.Unmarshal(line[6:],&v)==nil{events=append(events,oxyNormalize(v))}}}};c["events"]=events}}else{var result exec.Response;result,err=executor.Execute(context.Background(),a,exec.Request{Model:"m",Payload:[]byte(tc.input)},opts);output=result.Payload}
  if err!=nil{c["error"]=err.Error()}else if !tc.stream{var v any;if e=json.Unmarshal(output,&v);e!=nil{t.Fatal(e)};c["response"]=oxyNormalize(v)}
  c["path"]=path;if len(seen)>0{c["request"]=json.RawMessage(seen)};cases=append(cases,c);server.Close()
 }
 var buf bytes.Buffer;writer:=multipart.NewWriter(&buf);writer.SetBoundary("fixture-boundary");writer.WriteField("model","alias");writer.WriteField("stream","false");writer.WriteField("tag","one");writer.WriteField("tag","two");part,_:=writer.CreateFormFile("image","binary.png");part.Write([]byte{0,255,128,13,10,65});writer.Close();input:=buf.Bytes()
 for _,override:=range []bool{false,true}{
  var seen []byte;var ct string
  server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){seen,_=io.ReadAll(r.Body);ct=r.Header.Get("Content-Type");w.Header().Set("Content-Type","application/json");io.WriteString(w,`{"data":[{"b64_json":"AA=="}]}`)}))
  cfg:=&config.Config{};if override{cfg.Payload.Override=[]config.PayloadRule{{Models:[]config.PayloadModelRule{{Name:"m",Protocol:"openai"}},Params:map[string]any{"tag":[]any{"changed","again"},"image.data":"AP8=","image.filename":"edited.png"}}}}
  executor:=NewOpenAICompatExecutor("named",cfg);a:=&auth.Auth{ID:"fixed",Provider:"named",Attributes:map[string]string{"base_url":server.URL+"/v1"}}
  _,err:=executor.Execute(context.Background(),a,exec.Request{Model:"m",Payload:input},exec.Options{SourceFormat:tr.FromString("openai-image"),Headers:http.Header{"Content-Type":[]string{writer.FormDataContentType()}}});if err!=nil{t.Fatal(err)}
  cases=append(cases,map[string]any{"name":"multipart","override":override,"input_base64":base64.StdEncoding.EncodeToString(input),"content_type":writer.FormDataContentType(),"parts":oxyMediaView(seen,ct)})
  server.Close()
 }
 data,e:=json.MarshalIndent(map[string]any{"revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":cases},"","  ");if e!=nil{t.Fatal(e)};if e=os.WriteFile(filepath.Join(out,"native.json"),data,0600);e!=nil{t.Fatal(e)}
}
