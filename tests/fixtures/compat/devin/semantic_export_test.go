package executor

import (
 "bytes"
 "context"
 "encoding/hex"
 "encoding/json"
 "io"
 "net/http"
 "net/http/httptest"
 "os"
 "path/filepath"
 "strings"
 "testing"

 "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
 "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
 _ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
 auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
 executor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
 translator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
 "google.golang.org/protobuf/encoding/protowire"
)

func oxyDevinBytes(number protowire.Number, value []byte) []byte {
 out:=protowire.AppendTag(nil,number,protowire.BytesType)
 return protowire.AppendBytes(out,value)
}
func oxyDevinUsage(input,output,write,read uint64) []byte {
 var value []byte
 for i,n:=range []uint64{input,output,write,read} {value=protowire.AppendTag(value,protowire.Number(i+2),protowire.VarintType);value=protowire.AppendVarint(value,n)}
 return oxyDevinBytes(7,value)
}
func oxyDevinNormalize(value any) any {
 switch v:=value.(type) {
 case map[string]any:
  for key,item:=range v {
   if key=="created" || key=="created_at" || key=="completed_at" {v[key]=float64(0);continue}
   if text,ok:=item.(string);ok {
    for _,prefix:=range []string{"interaction_","chatcmpl-","resp_","msg_","rs_","fc_","item_"} {if strings.HasPrefix(text,prefix) {v[key]=prefix+"FIXTURE";break}}
   } else {v[key]=oxyDevinNormalize(item)}
  }
 case []any:for i,item:=range v {v[i]=oxyDevinNormalize(item)}
 }
 return value
}
func TestOxyDevinSemanticExport(t *testing.T) {
 out:=os.Getenv("OXY_DEVIN_FIXTURE_OUT");if out=="" {t.Fatal("OXY_DEVIN_FIXTURE_OUT required")}
 type fixture struct {Name string `json:"name"`;Format string `json:"format"`;Stream bool `json:"stream"`;Request json.RawMessage `json:"request"`;Frames string `json:"frames_hex"`;Response any `json:"response,omitempty"`;Events []any `json:"events,omitempty"`;Error string `json:"error,omitempty"`}
 request:=[]byte(`{"model":"devin/swe-2","session_id":"source-session","input":[{"type":"user_input","content":[{"type":"text","text":"hello"}]}]}`)
 text:=helps.WrapConnectEnvelope(oxyDevinBytes(3,[]byte("hello")))
 usage:=helps.WrapConnectEnvelope(oxyDevinUsage(100,20,5,10))
 eos:=helps.WrapConnectEnvelopeWithFlag(2,[]byte(`{}`))
 tool:=append(oxyDevinBytes(1,[]byte("call one")),oxyDevinBytes(2,[]byte("lookup"))...);tool=append(tool,oxyDevinBytes(3,[]byte(`{"query":"hi"}`))...)
 toolFrame:=helps.WrapConnectEnvelope(oxyDevinBytes(6,tool))
 thought:=helps.WrapConnectEnvelope(oxyDevinBytes(9,[]byte("reason")))
 signature:=helps.WrapConnectEnvelope(append(oxyDevinBytes(10,[]byte("sealed.v1.signature")),oxyDevinBytes(21,[]byte("sealed"))...))
 var fixtures []fixture
 for _,scenario:=range []struct{name string;frames []byte}{{"text",bytes.Join([][]byte{text,usage,eos},nil)},{"thought_tool_text",bytes.Join([][]byte{thought,toolFrame,text,signature,usage,eos},nil)},{"usage_snapshots",bytes.Join([][]byte{text,helps.WrapConnectEnvelope(oxyDevinUsage(100,2,5,10)),usage,eos},nil)}} {
  for _,format:=range []string{"interactions","openai","openai-response","claude","gemini"} {
   for _,stream:=range []bool{false,true} {
    t.Run(scenario.name+"/"+format+map[bool]string{false:"/plain",true:"/stream"}[stream],func(t *testing.T){
     server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){_,_=io.Copy(io.Discard,r.Body);w.Header().Set("Content-Type","application/connect+proto");_,_=w.Write(scenario.frames)}));defer server.Close()
     e:=NewDevinExecutor(&config.Config{})
     credential:=&auth.Auth{ID:"source-fixture",Provider:"devin",Attributes:map[string]string{"api_key":"source-token","base_url":server.URL,"device_seed":"source-device"}}
     req:=executor.Request{Model:"devin/swe-2",Payload:request}
     opts:=executor.Options{SourceFormat:translator.FormatInteractions,ResponseFormat:translator.Format(format),OriginalRequest:request,Stream:stream}
     f:=fixture{Name:scenario.name,Format:format,Stream:stream,Request:request,Frames:hex.EncodeToString(scenario.frames)}
     if stream {
      result,err:=e.ExecuteStream(context.Background(),credential,req,opts);if err!=nil{t.Fatal(err)}
      f.Events=[]any{}
      for chunk:=range result.Chunks {if chunk.Err!=nil{f.Error=chunk.Err.Error();continue};for _,line:=range strings.Split(string(chunk.Payload),"\n"){line=strings.TrimSpace(strings.TrimPrefix(line,"data:"));if line==""||strings.HasPrefix(line,"event:"){continue};if line=="[DONE]"{f.Events=append(f.Events,line);continue};var value any;if err=json.Unmarshal([]byte(line),&value);err!=nil{t.Fatalf("decode %q: %v",line,err)};f.Events=append(f.Events,oxyDevinNormalize(value))}}
     }else{result,err:=e.Execute(context.Background(),credential,req,opts);if err!=nil{f.Error=err.Error()}else{var value any;if err=json.Unmarshal(result.Payload,&value);err!=nil{t.Fatal(err)};f.Response=oxyDevinNormalize(value)}}
     fixtures=append(fixtures,f)
    })
   }
  }
 }
 bytes,err:=json.MarshalIndent(map[string]any{"source_sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":fixtures},"","  ");if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(out,"semantic.json"),append(bytes,'\n'),0600);err!=nil{t.Fatal(err)}
}
