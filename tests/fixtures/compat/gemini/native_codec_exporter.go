package helps

import (
 "encoding/json"
 "os"
 "path/filepath"
 "testing"
 "github.com/MoeForge/moego/ojson"
)

func TestOxyGeminiNativeCodecExport(t *testing.T) {
 out:=os.Getenv("OXY_FIXTURE_OUT"); if out=="" {t.Fatal("OXY_FIXTURE_OUT required")}
 decode:=func(raw []byte) any {var value any;if err:=json.Unmarshal(raw,&value);err!=nil{t.Fatal(err)};return value}
 var cases []map[string]any
 for _,input:=range []string{
  `{"model":"gemini-2.5-flash","project":"fixture-project","request":{"contents":[{"role":"user","parts":[{"text":"hi"}]}],"generationConfig":{"maxOutputTokens":64},"sessionId":"123","labels":{"team":"fixture"}}}`,
  `{"model":"gemini-2.5-flash","request":{"contents":[],"aicode":{"experience":"GEMINI_FLASH"},"entitlement":{"userTier":"paid-tier"},"enabledCreditTypes":["GOOGLE_ONE_AI"]}}`,
 } {
  doc:=ojson.NewDoc([]byte(input));framed,headers,err:=ToAICodeGenerateContentDoc(doc,"","",false);if err!=nil{t.Fatal(err)}
  cases=append(cases,map[string]any{"input":decode([]byte(input)),"request":decode(framed.Bytes()),"headers":headers,"v1internal":decode(FrameAntigravityV1InternalDoc(doc).Bytes())})
 }
 var responses []map[string]any
 for _,input:=range []string{
  `{"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"hello"} ]},"finishReason":1}],"usageMetadata":{"promptTokenCount":11,"candidatesTokenCount":4,"totalTokenCount":15},"responseId":"fixed"}`,
  `{"candidates":[{"finishReason":10}],"creditUsageMetadata":{"consumedCredits":1,"remainingCredits":9},"metadata":{"fixed":true}}`,
 } {responses=append(responses,map[string]any{"input":decode([]byte(input)),"response":decode(FromAICodeGenerateContentPayload([]byte(input)))})}
 previous:=[]byte(`{"promptTokenCount":10,"candidatesTokenCount":3,"thoughtsTokenCount":2,"totalTokenCount":15,"candidatesTokensDetails":[{"modality":"TEXT","tokenCount":3}]}`)
 current:=[]byte(`{"promptTokenCount":12,"candidatesTokenCount":4,"thoughtsTokenCount":1,"cachedContentTokenCount":2,"candidatesTokensDetails":[{"modality":"TEXT","tokenCount":4}]}`)
 base:=[]byte(`{"model":"gemini-2.5-flash","request":{"contents":[{"role":"user","parts":[{"text":"hello"}]}],"continuation_token":"old"}}`)
 result:=map[string]any{"sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","requests":cases,"responses":responses,"usage":map[string]any{"previous":decode(previous),"current":decode(current),"result":decode(AccumulateAntigravityUsageMetadata(previous,current))},"continuation":map[string]any{"base":decode(base),"token":"next-token","result":decode(BuildAntigravityContinuationDoc(ojson.NewDoc(base),"next-token").Bytes())}}
 data,err:=json.MarshalIndent(result,"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(filepath.Join(out,"native-codec.json"),append(data,'\n'),0600);err!=nil{t.Fatal(err)}
}
