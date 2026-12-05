package helps

import (
 "encoding/json"
 "os"
 "path/filepath"
 "testing"
 "github.com/MoeForge/moego/ojson"
)

func TestOxyGeminiFirstWinsExport(t *testing.T) {
 var cases []map[string]any
 for _,input:=range []string{
  `{"request":{"contents":[{"role":"user","parts":[{"text":"first","text":"second"}]}]},"request":{"contents":[]}}`,
  `{"request":{"continuationToken":"first","continuationToken":"second"},"request":{"continuationToken":"last"}}`,
  `{"request":{"\u0063ontents":[{"parts":[{"text":"escaped"}]}],"contents":[]},"n":0.12345678901234567890123456789}`, 
 } {
  doc:=ojson.NewDoc([]byte(input));DeduplicateAntigravityPayloadObjectKeysDoc(doc)
  cases=append(cases,map[string]any{"input":input,"output":json.RawMessage(doc.Bytes())})
 }
 output:=map[string]any{"sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":cases}
 data,err:=json.MarshalIndent(output,"","  ");if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(os.Getenv("OXY_FIXTURE_OUT"),"first-wins.json"),append(data,'\n'),0600);err!=nil{t.Fatal(err)}
}
