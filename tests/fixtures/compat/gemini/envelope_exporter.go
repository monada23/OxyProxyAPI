package executor

import (
 "encoding/json"
 "os"
 "path/filepath"
 "testing"
 "github.com/MoeForge/moego/ojson"
 auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func TestOxyGeminiEnvelopeExport(t *testing.T) {
 out:=os.Getenv("OXY_FIXTURE_OUT");if out=="" {t.Fatal("OXY_FIXTURE_OUT required")}
 inputs:=[]string{
 `{"requestType":"agent","requestId":"fixed-request","request":{"sessionId":"session-1","labels":{"cascade_id":"native:cascade","trajectory_id":"native:trajectory","root_cascade_id":"native:cascade","request_id":"native:trajectory-1","subagent_type":"agent:research","via_remote_control":"true","x:internal":"drop"},"contents":[{"role":"model","parts":[{"text":"thinking"}]},{"role":"user","parts":[{"functionResponse":{"name":"tool","response":{"ok":true}}}]}]}}`,
 `{"requestType":"agent","requestId":"fixed-child","request":{"sessionId":"session-2","labels":{"cascade_id":"child","root_cascade_id":"root","parent_cascade_id":"parent","trajectory_id":"child-trajectory"},"contents":[{"role":"user","parts":[{"text":"hello"}]}]}}`,
 `{"requestType":"chat","requestId":"fixed-chat","request":{"sessionId":"session-3","labels":{"team":"fixture","client_event_time_ms":"1"},"contents":[]}}`,
 }
 var cases []map[string]any
 for i,input:=range inputs {
  a:=&auth.Auth{ID:"envelope-fixture-"+string(rune('a'+i)),RegistrationEpoch:1}
  doc:=ojson.NewDoc([]byte(input));geminiToAntigravityDocForAuth(doc,auth.AntigravityModelSelection{ID:"gemini-2.5-flash",Enum:"MODEL_FIXTURE"},"fixture-project",a)
  var output any;if err:=json.Unmarshal(doc.Bytes(),&output);err!=nil{t.Fatal(err)}
  cases=append(cases,map[string]any{"input":json.RawMessage(input),"auth_id":a.ID,"output":output})
 }
 data,err:=json.MarshalIndent(map[string]any{"sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":cases},"","  ");if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(out,"agent-envelope.json"),append(data,'\n'),0600);err!=nil{t.Fatal(err)}
}
