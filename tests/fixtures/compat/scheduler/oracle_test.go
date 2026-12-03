package auth

import (
 "context"
 "encoding/json"
 "fmt"
 "runtime"
 "net/http"
 "os"
 "path/filepath"
 "testing"
 "time"
 cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
 cliproxysession "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
 sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// Export only observed public selector/manager results, not a second implementation.
func TestOxyProxyFixtureExport(t *testing.T) {
 ctx := context.Background()
 fixture := map[string]any{"source_revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd"}
 auths := []*Auth{{ID:"a"},{ID:"b"},{ID:"c"}}
 rr := &RoundRobinSelector{}
 var rotation []string
 for _, pool := range [][]*Auth{auths,auths[1:],auths[2:],auths,auths[:2],auths} {
   got, err := rr.Pick(ctx,"p","m",cliproxyexecutor.Options{},pool)
   if err != nil {t.Fatal(err)}
   rotation = append(rotation,got.ID)
 }
 fixture["shrinking_rr"] = rotation
 weighted := &WeightedRoundRobinSelector{}
 auths[0].Attributes=map[string]string{"weight":"5"}
 auths[1].Attributes=map[string]string{"weight":"1"}
 auths[2].Attributes=map[string]string{"weight":"1"}
 var sequence []string
 for range 14 {got,err:=weighted.Pick(ctx,"p","m",cliproxyexecutor.Options{},auths);if err!=nil {t.Fatal(err)};sequence=append(sequence,got.ID)}
 fixture["weighted_5_1_1"] = sequence
 weighted = &WeightedRoundRobinSelector{}
 var bound []string
 for range 5 {got,pending,err:=weighted.reserveForRequest(ctx,"p","m",cliproxyexecutor.Options{},auths,auths[1]);if err!=nil {t.Fatal(err)};pending.finish(true);bound=append(bound,got.ID)}
 for range 9 {got,err:=weighted.Pick(ctx,"p","m",cliproxyexecutor.Options{},auths);if err!=nil {t.Fatal(err)};bound=append(bound,got.ID)}
 fixture["weighted_bound_compensation"] = bound
 weighted = &WeightedRoundRobinSelector{}
 _,reservation,err:=weighted.reserveForRequest(ctx,"p","m",cliproxyexecutor.Options{},auths,nil);if err!=nil {t.Fatal(err)};reservation.finish(false)
 afterRollback,err:=weighted.Pick(ctx,"p","m",cliproxyexecutor.Options{},auths);if err!=nil {t.Fatal(err)}
 fixture["weighted_rollback_next"] = afterRollback.ID
 manager:=NewManager(nil,nil,nil)
 manager.SetRetryConfig(3,0,0)
 executor:=&retryRoundCallExecutor{identifier:"retry-round-test"}
 manager.RegisterExecutor(executor)
 registerRetryRoundLocalAuths(t,manager,"retry-round-test","retry-round-model",map[string]int{"retry-round-a":3,"retry-round-b":2,"retry-round-c":2})
 if _,err:=manager.Execute(ctx,[]string{"retry-round-test"},cliproxyexecutor.Request{Model:"retry-round-model"},cliproxyexecutor.Options{});err==nil {t.Fatal("expected terminal error")}
 fixture["retry_round_sequence"]=executor.ids("execute")
 fixture["retry_round_counts"]=countRetryRoundIDs(executor.ids("execute"))
 previous:=quotaCooldownDisabled.Load();quotaCooldownDisabled.Store(false);t.Cleanup(func(){quotaCooldownDisabled.Store(previous)})
 cooldown,credential:=newCooldownMonotonicManager(t,"model-a","model-b")
 cooldown.MarkResult(ctx,Result{AuthID:credential.ID,Provider:credential.Provider,Model:"model-b",Error:&Error{HTTPStatus:404,Message:"model not found"}})
 short:=5*time.Minute
 cooldown.MarkResult(ctx,Result{AuthID:credential.ID,Provider:credential.Provider,Model:"model-a",CredentialScope:true,RetryAfter:&short,Error:&Error{HTTPStatus:429,Message:"credential 429"}})
 snapshot,_:=cooldown.GetByID(credential.ID)
 future:=time.Now().Add(6*time.Minute)
 blockedA,_,_:=isAuthBlockedForModel(snapshot,"model-a",future)
 blockedB,_,_:=isAuthBlockedForModel(snapshot,"model-b",future)
 fixture["cooldown_sibling_after_6m"]=[]bool{blockedA,blockedB}
 var backoff []int64
 var levels []int
 level:=0
 for range 14 {duration,next:=nextQuotaCooldown(level,false);backoff=append(backoff,int64(duration/time.Second));levels=append(levels,next);level=next}
 fixture["quota_backoff_seconds"]=backoff
 fixture["quota_backoff_levels"]=levels
 output:=os.Getenv("OXY_FIXTURE_OUT");if output=="" {t.Fatal("OXY_FIXTURE_OUT is required")}
 if err:=os.MkdirAll(output,0700);err!=nil {t.Fatal(err)}
 data,err:=json.MarshalIndent(fixture,"","  ");if err!=nil {t.Fatal(err)}
 if err:=os.WriteFile(filepath.Join(output,"scheduler.json"),append(data,'\n'),0600);err!=nil {t.Fatal(err)}
}

func BenchmarkOxyScheduler(b *testing.B) {
 for _,strategy:=range []string{"rr","weighted"} {for _,size:=range []int{1,64,1024} {for _,workers:=range []int{1,8} {
   auths:=make([]*Auth,size)
   for i:=range auths {auths[i]=&Auth{ID:fmtSchedulerID(i),Attributes:map[string]string{"weight":fmt.Sprint(i%5+1)}}}
   b.Run(fmt.Sprintf("%s/%d/%d-workers",strategy,size,workers),func(b *testing.B){
     old:=runtime.GOMAXPROCS(workers);defer runtime.GOMAXPROCS(old)
     var selector Selector=&RoundRobinSelector{};if strategy=="weighted"{selector=&WeightedRoundRobinSelector{}}
     ctx:=context.Background();opts:=cliproxyexecutor.Options{}
     for range size*2 {if _,err:=selector.Pick(ctx,"p","m",opts,auths);err!=nil{b.Fatal(err)}}
     b.ReportAllocs();b.ResetTimer()
     if workers==1 {for b.Loop(){if _,err:=selector.Pick(ctx,"p","m",opts,auths);err!=nil{b.Fatal(err)}}} else {b.SetParallelism(1);b.RunParallel(func(pb *testing.PB){for pb.Next(){if _,err:=selector.Pick(ctx,"p","m",opts,auths);err!=nil{b.Error(err)}}})}
   })
 }}}
}
func fmtSchedulerID(i int) string { const digits="0123456789"; data:=[]byte{'0','0','0','0'};for p:=3;p>=0;p-- {data[p]=digits[i%10];i/=10};return string(data) }

func TestOxySessionFixtureExport(t *testing.T) {
 type sessionCase struct {Name string `json:"name"`; Headers map[string]string `json:"headers"`; Body string `json:"body"`; Info cliproxysession.SessionInfo `json:"info"`}
 cases:=[]sessionCase{
  {Name:"claude_header",Headers:map[string]string{"X-Claude-Code-Session-Id":"s","Session-Id":"ignored"},Body:`{"metadata":{"agent_id":"worker","parent_agent_id":"boss"}}`},
  {Name:"claude_metadata",Headers:map[string]string{"Session-Id":"ignored"},Body:`{"metadata":{"user_id":"{\"session_id\":\"s\",\"parent_session_id\":\"p\"}"}}`},
  {Name:"codex_subagent",Headers:map[string]string{"Session-Id":"root","Thread-Id":"child","X-Codex-Turn-Metadata":`{"agent_name":"/root/search","subagent_kind":"thread_spawn"}`},Body:`{}`},
  {Name:"codex_fork",Headers:map[string]string{"Session-Id":"root","Thread-Id":"child","X-Codex-Turn-Metadata":`{"forked_from_thread_id":"root"}`},Body:`{}`},
  {Name:"agy_native_alias",Headers:map[string]string{},Body:`{"labels":{"cascade_id":"abc"},"sessionId":"-1792535898324117685"}`},
  {Name:"header_alias",Headers:map[string]string{"X-Session-Id":"override"},Body:`{"labels":{"cascade_id":"body"},"sessionId":"unsafe"}`},
  {Name:"escaped_agent",Headers:map[string]string{},Body:`{"session_id":"foo:agent:bar","metadata":{"agent_id":"child"}}`},
  {Name:"duplicate_labels",Headers:map[string]string{},Body:`{"labels":{},"labels":{"cascade_id":"smuggled"},"session_id":"real"}`},
  {Name:"pck_conversation",Headers:map[string]string{},Body:`{"prompt_cache_key":"cache","conversation":{"id":"conversation"}}`},
 }
 for i:=range cases {headers:=http.Header{};for k,v:=range cases[i].Headers{headers.Set(k,v)};info,ok:=cliproxysession.ExtractSessionInfo(headers,[]byte(cases[i].Body),nil);if !ok {t.Fatalf("%s missing identity",cases[i].Name)};cases[i].Info=info}
 type canonicalCase struct{Name string `json:"name"`; Format string `json:"format"`; Body string `json:"body"`; Fingerprints []string `json:"fingerprints"`}
 canonical:=[]canonicalCase{
  {Name:"messages",Format:"openai",Body:`{"messages":[{"role":"system","content":"Now 2026-12-03T01:02:03Z id 12345678-1234-1234-8234-123456789012"},{"role":"user","content":"hello <think>hidden</think> world"},{"role":"assistant","content":"answer"}]}`},
  {Name:"gemini_tool",Format:"gemini",Body:`{"systemInstruction":{"parts":[{"text":"system"}]},"contents":[{"role":"model","parts":[{"functionCall":{"name":"f","args":{"x":1}},"thoughtSignature":"volatile"},{"text":"ok","thought":true}]}]}`},
  {Name:"responses",Format:"openai-response",Body:`{"instructions":"system","input":[{"role":"user","content":[{"type":"input_text","text":"hello"}]},{"type":"reasoning","summary":"omit"},{"type":"function_call_output","call_id":"c","output":"done"}]}`},
 }
 for i:=range canonical {turns:=cliproxysession.ExtractCanonicalTurns(sdktranslator.Format(canonical[i].Format),[]byte(canonical[i].Body));for _,turn:=range turns{canonical[i].Fingerprints=append(canonical[i].Fingerprints,cliproxysession.FastTurnFingerprint(turn))}}
 matcher:=cliproxysession.NewMerklePrefixMatcher(time.Hour)
 namespace:="lcp:v1::p::m::caller"
 turns:=func(texts ...string)[]cliproxysession.CanonicalTurn {out:=[]cliproxysession.CanonicalTurn{{Role:"system",Parts:[]cliproxysession.CanonicalPart{{Kind:"text",Value:"system"}}}};for i,text:=range texts {role:="user";if i%2==1 {role="assistant"};out=append(out,cliproxysession.CanonicalTurn{Role:role,Parts:[]cliproxysession.CanonicalPart{{Kind:"text",Value:text}}})};return out}
 root:=matcher.Bind(namespace,turns("one","answer","two","answer2"),"a")
 fork,ok:=matcher.Match(namespace,turns("one","different"));if !ok{t.Fatal("missing fork")}
 extension,ok:=matcher.Match(namespace,turns("one","answer","two","answer2","three"));if !ok{t.Fatal("missing extension")}
 output:=map[string]any{"cases":cases,"canonical":canonical,"root_session":root,"fork":map[string]any{"session_id":fork.SessionID,"parent_session_id":fork.ParentSessionID,"is_fork":fork.IsFork,"prefix_length":fork.PrefixLength},"extension_session":extension.SessionID}
 dir:=os.Getenv("OXY_FIXTURE_OUT");if dir==""{t.Fatal("OXY_FIXTURE_OUT is required")};data,err:=json.MarshalIndent(output,"","  ");if err!=nil{t.Fatal(err)};if err:=os.WriteFile(filepath.Join(dir,"session.json"),append(data,'\n'),0600);err!=nil{t.Fatal(err)}
}
