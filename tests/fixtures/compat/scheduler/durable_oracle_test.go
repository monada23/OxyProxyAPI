package auth

import (
 "context"
 "encoding/json"
 "os"
 "path/filepath"
 "testing"
 "time"
)

// Runs only in the ignored pinned reference worktree; fixture data comes from source transitions.
func TestOxySchedulerDurableExport(t *testing.T) {
 now:=time.Date(2030,1,2,3,4,5,0,time.UTC)
 zero:=time.Time{}
 input:=[]CooldownStateRecord{
  {Provider:"p",AuthID:"a",Model:"m",Status:"cooling",NextRetryAfter:now.Add(300*time.Second),Reason:"credential_quota",Quota:QuotaState{Exceeded:true,Reason:"credential_quota",NextRecoverAt:now.Add(120*time.Second),BackoffLevel:3},LastError:&Error{HTTPStatus:429,Message:"outer quota",Code:"force_cooldown"},UpdatedAt:now.Add(-time.Second),CredentialQuotaPropagated:true,ForceCooldownEvaluated:true,ForceCooldownUntil:now.Add(60*time.Second),IndependentState:&ModelState{Status:StatusError,Unavailable:true,NextRetryAfter:now.Add(300*time.Second),StatusMessage:"own model",LastError:&Error{HTTPStatus:503,Message:"own model"},UpdatedAt:now.Add(-2*time.Second)},IndependentNonQuotaCooldownUntil:now.Add(300*time.Second),IndependentNonCapacityCooldownUntil:now.Add(300*time.Second)},
  {Provider:"p",AuthID:"a",Status:"cooling",NextRetryAfter:now.Add(120*time.Second),Reason:"credential_quota",Quota:QuotaState{Exceeded:true,Reason:"credential_quota",NextRecoverAt:now.Add(120*time.Second),BackoffLevel:3},LastError:&Error{HTTPStatus:429,Message:"outer quota",Code:"force_cooldown"},UpdatedAt:now.Add(-time.Second),ForceCooldownEvaluated:true,CredQuotaForceCooldownUntil:now.Add(60*time.Second)},
  {Provider:"p",AuthID:"a",Model:"n",Status:"cooling",NextRetryAfter:now.Add(120*time.Second),Reason:"credential_quota",Quota:QuotaState{Exceeded:true,Reason:"credential_quota",NextRecoverAt:now.Add(120*time.Second),BackoffLevel:3},LastError:&Error{HTTPStatus:429,Message:"outer quota",Code:"force_cooldown"},UpdatedAt:now.Add(-time.Second),CredentialQuotaPropagated:true,ForceCooldownEvaluated:true,ForceCooldownUntil:now.Add(60*time.Second)},
  {Provider:"p",AuthID:"b",Model:"m",Status:"cooling",NextRetryAfter:now.Add(90*time.Second),Reason:"quota",Quota:QuotaState{Exceeded:true,Reason:"quota",NextRecoverAt:now.Add(90*time.Second),BackoffLevel:2},LastError:&Error{HTTPStatus:429,Message:"model quota"},UpdatedAt:now,ForceCooldownEvaluated:true,ForceCooldownUntil:zero},
 }
 m:=NewManager(nil,nil,nil)
 m.auths["a"]=&Auth{ID:"a",Provider:"p",Status:StatusActive}
 m.auths["b"]=&Auth{ID:"b",Provider:"p",Status:StatusActive}
 for _,r:=range input {if !m.restoreCooldownRecordLocked(r,now) {t.Fatalf("restore %+v",r)}}
 states:=append(m.cooldownStateRecordsForAuthLocked(m.auths["a"],now),m.cooldownStateRecordsForAuthLocked(m.auths["b"],now)...)
 var events []map[string]any
 for _,offset:=range []int{0,59,60,89,90,119,120,299,300} {
  event:=map[string]any{"seconds":offset}
  for _,id:=range []string{"a","b"} {for _,model:=range []string{"m","n"} {blocked,_,_:=isAuthBlockedForModel(m.auths[id],model,now.Add(time.Duration(offset)*time.Second));event[id+":"+model]=blocked}}
  events=append(events,event)
 }
 restarted:=NewManager(nil,nil,nil)
 restarted.auths["a"]=&Auth{ID:"a",Provider:"p",Status:StatusActive}
 restarted.auths["b"]=&Auth{ID:"b",Provider:"p",Status:StatusActive}
 for _,r:=range states {restarted.restoreCooldownRecordLocked(r,now.Add(121*time.Second))}
 var after []map[string]any
 for _,offset:=range []int{121,299,300} {event:=map[string]any{"seconds":offset};for _,model:=range []string{"m","n"} {blocked,_,_:=isAuthBlockedForModel(restarted.auths["a"],model,now.Add(time.Duration(offset)*time.Second));event[model]=blocked};after=append(after,event)}
 selector:=NewSessionAffinitySelector(nil);defer selector.Stop()
 selector.cache.Set("p::session:observe::m","a")
 selector.cache.Set("p::claude:observe::m","b")
 var observations []map[string]string
 for _,session:=range []string{"observe","session:observe","claude:observe","missing"} {id,status:=selector.LookupAffinity("p","m",session);observations=append(observations,map[string]string{"session":session,"auth_id":id,"status":status})}
 // Persisting an empty snapshot removes old state rather than retaining the previous live record.
 dir:=t.TempDir();store:=NewFileCooldownStateStore(dir)
 if err:=store.Save(context.Background(),states);err!=nil {t.Fatal(err)}
 if err:=store.Save(context.Background(),nil);err!=nil {t.Fatal(err)}
 cleared,err:=store.Load(context.Background());if err!=nil {t.Fatal(err)}
 out:=map[string]any{"source_revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","now":now,"input":input,"restored":states,"events":events,"restart_events":after,"observations":observations,"tombstone_count":len(cleared)}
 data,err:=json.MarshalIndent(out,"","  ");if err!=nil {t.Fatal(err)}
 if err:=os.WriteFile(filepath.Join(os.Getenv("OXY_FIXTURE_OUT"),"durable.json"),append(data,'\n'),0600);err!=nil {t.Fatal(err)}
}
