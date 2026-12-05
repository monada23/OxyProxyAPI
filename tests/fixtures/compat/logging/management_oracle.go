package management
import("encoding/json";"os";"path/filepath";"testing")
func TestOxyProxyFixtureExport(t *testing.T){
 out:=os.Getenv("OXY_FIXTURE_OUT");if out==""{t.Fatal("missing output")}
 dir:=t.TempDir();path:=filepath.Join(dir,"main.log")
 input:="[2026-12-03 00:00:01] a\n[2026-12-03 00:00:02] b\npartial"
 if err:=os.WriteFile(path,[]byte(input),0644);err!=nil{t.Fatal(err)}
 tail,err:=readTailLogLines(path,1);if err!=nil{t.Fatal(err)}
 acc:=newLogAccumulator(0,1);if err=acc.consumeFile(path);err!=nil{t.Fatal(err)};lines,total,latest:=acc.result()
 cursor,err:=newLogCursor(path,tail.endOffset,tail.latest);if err!=nil{t.Fatal(err)};decoded,err:=decodeLogCursor(cursor);if err!=nil{t.Fatal(err)}
 fixture:=map[string]any{"source_sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","input":input,"tail_lines":tail.lines,"tail_offset":tail.endOffset,"legacy_lines":lines,"legacy_count":total,"latest":latest,"fingerprint":decoded.Fingerprint}
 raw,err:=json.MarshalIndent(fixture,"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(filepath.Join(out,"management.json"),raw,0644);err!=nil{t.Fatal(err)}
}
