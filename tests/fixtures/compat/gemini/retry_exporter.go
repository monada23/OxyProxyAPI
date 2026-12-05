package helps

import (
 "encoding/json"
 "os"
 "path/filepath"
 "testing"
)
func TestOxyGeminiRetryExport(t *testing.T) {
 out:=os.Getenv("OXY_FIXTURE_OUT");if out=="" {t.Fatal("OXY_FIXTURE_OUT required")}
 var codes []int
 for code:=1;code<=16;code++ {codes=append(codes,MapGoogleRPCStatusToHTTP(code,""))}
 data,err:=json.MarshalIndent(map[string]any{"sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","rpc_codes":codes},"","  ");if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(out,"rpc-status.json"),append(data,'\n'),0600);err!=nil{t.Fatal(err)}
}
