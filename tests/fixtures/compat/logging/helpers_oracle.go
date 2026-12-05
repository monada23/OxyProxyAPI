package helps
import("encoding/json";"os";"path/filepath";"testing";"time";"net/http")
func TestOxyProxyFixtureExport(t *testing.T){
 out:=os.Getenv("OXY_FIXTURE_OUT");if out==""{t.Fatal("missing output")}
 at:=time.Date(2026,12,3,0,0,0,0,time.UTC)
 info:=UpstreamRequestLog{URL:"https://upstream.invalid/v1",Method:"POST",Headers:http.Header{"Authorization":{"Bearer abcdefghijklmnop"}},Provider:"test",AuthID:"credential-id",AuthLabel:"primary",AuthType:"api_key",AuthValue:"1234567890"}
 b:=newAPIRequestLogBuilder(1,info,at);b.WriteString("hello\n\n")
 fixture:=map[string]any{"source_sha":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","request":b.String(),"error_bodies":[]map[string]string{}}
 bodies:=[]map[string]string{}
 for _,pair:=range[][2]string{{"text/html","<html><title>A &amp; B &eacute; &#x80;</title></html>"},{"text/html","<html>secret user data</html>"},{"application/json",`{"error":{"message":"ya29.secret-token expired"}}`},{"text/plain","bad input sk-0123456789abcdefghijkl"}}{bodies=append(bodies,map[string]string{"content_type":pair[0],"body":pair[1],"summary":SummarizeErrorBody(pair[0],[]byte(pair[1]))})}
 fixture["error_bodies"]=bodies
 raw,err:=json.MarshalIndent(fixture,"","  ");if err!=nil{t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(out,"helpers.json"),raw,0644);err!=nil{t.Fatal(err)}
}
