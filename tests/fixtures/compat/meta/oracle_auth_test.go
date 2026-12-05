package executor
import("context";"encoding/json";"io";"net/http";"net/http/httptest";"os";"path/filepath";"testing";"github.com/router-for-me/CLIProxyAPI/v8/internal/config";auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth")
func TestOxyProxyMetaAuthFixtureExport(t *testing.T){
 out:=os.Getenv("OXY_FIXTURE_OUT");if out==""{t.Fatal("missing output")}
 cases:=[]*auth.Auth{
 {Provider:"meta",Attributes:map[string]string{"api_key":" key ","base_url":" https://example.invalid/v1 "}},
 {Provider:"meta",Attributes:map[string]string{"api_key":"dca:wrong","access_token":" live "},Metadata:map[string]any{"dca_token":" dca:device ","api_key":"meta"}},
 {Provider:"meta",Attributes:map[string]string{"source":"config:meta[fixture]","api_key":"dca:config","dca_token":"dca:ignored"}},
 {Provider:"meta",Metadata:map[string]any{"access_token":" dca:device ","api_base_url":"https://router.invalid/v1"}},
 }
 provider:=NewMetaExecutor(&config.Config{});records:=[]map[string]any{}
 for _,credential:=range cases{base,token:=metaCreds(credential);records=append(records,map[string]any{"attributes":credential.Attributes,"metadata":credential.Metadata,"base_url":base,"token":token,"dca":extractDCAToken(credential),"should_prepare":provider.ShouldPrepareRequestAuth(credential)})}
 var headers http.Header;var body json.RawMessage
 server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){headers=r.Header.Clone();body,_=io.ReadAll(r.Body);_,_=io.WriteString(w,`{"api_key":"minted","base_url":"https://minted.invalid/v1","user_email":"fixture@example.invalid","user_full_name":"Fixture","is_subs_active":true,"has_payment_method":false}`)}));defer server.Close();t.Setenv("META_MINT_URL",server.URL)
 before:=map[string]any{"type":"meta","dca_token":"dca:device","dca_expires_at":4102444800,"dca_expired":"2100-01-01T00:00:00Z","expired":"old","subs_tier_id":"stale","subs_tier_name":"stale","unknown":"preserve"};credential:=&auth.Auth{Provider:"meta",Metadata:before};candidate,err:=provider.Refresh(context.Background(),credential);if err!=nil{t.Fatal(err)};delete(candidate.Metadata,"last_refresh")
 value:=map[string]any{"revision":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","credentials":records,"mint_body":body,"mint_headers":headers,"mint_response":map[string]any{"api_key":"minted","base_url":"https://minted.invalid/v1","user_email":"fixture@example.invalid","user_full_name":"Fixture","is_subs_active":true,"has_payment_method":false},"refreshed_metadata":candidate.Metadata}
 bytes,err:=json.MarshalIndent(value,"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(filepath.Join(out,"auth.json"),bytes,0600);err!=nil{t.Fatal(err)}
}
