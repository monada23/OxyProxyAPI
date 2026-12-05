package store

import (
 "bytes"
 "context"
 "encoding/json"
 "os"
 "path/filepath"
 "strings"
 "testing"
 "time"

 cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// TestOxyPostgresInterop runs only against the caller's disposable, unique schema.
func TestOxyPostgresInterop(t *testing.T) {
 ctx := context.Background()
 dsn, schema := os.Getenv("OXY_TEST_PG_DSN"), os.Getenv("OXY_PG_SCHEMA")
 if dsn == "" || !strings.HasPrefix(schema, "oxy_runtime_") { t.Fatal("disposable DSN and oxy_runtime_ schema required") }
 store, err := NewPostgresStore(ctx, PostgresStoreConfig{DSN:dsn, Schema:schema, SpoolDir:t.TempDir()})
 if err != nil { t.Fatal(err) }; defer store.Close()
 if err = store.EnsureSchema(ctx); err != nil { t.Fatal(err) }
 key := strings.Repeat("a",64)
 switch os.Getenv("OXY_PG_MODE") {
 case "seed":
  seed := filepath.Join(t.TempDir(), "config.yaml")
  if err = os.WriteFile(seed, []byte("port: 8317\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n"),0600); err != nil { t.Fatal(err) }
  if err = store.Bootstrap(ctx,seed); err != nil { t.Fatal(err) }
  auth := filepath.Join(store.AuthDir(), "codex.json")
  if err = os.WriteFile(auth, []byte(`{"type":"codex","access_token":"go-seeded","unknown":{"keep":true}}`),0600); err != nil { t.Fatal(err) }
  if err = store.PersistAuthFiles(ctx,"",auth); err != nil { t.Fatal(err) }
  record := cliproxyauth.CooldownStateRecord{AuthID:"codex.json", Provider:"codex", Model:"m", Reason:"go-seeded", UpdatedAt:time.Date(2026,12,3,0,0,0,0,time.UTC), NextRetryAfter:time.Date(2026,12,3,12,0,0,0,time.UTC)}
  if err = store.CooldownStateStore().Save(ctx,[]cliproxyauth.CooldownStateRecord{record}); err != nil { t.Fatal(err) }
  claimed, claimErr := store.RefreshClaim(ctx,key); if claimErr != nil || !claimed { t.Fatalf("claim: %v %v",claimed,claimErr) }
  if err = store.RefreshComplete(ctx,key,[]byte(`{"value":{"access_token":"go-receipt"}}`)); err != nil { t.Fatal(err) }
  claimed, claimErr = store.RefreshClaim(ctx,strings.Repeat("b",64)); if claimErr != nil || !claimed { t.Fatalf("pending claim: %v %v",claimed,claimErr) }
 case "verify":
  if err = store.Bootstrap(ctx,""); err != nil { t.Fatal(err) }
  config, errRead := os.ReadFile(store.ConfigPath()); if errRead != nil || !bytes.Equal(config,[]byte("port: 8318\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n")) { t.Fatalf("config: %q %v",config,errRead) }
  auth := filepath.Join(store.AuthDir(), "codex.json")
  raw, errRead := os.ReadFile(auth)
  var value struct { AccessToken string `json:"access_token"`; Unknown struct { Keep bool `json:"keep"` } `json:"unknown"` }
  if errRead != nil { t.Fatal(errRead) }; if err = json.Unmarshal(raw,&value); err != nil || value.AccessToken != "rust-updated" || !value.Unknown.Keep { t.Fatalf("auth: %s %v",raw,err) }
  records, loadErr := store.CooldownStateStore().Load(ctx); if loadErr != nil || len(records) != 1 || records[0].Reason != "rust-updated" { t.Fatalf("cooldown: %#v %v",records,loadErr) }
  receipt, readErr := store.RefreshRead(ctx,strings.Repeat("c",64)); if readErr != nil || !bytes.Equal(receipt,[]byte(`{"value":{"access_token":"rust-receipt"}}`)) { t.Fatalf("receipt: %s %v",receipt,readErr) }
  pending, readErr := store.RefreshRead(ctx,strings.Repeat("b",64)); if readErr != nil || !bytes.Contains(pending,[]byte(`"pending"`)) { t.Fatalf("pending: %s %v",pending,readErr) }
  if err = os.WriteFile(auth,[]byte(`{"type":"codex","access_token":"go-final","unknown":{"keep":true}}`),0600); err != nil { t.Fatal(err) }
  if err = store.PersistAuthFiles(ctx,"",auth); err != nil { t.Fatal(err) }
 default: t.Fatal("OXY_PG_MODE must be seed or verify")
 }
}
