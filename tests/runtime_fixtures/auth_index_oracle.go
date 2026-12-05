//go:build ignore

package main

import (
 "encoding/json"
 "os"
 auth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

func main() {
 type row struct {
  Name string `json:"name"`
  Input map[string]any `json:"input"`
  Expected string `json:"expected"`
 }
 rows := []row{}
 add := func(name, id, provider, existing string, attributes map[string]string, metadata map[string]any, pool *auth.ProxyConnectionPoolOverride) {
  a := &auth.Auth{ID:id, Provider:provider, Index:existing, Attributes:attributes, Metadata:metadata, ProxyConnectionPool:pool}
  if attributes == nil { attributes = map[string]string{} }
  if metadata == nil { metadata = map[string]any{} }
  input := map[string]any{"id":id,"provider":provider,"auth_index":existing,"attributes":attributes,"metadata":metadata}
  rows = append(rows, row{name,input,a.EnsureIndex()})
 }
 add("gemini", "gemini-one", "gemini", "", map[string]string{"api_key":"shared-key","source":"config:gemini[one]"}, nil, nil)
 add("duplicate source", "gemini-two", "gemini", "", map[string]string{"api_key":"shared-key","source":"config:gemini[two]"}, nil, nil)
 add("alternate base", "gemini-one", "GeMiNi", "", map[string]string{"api_key":" shared-key ","base_url":" https://alt.example.com "}, nil, nil)
 add("compatibility", "compatible", "bohe", "", map[string]string{"api_key":"shared-key","compat_name":"bohe"}, nil, nil)
 add("meta", "meta-one", "meta", "", map[string]string{"api_key":"meta-secret","base_url":"https://api.meta.ai/v1","proxy_url":"socks5://127.0.0.1:1080","prefix":"fast-"}, nil, nil)
 add("explicit seed", "id", "meta", "", map[string]string{"api_key":"ignored","auth_index_seed":" account\x00credential "}, nil, nil)
 add("preserved index", "id", "meta", "  trusted-index  ", nil, nil, nil)
 add("relay", "aistudio-channel", "aistudio", "", nil, nil, nil)
 enabled, max := false, 0
 pool := &auth.ProxyConnectionPoolOverride{Enabled:&enabled,IdleConnTimeout:" 5m ",MaxIdleConnsPerHost:&max}
 add("explicit pool zero", "id", "codex", "", map[string]string{"api_key":"key"}, map[string]any{"connection_pool":map[string]any{"enabled":false,"idle-conn-timeout":" 5m ","max-idle-conns-per-host":0}}, pool)
 add("empty pool", "id", "codex", "", map[string]string{"api_key":"key"}, map[string]any{"connection_pool":map[string]any{}}, &auth.ProxyConnectionPoolOverride{})
 data, err := json.MarshalIndent(map[string]any{"source":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":rows},"","  ")
 if err != nil { panic(err) }
 if _, err = os.Stdout.Write(append(data,'\n')); err != nil { panic(err) }
}
