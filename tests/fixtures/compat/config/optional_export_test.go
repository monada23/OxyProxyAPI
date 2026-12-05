package config

import (
 "encoding/json"
 "os"
 "strings"
 "testing"
)

func TestOxyConfigOptionalExport(t *testing.T) {
 type row struct { Name string `json:"name"`; Input []byte `json:"input"`; Required string `json:"required"`; Optional string `json:"optional"`; Runtime map[string]any `json:"runtime,omitempty"` }
 cases:=[]struct{name,raw string}{
  {"empty",""},{"whitespace"," \n"},{"encoding",string([]byte{0xff})},{"syntax","port: ["},{"root null","null\n"},{"root sequence","[]\n"},
  {"late syntax","port: 1\n---\n["},{"late cycle","port: 1\n---\nx: &x [*x]\n"},{"late duplicate","port: 1\n---\nx: 1\nx: 2\n"},
  {"invalid UUID","server: {server-id: no}\n"},{"invalid version","config-version: 7\n"},{"null version","config-version: null\n"},
  {"weight string","gemini-api-key: [{api-key: x, weight: '1'}]\n"},{"weight fraction","gemini-api-key: [{api-key: x, weight: 1.5}]\n"},{"weight large","gemini-api-key: [{api-key: x, weight: 1000001}]\n"},{"weight null","gemini-api-key: [{api-key: x, weight: null}]\n"},{"weight negative","gemini-api-key: [{api-key: x, weight: -2}]\n"},
  {"typed port","server: {port: wrong}\n"},{"typed bool","debug: 'true'\n"},{"old bool","debug: yes\n"},{"typed string","host: 0x10\n"},{"typed int float","port: 3.5\n"},{"typed uint overflow","codex: {live-media-relay: {udp-port-min: 65536}}\n"},
  {"trust hostname","trusted-proxies: [localhost]\n"},{"trust whitespace","trusted-proxies: [' 127.0.0.1']\n"},{"trust IPv6","trusted-proxies: ['::1', '2001:db8::/32', '127.0.0.0/8']\n"},{"trust bad prefix","trusted-proxies: ['::1/129']\n"},
  {"bcrypt byte limit","management: {secret-key: '"+strings.Repeat("密",25)+"'}\n"},{"upload copy","management: {secret-key: plain-secret}\n---\ncopy: plain-secret\n"},{"upload late malformed secret","port: 1\n---\nmanagement: {secret-key: []}\n"},
  {"flight stale","credential-in-flight: {stale-after: 5s}\n"},{"flight parse","credential-in-flight: {snapshot-interval: nope}\n"},{"flight overflow","credential-in-flight: {snapshot-interval: 999999999999h}\n"},{"flight part","credential-in-flight: {max-part-bytes: 1023}\n"},{"flight capacity","credential-in-flight: {max-part-count: 2}\n"},{"flight details","credential-in-flight: {max-details: -1}\n"},{"flight null default","credential-in-flight: {snapshot-interval: null}\n"},
  {"kv duration","kv-store: {thought-signature-ttl: nope}\n"},{"kv small","kv-store: {thought-signature-ttl: 999ms}\n"},{"kv fraction","kv-store: {thought-signature-ttl: 1500ms}\n"},{"kv valid","server: {kv-store: {path: ' ./kv.db ', thought-signature-ttl: ' 1.5s500ms '}}\n"},
  {"antigravity mode","antigravity: {refresh-mode: invalid}\n"},{"antigravity lead","antigravity: {refresh-lead: 0}\n"},{"antigravity gzip","antigravity: {gzip-request-min-bytes: -2}\n"},{"antigravity platform","antigravity: {user-agent-platform: unknown}\n"},{"antigravity pause","antigravity: {tos-pause-window: invalid}\n"},{"antigravity pool","antigravity: {connection-pool: {idle-conn-timeout: -1s}}\n"},{"antigravity endpoint","antigravity: {aicode-endpoint-mode: invalid}\n"},{"antigravity valid","antigravity: {aicode-endpoint-mode: ' AUTO ', tos-pause-window: ' OFF ', user-agent-platform: linux/arm64}\n"},
  {"relay disabled","codex: {live-media-relay: {max-sessions: -1, public-ip: wrong}}\n"},{"relay max","codex: {live-media-relay: {enabled: true, max-sessions: -1}}\n"},{"relay ip","codex: {live-media-relay: {enabled: true, public-ip: wrong}}\n"},{"relay port pair","codex: {live-media-relay: {enabled: true, udp-port-min: 10000}}\n"},{"relay capacity","codex: {live-media-relay: {enabled: true, udp-port-min: 10000, udp-port-max: 10001}}\n"},{"relay scheme","codex: {live-media-relay: {enabled: true, ice-servers: [{urls: ['https://example.com']}]}}\n"},{"relay empty urls","codex: {live-media-relay: {enabled: true, ice-servers: [{}]}}\n"},{"relay valid","codex: {live-media-relay: {enabled: true, max-sessions: 1, udp-port-min: 10000, udp-port-max: 10001, ice-servers: [{urls: ['stun:example.com']}]}}\n"},{"relay alias conflict","codex: {live-media-relay: {allow-private-remote-ips: true, disable-private-remote-ips: false}}\n"},{"relay alias","codex: {live-media-relay: {allow-private-remote-ips: false}}\n"},
  {"catalog relative","models: {catalog: relative.json}\n"},{"catalog valid","models: {catalog: 'https://example.com/models.json'}\n"},{"cache TTL","client: {codex: {web-search-result-cache: {ttl: invalid}}}\n"},{"image mode","disable-image-generation: invalid\n"},{"image valid","disable-image-generation: ' YES '\n"},
  {"defaults","port: 8317\n"},{"normalization","logs-max-total-size-mb: -1\nerror-logs-max-files: -1\nredis-usage-queue-retention-seconds: 4000\nmax-retry-credentials: -1\npprof: {addr: ' '}\nplugins: {dir: ' ', store-sources: [' ', ' https://example.com ']}\nremote-management: {panel-github-repository: ' '}\n"},
  {"partial v8","codex: {response-steering: false, stream-bootstrap-timeout: 3s}\nupstream: {codex: {response-steering: true}}\n"},
  {"v8 relay alias", "oauth: {providers: {codex: {live-media-relay: {allow-private-remote-ips: false}}}}\n"},
  {"concurrency presence", "credential-concurrency: {cpa-cancel-bound: 0s, max-limit: 0}\n"},
  {"version lexical", "config-version: +8\n"},
  {"string lexical", "host: 0x10\nproxy-url: 1.00\n"},
  {"claude and header normalization", "claude: {cloak: {entrypoint: ' SDK-CLI ', system-prompt-prefix-file: ' ./prompt '}}\nclaude-header-defaults: {native-entrypoints: [' CLI ', cli, ''], anthropic-beta-strip: [' beta ', beta, ''], client-request-id: ' PASSTHROUGH ', user-agent: ' agent '}\nclaude-api-key: [{api-key: key, fingerprint-profile: ' OAUTH-CLI ', cloak: {mode: ' auto ', sensitive-words: [' a ', '', a], sensitive-words-replace: {' a ': 'b', a: exact, ' ': discard}}}]\n"},
  {"provider normalization", "gemini-api-key: [{api-key: ' k ', base-url: ' https://example.com ', prefix: /team/, proxy-url: ' direct ', headers: {' X-Test ': ' yes ', Empty: ''}, excluded-models: [' X ', x, '']}, {api-key: k, base-url: https://example.com, prefix: team, proxy-url: direct, headers: {X-Test: yes}}, {}]\nmeta-api-key: [{api-key: ' key '}, {api-key: ' dca:secret '}]\ncodex-api-key: [{api-key: k}, {api-key: k, base-url: ' https://example.com '}]\n"},
  {"sensitive normalization", "antigravity: {sensitive-words-replace: {' a ': padded, a: exact, ' ': discard}, sensitive-patterns-replace: [{pattern: '[', replacement: invalid}, {pattern: '^a', replacement: b}]}\n"},
  {"payload normalization", "payload: {default-raw: [{params: {a: ''}}, {params: {a: '{'}} , {params: {a: '{\"x\":1}'}}, {params: {a: 1}}], replace: [{target: {role: user, all: true}, replacements: [{a: b}, {pattern: '[', replacement: invalid}, {pattern: '^a', replacement: b}]}, {target: {role: unknown, all: true}, replacements: [{a: b}]}]}\n"},
  {"replacement operand type", "payload: {replace: [{target: {role: user, all: true}, replacements: [{1: value}]}]}\n"},
  {"replacement paths type", "payload: {replace: [{target: {paths: [1]}, replacements: [{a: b}]}]}\n"},
  {"plugin auth normalization", "plugins: {store-auth: [{match: ' ', type: basic}, {match: ' https://example.com ', type: ' BEARER ', token-env: ' TOKEN ', apply-to: [' Registry ', registry, '']}]}\n"},
 }
 classify:=func(raw []byte, optional bool) string {out,err:=PrepareConfigBytesForUploadWithOptional(raw,optional);if err!=nil{return "error"};if out==nil{return "standby"};return "prepared"}
 out:=[]row{}
 for _,tc:=range cases {
  r:=row{Name:tc.name,Input:[]byte(tc.raw),Required:classify([]byte(tc.raw),false),Optional:classify([]byte(tc.raw),true)}
  if cfg,err:=ParseConfigBytes([]byte(tc.raw));err==nil {
   r.Runtime=map[string]any{
    "credential-in-flight":cfg.CredentialInFlight,"credential-concurrency":cfg.CredentialConcurrency,"kv-store":cfg.KVStore,"antigravity":cfg.Antigravity,"codex":cfg.Codex,"plugins":cfg.Plugins,"pprof":cfg.Pprof,"discovery":cfg.Discovery,
    "logs-max-total-size-mb":cfg.LogsMaxTotalSizeMB,"error-logs-max-files":cfg.ErrorLogsMaxFiles,"redis-usage-queue-retention-seconds":cfg.RedisUsageQueueRetentionSeconds,"max-retry-credentials":cfg.MaxRetryCredentials,"disable-image-generation":cfg.DisableImageGeneration,"host":cfg.Host,"port":cfg.Port,
    "claude":cfg.Claude,"claude-header-defaults":cfg.ClaudeHeaderDefaults,"gemini-api-key":cfg.GeminiKey,"claude-api-key":cfg.ClaudeKey,"meta-api-key":cfg.MetaKey,"codex-api-key":cfg.CodexKey,"payload":cfg.Payload,
   }
  }
  out=append(out,r)
 }
 data,err:=json.MarshalIndent(map[string]any{"source":"1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd","cases":out},"","  ");if err!=nil{t.Fatal(err)};if err=os.WriteFile(os.Getenv("OXY_FIXTURE_OUT"),data,0600);err!=nil{t.Fatal(err)}
}
