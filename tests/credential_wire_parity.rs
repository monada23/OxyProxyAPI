use axum::{
    Router,
    body::{Body, to_bytes},
    extract::ConnectInfo,
    http::{Request, StatusCode},
    routing::post,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use oxyproxy_api::{
    config::Config,
    core::{AttemptOutcome, SelectionRequest},
    http::legacy::ManagementAuth,
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::router,
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    net::SocketAddr,
    path::Path,
    process::Command,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const KEY: &str = "synthetic-wire-management-key";
const ROOT: &str = "/v8/management/credentials";

async fn open(
    root: &Path,
    config: Value,
    backend: Option<BackendConfig>,
) -> (Arc<Application>, Router) {
    let config_path = root.join("config.yaml");
    let bytes = serde_json::to_vec(&config).unwrap();
    std::fs::write(&config_path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        backend.unwrap_or_else(|| BackendConfig::Local {
            auth_dir: root.join("auth"),
            config_path,
        }),
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(root.join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let output = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(Default::default()),
        UsageOutput::default(),
    ));
    let http = router(app.clone(), output, None, Some(KEY.into()))
        .await
        .unwrap();
    (app, http)
}

async fn call(http: &Router, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("authorization", format!("Bearer {KEY}"))
        .header("content-type", "application/json")
        .body(if body.is_null() {
            Body::empty()
        } else {
            Body::from(body.to_string())
        })
        .unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
    ));
    let response = http.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 2 << 20).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

fn save(root: &Path, name: &str, credential: Value) {
    std::fs::create_dir_all(root.join("auth")).unwrap();
    std::fs::write(
        root.join("auth").join(name),
        serde_json::to_vec(&credential).unwrap(),
    )
    .unwrap();
}

fn jwt(claims: Value) -> String {
    format!(
        "e30.{}.synthetic-signature",
        URL_SAFE_NO_PAD.encode(claims.to_string())
    )
}

#[tokio::test]
async fn account_identity_matches_usage_keys_and_oauth_classification() {
    let root = tempfile::tempdir().unwrap();
    for (name, metadata) in [
        ("email.json", json!({"email":" user@example.invalid "})),
        (
            "service.json",
            json!({"service_account":{"client_email":" service@example.invalid "}}),
        ),
        (
            "token.json",
            json!({"websockets":" T ","request-retry":" 2 ","portal":" Codex ","priority":" 3 "}),
        ),
    ] {
        let mut credential = json!({"type":"codex","access_token":"synthetic-token"});
        credential
            .as_object_mut()
            .unwrap()
            .extend(metadata.as_object().unwrap().clone());
        save(root.path(), name, credential);
    }
    save(
        root.path(),
        "kind.json",
        json!({
            "type":"devin", "auth_kind":" OAuth2 ",
            "api_key":"synthetic-oauth-key", "email":"kind@example.invalid"
        }),
    );
    let (app, http) = open(
        root.path(),
        json!({
            "port":8317,"auth-dir":root.path().join("auth"),
            "api-keys":{"openai-compatibility":[{
                "name":"Account Fixture","base-url":"http://127.0.0.1:9/v1",
                "keys":[{"api-key":"synthetic-account-key"}],
                "models":[{"name":"fixture-model"}]
            }]}
        }),
        None,
    )
    .await;
    let relay = oxyproxy_api::runtime::credentials::synthesize_relay("aistudio-local").unwrap();
    app.scheduler.register(Arc::new(relay)).unwrap();
    for path in [ROOT, "/v0/management/auth-files"] {
        let (status, listing) = call(&http, "GET", path, Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        let files = listing["files"].as_array().unwrap();
        assert_eq!(
            files
                .iter()
                .map(|file| file["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [
                "aistudio-local",
                "email.json",
                "kind.json",
                "service.json",
                "token.json"
            ]
        );
        assert_eq!(files[0]["runtime_only"], true);
        assert_eq!(files[0]["source"], "memory");
        let (_, page) = call(
            &http,
            "GET",
            &format!("{path}?page_size=2&page=3"),
            Value::Null,
        )
        .await;
        assert_eq!(page["total"], 5);
        assert_eq!(page["files"][0]["name"], "token.json");
        for (name, email) in [
            ("email.json", "user@example.invalid"),
            ("service.json", "service@example.invalid"),
            ("kind.json", "kind@example.invalid"),
        ] {
            let file = files.iter().find(|file| file["name"] == name).unwrap();
            assert_eq!(file["account_type"], "oauth");
            assert_eq!(file["account"], email);
        }
        let token = files
            .iter()
            .find(|file| file["name"] == "token.json")
            .unwrap();
        assert_eq!(token["account_type"], "oauth");
        assert_eq!(token["request_retry"], 2);
        assert_eq!(token["websockets"], true);
        assert_eq!(token["priority"], 3);
        if path == ROOT {
            assert_eq!(token["oauth_provider"], "codex");
        }
    }
    for path in [
        "/v0/management/api-key-usage",
        "/v8/management/observability/usage/api-keys",
    ] {
        let (status, usage) = call(&http, "GET", path, Value::Null).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            usage.as_object().unwrap().keys().collect::<Vec<_>>(),
            ["account fixture"]
        );
        let stats = &usage["account fixture"]["http://127.0.0.1:9/v1|synthetic-account-key"];
        assert_eq!(stats["success"], 0);
        assert_eq!(stats["failed"], 0);
    }
    app.shutdown().await.unwrap();
}

// CPA auth_files.go: safe Codex identity in both surfaces, active-token expiry only in v8.
#[tokio::test]
async fn lists_safe_claims_and_active_expiries_without_bearer_material() {
    let root = tempfile::tempdir().unwrap();
    let identity = jwt(json!({
        "email":"not-in-the-safe-claims@example.invalid", "private_claim":"never-project",
        "https://api.openai.com/auth": {
            "chatgpt_account_id":" account-id ", "chatgpt_plan_type":" plus ",
            "chatgpt_subscription_active_start":"2030-01-01T00:00:00Z",
            "chatgpt_subscription_active_until":2051222400,
            "chatgpt_user_id":"never-project-user"
        }
    }));
    let outer = jwt(json!({"exp":2051222400})); // 2035-01-01
    let siwc = jwt(json!({"exp":"2082758400000"})); // 2036-01-01, milliseconds
    save(
        root.path(),
        "outer.json",
        json!({
            "type":"codex", "access_token":outer, "refresh_token":"outer-private-grant",
            "expired":"2030-01-01T00:00:00Z", "id_token":identity
        }),
    );
    save(
        root.path(),
        "siwc.json",
        json!({
            "type":"codex", "access_token":outer, "refresh_token":"outer-private-grant",
            "use_siwc":true, "id_token":identity,
            "siwc":{"access_token":siwc,"refresh_token":"siwc-private-grant","client_id":"synthetic-client",
                "expired":"2000-01-01T00:00:00Z", "expires_at":"2037-01-01T00:00:00Z"}
        }),
    );
    save(
        root.path(),
        "legacy-siwc.json",
        json!({
            "type":"codex", "use_siwc":true, "access_token":"outer-private-access",
            "id_token":"not.a.valid.jwt",
            "siwc":{"access_token":"opaque-private-access","refresh_token":"siwc-private-grant",
                "client_id":"synthetic-client", "expired":"2037-01-01T00:00:00Z"}
        }),
    );
    save(
        root.path(),
        "other.json",
        json!({"type":"claude","id_token":identity}),
    );
    let (app, http) = open(
        root.path(),
        json!({"port":8317,"auth-dir":root.path().join("auth")}),
        None,
    )
    .await;
    for path in [ROOT, "/v0/management/auth-files"] {
        let (status, listing) = call(&http, "GET", path, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        let entries = listing["files"].as_array().unwrap();
        let entry = |name: &str| entries.iter().find(|entry| entry["name"] == name).unwrap();
        assert_eq!(
            entry("outer.json")["id_token"],
            json!({
                "chatgpt_account_id":"account-id", "plan_type":"plus",
                "chatgpt_subscription_active_start":"2030-01-01T00:00:00Z",
                "chatgpt_subscription_active_until":2051222400
            })
        );
        assert!(entry("other.json").get("id_token").is_none());
        assert!(entry("legacy-siwc.json").get("id_token").is_none());
        if path == ROOT {
            assert_eq!(
                entry("outer.json")["access_token_expires_at"],
                "2035-01-01T00:00:00Z"
            );
            assert_eq!(
                entry("siwc.json")["access_token_expires_at"],
                "2036-01-01T00:00:00Z"
            );
            assert_eq!(
                entry("siwc.json")["siwc_expires_at"],
                "2000-01-01T00:00:00Z"
            );
            assert_eq!(entry("siwc.json")["siwc_status"], "valid");
            assert_eq!(entry("siwc.json")["siwc_bound"], true);
            assert_eq!(entry("legacy-siwc.json")["siwc_status"], "invalid");
        } else {
            assert!(entry("outer.json").get("access_token_expires_at").is_none());
            assert!(entry("siwc.json").get("siwc_expires_at").is_none());
        }
        let wire = listing.to_string();
        for secret in [
            &identity,
            &outer,
            &siwc,
            "outer-private-grant",
            "siwc-private-grant",
            "never-project",
            "opaque-private-access",
        ] {
            assert!(!wire.contains(secret), "leaked {secret}");
        }
    }
    let (status, listing) = call(
        &http,
        "GET",
        &format!("{ROOT}?name=outer.json&auth_index=wrong"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listing["files"], json!([]));
    let (status, body) = call(
        &http,
        "POST",
        &format!("{ROOT}/verify"),
        json!({"name":"outer.json","auth_index":"wrong"}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    for key in ["name", "target_auth_id", "auth_id", "auth_index", "model"] {
        let mut input = json!({"name":"missing-synthetic.json"});
        input[key] = json!(9);
        let (status, body) = call(&http, "POST", &format!("{ROOT}/verify"), input).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, json!({"error":format!("invalid {key}")}));
    }
    app.shutdown().await.unwrap();
}

// Synthetic ABI consumer: errors are returned before any provider exchange, never a paid request.
const PLUGIN: &str = r#"
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
typedef struct { void *ptr; size_t len; } buffer;
typedef struct { uint32_t abi_version; void *host_ctx; int (*call)(void*,const char*,const uint8_t*,size_t,buffer*); void (*free_buffer)(void*,size_t); } host_api;
typedef struct { uint32_t abi_version; int (*call)(const char*,const uint8_t*,size_t,buffer*); void (*free_buffer)(void*,size_t); void (*shutdown)(void); } plugin_api;
static unsigned identifiers, descriptions;
static void release(void *p,size_t n){(void)n;free(p);}
static void shutdown_plugin(void){}
static int reply(buffer *out,const char *s){out->len=strlen(s);out->ptr=malloc(out->len);if(!out->ptr)return 1;memcpy(out->ptr,s,out->len);return 0;}
static int call(const char *method,const uint8_t *raw,size_t n,buffer *out){
    if(!strcmp(method,"plugin.register")||!strcmp(method,"plugin.reconfigure"))return reply(out,"{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"Name\":\"Synthetic Wire\",\"Version\":\"1.0.0\",\"Author\":\"fixture\",\"GitHubRepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"auth_provider\":true,\"quota_provider\":true}}}");
    if(!strcmp(method,"auth.identifier"))return reply(out,"{\"ok\":true,\"result\":{\"identifier\":\" codex, CLAUDE , \" ,\"identifiers\":[\"meta, antigravity\"],\"entries\":[{\"identifier\":\" fixture-runtime, fixture-entry \"}]}}");
    if(!strcmp(method,"auth.parse"))return reply(out,"{\"ok\":true,\"result\":{\"Handled\":false}}");
    if(!strcmp(method,"auth.refresh"))return reply(out,"{\"ok\":false,\"error\":{\"code\":\"fixture_rejected\",\"message\":\"synthetic refresh rejected access_token=private-access-secret https://example.invalid/?state=private-state Bearer private-bearer eyJhbGciOiJub25lIn0.eyJzdWIiOiJwcml2YXRlIn0.sig\"}}");
    if(!strcmp(method,"quota.identifier")){identifiers++;return reply(out,"{\"ok\":true,\"result\":{\"identifier\":\"fixture-quota\"}}");}
    if(!strcmp(method,"quota.describe")){descriptions++;char *request=malloc(n+1);if(!request)return 1;memcpy(request,raw,n);request[n]=0;int metadata=strstr(request,"\"plugin\"")&&strstr(request,"\"Name\":\"Synthetic Wire\"");free(request);if(!metadata)return reply(out,"{\"ok\":false,\"error\":{\"code\":\"missing_metadata\",\"message\":\"quota description requires plugin metadata\"}}");return reply(out,"{\"ok\":true,\"result\":{\"supported_providers\":[\"kimi\"],\"display_name\":\"Synthetic Quota\"}}");}
    if(!strcmp(method,"quota.fetch"))return reply(out,"{\"ok\":true,\"result\":{\"subscription\":{\"plan\":\"Metadata alias\"}}}");
    if(!strcmp(method,"fixture.counts")){char result[128];snprintf(result,sizeof(result),"{\"ok\":true,\"result\":{\"identifiers\":%u,\"descriptions\":%u}}",identifiers,descriptions);return reply(out,result);}
    if(!strcmp(method,"plugin.quiesce")||!strcmp(method,"plugin.shutdown"))return reply(out,"{\"ok\":true,\"result\":{}}");
    return 1;
}
int cliproxy_plugin_init(const host_api *host,plugin_api *out){if(host->abi_version!=1)return 1;out->abi_version=1;out->call=call;out->free_buffer=release;out->shutdown=shutdown_plugin;return 0;}
"#;

fn compile_plugin(root: &Path, source_text: &str) {
    let plugins = root.join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    let source = root.join("wire.c");
    std::fs::write(&source, source_text).unwrap();
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg(&source)
        .arg("-o")
        .arg(plugins.join(format!("wire-v1.0.0.{}", std::env::consts::DLL_EXTENSION)))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn bulk_refresh_includes_cpa_grants_and_list_resolves_quota_plugins_once() {
    let root = tempfile::tempdir().unwrap();
    compile_plugin(root.path(), PLUGIN);
    for (name, value) in [
        (
            "snake.json",
            json!({"type":"codex","refresh_token":"synthetic-snake"}),
        ),
        (
            "camel.json",
            json!({"type":"claude","refreshToken":"synthetic-camel"}),
        ),
        (
            "siwc.json",
            json!({"type":"codex","siwc":{"refresh_token":"synthetic-siwc","client_id":"synthetic-client"}}),
        ),
        (
            "meta.json",
            json!({"type":"meta","dca_token":"synthetic-device"}),
        ),
        ("runtime.json", json!({"type":"fixture-runtime"})),
        ("alias.json", json!({"type":"kimi"})),
        ("entry.json", json!({"type":"fixture-entry"})),
        (
            "plain.json",
            json!({"type":"fixture-no-runtime","quota_probe":null}),
        ),
        (
            "disabled.json",
            json!({"type":"codex","refresh_token":"synthetic-disabled","disabled":true}),
        ),
        (
            "tos.json",
            json!({"type":"antigravity","refresh_token":"synthetic-tos","disabled_reason":"TOS_VIOLATION"}),
        ),
        (
            "rejected.json",
            json!({"type":"antigravity","refresh_token":"synthetic-rejected"}),
        ),
        (
            "changed-grant.json",
            json!({"type":"antigravity","refresh_token":"synthetic-replacement"}),
        ),
    ] {
        save(root.path(), name, value);
    }
    let (app, http) = open(root.path(), json!({
        "port":8317,"auth-dir":root.path().join("auth"),
        "antigravity":{"skip-refresh-on-tos-violation":true},
        "plugins":{"enabled":true,"dir":root.path().join("plugins"),"configs":{"wire":{"enabled":true}}}
    }), None).await;
    for (name, rejected) in [
        ("rejected.json", "synthetic-rejected"),
        ("changed-grant.json", "synthetic-old"),
    ] {
        let mut auth = (*app.scheduler.credential(name).unwrap()).clone();
        auth.attributes
            .insert("requires_sign_in".into(), "true".into());
        auth.attributes.insert(
            "rejected_outer_grant".into(),
            format!("{:x}", Sha256::digest(rejected.as_bytes())),
        );
        app.scheduler.register(Arc::new(auth)).unwrap();
    }
    let plugin = app.management_plugins().await.pop().unwrap().adapter;
    for path in [ROOT, "/v0/management/auth-files"] {
        let before: Value = serde_json::from_slice(
            &plugin
                .native
                .call(CancellationToken::new(), "fixture.counts", b"{}")
                .await
                .unwrap(),
        )
        .unwrap();
        let before = &before["result"];
        let (status, listing) = call(&http, "GET", path, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        for entry in listing["files"].as_array().unwrap() {
            if [
                "codex",
                "claude",
                "meta",
                "antigravity",
                "fixture-runtime",
                "fixture-entry",
                "kimi",
            ]
            .contains(&entry["provider"].as_str().unwrap())
            {
                assert_eq!(entry["supports_quota"], true, "{entry}");
                assert_eq!(entry["quota_provider"], entry["provider"]);
                if path == ROOT {
                    assert_eq!(entry["quota_plugin_id"], "wire");
                } else {
                    assert!(entry.get("quota_plugin_id").is_none());
                }
            } else {
                assert!(entry.get("supports_quota").is_none());
                if entry["name"] == "plain.json" {
                    assert!(entry.get("quota_probe").is_none());
                }
            }
        }
        let after: Value = serde_json::from_slice(
            &plugin
                .native
                .call(CancellationToken::new(), "fixture.counts", b"{}")
                .await
                .unwrap(),
        )
        .unwrap();
        let after = &after["result"];
        assert_eq!(
            after["identifiers"].as_u64().unwrap(),
            before["identifiers"].as_u64().unwrap() + 1
        );
        assert_eq!(
            after["descriptions"].as_u64().unwrap(),
            before["descriptions"].as_u64().unwrap() + 1
        );
    }
    let (status, plugins) = call(&http, "GET", "/v8/management/plugins", Value::Null).await;
    assert_eq!(status, StatusCode::OK, "{plugins}");
    let wire = plugins["plugins"]
        .as_array()
        .unwrap()
        .iter()
        .find(|plugin| plugin["id"] == "wire")
        .unwrap();
    assert_eq!(wire["oauth_provider"], "codex");
    assert_eq!(
        wire["oauth_providers"],
        json!([
            "codex",
            "claude",
            "meta",
            "antigravity",
            "fixture-runtime",
            "fixture-entry"
        ])
    );
    assert_eq!(
        wire["oauth_provider_entries"],
        json!([
            {"identifier":"fixture-runtime","name":"","logo":""},
            {"identifier":"fixture-entry","name":"","logo":""}
        ])
    );
    for (name, provider) in [
        ("alias.json", "kimi"),
        ("snake.json", "codex"),
        ("camel.json", "claude"),
        ("entry.json", "fixture-entry"),
    ] {
        let auth = app.scheduler.credential(name).unwrap();
        let (status, quota) = call(
            &http,
            "POST",
            "/v0/management/quota/fetch",
            json!({"auth_index":auth.auth_index,"provider":provider}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{quota}");
        assert_eq!(quota["subscription"]["plan"], "Metadata alias");
    }
    let (status, result) = call(
        &http,
        "POST",
        &format!("{ROOT}/refresh"),
        json!({"all":true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    let results = result["results"].as_array().unwrap();
    let ids = results
        .iter()
        .map(|entry| entry["id"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        [
            "camel.json",
            "changed-grant.json",
            "entry.json",
            "meta.json",
            "runtime.json",
            "siwc.json",
            "snake.json"
        ]
    );
    assert!(results.iter().all(|entry| entry["success"] == false));
    assert!(results.iter().all(|entry| {
        entry["error"]
            .as_str()
            .unwrap()
            .contains("synthetic refresh rejected")
    }));
    for secret in [
        "private-access-secret",
        "example.invalid",
        "private-state",
        "private-bearer",
        "eyJhbGci",
    ] {
        assert!(
            !result.to_string().contains(secret),
            "refresh response leaked {secret}"
        );
    }
    let (status, result) = call(
        &http,
        "PATCH",
        "/v0/management/plugins/wire/enabled",
        json!({"enabled":false}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{result}");
    app.reload().await.unwrap();
    let (status, listing) = call(&http, "GET", ROOT, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        listing["files"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry.get("supports_quota").is_none())
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn refresh_lifecycle_survives_nonsecret_management_patch_and_resets_on_new_grant() {
    for succeeds in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let refreshed = json!({"ok":true,"result":{"Auth":{"StorageJSON":base64::engine::general_purpose::STANDARD.encode(serde_json::to_vec(&json!({"type":"antigravity","access_token":"rotated-access","refresh_token":"rotated-refresh"})).unwrap())}}});
        let result = if succeeds {
            refreshed
        } else {
            json!({"ok":false,"error":{"code":"invalid_grant","http_status":401,"message":"invalid_grant"}})
        };
        let source = PLUGIN
            .lines()
            .map(|line| {
                if line.contains("if(!strcmp(method,\"auth.refresh\"))") {
                    format!(
                        "    if(!strcmp(method,\"auth.refresh\"))return reply(out,{});",
                        serde_json::to_string(&result.to_string()).unwrap()
                    )
                } else {
                    line.to_owned()
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        compile_plugin(root.path(), &source);
        save(
            root.path(),
            "selected.json",
            json!({"type":"antigravity","access_token":"old-access","refresh_token":"old-refresh"}),
        );
        let (app, http) = open(root.path(), json!({
            "port":8317,"auth-dir":root.path().join("auth"),
            "plugins":{"enabled":true,"dir":root.path().join("plugins"),"configs":{"wire":{"enabled":true}}}
        }), None).await;
        let (status, result) = call(
            &http,
            "POST",
            &format!("{ROOT}/refresh"),
            json!({"all":true}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert_eq!(result["results"][0]["success"], succeeds, "{result}");
        if succeeds {
            let auth = app.scheduler.credential("selected.json").unwrap();
            let (status, result) = call(
                &http,
                "POST",
                &format!("{ROOT}/refresh"),
                json!({"name":"selected.json","auth_index":format!(" {} ",auth.auth_index)}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{result}");
            let entry = &result["auth"];
            assert_eq!(entry["quota_plugin_id"], "wire");
            assert_eq!(entry["quota_provider"], "antigravity");
            assert_eq!(entry["supports_quota"], true);
            assert!(entry.get("cooldowns").is_none());
        }
        let before = app.scheduler.credential("selected.json").unwrap();
        assert_eq!(
            before.attributes["requires_sign_in"],
            (!succeeds).to_string()
        );
        assert_eq!(before.attributes["renewal_verified"], succeeds.to_string());
        let (status, result) = call(
            &http,
            "PATCH",
            &format!("{ROOT}/fields"),
            json!({"name":"selected.json","note":"nonsecret operator note"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{result}");
        let current = app.scheduler.credential("selected.json").unwrap();
        assert_eq!(current.credential_version, before.credential_version);
        assert_eq!(current.registration_epoch, before.registration_epoch);
        assert!(current.generation > before.generation);
        assert_eq!(current.adopted_at, before.adopted_at);
        for key in [
            "requires_sign_in",
            "rejected_outer_grant",
            "rejected_siwc_grant",
            "renewal_verified",
            "last_renewal_verified_at",
            "refresh_error_code",
        ] {
            assert_eq!(
                current.attributes.get(key),
                before.attributes.get(key),
                "lost {key}"
            );
        }
        assert!(current.pool_generation > before.pool_generation);
        assert!(current.refresh_outcome.is_none());
        assert_eq!(
            app.coordinator.management_refresh_eligible(&current),
            succeeds
        );
        let (status, listing) = call(&http, "GET", ROOT, Value::Null).await;
        assert_eq!(status, StatusCode::OK, "{listing}");
        let selected = listing["files"]
            .as_array()
            .unwrap()
            .iter()
            .find(|auth| auth["id"] == "selected.json")
            .unwrap();
        assert_eq!(selected["requires_sign_in"], !succeeds);
        assert_eq!(selected["renewal_verified"], succeeds);
        assert_eq!(selected["note"], "nonsecret operator note");
        assert!(selected.get("refresh_outcome").is_none());
        assert!(selected.get("pool_generation").is_none());
        if !succeeds {
            assert_eq!(selected["next_action"], "sign_in");
            assert_eq!(selected["refresh_error"]["code"], "invalid_grant");
            assert_eq!(selected["renewal_event"]["auth_id"], "selected.json");
            assert_eq!(
                selected["renewal_event"]["type"],
                "renewal_sign_in_required"
            );
            chrono::DateTime::parse_from_rfc3339(
                selected["renewal_event"]["occurred_at"].as_str().unwrap(),
            )
            .unwrap();
            save(
                root.path(),
                "selected.json",
                json!({"type":"antigravity","access_token":"operator-access","refresh_token":"old-refresh"}),
            );
            app.reload().await.unwrap();
            let retained = app.scheduler.credential("selected.json").unwrap();
            assert_eq!(retained.attributes["requires_sign_in"], "true");
            assert_eq!(retained.attributes["renewal_verified"], "false");
            assert_eq!(
                retained.attributes["refresh_error_code"],
                before.attributes["refresh_error_code"]
            );
            assert_eq!(
                retained.attributes["rejected_outer_grant"],
                before.attributes["rejected_outer_grant"]
            );
            assert_eq!(
                app.coordinator.management_refresh_eligible(&retained),
                false
            );
            let (status, listing) = call(&http, "GET", ROOT, Value::Null).await;
            assert_eq!(status, StatusCode::OK);
            let selected = listing["files"]
                .as_array()
                .unwrap()
                .iter()
                .find(|auth| auth["id"] == "selected.json")
                .unwrap();
            assert_eq!(selected["requires_sign_in"], true);
            assert_eq!(selected["renewal_verified"], false);
        }
        let current = app.scheduler.credential("selected.json").unwrap();
        let replaced_at = chrono::Utc::now();
        save(
            root.path(),
            "selected.json",
            json!({"type":"antigravity","access_token":"operator-access","refresh_token":"operator-refresh"}),
        );
        app.reload().await.unwrap();
        let replacement = app.scheduler.credential("selected.json").unwrap();
        assert_eq!(
            replacement.credential_version,
            current.credential_version + 1
        );
        assert_eq!(replacement.registration_epoch, current.registration_epoch);
        assert!(replacement.adopted_at.unwrap() >= replaced_at);
        assert!(replacement.generation > current.generation);
        assert!(replacement.pool_generation > current.pool_generation);
        for key in [
            "requires_sign_in",
            "rejected_outer_grant",
            "rejected_siwc_grant",
            "renewal_verified",
            "last_renewal_verified_at",
            "refresh_error_code",
        ] {
            assert!(
                !replacement.attributes.contains_key(key),
                "retained {key} across grant replacement"
            );
        }
        assert!(app.coordinator.management_refresh_eligible(&replacement));
        app.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn verification_survives_policy_edits_but_rejects_new_grants_and_disable() {
    let root = tempfile::tempdir().unwrap();
    compile_plugin(
        root.path(),
        &include_str!("fixtures/compat/legacy_read_operations/native.c")
            .replace("WorkBuddy", "openai-compatible-wire")
            .replace("plugin-static-model", "probe-model")
            .replace(" return 1;", r#" if(!strcmp(method,"model.for_auth"))return reply(out,"{\"ok\":true,\"result\":{\"Models\":[{\"id\":\"probe-model\"}]}}"); return 1;"#),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (entered, mut received) = tokio::sync::mpsc::channel(1);
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let gate = release.clone();
    let peer = Router::new().route("/chat/completions", post(move || {
        let entered = entered.clone();
        let gate = gate.clone();
        async move {
            entered.send(()).await.unwrap();
            gate.acquire().await.unwrap().forget();
            http::Response::builder().header("content-type", "text/event-stream").body(Body::from(concat!(
                "data: {\"id\":\"probe\",\"object\":\"chat.completion.chunk\",\"model\":\"probe-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"pong\"},\"finish_reason\":null}]}\n\n",
                "data: {\"id\":\"probe\",\"object\":\"chat.completion.chunk\",\"model\":\"probe-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n",
                "data: [DONE]\n\n"
            ))).unwrap()
        }
    }));
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, peer)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    save(
        root.path(),
        "probe.json",
        json!({"type":"openai-compatible-wire","base_url":endpoint,"api_key":"old-key","models":["probe-model"]}),
    );
    let (app, http) = open(
        root.path(),
        json!({"port":8317,"auth-dir":root.path().join("auth"),"request-retry":0,"plugins":{"enabled":true,"dir":root.path().join("plugins"),"configs":{"wire":{"enabled":true}}}}),
        None,
    )
    .await;
    for mode in 0u8..3 {
        let held = app
            .scheduler
            .acquire(
                &SelectionRequest {
                    provider: "openai-compatible-wire".into(),
                    model: "probe-model".into(),
                    pinned: Some("probe.json".into()),
                    ..Default::default()
                },
                Instant::now(),
            )
            .unwrap();
        let http_probe = http.clone();
        let mut probe = tokio::spawn(async move {
            call(
                &http_probe,
                "POST",
                &format!("{ROOT}/verify"),
                json!({"name":"probe.json","model":"probe-model"}),
            )
            .await
        });
        tokio::select! {
            result = &mut probe => panic!("verification did not reach the loopback peer: {result:?}"),
            entered = received.recv() => assert!(entered.is_some()),
        }
        let before = app.scheduler.credential("probe.json").unwrap();
        if mode == 0 {
            let (status, body) = call(
                &http,
                "PATCH",
                &format!("{ROOT}/fields"),
                json!({"name":"probe.json","note":"edited during verification","priority":7}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let edited = app.scheduler.credential("probe.json").unwrap();
            assert_eq!(edited.credential_version, before.credential_version);
            assert_eq!(edited.registration_epoch, before.registration_epoch);
            assert!(edited.generation > before.generation);
            assert!(edited.pool_generation > before.pool_generation);
        } else if mode == 1 {
            let (status, body) = call(
                &http,
                "PATCH",
                &format!("{ROOT}/fields"),
                json!({"name":"probe.json","api_key":"replacement-key"}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            let replaced = app.scheduler.credential("probe.json").unwrap();
            assert_eq!(replaced.credential_version, before.credential_version + 1);
            assert_eq!(replaced.registration_epoch, before.registration_epoch);
            assert!(replaced.generation > before.generation);
            assert!(replaced.pool_generation > before.pool_generation);
            assert!(!replaced.attributes.contains_key("inference_verified"));
        }
        if mode == 2 {
            let auth = app.scheduler.credential("probe.json").unwrap();
            let (status, body) = call(
                &http,
                "PATCH",
                &format!("{ROOT}/status"),
                json!({"Name":" probe.json ","Auth_Index":format!(" {} ",auth.auth_index),"Disabled":true}),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{body}");
        }
        release.add_permits(1);
        let (status, result) = probe.await.unwrap();
        assert_eq!(
            result["recovery_stage"],
            result["credential"]["recovery_stage"]
        );
        assert_eq!(
            result["renewal_state"],
            result["credential"]["renewal_state"]
        );
        if mode == 1 {
            assert_eq!(status, StatusCode::CONFLICT, "{result}");
            assert_eq!(result["verified"], false);
            let current = app.scheduler.credential("probe.json").unwrap();
            assert_eq!(current.metadata["api_key"], "replacement-key");
            assert!(!current.attributes.contains_key("inference_verified"));
        } else if mode == 2 {
            assert_eq!(status, StatusCode::CONFLICT, "{result}");
            assert_eq!(result["verified"], false);
            assert_eq!(result["credential"]["disabled"], true);
            assert_eq!(
                result["quota_blocked"],
                result["credential"]["quota_blocked"]
            );
        } else {
            assert_eq!(status, StatusCode::OK, "{result}");
            assert_eq!(result["verified"], true);
            assert_eq!(result["inference_verified"], true);
            assert_eq!(result["recovery_stage"], "inference_verified");
            let current = app.scheduler.credential("probe.json").unwrap();
            assert_eq!(current.credential_version, before.credential_version);
            assert_eq!(current.attributes["note"], "edited during verification");
            assert_eq!(current.priority, 7);
            assert_eq!(current.attributes["inference_verified"], "true");
            chrono::DateTime::parse_from_rfc3339(
                result["credential"]["last_inference_verified_at"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap();
        }
        let now = Instant::now();
        let wall = chrono::Utc::now();
        let successes = app
            .scheduler
            .auth_observation("probe.json", now, wall)
            .unwrap()
            .success;
        app.scheduler.complete(
            held,
            AttemptOutcome {
                success: true,
                status: Some(200),
                ..Default::default()
            },
        );
        assert_eq!(
            app.scheduler
                .auth_observation("probe.json", now, wall)
                .unwrap()
                .success,
            successes + if mode == 1 { 0 } else { 1 },
            "only a changed grant may fence a retained lease"
        );
    }
    app.shutdown().await.unwrap();
    stop.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn reload_fences_siwc_grants_and_modes_but_not_equivalent_policy_metadata() {
    let root = tempfile::tempdir().unwrap();
    compile_plugin(
        root.path(),
        &include_str!("fixtures/compat/legacy_read_operations/native.c")
            .replace("WorkBuddy", "openai-compatible-wire")
            .replace("plugin-static-model", "probe-model")
            .replace(" return 1;", r#" if(!strcmp(method,"model.for_auth"))return reply(out,"{\"ok\":true,\"result\":{\"Models\":[{\"id\":\"probe-model\"}]}}"); return 1;"#),
    );
    let original = json!({
        "type":"openai-compatible-wire", "access_token":"outer-access",
        "refresh_token":"outer-refresh", "use_siwc":true, "models":["probe-model"],
        "siwc":{"access_token":"nested-access","refresh_token":"nested-refresh","id_token":"nested-id","client_id":"client","device_id":"device"}
    });
    save(root.path(), "selected.json", original.clone());
    let (app, http) = open(
        root.path(),
        json!({"port":8317,"auth-dir":root.path().join("auth"),"request-retry":0,"plugins":{"enabled":true,"dir":root.path().join("plugins"),"configs":{"wire":{"enabled":true}}}}),
        None,
    )
    .await;
    for (field, value, superseded) in [
        ("use_siwc", json!("true"), false),
        ("use_siwc", json!(1), false),
        ("use_siwc", json!(false), true),
        ("use_siwc", Value::Null, true),
        ("siwc.access_token", json!(" nested-access "), false),
        ("siwc.device_id", json!("new-device"), false),
        ("siwc.access_token", json!("new-access"), true),
        ("siwc.refresh_token", json!("new-refresh"), true),
        ("siwc.id_token", json!("new-id"), true),
        ("siwc.client_id", json!("new-client"), true),
        ("access_token", json!("new-outer-access"), true),
        ("refresh_token", json!("new-outer-refresh"), true),
    ] {
        save(root.path(), "selected.json", original.clone());
        app.reload().await.unwrap();
        let before = app.scheduler.credential("selected.json").unwrap();
        let held = app
            .scheduler
            .acquire(
                &SelectionRequest {
                    provider: before.provider.clone(),
                    model: "probe-model".into(),
                    pinned: Some(before.id.clone()),
                    ..Default::default()
                },
                Instant::now(),
            )
            .unwrap();
        let mut patch = json!({"name":"selected.json"});
        patch[field] = value;
        let (status, body) = call(&http, "PATCH", &format!("{ROOT}/fields"), patch).await;
        assert_eq!(status, StatusCode::OK, "{field}: {body}");
        let current = app.scheduler.credential("selected.json").unwrap();
        assert_eq!(current.registration_epoch, before.registration_epoch);
        assert_eq!(
            current.credential_version,
            before.credential_version + u64::from(superseded),
            "{field}"
        );
        assert!(current.generation > before.generation, "{field}");
        assert!(current.pool_generation > before.pool_generation, "{field}");
        let now = Instant::now();
        let wall = chrono::Utc::now();
        let successes = app
            .scheduler
            .auth_observation("selected.json", now, wall)
            .unwrap()
            .success;
        app.scheduler.complete(
            held,
            AttemptOutcome {
                success: true,
                status: Some(200),
                ..Default::default()
            },
        );
        assert_eq!(
            app.scheduler
                .auth_observation("selected.json", now, wall)
                .unwrap()
                .success,
            successes + i64::from(!superseded),
            "{field}"
        );
    }
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn delete_all_reports_selected_object_authority_failure_and_keeps_credential() {
    let root = tempfile::tempdir().unwrap();
    let bytes = Config::prepare_upload(b"port: 8317\n").unwrap();
    let credential = json!({"type":"claude","access_token":"synthetic-object-access"}).to_string();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let peer = Router::new().fallback(move |request: Request<Body>| {
        let bytes = bytes.clone();
        let credential = credential.clone();
        async move {
            let path = request.uri().path();
            let mut response = http::Response::builder().header("etag", "\"fixture\"");
            let body = match (request.method().as_str(), path) {
                ("HEAD", "/bucket") | ("HEAD", "/bucket/") => Body::empty(),
                ("GET", "/bucket/selected/config/config.yaml") => Body::from(bytes),
                ("GET", "/bucket/selected/auths/selected.json") => Body::from(credential),
                ("GET", "/bucket") | ("GET", "/bucket/") => Body::from(concat!(
                    "<?xml version=\"1.0\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>bucket</Name><Prefix>selected/auths/</Prefix><KeyCount>1</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>",
                    "<Contents><Key>selected/auths/selected.json</Key><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>fixture</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass></Contents></ListBucketResult>"
                )),
                ("DELETE", "/bucket/selected/auths/selected.json") => {
                    response = response.status(StatusCode::SERVICE_UNAVAILABLE);
                    Body::from("synthetic authority rejection")
                }
                _ => panic!("unexpected selected authority operation: {} {}", request.method(), request.uri()),
            };
            response.body(body).unwrap()
        }
    });
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, peer)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    let mirror = root.path().join("mirror");
    let (app, http) = open(
        root.path(),
        json!({"port":8317}),
        Some(BackendConfig::S3 {
            endpoint,
            bucket: "bucket".into(),
            access_key: "fixture".into(),
            secret_key: "fixture-secret".into(),
            region: "us-east-1".into(),
            prefix: "selected".into(),
            local_path: mirror.clone(),
            path_style: true,
        }),
    )
    .await;
    let (status, result) = call(&http, "DELETE", &format!("{ROOT}?all=true"), Value::Null).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{result}");
    assert!(result["error"].is_string(), "{result}");
    assert!(mirror.join("auths/selected.json").is_file());
    assert!(app.scheduler.credential("selected.json").is_some());
    app.shutdown().await.unwrap();
    stop.cancel();
    server.await.unwrap();
}
