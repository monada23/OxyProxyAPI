//! Native HTTP consumers of the pinned Alpha Search contract; no supplier traffic.
use axum::{Router, body::{Body, to_bytes}, response::Response, routing::any};
use bytes::Bytes;
use http::{HeaderMap, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, coordinator::Coordinator},
    http::public::{search::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    providers::{ProviderExecutor, codex::CodexProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::{Scheduler, SchedulerConfig},
    store::{CredentialInfo, Inventory, KeyPatch, ProviderInfo, Store},
    transport::Transport,
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::{Arc, RwLock}};
use tokio::sync::mpsc;
use tower::ServiceExt;

struct Wire { path: String, headers: HeaderMap, body: Bytes }
struct Fixture {
    directory: tempfile::TempDir,
    state: Arc<PublicState>,
    app: Router,
    received: mpsc::UnboundedReceiver<Wire>,
    server: tokio::task::JoinHandle<()>,
    key: i64,
}
impl Drop for Fixture {
    fn drop(&mut self) { self.server.abort(); }
}
impl Fixture {
    async fn new() -> Self {
        let (send, received) = mpsc::unbounded_channel();
        let upstream = Router::new().fallback(any(move |request: Request<Body>| {
            let send = send.clone();
            async move {
                let path = request.uri().path().to_owned();
                let headers = request.headers().clone();
                let body = to_bytes(request.into_body(), 17 << 20).await.unwrap();
                let fail = serde_json::from_slice::<Value>(&body).ok().is_some_and(|v| v["query"] == "fail");
                send.send(Wire { path, headers, body }).unwrap();
                Response::builder()
                    .status(if fail { StatusCode::TOO_MANY_REQUESTS } else { StatusCode::OK })
                    .header("content-type", "application/search+json")
                    .header("retry-after", "19")
                    .header("x-private-upstream", "secret")
                    .body(Body::from(if fail { "{\"error\":\"quota\"}" } else { "{\"results\":[]}" }))
                    .unwrap()
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap(); });
        let directory = tempfile::tempdir().unwrap();
        let config = Arc::new(Config::parse_yaml(b"port: 0\napi-keys: [client-secret]\n").unwrap());
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
        let registry = Arc::new(ModelRegistry::default());
        for (id, opt_in, priority) in [("ordinary", false, 100), ("one", true, 0), ("two", true, 0)] {
            scheduler.register(Arc::new(CredentialSnapshot {
                id: id.into(), provider: "codex".into(), prefix: "vendor".into(),
                status: "active".into(), proxy_url: "direct".into(), capacity: 8, priority,
                models: vec![Arc::from("sol-alias")].into(),
                attributes: BTreeMap::from([
                    ("api_key".into(), format!("upstream-{id}")),
                    ("base_url".into(), base.clone()),
                    ("codex_alpha_search".into(), opt_in.to_string()),
                ]),
                metadata: BTreeMap::from([
                    ("models".into(), json!([{"name":"gpt-6.1-sol","alias":"sol-alias"}])),
                    ("account_id".into(), json!(format!("account-{id}"))),
                ]),
                ..Default::default()
            })).unwrap();
            registry.register(id.into(), "codex".into(), vec![Arc::new(ModelInfo { id: "sol-alias".into(), ..Default::default() })].into());
        }
        let store = Store::open(directory.path().join("ledger.sqlite3")).unwrap();
        store.upsert_config_keys(vec![("client-secret".into(), None)], chrono::Utc::now().timestamp()).await.unwrap();
        store.set_inventory(Inventory {
            providers: vec![ProviderInfo { provider_id: "codex".into(), display_name: "Codex".into() }],
            credentials: scheduler.credentials().iter().map(|c| CredentialInfo {
                credential_id: c.id.to_string(), provider_id: "codex".into(), name: c.id.to_string(), auth_index: c.id.to_string(),
            }).collect(),
        }).await.unwrap();
        let key = store.keys(None, 100).await.unwrap()[0].id;
        // A finite key with no prices must still be able to issue this non-generation control.
        store.patch_key(key, KeyPatch { quota_usd: Some("0.00000001".into()), ..Default::default() }, chrono::Utc::now().timestamp()).await.unwrap();
        let coordinator = Arc::new(Coordinator::new(config.clone(), scheduler, registry, Some(store), Arc::new(RuntimeTasks::default())));
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        coordinator.register_executor("codex".into(), Arc::new(ProviderExecutor::Codex(CodexProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()), None, None, Arc::new(json!({})), catalogs.clone(), None,
        ))));
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: false, commercial_mode: false, error_logs_max_files: 0, logs_max_total_size_mb: 0,
            directory: directory.path().join("logs"), version: "fixture".into(),
        }));
        let state = Arc::new(PublicState { coordinator, logger, config: Arc::new(RwLock::new(config)), catalogs,
            home: None, plugins: Arc::new(RwLock::new(Arc::from([]))),
        });
        Self { app: routes(state.clone()), directory, state, received, server, key }
    }
    async fn call(&self, path: &str, body: impl Into<Body>) -> Response {
        tokio::time::timeout(std::time::Duration::from_secs(5), self.app.clone().oneshot(
            Request::post(path)
                .header("authorization", "Bearer client-secret")
                .header("cookie", "downstream=private")
                .header("content-type", "application/json")
                .header("version", " 1.2.3 ")
                .header("user-agent", "codex_cli_rs/1.2.3")
                .header("session_id", "wire-session")
                .header("x-client-request-id", "client-trace")
                .header("x-session-id", "selection-only")
                .header("x-extra-secret", "do-not-forward")
                .body(body.into()).unwrap(),
        )).await.unwrap().unwrap()
    }
    async fn wire(&mut self) -> Wire {
        tokio::time::timeout(std::time::Duration::from_secs(3), self.received.recv()).await.unwrap().unwrap()
    }
    fn no_generation_ledger(&self) {
        let db = rusqlite::Connection::open(self.directory.path().join("ledger.sqlite3")).unwrap();
        for table in ["admissions", "attempts", "usage_parts"] {
            let count: i64 = db.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row.get(0)).unwrap();
            assert_eq!(count, 0, "control must not create {table}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_aliases_forward_native_codex_sanitized_model_and_allowlisted_headers() {
    let mut f = Fixture::new().await;
    for path in ["/v1/alpha/search", "/backend-api/codex/alpha/search"] {
        let response = f.call(path, r#"{"id":"body-session","model":"vendor/sol-alias","commands":{"search_query":[{"q":"OpenAI"}]},"prompt_cache_key":"cache","prompt_cache_retention":"24h","opaque":1.2300}"#).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], "application/search+json");
        assert!(!response.headers().contains_key("x-private-upstream"));
        assert!(!response.headers().contains_key("retry-after"));
        assert_eq!(to_bytes(response.into_body(), 1 << 20).await.unwrap(), "{\"results\":[]}");
        let wire = f.wire().await;
        assert_eq!(wire.path, "/v1/alpha/search");
        assert!(matches!(wire.headers["authorization"].to_str().unwrap(), "Bearer upstream-one" | "Bearer upstream-two"));
        assert_ne!(wire.headers["authorization"], "Bearer upstream-ordinary", "non-opted-in higher-priority API key must be filtered");
        assert_eq!(wire.headers["originator"], "codex_cli_rs");
        assert_eq!(wire.headers["version"], "1.2.3");
        assert_eq!(wire.headers["session_id"], "wire-session");
        assert_eq!(wire.headers["x-client-request-id"], "client-trace");
        assert_eq!(wire.headers["accept"], "application/json");
        for secret in ["cookie", "x-session-id", "x-extra-secret", "prompt_cache_key"] {
            assert!(!wire.headers.contains_key(secret));
        }
        let value: Value = serde_json::from_slice(&wire.body).unwrap();
        assert_eq!(value["model"], "gpt-6.1-sol");
        assert_eq!(value["id"], "body-session");
        assert_eq!(value["commands"]["search_query"][0]["q"], "OpenAI");
        assert!(value.get("prompt_cache_key").is_none());
        assert!(value.get("prompt_cache_retention").is_none());
        assert!(std::str::from_utf8(&wire.body).unwrap().contains("1.2300"));
    }
    f.state.coordinator.tasks.join().await.unwrap();
    f.no_generation_ledger();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn search_rechecks_key_scope_and_preserves_no_model_and_upstream_errors() {
    let mut f = Fixture::new().await;
    let store = f.state.coordinator.store.as_ref().unwrap().clone();
    let group = store.create_credential_group("search".into(), vec!["one".into()]).await.unwrap();
    store.patch_key(f.key, KeyPatch { credential_group_id: Some(Some(group.id)), ..Default::default() }, chrono::Utc::now().timestamp()).await.unwrap();
    for (credential, path, body) in [
        ("one", "/v1/alpha/search", r#"{"query":"missing model is allowed"}"#),
        ("two", "/backend-api/codex/alpha/search", r#"{"query":"fail","model":"vendor/sol-alias"}"#),
    ] {
        store.patch_credential_group(group.id, None, Some(vec![credential.into()])).await.unwrap();
        let response = f.call(path, body).await;
        assert_eq!(response.status(), if credential == "one" { StatusCode::OK } else { StatusCode::TOO_MANY_REQUESTS });
        assert_eq!(response.headers()["content-type"], "application/search+json");
        assert!(!response.headers().contains_key("retry-after"));
        let response_body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        if credential == "two" { assert_eq!(response_body, "{\"error\":\"quota\"}"); }
        let wire = f.wire().await;
        assert_eq!(wire.headers["authorization"].to_str().unwrap(), format!("Bearer upstream-{credential}"));
        if credential == "one" { assert!(serde_json::from_slice::<Value>(&wire.body).unwrap().get("model").is_none()); }
    }
    store.patch_credential_group(group.id, None, Some(vec!["ordinary".into()])).await.unwrap();
    let response = f.call("/v1/alpha/search", r#"{"query":"blocked"}"#).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(f.received.try_recv().is_err());
    store.patch_key(f.key, KeyPatch { status: Some("disabled".into()), ..Default::default() }, chrono::Utc::now().timestamp()).await.unwrap();
    let response = f.call("/v1/alpha/search", r#"{"query":"blocked"}"#).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert!(f.received.try_recv().is_err());
    f.state.coordinator.tasks.join().await.unwrap();
    f.no_generation_ledger();
}
