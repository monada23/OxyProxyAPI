use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::ConnectInfo,
    response::IntoResponse,
    routing::post,
};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, Request, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::{finish_router, router},
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use std::{
    net::SocketAddr,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};
use tower::ServiceExt;

const MANAGEMENT: &str = "quota-management-secret";
const PROVIDER: &str = "openai-compatible-quota-fixture";
const CONFIG_KEY: &str = "configured-client-secret";
const UPSTREAM_KEY: &str = "quota-upstream-secret";
const PREFIX: &str = "/v8/management/oxyproxy";

#[derive(Debug)]
struct UpstreamCall {
    headers: HeaderMap,
    body: Value,
    release: oneshot::Sender<()>,
}

struct Fixture {
    directory: tempfile::TempDir,
    base: String,
    app: Arc<Application>,
    router: Router,
    calls: mpsc::UnboundedReceiver<UpstreamCall>,
    count: Arc<AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
}

impl Fixture {
    async fn new(configured_key: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let (sender, calls) = mpsc::unbounded_channel();
        let count = Arc::new(AtomicUsize::new(0));
        let observed = count.clone();
        let upstream = Router::new().route(
            "/chat/completions",
            post(move |headers: HeaderMap, Json(body): Json<Value>| {
                let sender = sender.clone();
                let count = observed.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    let (release, held) = oneshot::channel();
                    let streaming = body["stream"] == true;
                    let hold = body["messages"][0]["content"] == "hold";
                    sender.send(UpstreamCall { headers, body, release }).unwrap();
                    if streaming {
                        let first = Bytes::from_static(b"data: {\"id\":\"accepted\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"accepted-content\"},\"finish_reason\":null}]}\n\n");
                        let chunks = stream::once(async move { Ok::<_, std::io::Error>(first) })
                            .chain(stream::once(async move {
                                held.await.unwrap();
                                Ok::<_, std::io::Error>(Bytes::from(format!(
                                    "data: {}\n\ndata: [DONE]\n\n",
                                    json!({"id":"accepted","model":"m","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":canonical_usage()})
                                )))
                            }));
                        ([("content-type", "text/event-stream")], Body::from_stream(chunks))
                            .into_response()
                    } else {
                        if hold {
                            held.await.unwrap();
                        }
                        Json(json!({
                            "id":"quota-response", "object":"chat.completion", "model":"m",
                            "choices":[{"index":0,"message":{"role":"assistant","content":"quota-ok"},"finish_reason":"stop"}],
                            "usage":canonical_usage()
                        }))
                        .into_response()
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
        write_config(directory.path(), &base, configured_key);
        let (app, router) = open(directory.path()).await;
        Self { directory, base, app, router, calls, count, server }
    }

    async fn price(&self) {
        let price = management(&self.router, "POST", "/prices", Some(json!({
            "provider_id":PROVIDER,"upstream_model":"m","service_tier":"","operation":"generate",
            "mode":"local","token_rates":{
                "input_uncached":"1","input_cache_read":"0.1","input_cache_write":"0",
                "output_non_reasoning":"2","output_reasoning":"0","unclassified":"0"
            }
        })), StatusCode::CREATED).await;
        assert_eq!(price["provider_id"], PROVIDER);
        assert_eq!(price["revision"], 1);
    }

    async fn key(&self, name: &str, cap: &str, grouped: bool) -> Value {
        let mut body = json!({"name":name,"quota_usd":cap});
        if grouped {
            let group = management(&self.router, "POST", "/provider-groups", Some(json!({
                "name":format!("{name}-providers"),"provider_ids":[PROVIDER]
            })), StatusCode::CREATED).await;
            let credentials = management(&self.router, "GET", "/credentials", None, StatusCode::OK).await;
            let credential = credentials["items"].as_array().unwrap().iter()
                .find(|item| item["provider_id"] == PROVIDER).unwrap();
            let credential_group = management(&self.router, "POST", "/credential-groups", Some(json!({
                "name":format!("{name}-credentials"),"credential_ids":[credential["credential_id"]]
            })), StatusCode::CREATED).await;
            body["provider_group_id"] = group["id"].clone();
            body["credential_group_id"] = credential_group["id"].clone();
        }
        let key = management(&self.router, "POST", "/client-keys", Some(body), StatusCode::CREATED).await;
        assert_eq!(key["source"], "managed");
        assert_eq!(key["status"], "active");
        key
    }

    async fn next_call(&mut self) -> UpstreamCall {
        let call = tokio::time::timeout(Duration::from_secs(5), self.calls.recv())
            .await.unwrap().unwrap();
        assert_eq!(call.headers["authorization"], format!("Bearer {UPSTREAM_KEY}"));
        assert_eq!(call.body["model"], "m");
        call
    }

    async fn settled(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.app.tasks.join())
            .await.unwrap().unwrap();
    }

    async fn reopen(&mut self, configured_key: bool) {
        self.app.shutdown().await.unwrap();
        write_config(self.directory.path(), &self.base, configured_key);
        (self.app, self.router) = open(self.directory.path()).await;
    }

    async fn close(self) {
        self.app.shutdown().await.unwrap();
        self.server.abort();
    }
}

fn canonical_usage() -> Value {
    json!({"prompt_tokens":120,"prompt_tokens_details":{"cached_tokens":20},"completion_tokens":40,"total_tokens":160})
}

fn write_config(directory: &Path, base: &str, configured_key: bool) {
    let config = json!({
        "port":8317,"auth-dir":directory.join("auth"),
        "api-keys":if configured_key { vec![CONFIG_KEY] } else { vec![] },
        "remote-management":{"disable-control-panel":true},
        "openai-compatibility":[{
            "name":"quota-fixture","base-url":base,
            "api-key-entries":[{"api-key":UPSTREAM_KEY,"proxy-url":"direct"}],
            "models":[{"name":"m","alias":"m"}]
        }]
    });
    std::fs::write(directory.join("config.yaml"), serde_json::to_vec(&config).unwrap()).unwrap();
}

async fn open(directory: &Path) -> (Arc<Application>, Router) {
    let path = directory.join("config.yaml");
    let app = Application::open(
        Config::parse_yaml(&std::fs::read(&path).unwrap()).unwrap(),
        BackendConfig::Local { auth_dir: directory.join("auth"), config_path: path },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.join("logs")),
            ..Default::default()
        },
    ).await.unwrap();
    let redis = Arc::new(RedisOutput::new(
        app.config.clone(), ManagementAuth::new(ManagementAuthConfig::default()), UsageOutput::default(),
    ));
    let routes = router(app.clone(), redis, None, Some(MANAGEMENT.into())).await.unwrap();
    let routes = finish_router(routes, app.config.clone(), false);
    (app, routes)
}

async fn request(router: &Router, method: &str, path: &str, secret: &str, body: Option<Value>) -> axum::response::Response {
    let mut request = Request::builder().method(method).uri(path)
        .header("authorization", format!("Bearer {secret}"))
        .header("content-type", "application/json")
        .body(body.map_or_else(Body::empty, |value| Body::from(serde_json::to_vec(&value).unwrap())))
        .unwrap();
    request.extensions_mut().insert(ConnectInfo("127.0.0.1:33221".parse::<SocketAddr>().unwrap()));
    router.clone().oneshot(request).await.unwrap()
}

async fn json_response(response: axum::response::Response, status: StatusCode) -> Value {
    let actual = response.status();
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(actual, status, "{}", String::from_utf8_lossy(&bytes));
    serde_json::from_slice(&bytes).unwrap()
}

async fn management(router: &Router, method: &str, path: &str, body: Option<Value>, status: StatusCode) -> Value {
    let response = request(router, method, &format!("{PREFIX}{path}"), MANAGEMENT, body).await;
    let server_id = response.headers()["x-cpa-server-id"].to_str().unwrap();
    uuid::Uuid::parse_str(server_id).unwrap();
    assert_eq!(response.headers()["access-control-allow-origin"], "*");
    assert!(response.headers()["access-control-expose-headers"].to_str().unwrap().contains("X-CPA-SERVER-ID"));
    json_response(response, status).await
}

async fn chat(router: &Router, secret: &str, mode: &str, stream: bool) -> axum::response::Response {
    request(router, "POST", "/v1/chat/completions", secret, Some(json!({
        "model":"m","messages":[{"role":"user","content":mode}],"stream":stream
    }))).await
}

async fn usage(router: &Router, id: &Value) -> Value {
    management(router, "GET", &format!("/client-keys/{id}/usage"), None, StatusCode::OK).await
}

fn assert_charge(summary: &Value, requests: i64, amount: &str) {
    assert_eq!(summary["quota"]["used_usd"], amount);
    assert_eq!(summary["totals"]["charged_usd"], amount);
    assert_eq!(summary["totals"]["requests"], requests);
    assert_eq!(summary["totals"]["attempts"], requests);
    assert_eq!(summary["totals"]["token_breakdown"]["input"]["uncached_tokens"], 100 * requests);
    assert_eq!(summary["totals"]["token_breakdown"]["input"]["cache_read_tokens"], 20 * requests);
    assert_eq!(summary["totals"]["token_breakdown"]["output"]["non_reasoning_tokens"], 40 * requests);
    assert_eq!(summary["unresolved_attempts"], 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_postcharge_overshoot_keeps_unbound_key_independent() {
    let mut fixture = Fixture::new(false).await;
    fixture.price().await;
    let a = fixture.key("A", "0.00030000", true).await;
    let b = fixture.key("B", "0.00030000", false).await;
    assert_eq!(b["provider_group_id"], Value::Null);
    assert_eq!(b["credential_group_id"], Value::Null);
    let models = json_response(request(&fixture.router, "GET", "/v1/models", b["key"].as_str().unwrap(), None).await, StatusCode::OK).await;
    assert!(models["data"].as_array().unwrap().iter().any(|model| model["id"] == "m"));
    for (requests, amount) in [(1, "0.00018200"), (2, "0.00036400")] {
        let response = json_response(chat(&fixture.router, a["key"].as_str().unwrap(), "normal", false).await, StatusCode::OK).await;
        assert_eq!(response["choices"][0]["message"]["content"], "quota-ok");
        fixture.next_call().await;
        fixture.settled().await;
        assert_charge(&usage(&fixture.router, &a["id"]).await, requests, amount);
    }
    let quota = json_response(chat(&fixture.router, a["key"].as_str().unwrap(), "normal", false).await, StatusCode::TOO_MANY_REQUESTS).await;
    assert_eq!(quota["error"]["code"], "api_key_quota_exhausted");
    assert_eq!(fixture.count.load(Ordering::SeqCst), 2);
    let response = json_response(chat(&fixture.router, b["key"].as_str().unwrap(), "normal", false).await, StatusCode::OK).await;
    assert_eq!(response["choices"][0]["message"]["content"], "quota-ok");
    fixture.next_call().await;
    fixture.settled().await;
    assert_eq!(fixture.count.load(Ordering::SeqCst), 3);
    assert_charge(&usage(&fixture.router, &a["id"]).await, 2, "0.00036400");
    assert_charge(&usage(&fixture.router, &b["id"]).await, 1, "0.00018200");
    let self_usage = json_response(request(&fixture.router, "GET", "/v1/usage", b["key"].as_str().unwrap(), None).await, StatusCode::OK).await;
    assert_eq!(self_usage["key_id"], b["id"]);
    assert_charge(&self_usage, 1, "0.00018200");
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_inflight_reset_charges_current_generation_and_retains_daily_history() {
    let mut fixture = Fixture::new(false).await;
    fixture.price().await;
    let key = fixture.key("racing", "0.00030000", true).await;
    let mut calls = Vec::new();
    for _ in 0..2 {
        let router = fixture.router.clone();
        let secret = key["key"].as_str().unwrap().to_owned();
        calls.push(tokio::spawn(async move {
            json_response(chat(&router, &secret, "hold", false).await, StatusCode::OK).await
        }));
    }
    let first = fixture.next_call().await;
    let second = fixture.next_call().await;
    let reset = management(&fixture.router, "POST", &format!("/client-keys/{}/reset", key["id"]), Some(json!({"counters":["quota"]})), StatusCode::OK).await;
    assert_eq!(reset["generations"], json!([1, 0, 0, 0]));
    let held = usage(&fixture.router, &key["id"]).await;
    assert_eq!(held["quota"]["used_usd"], "0.00000000");
    first.release.send(()).unwrap();
    second.release.send(()).unwrap();
    for call in calls {
        assert_eq!(call.await.unwrap()["choices"][0]["message"]["content"], "quota-ok");
    }
    fixture.settled().await;
    assert_eq!(fixture.count.load(Ordering::SeqCst), 2);
    let summary = usage(&fixture.router, &key["id"]).await;
    assert_charge(&summary, 2, "0.00036400");
    assert_eq!(summary["quota"]["generation"], 1);
    assert_eq!(summary["quota"]["remaining_usd"], "0.00000000");
    for window in ["5h", "1d", "7d"] {
        assert_eq!(summary["windows"][window]["generation"], 0);
        assert_eq!(summary["windows"][window]["used_usd"], "0.00036400");
    }
    let daily = summary["daily"].as_array().unwrap();
    assert_eq!(daily.iter().map(|day| day["requests"].as_i64().unwrap()).sum::<i64>(), 2);
    assert_eq!(daily.iter().map(|day| oxyproxy_api::usage::decimal_ticks(day["charged_usd"].as_str().unwrap()).unwrap()).sum::<i64>(), 36_400);
    let records = management(&fixture.router, "GET", &format!("/client-keys/{}/usage/records", key["id"]), None, StatusCode::OK).await;
    let records = records["items"].as_array().unwrap();
    assert_eq!(records.len(), 2);
    assert_ne!(records[0]["request_id"], records[1]["request_id"]);
    for record in records {
        assert_eq!(record["cost_usd"], "0.00018200");
        assert_eq!(record["provider"], PROVIDER);
    }
    fixture.reopen(false).await;
    assert_charge(&usage(&fixture.router, &key["id"]).await, 2, "0.00036400");
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_public_stream_cancellation_reconciles_then_serves_again() {
    let mut fixture = Fixture::new(false).await;
    fixture.price().await;
    let key = fixture.key("stream", "1", true).await;
    let response = chat(&fixture.router, key["key"].as_str().unwrap(), "cancel", true).await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut upstream = fixture.next_call().await;
    let mut body = response.into_body();
    let chunk = body.frame().await.unwrap().unwrap().into_data().unwrap();
    assert!(std::str::from_utf8(&chunk).unwrap().contains("accepted-content"));
    drop(body);
    fixture.settled().await;
    tokio::time::timeout(Duration::from_secs(5), upstream.release.closed()).await.unwrap();
    let pending = usage(&fixture.router, &key["id"]).await;
    assert_eq!(pending["unresolved_attempts"], 1);
    assert_eq!(pending["quota"]["used_usd"], "0.00000000");
    let records = management(&fixture.router, "GET", &format!("/client-keys/{}/usage/records", key["id"]), None, StatusCode::OK).await;
    assert_eq!(records["items"].as_array().unwrap().len(), 1);
    let record = &records["items"][0];
    assert_eq!(record["billing_status"], "pending");
    assert_eq!(record["cost_usd"], Value::Null);
    let reconciled = management(&fixture.router, "POST", &format!("/client-keys/{}/usage/records/{}/reconcile", key["id"], record["execution_id"].as_str().unwrap()), Some(json!({
        "cost_usd":"0.00018200","reason":"authoritative upstream billing statement for accepted stream"
    })), StatusCode::OK).await;
    assert_eq!(reconciled["cost_usd"], "0.00018200");
    let reconciled_usage = usage(&fixture.router, &key["id"]).await;
    assert_eq!(reconciled_usage["unresolved_attempts"], 0);
    assert_eq!(reconciled_usage["quota"]["used_usd"], "0.00018200");
    let response = json_response(chat(&fixture.router, key["key"].as_str().unwrap(), "normal", false).await, StatusCode::OK).await;
    assert_eq!(response["choices"][0]["message"]["content"], "quota-ok");
    fixture.next_call().await;
    fixture.settled().await;
    let recovered = usage(&fixture.router, &key["id"]).await;
    assert_eq!(recovered["quota"]["used_usd"], "0.00036400");
    assert_eq!(recovered["totals"]["requests"], 2);
    assert_eq!(recovered["unresolved_attempts"], 0);
    assert_eq!(fixture.count.load(Ordering::SeqCst), 2);
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn configured_shadow_adoption_and_revocation_survive_application_reopen() {
    let mut fixture = Fixture::new(true).await;
    fixture.price().await;
    let response = json_response(chat(&fixture.router, CONFIG_KEY, "normal", false).await, StatusCode::OK).await;
    assert_eq!(response["choices"][0]["message"]["content"], "quota-ok");
    fixture.next_call().await;
    fixture.settled().await;
    let keys = management(&fixture.router, "GET", "/client-keys", None, StatusCode::OK).await;
    assert_eq!(keys["items"].as_array().unwrap().len(), 1);
    let shadow = &keys["items"][0];
    assert_eq!(shadow["source"], "config");
    let adopted = management(&fixture.router, "POST", "/client-keys", Some(json!({
        "name":"adopted-configured-key","key":CONFIG_KEY,"quota_usd":"1"
    })), StatusCode::CREATED).await;
    assert_eq!(adopted["id"], shadow["id"]);
    assert_eq!(adopted["source"], "config");
    assert_charge(&usage(&fixture.router, &shadow["id"]).await, 1, "0.00018200");
    let response = request(&fixture.router, "DELETE", &format!("{PREFIX}/client-keys/{}", shadow["id"]), MANAGEMENT, None).await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(to_bytes(response.into_body(), 1024).await.unwrap().is_empty());
    fixture.reopen(false).await;
    let persisted = management(&fixture.router, "GET", &format!("/client-keys/{}", shadow["id"]), None, StatusCode::OK).await;
    assert_eq!(persisted["status"], "disabled");
    assert_eq!(persisted["name"], "adopted-configured-key");
    assert_charge(&usage(&fixture.router, &shadow["id"]).await, 1, "0.00018200");
    let fresh = fixture.key("replacement", "1", false).await;
    let response = json_response(chat(&fixture.router, fresh["key"].as_str().unwrap(), "normal", false).await, StatusCode::OK).await;
    assert_eq!(response["choices"][0]["message"]["content"], "quota-ok");
    fixture.next_call().await;
    fixture.settled().await;
    fixture.reopen(true).await;
    let restored = management(&fixture.router, "GET", &format!("/client-keys/{}", shadow["id"]), None, StatusCode::OK).await;
    assert_eq!(restored["status"], "disabled");
    assert_eq!(restored["quota_usd"], "1.00000000");
    let response = json_response(chat(&fixture.router, fresh["key"].as_str().unwrap(), "normal", false).await, StatusCode::OK).await;
    assert_eq!(response["choices"][0]["message"]["content"], "quota-ok");
    fixture.next_call().await;
    fixture.settled().await;
    assert_charge(&usage(&fixture.router, &fresh["id"]).await, 2, "0.00036400");
    assert_charge(&usage(&fixture.router, &shadow["id"]).await, 1, "0.00018200");
    assert_eq!(fixture.count.load(Ordering::SeqCst), 3);
    fixture.close().await;
}
