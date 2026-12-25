//! Generation recovery must renew the selected credential before cooling or fallback.
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    routing::any,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, RequestContext,
        ScopeSnapshot, SelectionRequest,
        coordinator::Coordinator,
        execution::ResponseTransform,
        stream_preparation::{AttemptStreamPreparation, StreamPreparationFuture},
        usage_publication::{PublishFuture, UsagePublisher},
    },
    plugin::{HostCallContext, NativePlugin, adapters::PluginAdapter, services::UsageRecord},
    providers::{ProviderExecutor, meta::MetaProvider, xai::XaiProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, credentials::Credentials},
    scheduler::Scheduler,
    transport::Transport,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    process::Command,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

#[derive(Default)]
struct Records(Mutex<Vec<UsageRecord>>);
impl UsagePublisher for Records {
    fn publish<'a>(&'a self, record: UsageRecord, _: CancellationToken) -> PublishFuture<'a> {
        Box::pin(async move {
            self.0.lock().unwrap().push(record);
        })
    }
}

#[derive(Default)]
struct Upstream {
    calls: Mutex<Vec<String>>,
    status: u16,
    bootstrap: bool,
    reject_renewed: bool,
    refresh_status: u16,
    hold_refresh: bool,
    refresh_entered: Notify,
    release_refresh: Notify,
}
async fn upstream(
    State(state): State<Arc<Upstream>>,
    request: http::Request<Body>,
) -> http::Response<Body> {
    let path = request.uri().path().to_owned();
    let token = request
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_owned();
    state
        .calls
        .lock()
        .unwrap()
        .push(if path == "/mint" || path == "/token" {
            path.clone()
        } else {
            token.clone()
        });
    if path == "/mint" || path == "/token" {
        state.refresh_entered.notify_one();
        if state.hold_refresh {
            state.release_refresh.notified().await;
        }
        if state.refresh_status != 0 {
            return http::Response::builder()
                .status(state.refresh_status)
                .body(Body::from("renewal unavailable"))
                .unwrap();
        }
        return http::Response::new(Body::from(if path == "/mint" {
            json!({"api_key":"renewed"}).to_string()
        } else {
            json!({"access_token":"renewed","refresh_token":"rotated","expires_in":3600})
                .to_string()
        }));
    }
    assert!(path.ends_with("/responses"), "{path}");
    if token == "Bearer old" || state.reject_renewed {
        let error = json!({"error":{"code":"bad-credentials","message":"unauthorized"},"status":state.status});
        return http::Response::builder()
            .status(if state.bootstrap { 200 } else { state.status })
            .header("content-type", if state.bootstrap { "text/event-stream" } else { "application/json" })
            .body(Body::from(if state.bootstrap {
                format!("data: {}\n\n", json!({"type":"error","status":state.status,"error":{"code":if state.status == 401 { json!(401) } else { json!("bad-credentials") },"message":"unauthorized"}}))
            } else { error.to_string() })).unwrap();
    }
    let event = json!({"type":"response.completed","response":{"id":"renewed-response","object":"response","status":"completed","model":"m","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"recovered"}]}],"usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}}});
    http::Response::builder()
        .header("content-type", "text/event-stream")
        .body(Body::from(format!("data: {event}\n\n")))
        .unwrap()
}

struct Fixture {
    coordinator: Arc<Coordinator>,
    files: Arc<Credentials>,
    directory: tempfile::TempDir,
    original: Arc<CredentialSnapshot>,
    records: Arc<Records>,
}
impl Fixture {
    fn new(base: &str, provider: &str, action: Option<&str>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let files = Arc::new(Credentials::open(directory.path().join("auth")).unwrap());
        let mut auth =
            json!({"type":provider,"auth_kind":"oauth","base_url":base,"proxy_url":"direct"});
        if provider == "meta" {
            auth["api_key"] = json!("old");
            auth["dca_token"] = json!("dca:grant");
        } else {
            auth["access_token"] = json!("old");
            auth["refresh_token"] = json!("grant");
            auth["expired"] = json!("2099-01-01T00:00:00Z");
            auth["token_endpoint"] = json!(format!("{base}/token"));
        }
        if let Some(action) = action {
            auth["request_scoped_errors"] =
                json!([{"status":401,"match":["unauthorized"],"action":action}]);
        }
        files.save("credential.json", &auth).unwrap();
        let mut credential = (*files.snapshot()[0]).clone();
        credential.models = vec![Arc::from("m")].into();
        credential.capacity = 1;
        let scheduler = Arc::new(Scheduler::default());
        let original = scheduler.register(Arc::new(credential)).unwrap();
        let original = scheduler.credential(&original.id).unwrap();
        let registry = Arc::new(ModelRegistry::default());
        registry.register(
            original.id.clone(),
            provider.into(),
            vec![Arc::new(ModelInfo {
                id: "m".into(),
                ..Default::default()
            })]
            .into(),
        );
        let config = Arc::new(
            Config::parse_yaml(b"port: 0\nrequest-retry: 0\nmax-retry-credentials: 1\n").unwrap(),
        );
        let coordinator = Arc::new(Coordinator::new(
            config.clone(),
            scheduler,
            registry,
            Arc::new(RuntimeTasks::default()),
        ));
        coordinator.set_credentials(files.clone());
        let transport = Arc::new(Transport::new(Default::default()).unwrap());
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        let executor = if provider == "meta" {
            ProviderExecutor::Meta(MetaProvider::new(
                transport,
                Some(files.clone()),
                Arc::new(config.value.clone()),
                catalogs,
                None,
            ))
        } else {
            ProviderExecutor::Xai(Arc::new(XaiProvider::new(
                transport,
                Arc::new(config.value.clone()),
                catalogs,
                None,
            )))
        };
        coordinator.register_executor(provider.into(), Arc::new(executor));
        let records = Arc::new(Records::default());
        coordinator.set_usage_publisher(Some(records.clone()));
        Self {
            coordinator,
            files,
            directory,
            original,
            records,
        }
    }
    async fn call(
        &self,
        stream: bool,
        cancel: CancellationToken,
        prepare_stream: fn(AttemptStreamPreparation) -> StreamPreparationFuture,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let payload = Bytes::from(json!({"model":"m","input":"hello","stream":stream}).to_string());
        let request = ExecutionRequest {
            model: "m".into(),
            payload: payload.clone(),
            original_payload: payload,
            source_format: "openai-response".into(),
            response_format: "openai-response".into(),
            stream,
            operation: "generate".into(),
            method: Method::POST,
            path: "/v1/responses".into(),
            headers: HeaderMap::new(),
            query: vec![],
            metadata: BTreeMap::new(),
            proxy_override: Some("direct".into()),
        };
        let context = Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: "renewal".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: ScopeSnapshot {
                providers: Some(Arc::new(
                    [self.original.provider.clone()].into_iter().collect(),
                )),
                credentials: Some(Arc::new([self.original.id.clone()].into_iter().collect())),
            },
            requested_model: "m".into(),
            route: "/v1/responses".into(),
            source_format: "openai-response".into(),
            target_format: "codex".into(),
            session_id: Some("caller-session".into()),
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
            caller_scope: "caller".into(),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
        });
        if stream {
            self.coordinator
                .execute_with_response_transform(
                    request,
                    context,
                    cancel,
                    ResponseTransform::Streaming(prepare_stream),
                    None,
                )
                .await
        } else {
            self.coordinator.execute(request, context, cancel).await
        }
    }
    async fn drain(&self) {
        tokio::time::timeout(Duration::from_secs(3), self.coordinator.tasks.join())
            .await
            .unwrap()
            .unwrap();
    }
}
fn bootstrap(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    Box::pin(preparation.bootstrap())
}

fn recovered_bootstrap(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    let capture = preparation
        .after_auth_capture()
        .expect("capture on every attempt");
    assert!(capture.original_request_replaced);
    assert_eq!(capture.request.path.as_ref(), "/captured");
    assert_eq!(capture.request.metadata["request_path"], "/captured");
    assert_eq!(capture.original_request, capture.request.payload);
    assert_eq!(capture.request.original_payload, capture.request.payload);
    let body: Value = serde_json::from_slice(&capture.request.payload).unwrap();
    assert_eq!(body, json!({"model":"m","input":"rewritten","stream":true}));
    Box::pin(preparation.bootstrap())
}

#[tokio::test]
async fn generation_renews_once_persists_and_obeys_rules_without_releasing_the_owner() {
    // One test owns the process-wide Meta mint override; every endpoint remains loopback-only.
    for provider in ["meta", "xai"] {
        for stream in [false, true] {
            for bootstrap_error in [false, true] {
                for action in [None, Some("stop"), Some("continue")] {
                    let state = Arc::new(Upstream {
                        status: if provider == "xai" { 403 } else { 401 },
                        bootstrap: bootstrap_error,
                        ..Default::default()
                    });
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let base = format!("http://{}", listener.local_addr().unwrap());
                    unsafe {
                        std::env::set_var("META_MINT_URL", format!("{base}/mint"));
                    }
                    let router = Router::new()
                        .fallback(any(upstream))
                        .with_state(state.clone());
                    let server = tokio::spawn(async move {
                        axum::serve(listener, router).await.unwrap();
                    });
                    let fixture = Fixture::new(&base, provider, action);
                    let result = tokio::time::timeout(
                        Duration::from_secs(3),
                        fixture.call(stream, CancellationToken::new(), bootstrap),
                    )
                    .await
                    .unwrap();
                    if action.is_none() {
                        let response = result.unwrap();
                        let body = to_bytes(response.body, 65536).await.unwrap();
                        assert!(
                            String::from_utf8_lossy(&body).contains("recovered"),
                            "{provider} {stream} {bootstrap_error}: {body:?}"
                        );
                    } else {
                        assert_eq!(result.err().unwrap().status, StatusCode::UNAUTHORIZED);
                    }
                    fixture.drain().await;
                    let calls = state.calls.lock().unwrap();
                    if action.is_none() {
                        assert_eq!(
                            *calls,
                            [
                                "Bearer old",
                                if provider == "meta" {
                                    "/mint"
                                } else {
                                    "/token"
                                },
                                "Bearer renewed"
                            ]
                        );
                        let current = fixture
                            .coordinator
                            .scheduler
                            .credential(&fixture.original.id)
                            .unwrap();
                        assert_eq!(
                            current.registration_epoch,
                            fixture.original.registration_epoch
                        );
                        assert!(current.credential_version > fixture.original.credential_version);
                        let persisted = fixture.files.snapshot();
                        assert_eq!(
                            persisted[0].metadata[if provider == "meta" {
                                "api_key"
                            } else {
                                "access_token"
                            }],
                            "renewed"
                        );
                        if provider == "xai" {
                            assert_eq!(persisted[0].metadata["refresh_token"], "rotated");
                        }
                        let records = fixture.records.0.lock().unwrap();
                        assert_eq!(
                            records.len(),
                            2,
                            "both rejected and successful attempts publish"
                        );
                        assert!(records[0].failed);
                        assert!(!records[1].failed);
                    } else {
                        assert_eq!(*calls, ["Bearer old"]);
                    }
                    assert!(
                        fixture
                            .coordinator
                            .scheduler
                            .cooldowns(Instant::now())
                            .is_empty()
                    );
                    server.abort();
                }
            }
        }
    }
    for provider in ["meta", "xai"] {
        let state = Arc::new(Upstream {
            status: 401,
            bootstrap: true,
            ..Default::default()
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        unsafe {
            std::env::set_var("META_MINT_URL", format!("{base}/mint"));
        }
        let router = Router::new()
            .fallback(any(upstream))
            .with_state(state.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let fixture = Fixture::new(&base, provider, None);
        let library = fixture
            .directory
            .path()
            .join(format!("recovery.{}", std::env::consts::DLL_EXTENSION));
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg("tests/fixtures/plugin/native.c")
            .arg("-o")
            .arg(&library)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let observed = Arc::new(Mutex::new(Vec::<Value>::new()));
        let native = NativePlugin::load(
            "recovery",
            &library,
            Arc::new({
                let observed = observed.clone();
                move |context: HostCallContext, method: &str, body: &[u8]| {
                    assert_eq!(method, "host.log");
                    assert!(context.callback_id.is_some());
                    assert_eq!(
                        context.request_context.as_ref().unwrap().trace_id.as_ref(),
                        "renewal"
                    );
                    observed
                        .lock()
                        .unwrap()
                        .push(serde_json::from_slice(body).unwrap());
                    Ok(br#"{"ok":true,"result":null}"#.to_vec())
                }
            }),
        )
        .unwrap();
        native
            .rpc::<Value>(
                CancellationToken::new(),
                "fixture.configure_stream",
                &json!({"schema":11,"role":5,"capture":10}),
            )
            .await
            .unwrap();
        let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
            .await
            .unwrap();
        fixture.coordinator.set_plugins(Arc::from([adapter]));
        let response = tokio::time::timeout(
            Duration::from_secs(3),
            fixture.call(true, CancellationToken::new(), recovered_bootstrap),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(response.headers["x-recovered"], "plugin");
        let body = to_bytes(response.body, 65536).await.unwrap();
        fixture.drain().await;
        let observed = observed.lock().unwrap();
        let after_auth: Vec<_> = observed
            .iter()
            .filter(|call| call.get("Stream").is_some())
            .collect();
        assert_eq!(
            after_auth.len(),
            1,
            "recovery reuses after-auth interception"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(
                &STANDARD
                    .decode(after_auth[0]["Body"].as_str().unwrap())
                    .unwrap()
            )
            .unwrap()["input"],
            "hello"
        );
        let chunks: Vec<_> = observed
            .iter()
            .filter(|call| call.get("ChunkIndex").is_some())
            .collect();
        assert!(
            chunks.len() >= 2,
            "recovered header-init and payload callbacks"
        );
        let init = chunks[0];
        assert_eq!(init["ChunkIndex"], -1);
        assert_eq!(init["RequestHeaders"]["X-Captured"], json!(["one", "two"]));
        assert_eq!(init["Metadata"]["request_path"], "/captured");
        assert_eq!(
            init["Metadata"]["selected_auth_id"],
            fixture.original.id.as_ref()
        );
        assert_eq!(init["SourceFormat"], "openai-response");
        assert_eq!(init["Model"], "m");
        assert_eq!(init["RequestedModel"], "m");
        assert_eq!(init["Body"], Value::Null);
        assert_eq!(init["HistoryChunks"], Value::Null);
        for field in ["OriginalRequest", "RequestBody"] {
            let captured: Value =
                serde_json::from_slice(&STANDARD.decode(init[field].as_str().unwrap()).unwrap())
                    .unwrap();
            assert_eq!(
                captured,
                json!({"model":"m","input":"rewritten","stream":true})
            );
        }
        for (index, payload) in chunks[1..].iter().enumerate() {
            assert_eq!(payload["ChunkIndex"], index);
            assert_eq!(payload["RequestID"], init["RequestID"]);
            assert_eq!(payload["Metadata"], init["Metadata"]);
            assert_eq!(payload["OriginalRequest"], Value::Null);
            assert_eq!(payload["RequestBody"], Value::Null);
        }
        assert!(chunks[1..].iter().any(|call| {
            String::from_utf8_lossy(&STANDARD.decode(call["Body"].as_str().unwrap()).unwrap())
                .contains("recovered")
        }));
        assert_eq!(
            body.as_ref(),
            "data: plugin-recovered\n\n"
                .repeat(chunks.len() - 1)
                .as_bytes()
        );
        assert_eq!(
            *state.calls.lock().unwrap(),
            [
                "Bearer old",
                if provider == "meta" {
                    "/mint"
                } else {
                    "/token"
                },
                "Bearer renewed"
            ]
        );
        let records = fixture.records.0.lock().unwrap();
        assert_eq!(records.len(), 2);
        assert!(records[0].failed);
        assert!(!records[1].failed);
        native.shutdown();
        server.abort();
    }
    for provider in ["meta", "xai"] {
        let state = Arc::new(Upstream {
            status: 401,
            hold_refresh: true,
            ..Default::default()
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        unsafe {
            std::env::set_var("META_MINT_URL", format!("{base}/mint"));
        }
        let router = Router::new()
            .fallback(any(upstream))
            .with_state(state.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let fixture = Arc::new(Fixture::new(&base, provider, None));
        let cancel = CancellationToken::new();
        let call = tokio::spawn({
            let fixture = fixture.clone();
            let cancel = cancel.clone();
            async move { fixture.call(false, cancel, bootstrap).await }
        });
        tokio::time::timeout(Duration::from_secs(3), state.refresh_entered.notified())
            .await
            .unwrap();
        assert!(
            fixture
                .coordinator
                .scheduler
                .acquire(
                    &SelectionRequest {
                        model: "m".into(),
                        provider: provider.into(),
                        ..Default::default()
                    },
                    Instant::now()
                )
                .is_err(),
            "refresh retains capacity"
        );
        cancel.cancel();
        state.release_refresh.notify_one();
        assert!(call.await.unwrap().is_err());
        fixture.drain().await;
        assert!(
            !state
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|call| call == "Bearer renewed")
        );
        assert!(
            fixture
                .coordinator
                .scheduler
                .cooldowns(Instant::now())
                .is_empty()
        );
        if provider == "xai" {
            let current = fixture
                .coordinator
                .scheduler
                .credential(&fixture.original.id)
                .unwrap();
            assert_eq!(current.metadata["access_token"], "renewed");
            assert_eq!(current.metadata["refresh_token"], "rotated");
            assert_eq!(
                current.registration_epoch,
                fixture.original.registration_epoch
            );
            let disk: Value = serde_json::from_slice(
                &std::fs::read(fixture.directory.path().join("auth/credential.json")).unwrap(),
            )
            .unwrap();
            assert_eq!(disk["access_token"], "renewed");
            assert_eq!(disk["refresh_token"], "rotated");
            let response = fixture
                .call(false, CancellationToken::new(), bootstrap)
                .await
                .unwrap();
            assert!(
                String::from_utf8_lossy(&to_bytes(response.body, 65536).await.unwrap())
                    .contains("recovered")
            );
            fixture.drain().await;
            assert_eq!(
                *state.calls.lock().unwrap(),
                ["Bearer old", "/token", "Bearer renewed"]
            );
        }
        server.abort();
    }
    for provider in ["meta", "xai"] {
        for refresh_fails in [false, true] {
            let state = Arc::new(Upstream {
                status: 401,
                reject_renewed: true,
                refresh_status: if refresh_fails { 503 } else { 0 },
                ..Default::default()
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            unsafe {
                std::env::set_var("META_MINT_URL", format!("{base}/mint"));
            }
            let router = Router::new()
                .fallback(any(upstream))
                .with_state(state.clone());
            let server = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            let fixture = Fixture::new(&base, provider, None);
            let error = fixture
                .call(false, CancellationToken::new(), bootstrap)
                .await
                .err()
                .unwrap();
            assert_eq!(
                error.status,
                StatusCode::UNAUTHORIZED,
                "renewal failure preserves the original rejection"
            );
            fixture.drain().await;
            let calls = state.calls.lock().unwrap();
            assert_eq!(calls.iter().filter(|call| call.starts_with('/')).count(), 1);
            assert_eq!(
                calls.len(),
                if refresh_fails { 2 } else { 3 },
                "same credential is retried at most once"
            );
            assert_eq!(
                fixture
                    .coordinator
                    .scheduler
                    .cooldowns(Instant::now())
                    .len(),
                1
            );
            server.abort();
        }
    }
    unsafe {
        std::env::remove_var("META_MINT_URL");
    }
}
