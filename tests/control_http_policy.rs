//! Native loopback control calls: retries must classify before releasing the selected owner.
use axum::{
    Router,
    body::{Body, to_bytes},
    routing::any,
};
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot, PreparedRequest, RequestContext, ScopeSnapshot, SelectionRequest,
        coordinator::Coordinator,
    },
    providers::{ProviderExecutor, meta::MetaProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, credentials::Credentials},
    scheduler::Scheduler,
    transport::Transport,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

struct Fixture {
    coordinator: Arc<Coordinator>,
    directory: tempfile::TempDir,
    base: String,
}
impl Fixture {
    async fn new(base: &str, action: &str, oauth: bool) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let config = Arc::new(Config::parse_yaml(b"max-retry-credentials: 2\n").unwrap());
        let scheduler = Arc::new(Scheduler::default());
        let registry = Arc::new(ModelRegistry::default());
        let files = Arc::new(Credentials::open(directory.path().join("auth")).unwrap());
        for (index, id) in ["first", "second"].into_iter().enumerate() {
            let mut rules = json!([{"status":400,"match":["retry"],"action":action}]);
            if action != "unconfigured" {
                rules
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"status":401,"match":["unauthorized"],"action":action}));
            }
            let mut credential = if oauth {
                if index > 0 {
                    break;
                }
                files.save("first.json", &json!({"type":"meta","auth_kind":"oauth","api_key":"old","dca_token":"dca:fixture","base_url":base,"proxy_url":"direct","request_scoped_errors":rules})).unwrap();
                (*files.snapshot()[0]).clone()
            } else {
                CredentialSnapshot {
                    id: id.into(),
                    provider: "meta".into(),
                    status: "active".into(),
                    attributes: BTreeMap::from([
                        ("api_key".into(), id.into()),
                        ("source".into(), "config:meta".into()),
                        ("base_url".into(), base.into()),
                    ]),
                    metadata: BTreeMap::from([("request_scoped_errors".into(), rules)]),
                    ..Default::default()
                }
            };
            credential.models = vec![Arc::from("m")].into();
            credential.capacity = 1;
            credential.proxy_url = "direct".into();
            registry.register(
                credential.id.clone(),
                "meta".into(),
                vec![Arc::new(ModelInfo {
                    id: "m".into(),
                    ..Default::default()
                })]
                .into(),
            );
            scheduler.register(Arc::new(credential)).unwrap();
        }
        let coordinator = Arc::new(Coordinator::new(
            config.clone(),
            scheduler,
            registry,
            Arc::new(RuntimeTasks::default()),
        ));
        coordinator.set_credentials(files.clone());
        coordinator.register_executor(
            "meta".into(),
            Arc::new(ProviderExecutor::Meta(MetaProvider::new(
                Arc::new(Transport::new(Default::default()).unwrap()),
                Some(files),
                Arc::new(config.value.clone()),
                Arc::new(Catalogs::embedded().unwrap()),
                None,
            ))),
        );
        Self {
            coordinator,
            directory,
            base: base.into(),
        }
    }
    async fn call(
        &self,
        path: &str,
        cancel: CancellationToken,
    ) -> Result<oxyproxy_api::core::ExecutionResponse, oxyproxy_api::core::ExecutionError> {
        let context = Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: "trace".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: ScopeSnapshot::default(),
            requested_model: "m".into(),
            route: path.into(),
            source_format: "openai".into(),
            target_format: "meta".into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
            caller_scope: "fixture".into(),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
        });
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            self.coordinator.http_request(
                PreparedRequest {
                    method: Method::POST,
                    url: format!("{}{path}", self.base).parse().unwrap(),
                    headers: HeaderMap::new(),
                    body: Bytes::from_static(b"{}"),
                    proxy_override: None,
                },
                context,
                cancel,
            ),
        )
        .await
        .expect(path)
    }
    async fn done(&self) {
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            self.coordinator.tasks.join(),
        )
        .await
        .expect("execution drain")
        .unwrap();
    }
}

#[tokio::test]
async fn control_retry_stop_refresh_and_cancel_use_real_owners_without_generation_billing() {
    let captured = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let entered = Arc::new(Notify::new());
    let minted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let upstream = Router::new().fallback(any({
        let captured = captured.clone();
        let entered = entered.clone();
        let minted = minted.clone();
        move |request: http::Request<Body>| {
            let captured = captured.clone();
            let entered = entered.clone();
            let minted = minted.clone();
            async move {
                let path = request.uri().path().to_owned();
                let token = request
                    .headers()
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                captured.lock().unwrap().push((path.clone(), token.clone()));
                if path == "/mint" {
                    minted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    return http::Response::new(Body::from("{\"api_key\":\"minted\"}"));
                }
                if path == "/cancel" {
                    entered.notify_one();
                    return http::Response::new(Body::from_stream(
                        futures_util::stream::pending::<Result<Bytes, std::io::Error>>(),
                    ));
                }
                let (status, body) = if path == "/refresh" && token == "Bearer old" {
                    (401, "unauthorized")
                } else if path == "/last"
                    || path == "/stop"
                    || (path == "/retry" && token == "Bearer first")
                {
                    (
                        400,
                        if token == "Bearer first" {
                            "retry first"
                        } else {
                            "retry second"
                        },
                    )
                } else {
                    (200, "complete")
                };
                http::Response::builder()
                    .status(status)
                    .header("x-upstream-result", token)
                    .body(Body::from(body))
                    .unwrap()
            }
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    // This target has one test; configure the native Meta endpoint before starting its requests.
    unsafe {
        std::env::set_var("META_MINT_URL", format!("{base}/mint"));
    }
    let server = tokio::spawn(async move {
        axum::serve(listener, upstream).await.unwrap();
    });
    for (action, path, status, calls, cooled) in [
        ("continue", "/retry", 200, 2, 0),
        ("continue-and-cooldown", "/retry", 200, 2, 1),
        ("continue-and-cooldown", "/last", 400, 2, 2),
        ("stop", "/stop", 400, 1, 0),
        ("stop-and-cooldown", "/stop", 400, 1, 1),
    ] {
        captured.lock().unwrap().clear();
        let f = Fixture::new(&base, action, false).await;
        let response = f.call(path, CancellationToken::new()).await.unwrap();
        assert_eq!(response.status.as_u16(), status);
        if path == "/last" {
            assert_eq!(response.headers["x-upstream-result"], "Bearer second");
        }
        let body = to_bytes(response.body, 1024).await.unwrap();
        assert_eq!(
            body,
            if status == 200 {
                "complete"
            } else if calls == 2 {
                "retry second"
            } else {
                "retry first"
            }
        );
        f.done().await;
        assert_eq!(captured.lock().unwrap().len(), calls);
        assert_eq!(
            f.coordinator.scheduler.cooldowns(Instant::now()).len(),
            cooled
        );
    }
    for action in ["stop", "continue"] {
        captured.lock().unwrap().clear();
        let f = Fixture::new(&base, action, true).await;
        let response = f.call("/refresh", CancellationToken::new()).await.unwrap();
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
        assert_eq!(to_bytes(response.body, 1024).await.unwrap(), "unauthorized");
        f.done().await;
        assert_eq!(minted.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(
            captured.lock().unwrap().len(),
            1,
            "matched 401 must not refresh"
        );
        assert!(f.coordinator.scheduler.cooldowns(Instant::now()).is_empty());
    }
    captured.lock().unwrap().clear();
    let f = Arc::new(Fixture::new(&base, "unconfigured", true).await);
    let response = f.call("/refresh", CancellationToken::new()).await.unwrap();
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(to_bytes(response.body, 1024).await.unwrap(), "complete");
    f.done().await;
    assert_eq!(minted.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        captured
            .lock()
            .unwrap()
            .iter()
            .filter(|(path, _)| path == "/refresh")
            .map(|(_, token)| token.as_str())
            .collect::<Vec<_>>(),
        ["Bearer old", "Bearer minted"]
    );
    let disk: Value =
        serde_json::from_slice(&std::fs::read(f.directory.path().join("auth/first.json")).unwrap())
            .unwrap();
    assert_eq!(disk["api_key"], "minted");
    assert_eq!(
        f.coordinator
            .scheduler
            .credential("first.json")
            .unwrap()
            .metadata["api_key"],
        "minted"
    );
    let cancel = CancellationToken::new();
    let call = tokio::spawn({
        let f = f.clone();
        let cancel = cancel.clone();
        async move { f.call("/cancel", cancel).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(3), entered.notified())
        .await
        .expect("cancel request reached upstream");
    cancel.cancel();
    assert!(call.await.unwrap().is_err());
    f.done().await;
    assert!(f.coordinator.scheduler.cooldowns(Instant::now()).is_empty());
    let lease = f
        .coordinator
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "meta".into(),
                model: "m".into(),
                ..Default::default()
            },
            Instant::now(),
        )
        .unwrap();
    drop(lease);
    server.abort();
}
