//! Paid fallback and request-log attribution at the real coordinator/provider boundary.
use axum::{Router, body::Body, extract::State, response::Response, routing::post};
use bytes::Bytes;
use http::{HeaderMap, Method};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    core::{
        AttemptOutcome, CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot,
        SelectionRequest, coordinator::Coordinator,
    },
    home::{
        HomeClient, HomeConfig,
        resp::{Connection, Frame},
    },
    logging::RequestLogState,
    providers::{ProviderExecutor, antigravity::AntigravityProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::{AffinityConfig, RebindPolicy, RetryConfig, Scheduler, SchedulerConfig, Strategy},
    transport::Transport,
};
use serde_json::{Value, json};
use std::future::IntoFuture;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MODEL: &str = "claude-opus-4-6-thinking";
#[derive(Clone)]
struct Upstream {
    calls: Arc<Mutex<Vec<Value>>>,
    reject_free: bool,
    stream: bool,
}
async fn generate(State(state): State<Upstream>, axum::Json(body): axum::Json<Value>) -> Response {
    state.calls.lock().unwrap().push(body.clone());
    if state.reject_free && body.get("enabledCreditTypes").is_none() {
        return Response::builder()
            .status(503)
            .body(Body::from(
                r#"{"error":{"code":503,"message":"MODEL_CAPACITY_EXHAUSTED"}}"#,
            ))
            .unwrap();
    }
    let value = json!({"response":{"candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"paid fallback"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1,"totalTokenCount":2}}});
    Response::builder()
        .status(200)
        .header(
            "content-type",
            if state.stream {
                "text/event-stream"
            } else {
                "application/json"
            },
        )
        .body(Body::from(if state.stream {
            format!("data: {value}\n\n")
        } else {
            value.to_string()
        }))
        .unwrap()
}
fn context() -> Arc<RequestContext> {
    let request_id = Uuid::from_u128(42);
    Arc::new(RequestContext {
        request_id,
        trace_id: request_id.to_string().into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: MODEL.into(),
        route: "/v1beta/models/generateContent".into(),
        source_format: "gemini".into(),
        target_format: "antigravity".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "isolated-caller".into(),
        client_key_hash: Some([7; 32]),
        request_capture: None,
        http_log: Some(Arc::new(RequestLogState::new(Some(request_id)))),
        plugin_nested_execution: None,
        antigravity_credits: false,
    })
}
fn request(stream: bool) -> ExecutionRequest {
    let payload = Bytes::from(
        json!({"model":MODEL,"contents":[{"role":"user","parts":[{"text":"hello"}]}]}).to_string(),
    );
    ExecutionRequest {
        model: MODEL.into(),
        original_payload: payload.clone(),
        payload,
        source_format: "gemini".into(),
        response_format: "gemini".into(),
        stream,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1beta/models/generateContent".into(),
        headers: HeaderMap::new(),
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}

#[tokio::test]
async fn free_then_credit_retry_uses_same_credential_and_marks_access_log_for_execute_and_stream() {
    for stream in [false, true] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(axum::serve(listener, Router::new()
            .route("/v1internal:generateContent", post(generate))
            .route("/v1internal:streamGenerateContent", post(generate))
            .route("/v1internal:loadCodeAssist", post(|| async { axum::Json(json!({"paidTier":{"id":"pro","availableCredits":[{"creditType":"GOOGLE_ONE_AI","creditAmount":"100","minimumCreditAmountForUsage":"1"}]}})) }))
            .with_state(Upstream { calls: calls.clone(), reject_free: true, stream })).into_future());
        let config = Arc::new(
            Config::parse_yaml(b"quota-exceeded:\n  antigravity-credits: true\n").unwrap(),
        );
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
            strategy: Strategy::FillFirst,
            retry: RetryConfig {
                max_retry_credentials: 1,
                ..Default::default()
            },
            ..Default::default()
        }));
        let registry = Arc::new(ModelRegistry::default());
        let credential = CredentialSnapshot {
            id: "selected".into(),
            auth_index: "credential-index".into(),
            provider: "antigravity".into(),
            capacity: 1,
            models: Arc::from([Arc::from(MODEL)]),
            metadata: BTreeMap::from([
                ("access_token".into(), json!("local-test-token")),
                ("project_id".into(), json!("local-project")),
                ("base_url".into(), json!(base)),
            ]),
            ..Default::default()
        };
        let alternative = CredentialSnapshot {
            id: "a-alternative".into(),
            priority: -1,
            metadata: BTreeMap::from([
                ("access_token".into(), json!("local-test-token")),
                ("project_id".into(), json!("other-project")),
                ("base_url".into(), json!(base)),
            ]),
            ..credential.clone()
        };
        scheduler.register(Arc::new(alternative)).unwrap();
        scheduler.register(Arc::new(credential)).unwrap();
        registry.register(
            "selected".into(),
            "antigravity".into(),
            Arc::from([Arc::new(ModelInfo {
                id: MODEL.into(),
                ..Default::default()
            })]),
        );
        registry.register(
            "a-alternative".into(),
            "antigravity".into(),
            Arc::from([Arc::new(ModelInfo {
                id: MODEL.into(),
                ..Default::default()
            })]),
        );
        let tasks = Arc::new(RuntimeTasks::default());
        let coordinator =
            Coordinator::new(config.clone(), scheduler.clone(), registry, tasks.clone());
        coordinator.register_executor(
            "antigravity".into(),
            Arc::new(ProviderExecutor::Antigravity(AntigravityProvider::new(
                Arc::new(Transport::new(Default::default()).unwrap()),
                None,
                Arc::new(config.value.clone()),
                Arc::new(Catalogs::embedded().unwrap()),
                None,
            ))),
        );
        let context = context();
        let log = context.http_log.clone().unwrap();
        let response = coordinator
            .execute(request(stream), context.clone(), CancellationToken::new())
            .await
            .unwrap();
        assert!(log.credits_used());
        assert!(
            log.trace_id()
                .ends_with(&format!("-credential-index-{}", context.request_id))
        );
        assert_eq!(context.caller_scope.as_ref(), "isolated-caller");
        assert_eq!(context.client_key_hash, Some([7; 32]));
        let output = response.body.collect().await.unwrap().to_bytes();
        assert!(String::from_utf8_lossy(&output).contains("paid fallback"));
        tasks.join().await.unwrap();
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert!(calls[0].get("enabledCreditTypes").is_none());
        assert_eq!(calls[1]["enabledCreditTypes"], json!(["GOOGLE_ONE_AI"]));
        assert_eq!(calls[1]["project"], "local-project");
        drop(calls);
        server.abort();
    }
}

#[tokio::test]
async fn config_alone_or_caller_credit_fields_do_not_mark_server_credit_consumption() {
    let provider = AntigravityProvider::new(
        Arc::new(Transport::new(Default::default()).unwrap()),
        None,
        Arc::new(json!({"quota-exceeded":{"antigravity-credits":true}})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    );
    let credential = Arc::new(CredentialSnapshot {
        id: "auth".into(),
        provider: "antigravity".into(),
        metadata: BTreeMap::from([
            ("access_token".into(), json!("token")),
            ("project_id".into(), json!("project")),
            // No network is needed during preparation; disabling cooling also disables warm probes.
            ("disable_cooling".into(), json!(true)),
        ]),
        ..Default::default()
    });
    for paid_flag in [false, true] {
        let mut context = (*context()).clone();
        context.antigravity_credits = paid_flag;
        let log = context.http_log.clone().unwrap();
        let mut request = request(false);
        request.payload = Bytes::from(json!({"contents":[{"role":"user","parts":[{"text":"hello"}]}],"enabledCreditTypes":["GOOGLE_ONE_AI"]}).to_string());
        request.original_payload = request.payload.clone();
        let prepared = provider
            .prepare(
                request,
                credential.clone(),
                Arc::new(context),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(log.credits_used(), paid_flag);
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        if paid_flag {
            assert_eq!(body["enabledCreditTypes"], json!(["GOOGLE_ONE_AI"]));
        }
    }
}

#[tokio::test]
async fn zero_attempt_credit_fallback_preserves_affinity_scope_and_caller_isolation() {
    for (name, policy, same_caller, only_a, disable_bound, pin, expected) in [
        (
            "preferred",
            RebindPolicy::Any,
            true,
            false,
            false,
            None,
            Some("b"),
        ),
        (
            "quota-preferred",
            RebindPolicy::Quota,
            true,
            false,
            false,
            None,
            Some("b"),
        ),
        (
            "never-bound",
            RebindPolicy::Never,
            true,
            false,
            false,
            None,
            Some("b"),
        ),
        (
            "other-caller",
            RebindPolicy::Never,
            false,
            false,
            false,
            None,
            Some("a"),
        ),
        (
            "known-before-id",
            RebindPolicy::Any,
            false,
            false,
            false,
            None,
            Some("b"),
        ),
        (
            "preferred-before-known",
            RebindPolicy::Any,
            true,
            false,
            false,
            None,
            Some("b"),
        ),
        (
            "scoped",
            RebindPolicy::Never,
            true,
            true,
            false,
            None,
            Some("a"),
        ),
        (
            "disabled-preferred",
            RebindPolicy::Any,
            true,
            false,
            true,
            None,
            Some("a"),
        ),
        (
            "disabled-never",
            RebindPolicy::Never,
            true,
            false,
            true,
            None,
            None,
        ),
        (
            "model-never",
            RebindPolicy::Any,
            true,
            false,
            true,
            None,
            None,
        ),
        (
            "conflicting-pin",
            RebindPolicy::Never,
            true,
            false,
            false,
            Some("a"),
            None,
        ),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(
            axum::serve(
                listener,
                Router::new()
                    .route("/v1internal:generateContent", post(generate))
                    .with_state(Upstream {
                        calls: calls.clone(),
                        reject_free: false,
                        stream: false,
                    }),
            )
            .into_future(),
        );
        let config = Arc::new(
            Config::parse_yaml(b"quota-exceeded:\n  antigravity-credits: true\n").unwrap(),
        );
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
            strategy: Strategy::FillFirst,
            affinity: AffinityConfig {
                enabled: true,
                rebind: policy,
                never_models: if name == "model-never" {
                    [Arc::from(MODEL)].into()
                } else {
                    Default::default()
                },
                ..Default::default()
            },
            ..Default::default()
        }));
        let registry = Arc::new(ModelRegistry::default());
        for id in ["a", "b"] {
            scheduler
                .register(Arc::new(CredentialSnapshot {
                    id: id.into(),
                    auth_index: id.into(),
                    provider: "antigravity".into(),
                    capacity: 1,
                    models: Arc::from([Arc::from(MODEL), Arc::from("binding-seed")]),
                    metadata: BTreeMap::from([
                        ("access_token".into(), json!("local-test-token")),
                        ("project_id".into(), json!(id)),
                        ("base_url".into(), json!(base)),
                    ]),
                    ..Default::default()
                }))
                .unwrap();
            registry.register(
                id.into(),
                "antigravity".into(),
                Arc::from([Arc::new(ModelInfo {
                    id: MODEL.into(),
                    ..Default::default()
                })]),
            );
        }
        let now = Instant::now();
        // Free routes cool independently of the successful session binding below.
        for id in ["a", "b"] {
            let lease = scheduler
                .acquire(
                    &SelectionRequest {
                        provider: "antigravity".into(),
                        model: MODEL.into(),
                        pinned: Some(id.into()),
                        session_id: None,
                        ..Default::default()
                    },
                    now,
                )
                .unwrap();
            scheduler.complete_at(
                lease,
                AttemptOutcome {
                    status: Some(429),
                    retry_after: Some(Duration::from_secs(600)),
                    error_code: Some("quota_exceeded".into()),
                    error_message: Some("quota exhausted".into()),
                    ..Default::default()
                },
                now,
            );
        }
        let lease = scheduler
            .acquire(
                &SelectionRequest {
                    provider: "antigravity".into(),
                    model: "binding-seed".into(),
                    pinned: Some("b".into()),
                    session_id: Some("isolated-caller\0session:credits".into()),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        scheduler.complete_at(
            lease,
            AttemptOutcome {
                success: true,
                ..Default::default()
            },
            now,
        );
        if disable_bound {
            let mut credential = (*scheduler.credential("b").unwrap()).clone();
            credential.disabled = true;
            scheduler.register(Arc::new(credential)).unwrap();
        }
        let kv_stop = CancellationToken::new();
        let (home, kv_peer) = if matches!(name, "known-before-id" | "preferred-before-known") {
            let known_id = if name == "known-before-id" { "b" } else { "a" };
            let epoch = scheduler.credential(known_id).unwrap().registration_epoch;
            let hint_key = format!("cpa:antigravity:credits-hint:{known_id}:epoch-{epoch}");
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut home_config = HomeConfig::new(listener.local_addr().unwrap().to_string());
            home_config.cluster_discovery = false;
            let stop = kv_stop.clone();
            let peer = tokio::spawn(async move {
                let mut clients = tokio::task::JoinSet::new();
                loop {
                    let stream = tokio::select! {
                        _ = stop.cancelled() => break,
                        accepted = listener.accept() => accepted.unwrap().0,
                    };
                    let hint_key = hint_key.clone();
                    clients.spawn(async move {
                        let mut connection = Connection::new(stream);
                        while let Ok(Frame::Array(Some(args))) = connection.receive().await {
                            let args = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect::<Vec<_>>();
                            match args[0].as_ref() {
                                b"GET" if args[1].as_ref() == hint_key.as_bytes() => {
                                    let hint = json!({"Known":true,"Available":true,"UpdatedAt":chrono::Utc::now()}).to_string();
                                    let wire = format!("${}\r\n{hint}\r\n", hint.len());
                                    connection.stream.write_all(wire.as_bytes()).await.unwrap();
                                }
                                b"GET" | b"SET" => connection.stream.write_all(b"$-1\r\n").await.unwrap(),
                                _ => panic!("unexpected Home command {args:?}"),
                            }
                        }
                    });
                }
                clients.abort_all();
                while clients.join_next().await.is_some() {}
            });
            (
                Some(HomeClient::new(
                    home_config,
                    Arc::new(Transport::new(Default::default()).unwrap()),
                )),
                Some(peer),
            )
        } else {
            (None, None)
        };
        let tasks = Arc::new(RuntimeTasks::default());
        let coordinator =
            Coordinator::new(config.clone(), scheduler.clone(), registry, tasks.clone());
        coordinator.register_executor(
            "antigravity".into(),
            Arc::new(ProviderExecutor::Antigravity(AntigravityProvider::new(
                Arc::new(Transport::new(Default::default()).unwrap()),
                None,
                Arc::new(config.value.clone()),
                Arc::new(Catalogs::embedded().unwrap()),
                home.clone(),
            ))),
        );
        let mut context = (*context()).clone();
        context.session_id = Some("session:credits".into());
        if !same_caller {
            context.caller_scope = "another-caller".into();
        }
        if only_a {
            context.scope.credentials = Some(Arc::new([Arc::from("a")].into()));
        }
        let log = context.http_log.clone().unwrap();
        let mut request = request(false);
        request
            .metadata
            .insert("canonical_session_id".into(), json!("session:credits"));
        if let Some(pin) = pin {
            request.metadata.insert("auth_id".into(), json!(pin));
        }
        let result = coordinator
            .execute(request, Arc::new(context), CancellationToken::new())
            .await;
        if let Some(expected) = expected {
            let response = result.unwrap_or_else(|error| panic!("{name}: {error:?}"));
            let output = response.body.collect().await.unwrap().to_bytes();
            assert!(
                String::from_utf8_lossy(&output).contains("paid fallback"),
                "{name}"
            );
            tasks.join().await.unwrap();
            let calls = calls.lock().unwrap();
            assert_eq!(calls.len(), 1, "{name}: no ordinary upstream attempt");
            assert_eq!(calls[0]["project"], expected, "{name}");
            assert_eq!(
                calls[0]["enabledCreditTypes"],
                json!(["GOOGLE_ONE_AI"]),
                "{name}"
            );
            assert!(log.credits_used(), "{name}");
        } else {
            assert!(result.is_err(), "{name}");
            tasks.join().await.unwrap();
            assert!(
                calls.lock().unwrap().is_empty(),
                "{name}: must not change accounts"
            );
            assert!(!log.credits_used(), "{name}");
        }
        // A fallback lease must still follow the body/drain lifecycle and free capacity.
        scheduler.reset_cooldown("a", None);
        scheduler.reset_cooldown("b", None);
        let lease = scheduler
            .acquire(
                &SelectionRequest {
                    provider: "antigravity".into(),
                    model: MODEL.into(),
                    pinned: Some(expected.unwrap_or("a").into()),
                    ..Default::default()
                },
                Instant::now(),
            )
            .unwrap();
        drop(lease);
        if let Some(home) = home {
            home.close();
        }
        kv_stop.cancel();
        if let Some(peer) = kv_peer {
            peer.await.unwrap();
        }
        server.abort();
    }
}
