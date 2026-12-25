//! Observable boundaries ported from pinned conductor_route_planning_test.go,
//! after_auth_credential_terminate_test.go and home_concurrency_test.go.
use std::{
    collections::BTreeMap,
    io,
    process::Command,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use axum::{Router, body::Body, routing::post};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot, ExecutionRequest, PreparedRequest, RequestContext, ScopeSnapshot,
        SelectionRequest, coordinator::Coordinator,
    },
    home::{
        HomeClient, HomeConfig,
        release::{ReleaseFlusher, ReleaseFrame},
        resp::{Connection, Frame},
    },
    plugin::{
        HostCallContext, HostDispatcher, NativePlugin, adapters::PluginAdapter,
        stream::StreamBridge,
    },
    providers::{
        ProviderExecutor,
        claude::{ClaudeProvider, ClaudeState},
        kimi::KimiProvider,
        openai::OpenAiCompatProvider,
    },
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, kv::BoltStore},
    scheduler::{RetryConfig, Scheduler, SchedulerConfig, Strategy},
    transport::Transport,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::{
    io::AsyncWriteExt,
    sync::{mpsc, oneshot},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct PluginFixture {
    _directory: tempfile::TempDir,
    adapter: Arc<PluginAdapter>,
    events: mpsc::UnboundedReceiver<(String, Option<Arc<RequestContext>>)>,
}
impl PluginFixture {
    async fn new() -> Self {
        Self::with_code("").await
    }
    async fn with_code(code: &str) -> Self {
        Self::with_dispatcher(code, None).await
    }
    async fn with_dispatcher(code: &str, dispatcher: Option<Arc<HostDispatcher>>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let library = directory.path().join(if cfg!(target_os = "macos") {
            "fixture.dylib"
        } else if cfg!(windows) {
            "fixture.dll"
        } else {
            "fixture.so"
        });
        let source = std::fs::read_to_string("tests/fixtures/compat/coordinator/native.c")
            .unwrap()
            .replace(
                r#"\"executor\":true"#,
                r#"\"executor\":true,\"auth_provider\":true,\"usage_plugin\":true"#,
            )
            .replace("static atomic_uint succeeded", "static atomic_uint published_usage;\nstatic atomic_uint succeeded")
            .replace(" else if(!strcmp(method,\"request.complete\"))", r#" else if(!strcmp(method,"usage.handle")) {atomic_fetch_add(&published_usage,1); rc=reply(out,"{\"ok\":true,\"result\":null}");}
 else if(!strcmp(method,"fixture.usage_count")) {char value[80];snprintf(value,sizeof(value),"{\"ok\":true,\"result\":%u}",atomic_load(&published_usage));rc=reply(out,value);}
 else if(!strcmp(method,"request.complete"))"#)
            .replace(
                " else if(!strcmp(method,\"executor.execute\")",
                &format!("{code}\n else if(!strcmp(method,\"executor.execute\")"),
            );
        let source_path = directory.path().join("native.c");
        std::fs::write(&source_path, source).unwrap();
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg(&source_path)
            .arg("-o")
            .arg(&library)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (events, receiver) = mpsc::unbounded_channel();
        let callback: Arc<HostDispatcher> =
            Arc::new(move |context: HostCallContext, method, bytes| {
                if method == "host.http.do"
                    && let Some(dispatcher) = &dispatcher
                {
                    return dispatcher(context, method, bytes);
                }
                assert_eq!(method, "host.log");
                let value: Value = serde_json::from_slice(bytes).unwrap();
                let event = value["event"].as_str().unwrap().to_owned();
                if event == "execute" {
                    assert_eq!(
                        context
                            .request_context
                            .as_ref()
                            .unwrap()
                            .caller_scope
                            .as_ref(),
                        "client"
                    );
                }
                let _ = events.send((event, context.request_context));
                Ok(br#"{"ok":true,"result":{}}"#.to_vec())
            });
        let native = NativePlugin::load("coordinator-contract", &library, callback).unwrap();
        let adapter = PluginAdapter::register(native, CancellationToken::new(), b"plugins: []")
            .await
            .unwrap();
        Self {
            _directory: directory,
            adapter,
            events: receiver,
        }
    }
    async fn state(&self) -> Value {
        self.adapter
            .native
            .rpc(CancellationToken::new(), "fixture.state", &json!({}))
            .await
            .unwrap()
    }
    async fn completed(&mut self) {
        while let Some((event, _)) = self.events.recv().await {
            if event == "complete" {
                return;
            }
        }
        panic!("completion callback missing");
    }
}

fn coordinator(credentials: Vec<CredentialSnapshot>, retry: RetryConfig) -> Coordinator {
    let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
        strategy: Strategy::FillFirst,
        retry,
        ..Default::default()
    }));
    let registry = Arc::new(ModelRegistry::default());
    for credential in credentials {
        registry.register(
            credential.id.clone(),
            credential.provider.clone(),
            Arc::from([Arc::new(ModelInfo {
                id: "public".into(),
                ..Default::default()
            })]),
        );
        scheduler.register(Arc::new(credential)).unwrap();
    }
    Coordinator::new(
        Arc::new(Config::parse_yaml(b"port: 0\n").unwrap()),
        scheduler,
        registry,
        Arc::new(RuntimeTasks::default()),
    )
}
fn credential(id: &str, provider: &str) -> CredentialSnapshot {
    CredentialSnapshot {
        id: Arc::from(id),
        provider: Arc::from(provider),
        status: "active".into(),
        models: Arc::from([Arc::from("public")]),
        capacity: 1,
        ..Default::default()
    }
}
fn request(mode: &str) -> ExecutionRequest {
    let payload = Bytes::from_static(
        br#"{"model":"public","messages":[{"role":"user","content":"hello"}],"stream":false}"#,
    );
    let mut headers = HeaderMap::new();
    headers.insert("x-fixture-mode", mode.parse().unwrap());
    ExecutionRequest {
        model: "public".into(),
        original_payload: payload.clone(),
        payload,
        source_format: "openai".into(),
        response_format: "openai".into(),
        stream: false,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1/chat/completions".into(),
        headers,
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}
fn context() -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: Uuid::new_v4(),
        trace_id: "trace".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: "public".into(),
        route: "/v1/chat/completions".into(),
        source_format: "openai".into(),
        target_format: "openai".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "client".into(),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}
fn install_plugin(coordinator: &Coordinator, plugin: &PluginFixture) {
    let bridge = StreamBridge::new(
        tokio::runtime::Handle::current(),
        Arc::new(|_, _, _| unreachable!()),
    );
    coordinator.register_plugin_executor(
        "fixture".into(),
        plugin.adapter.clone(),
        bridge,
        Catalogs::embedded().unwrap().into(),
        Arc::from([]),
    );
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn credential_rejection_fails_over_without_cooling_and_completes_once_for_execute_and_count()
{
    for count in [false, true] {
        let mut plugin = PluginFixture::new().await;
        let coordinator = coordinator(
            vec![credential("c1", "fixture"), credential("c2", "fixture")],
            RetryConfig {
                request_retry: 2,
                max_retry_credentials: 5,
                ..Default::default()
            },
        );
        install_plugin(&coordinator, &plugin);
        let mut request_context = context();
        let log = Arc::new(oxyproxy_api::logging::RequestLogState::new(Some(
            request_context.request_id,
        )));
        Arc::make_mut(&mut request_context).http_log = Some(log.clone());
        assert!(log.trace_id().is_empty());
        let response = if count {
            coordinator
                .count_tokens(
                    request("reject-first"),
                    request_context.clone(),
                    CancellationToken::new(),
                )
                .await
        } else {
            coordinator
                .execute(
                    request("reject-first"),
                    request_context.clone(),
                    CancellationToken::new(),
                )
                .await
        }
        .unwrap();
        assert!(log.trace_id().ends_with(&format!(
            "-{}-{}",
            coordinator.scheduler.credential("c2").unwrap().auth_index,
            request_context.request_id
        )));
        assert!(!log.credits_used());
        assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok:c2");
        plugin.completed().await;
        let state = plugin.state().await;
        assert_eq!(state["before"], 1);
        assert_eq!(state["after"], 2);
        assert_eq!(state["c1"], 0);
        assert_eq!(state["c2"], 1);
        assert_eq!(state["complete"], 1);
        assert_eq!(state["succeeded"], 1);
        let lease = coordinator
            .scheduler
            .acquire(
                &SelectionRequest {
                    provider: "fixture".into(),
                    model: "public".into(),
                    pinned: Some("c1".into()),
                    ..Default::default()
                },
                Instant::now(),
            )
            .unwrap();
        assert_eq!(lease.credential.id.as_ref(), "c1");
        drop(lease);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejection_cap_default_403_and_accepted_failures_are_request_final() {
    for (mode, cap, after, calls, status, outcome) in [
        ("reject-all", 2, 2, 0, 403, "rejected"),
        ("reject-request", 0, 1, 0, 403, "rejected"),
        ("accepted-error", 0, 1, 1, 502, "failed"),
    ] {
        let mut plugin = PluginFixture::new().await;
        let coordinator = coordinator(
            vec![
                credential("c1", "fixture"),
                credential("c2", "fixture"),
                credential("c3", "fixture"),
            ],
            RetryConfig {
                request_retry: 3,
                max_retry_credentials: cap,
                ..Default::default()
            },
        );
        install_plugin(&coordinator, &plugin);
        let result = coordinator
            .execute(request(mode), context(), CancellationToken::new())
            .await;
        match result {
            Ok(response) => {
                assert_eq!(response.status.as_u16(), status);
                let _ = response.body.collect().await.unwrap();
            }
            Err(error) => {
                assert_eq!(error.status.as_u16(), status);
                assert!(error.accepted && error.stream_truncated);
            }
        }
        plugin.completed().await;
        let state = plugin.state().await;
        assert_eq!(state["after"], after);
        assert_eq!(state["c1"], calls);
        assert_eq!(state["c2"], 0);
        assert_eq!(state["complete"], 1);
        assert_eq!(state[outcome], 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_failure_retry_and_early_cancel_have_one_lifecycle_completion() {
    let mut plugin = PluginFixture::new().await;
    let coordinator = coordinator(
        vec![credential("c1", "fixture"), credential("c2", "fixture")],
        RetryConfig::default(),
    );
    install_plugin(&coordinator, &plugin);
    let response = coordinator
        .execute(request("error-first"), context(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok:c2");
    plugin.completed().await;
    let state = plugin.state().await;
    assert_eq!(state["c1"], 1);
    assert_eq!(state["c2"], 1);
    assert_eq!(state["complete"], 1);
    let cancel = CancellationToken::new();
    cancel.cancel();
    let error = match coordinator
        .execute(request("normal"), context(), cancel)
        .await
    {
        Err(error) => error,
        Ok(_) => panic!("canceled request executed"),
    };
    assert_eq!(error.status, StatusCode::REQUEST_TIMEOUT);
    plugin.completed().await;
    let state = plugin.state().await;
    assert_eq!(state["complete"], 2);
    assert_eq!(state["canceled"], 1);
    assert_eq!(state["before"], 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_model_not_found_rotates_credentials_and_cools_only_the_failed_model() {
    let mut plugin = PluginFixture::new().await;
    let coordinator = coordinator(
        vec![credential("c1", "fixture"), credential("c2", "fixture")],
        RetryConfig::default(),
    );
    install_plugin(&coordinator, &plugin);
    let response = coordinator
        .execute(
            request("model-not-found-first"),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok:c2");
    plugin.completed().await;
    coordinator.tasks.join().await.unwrap();
    let state = plugin.state().await;
    assert_eq!(state["before"], 1);
    assert_eq!(state["after"], 2);
    assert_eq!(state["c1"], 1);
    assert_eq!(state["c2"], 1);
    assert_eq!(state["complete"], 1);
    assert_eq!(state["succeeded"], 1);
    assert_eq!(state["failed"], 0);
    let cooldowns = coordinator.scheduler.cooldowns(Instant::now());
    assert_eq!(cooldowns.len(), 1);
    assert_eq!(cooldowns[0].credential_id.as_ref(), "c1");
    assert_eq!(cooldowns[0].provider.as_ref(), "fixture");
    assert_eq!(cooldowns[0].model.as_ref(), "public");
    assert_eq!(
        cooldowns[0].reason,
        oxyproxy_api::scheduler::CooldownReason::ModelSupport
    );
    assert!(!cooldowns[0].remaining.is_zero());
    let lease = coordinator
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "fixture".into(),
                model: "public".into(),
                ..Default::default()
            },
            Instant::now(),
        )
        .unwrap();
    assert_eq!(lease.credential.id.as_ref(), "c2");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_count_tokens_preserves_inference_for_optional_endpoints() {
    let mut plugin = PluginFixture::new().await;
    for (mode, cooled_model) in [
        ("count-capability-501", None),
        ("count-capability-implicit", None),
        ("count-capability-endpoint-404", None),
        ("count-capability-model-404", Some("public")),
        ("count-capability-credential-501", Some("")),
    ] {
        let coordinator = coordinator(
            vec![credential("c1", "fixture"), credential("c2", "fixture")],
            RetryConfig::default(),
        );
        install_plugin(&coordinator, &plugin);
        let response = coordinator
            .count_tokens(request(mode), context(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            response.body.collect().await.unwrap().to_bytes(),
            "ok:c2",
            "{mode}"
        );
        plugin.completed().await;
        coordinator.tasks.join().await.unwrap();
        let observation = coordinator
            .scheduler
            .auth_observation("c1", Instant::now(), chrono::Utc::now())
            .unwrap();
        assert_eq!(observation.failed, 1, "{mode}");
        let cooldowns = coordinator.scheduler.cooldowns(Instant::now());
        if let Some(model) = cooled_model {
            assert_eq!(cooldowns.len(), 1, "{mode}");
            assert_eq!(cooldowns[0].credential_id.as_ref(), "c1", "{mode}");
            assert_eq!(cooldowns[0].model.as_ref(), model, "{mode}");
        } else {
            let lease = coordinator
                .scheduler
                .acquire(
                    &SelectionRequest {
                        provider: "fixture".into(),
                        model: "public".into(),
                        pinned: Some("c1".into()),
                        ..Default::default()
                    },
                    Instant::now(),
                )
                .unwrap();
            assert_eq!(lease.credential.id.as_ref(), "c1", "{mode}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn home_ownership_survives_headers_and_releases_cumulatively_on_cancel_and_eof() {
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_base = format!("http://{}", upstream.local_addr().unwrap());
    let (streams, mut opened) = mpsc::unbounded_channel();
    let router = Router::new().route(
        "/chat/completions",
        post(move || {
            let streams = streams.clone();
            async move {
                let (send, receive) = mpsc::channel::<Result<Bytes, io::Error>>(4);
                streams.send(send).unwrap();
                Body::from_stream(stream::unfold(receive, |mut receive| async move {
                    receive.recv().await.map(|chunk| (chunk, receive))
                }))
            }
        }),
    );
    let upstream_task = tokio::spawn(async move {
        axum::serve(upstream, router).await.unwrap();
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let (released, mut release_frames) = mpsc::unbounded_channel::<ReleaseFrame>();
    let (usage_send, mut usage_frames) = mpsc::unbounded_channel::<Value>();
    let usage_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let dispatches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stop = CancellationToken::new();
    let peer_stop = stop.clone();
    let peer = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! { _ = peer_stop.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
            let cancel = peer_stop.clone();
            let base = upstream_base.clone();
            let released = released.clone();
            let usage_send = usage_send.clone();
            let usage_attempts = usage_attempts.clone();
            let dispatches = dispatches.clone();
            connections.spawn(async move {
                let mut connection = Connection::new(socket);
                let mut subscribed = false;
                let mut heartbeat = tokio::time::interval(Duration::from_millis(100));
                loop {
                    let frame = tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = heartbeat.tick(), if subscribed => {
                            connection.stream.write_all(b"*2\r\n$4\r\npong\r\n$0\r\n\r\n").await.unwrap();
                            continue;
                        }
                        frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => break }
                    };
                    let Frame::Array(Some(args)) = frame else { panic!("expected RESP command"); };
                    let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                    let body = match args[0].as_ref() {
                        b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                        b"SUBSCRIBE" => { subscribed = true; connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                        b"GET" if args[1] == "config" => Bytes::from_static(b"port: 0\n"),
                        b"RPOP" => {
                            let request: Value = serde_json::from_slice(&args[1]).unwrap();
                            let attempt = dispatches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            let rejection = match attempt {
                                0 => Some(json!({"type":"user_credits_insufficient","message":"insufficient user credits"})),
                                1 => Some(json!({"type":"user_period_limit_exceeded","message":"user period limit reached"})),
                                2 => Some(json!({"type":"model_cooldown","message":"initial Home cooldown","retry_after_ms":1,"request_retry":2})),
                                _ => None,
                            };
                            if let Some(error) = rejection {
                                let body = json!({"error":error}).to_string();
                                let wire = format!("${}\r\n{}\r\n", body.len(), body);
                                connection.stream.write_all(wire.as_bytes()).await.unwrap();
                                continue;
                            }
                            assert_eq!(request["concurrency_protocol"], 1);
                            if request["executor_plugins"].as_object().is_none_or(|plugins| plugins.is_empty()) {
                                assert_eq!(request["headers"]["Authorization"], "Bearer client-home-key");
                            }
                            else {
                                assert_eq!(request["executor_plugins"], json!({"coordinator-contract":["fixture"]}));
                            }
                            Bytes::from(json!({"selection_id":"home-selection","user_api_key":"downstream-key","model":"public","force_mapping":true,"original_alias":"home-public-alias","provider":"fixture","auth_index":"home-auth","concurrency":{"accounted":true,"credential_id":"home-auth","model":"public"},"auth":{"id":"home-auth","provider":"fixture","status":"active","metadata":{"email":"source@example.test"},"attributes":{"base_url":base,"api_key":"home-key"}}}).to_string())
                        }
                        b"LPUSH" if args[1] == "usage" => {
                            usage_send.send(serde_json::from_slice(&args[2]).unwrap()).unwrap();
                            if matches!(usage_attempts.fetch_add(1, std::sync::atomic::Ordering::SeqCst), 0 | 3) {
                                connection.stream.write_all(b"-ERR retry usage\r\n").await.unwrap();
                            } else {
                                connection.stream.write_all(b":1\r\n").await.unwrap();
                            }
                            continue;
                        }
                        b"LPUSH" if args[1] == "concurrency-release" => {
                            released.send(serde_json::from_slice(&args[2]).unwrap()).unwrap();
                            connection.stream.write_all(b":1\r\n").await.unwrap(); continue;
                        }
                        _ => panic!("unexpected Home command {args:?}"),
                    };
                    let mut wire = format!("${}\r\n", body.len()).into_bytes(); wire.extend_from_slice(&body); wire.extend_from_slice(b"\r\n");
                    connection.stream.write_all(&wire).await.unwrap();
                }
            });
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    });
    let transport = Arc::new(Transport::new(Default::default()).unwrap());
    let mut config = HomeConfig::new(authority);
    config.cluster_discovery = false;
    let client = HomeClient::new(config, transport.clone());
    let subscription_cancel = CancellationToken::new();
    let subscription_stop = subscription_cancel.clone();
    let subscription_client = client.clone();
    let (ready, ready_rx) = oneshot::channel();
    let subscription = tokio::spawn(async move {
        subscription_client
            .run_subscription(
                subscription_stop,
                |_| async { Ok(()) },
                || {
                    let _ = ready.send(());
                },
            )
            .await
    });
    ready_rx.await.unwrap();
    let flusher = ReleaseFlusher::new(
        client.clone(),
        Duration::from_millis(10),
        Duration::from_secs(1),
    );
    // No local credential or catalog exists: the Home grant is the only authority.
    let coordinator = coordinator(
        vec![],
        RetryConfig {
            max_retry_interval: Duration::from_secs(1),
            ..Default::default()
        },
    );
    coordinator.set_config(Arc::new(
        Config::parse_yaml(b"home:\n  enabled: true\nusage-statistics-enabled: false\n").unwrap(),
    ));
    coordinator.set_home(client.clone(), flusher.clone());
    coordinator.register_executor(
        "fixture".into(),
        Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
            "fixture".into(),
            transport,
            None,
            Arc::new(json!({"home":{"enabled":true}})),
            Arc::new(Catalogs::embedded().unwrap()),
            Some(client.clone()),
        ))),
    );
    for (code, status, message) in [
        (
            "user_credits_insufficient",
            StatusCode::PAYMENT_REQUIRED,
            "insufficient user credits",
        ),
        (
            "user_period_limit_exceeded",
            StatusCode::TOO_MANY_REQUESTS,
            "user period limit reached",
        ),
    ] {
        let error = coordinator
            .execute(request("normal"), context(), CancellationToken::new())
            .await
            .err()
            .expect("Home quota authority rejection");
        assert_eq!(error.status, status);
        assert_eq!(error.message.as_ref(), message);
        let body: Value = serde_json::from_slice(&error.body).unwrap();
        assert_eq!(body["error"]["code"], code);
        assert!(matches!(
            opened.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        assert!(flusher.idle());
    }
    let mut plugin = PluginFixture::new().await;
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    let publication_config = Arc::new(std::sync::RwLock::new(Arc::new(
        Config::parse_yaml(b"usage-statistics-enabled: false\n").unwrap(),
    )));
    let publication_plugins = Arc::new(std::sync::RwLock::new(Arc::from([plugin.adapter.clone()])));
    let redis = Arc::new(oxyproxy_api::runtime::redis_output::RedisOutput::new(
        publication_config.clone(),
        oxyproxy_api::http::legacy::ManagementAuth::new(Default::default()),
        Default::default(),
    ));
    redis.set_enabled(true);
    coordinator.set_usage_publisher(Some(Arc::new(
        oxyproxy_api::runtime::usage_publication::UsagePublication::new(
            redis.clone(),
            publication_config,
            publication_plugins.clone(),
        ),
    )));
    let mut first_request = request("normal");
    first_request.stream = true;
    first_request.metadata.insert(
        "home_dispatch_headers".into(),
        json!({"Authorization":"Bearer client-home-key"}),
    );
    let mut first_context = context();
    let home_log = Arc::new(oxyproxy_api::logging::RequestLogState::new(Some(
        first_context.request_id,
    )));
    Arc::make_mut(&mut first_context).http_log = Some(home_log.clone());
    let home_request_id = first_context.request_id;
    let mut first_call = tokio::spawn({
        let coordinator = coordinator.clone();
        let request = first_request.clone();
        async move {
            coordinator
                .execute(request, first_context, CancellationToken::new())
                .await
        }
    });
    let first_send = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            opened = opened.recv() => opened.unwrap(),
            result = &mut first_call => panic!("Home execution finished before opening upstream: {:?}", result.map(|r| r.err())),
        }
    })
    .await
    .expect("waiting for opened");
    first_send.send(Ok(Bytes::from_static(b"data: {\"id\":\"one\",\"model\":\"upstream-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n"))).await.unwrap();
    let mut first = first_call.await.unwrap().unwrap();
    assert!(
        home_log
            .trace_id()
            .ends_with(&format!("-home-auth-{home_request_id}"))
    );
    let first_frame = first
        .body
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert!(String::from_utf8_lossy(&first_frame).contains("home-public-alias"));
    assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));
    assert!(
        flusher.idle(),
        "headers/chunks must not release a Home grant"
    );
    coordinator.set_home(client.clone(), flusher.clone());
    let second_call = tokio::spawn({
        let coordinator = coordinator.clone();
        async move {
            coordinator
                .execute(first_request, context(), CancellationToken::new())
                .await
        }
    });
    let second_send = tokio::time::timeout(Duration::from_secs(5), opened.recv())
        .await
        .expect("waiting for opened")
        .unwrap();
    second_send.send(Ok(Bytes::from_static(b"data: {\"id\":\"two\",\"model\":\"upstream-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n"))).await.unwrap();
    let mut second = second_call.await.unwrap().unwrap();
    let second_frame = second
        .body
        .frame()
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert!(String::from_utf8_lossy(&second_frame).contains("home-public-alias"));
    assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));
    drop(second);
    drop(second_send);
    tokio::time::timeout(Duration::from_secs(5), plugin.completed())
        .await
        .expect("completion callback");
    assert!(!flusher.flush_once(&CancellationToken::new()).await);
    let release = tokio::time::timeout(Duration::from_secs(5), release_frames.recv())
        .await
        .expect("waiting for release_frames")
        .unwrap();
    assert_eq!(
        (
            release.credential_id.as_str(),
            release.model.as_str(),
            release.release_seq
        ),
        ("home-auth", "public", 1)
    );
    first_send.send(Ok(Bytes::from_static(b"data: {\"id\":\"one\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n"))).await.unwrap();
    drop(first_send);
    let _ = first.body.collect().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), plugin.completed())
        .await
        .expect("completion callback");
    assert!(!flusher.flush_once(&CancellationToken::new()).await);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), release_frames.recv())
            .await
            .expect("waiting for release_frames")
            .unwrap()
            .release_seq,
        2
    );
    assert!(flusher.idle());
    let state = plugin.state().await;
    assert_eq!(state["complete"], 2);
    assert_eq!(state["canceled"], 1);
    assert_eq!(state["succeeded"], 1);
    let failed_push = tokio::time::timeout(Duration::from_secs(5), usage_frames.recv())
        .await
        .expect("waiting for usage_frames")
        .unwrap();
    let retried_push = tokio::time::timeout(Duration::from_secs(5), usage_frames.recv())
        .await
        .expect("waiting for usage_frames")
        .unwrap();
    assert_eq!(
        failed_push, retried_push,
        "failed LPUSH must retain exact execution identity/payload"
    );
    assert_eq!(retried_push["failed"], true);
    assert_eq!(retried_push["tokens"]["input_tokens"], 0);
    assert_eq!(retried_push["tokens"]["output_tokens"], 0);
    assert_eq!(retried_push["tokens"]["total_tokens"], 0);
    assert_eq!(retried_push["tokens"]["cache_read_tokens_present"], true);
    let usage = tokio::time::timeout(Duration::from_secs(5), usage_frames.recv())
        .await
        .expect("waiting for usage_frames")
        .unwrap();
    assert_eq!(usage["tokens"]["input_tokens"], 1);
    assert_eq!(usage["tokens"]["output_tokens"], 1);
    assert_eq!(usage["tokens"]["total_tokens"], 2);
    assert_eq!(usage["selection_id"], "home-selection");
    assert_eq!(
        usage["home_selection"],
        json!({"reused":false,"model":"public"})
    );
    assert_eq!(usage["auth_id"], "home-auth");
    assert_eq!(usage["auth_index"], "home-auth");
    assert_eq!(usage["source"], "home-key");
    assert_eq!(usage["api_key"], "downstream-key");
    assert_eq!(usage["trace_id"], "trace");
    assert_eq!(usage["endpoint"], "/v1/chat/completions");
    assert_ne!(usage["execution_id"], retried_push["execution_id"]);
    let image_payload = json!({
        "usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5},
        "tool_usage":{"image_gen":{"input_tokens":1,"output_tokens":2,"total_tokens":3,"cost":"0.04"}},
        "output":[{"type":"image_generation_call","status":"completed","result":"image"}]
    }).to_string();
    let code = plugin_reply_code(
        "executor.execute",
        json!({
            "Payload":STANDARD.encode(&image_payload),"attribution":{"source":"plugin-account"}
        }),
    );
    let mut image_plugin = PluginFixture::with_code(&code).await;
    install_plugin(&coordinator, &image_plugin);
    *publication_plugins.write().unwrap() = Arc::from([image_plugin.adapter.clone()]);
    let response = coordinator
        .execute(request("normal"), context(), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(
        response.body.collect().await.unwrap().to_bytes().as_ref(),
        image_payload.as_bytes()
    );
    tokio::time::timeout(Duration::from_secs(5), image_plugin.completed())
        .await
        .expect("completion callback");
    // Shutdown drains the primary record after a failed delivery.
    let failed_primary = tokio::time::timeout(Duration::from_secs(5), usage_frames.recv())
        .await
        .expect("waiting for usage_frames")
        .unwrap();
    coordinator.tasks.cancel.cancel();
    let retried_primary = tokio::time::timeout(Duration::from_secs(5), usage_frames.recv())
        .await
        .expect("waiting for usage_frames")
        .unwrap();
    assert_eq!(failed_primary, retried_primary);
    assert_eq!(
        retried_primary["executor_type"],
        "plugin:coordinator-contract"
    );
    assert_eq!(retried_primary["source"], "plugin-account");
    assert_eq!(retried_primary["tokens"]["total_tokens"], 5);
    assert_eq!(
        plugin
            .adapter
            .native
            .rpc::<u64>(CancellationToken::new(), "fixture.usage_count", &json!({}))
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        image_plugin
            .adapter
            .native
            .rpc::<u64>(CancellationToken::new(), "fixture.usage_count", &json!({}))
            .await
            .unwrap(),
        1
    );
    assert_eq!(redis.pop_oldest(10).await.len(), 0);
    assert!(!flusher.flush_once(&CancellationToken::new()).await);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), release_frames.recv())
            .await
            .expect("waiting for release_frames")
            .unwrap()
            .release_seq,
        3
    );
    assert!(coordinator.scheduler.credentials().is_empty());
    coordinator.clear_home();
    assert!(
        coordinator
            .execute(request("normal"), context(), CancellationToken::new())
            .await
            .is_err()
    );
    let tasks = coordinator.tasks.clone();
    drop(coordinator);
    Arc::try_unwrap(tasks)
        .ok()
        .expect("runtime task owner")
        .shutdown()
        .await
        .unwrap();
    subscription_cancel.cancel();
    let _ = subscription.await.unwrap();
    client.close();
    stop.cancel();
    peer.await.unwrap();
    upstream_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_http_keeps_authorization_and_completion_until_body_eof() {
    let mut plugin = PluginFixture::new().await;
    let coordinator = coordinator(
        vec![credential("c1", "fixture"), credential("c2", "fixture")],
        RetryConfig::default(),
    );
    install_plugin(&coordinator, &plugin);
    let mut scoped = (*context()).clone();
    scoped.scope.credentials = Some(Arc::new([Arc::from("c2")].into_iter().collect()));
    let response = coordinator
        .http_request(
            PreparedRequest {
                method: Method::GET,
                url: url::Url::parse("https://example.test/status").unwrap(),
                headers: HeaderMap::new(),
                body: Bytes::new(),
                proxy_override: None,
            },
            Arc::new(scoped),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "http:c2");
    plugin.completed().await;
    assert_eq!(plugin.state().await["complete"], 1);
    assert_eq!(plugin.state().await["before"], 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_executor_http_callbacks_follow_proxy_precedence() {
    use oxyproxy_api::plugin::HostServices;

    let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/quota", origin.local_addr().unwrap());
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let (hits, mut received) = mpsc::unbounded_channel();
    let stop = CancellationToken::new();
    let servers = [(origin, "origin"), (proxy, "proxy")].map(|(listener, name)| {
        let hits = hits.clone();
        let router = Router::new().fallback(move || {
            let hits = hits.clone();
            async move {
                hits.send(name).unwrap();
                "ok"
            }
        });
        let stop = stop.clone();
        tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await
                .unwrap();
        })
    });
    let services = HostServices::bootstrap(
        Arc::new(json!({"proxy-url":proxy_url})),
        Arc::new(Transport::new(Default::default()).unwrap()),
    )
    .unwrap();
    let http = json!({"url":url}).to_string();
    let code = [
        ("executor.execute", json!({"Payload":"b2s="})),
        ("executor.count_tokens", json!({"Payload":"b2s="})),
        ("executor.execute_stream", json!({"chunks":[{"Payload":"b2s="}]})),
        ("executor.http_request", json!({"Body":"b2s="})),
    ].map(|(method, response)| {
        format!(r#" else if(!strcmp(method,{})) {{
          const char *request={}; buffer result={{0}};
          rc=host->call(host->host_ctx,"host.http.do",(const uint8_t *)request,strlen(request),&result);
          if(result.ptr) host->free_buffer(result.ptr,result.len);
          if(!rc) rc=reply(out,{});
        }}"#,json!(method),json!(http),json!(json!({"ok":true,"result":response}).to_string()))
    }).join("\n");
    let dispatcher = services.dispatcher();
    let plugin = PluginFixture::with_dispatcher(&code, Some(dispatcher.clone())).await;
    let bridge = StreamBridge::new(tokio::runtime::Handle::current(), dispatcher);
    let mut auth = credential("c1", "fixture");
    let cancel = CancellationToken::new();
    for (configured, override_url, expected) in [
        ("", None, "proxy"),
        ("direct", Some(" "), "origin"),
        ("direct", Some(proxy_url.as_str()), "proxy"),
        (proxy_url.as_str(), Some(" direct "), "origin"),
    ] {
        auth.proxy_url = Arc::from(configured);
        let mut input = request("normal");
        input.proxy_override = override_url.map(Arc::from);
        for operation in ["generate", "count_tokens"] {
            input.operation = operation.into();
            let response = plugin
                .adapter
                .execute_request_with_context(
                    &input,
                    &auth,
                    b"{}",
                    "openai",
                    cancel.clone(),
                    context(),
                )
                .await
                .unwrap();
            assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok");
            assert_eq!(
                received.try_recv().unwrap(),
                expected,
                "{operation}, {configured:?}, {override_url:?}"
            );
        }
        input.operation = "generate".into();
        input.stream = true;
        let response = plugin
            .adapter
            .execute_request_stream_with_context(
                &bridge,
                &input,
                &auth,
                b"{}",
                "openai",
                cancel.clone(),
                context(),
            )
            .await
            .unwrap();
        assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok");
        assert_eq!(
            received.try_recv().unwrap(),
            expected,
            "stream, {configured:?}, {override_url:?}"
        );
    }
    auth.proxy_url = "direct".into();
    let response = plugin
        .adapter
        .http_request_with_context(
            &PreparedRequest {
                method: Method::GET,
                url: url.parse().unwrap(),
                headers: HeaderMap::new(),
                body: Bytes::new(),
                proxy_override: None,
            },
            &auth,
            b"{}",
            cancel,
            context(),
        )
        .await
        .unwrap();
    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok");
    assert_eq!(received.try_recv().unwrap(), "origin");
    let response = plugin
        .adapter
        .http_request_with_context(
            &PreparedRequest {
                method: Method::GET,
                url: url.parse().unwrap(),
                headers: HeaderMap::new(),
                body: Bytes::new(),
                proxy_override: Some(Arc::from(proxy_url.as_str())),
            },
            &auth,
            b"{}",
            CancellationToken::new(),
            context(),
        )
        .await
        .unwrap();
    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok");
    assert_eq!(received.try_recv().unwrap(), "origin");
    stop.cancel();
    for server in servers {
        server.await.unwrap();
    }
}

fn plugin_reply_code(method: &str, result: Value) -> String {
    let reply = json!({"ok":true,"result":result}).to_string();
    format!(
        " else if(!strcmp(method,{})) rc=reply(out,{});",
        json!(method),
        json!(reply)
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_finalizes_one_persisted_request_log() {
    let directory = tempfile::tempdir().unwrap();
    let code = plugin_reply_code("executor.execute_stream", json!({"chunks":[]}));
    let mut plugin = PluginFixture::with_code(&code).await;
    let coordinator = coordinator(vec![credential("c1", "fixture")], RetryConfig::default());
    install_plugin(&coordinator, &plugin);
    let log_directory = directory.path().join("logs");
    let logger = Arc::new(oxyproxy_api::logging::Logger::new(
        oxyproxy_api::logging::LoggingConfig {
            request_log: true,
            commercial_mode: false,
            error_logs_max_files: 10,
            logs_max_total_size_mb: 0,
            directory: log_directory.clone(),
            version: "contract".into(),
        },
    ));
    coordinator.set_logger(logger.clone());
    let mut scoped = (*context()).clone();
    let capture = logger
        .begin(oxyproxy_api::logging::RequestInfo::new(
            "/v1/chat/completions".into(),
            "POST".into(),
            HeaderMap::new(),
            scoped.request_id.to_string(),
        ))
        .unwrap()
        .unwrap();
    capture
        .append_request_chunk(b"request-body-before-cancel")
        .unwrap();
    capture.request_body_complete();
    scoped.request_capture = Some(capture.clone());
    let mut request = request("normal");
    request.stream = true;
    let response = coordinator
        .execute(request, Arc::new(scoped), CancellationToken::new())
        .await
        .unwrap();
    assert!(!capture.is_closed());
    assert!(
        !log_directory.exists(),
        "returning headers is not operation completion"
    );
    drop(response);
    plugin.completed().await;
    let tasks = coordinator.tasks.clone();
    drop(coordinator);
    Arc::try_unwrap(tasks)
        .ok()
        .expect("coordinator tasks drained")
        .shutdown()
        .await
        .unwrap();
    assert!(capture.is_closed());
    let logs = std::fs::read_dir(log_directory)
        .unwrap()
        .map(|file| file.unwrap().path())
        .collect::<Vec<_>>();
    assert_eq!(logs.len(), 1);
    assert!(
        std::fs::read_to_string(&logs[0])
            .unwrap()
            .contains("request-body-before-cancel")
    );
    assert!(
        logger.finish(&capture).await.unwrap().is_none(),
        "completion is once-only"
    );
}

fn transform_client_response(
    mut response: oxyproxy_api::core::ExecutionResponse,
) -> oxyproxy_api::core::execution::ResponseTransformFuture {
    Box::pin(async move {
        response.body = Body::from_stream(response.body.into_data_stream().map(|chunk| {
            chunk.map(|chunk| {
                let mut bytes = b"client-visible:".to_vec();
                bytes.extend_from_slice(&chunk);
                Bytes::from(bytes)
            })
        }));
        Ok(response)
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selection_only_model_preserves_wire_response_and_transformed_log_identity() {
    let directory = tempfile::tempdir().unwrap();
    let payload = r#"{"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}"#;
    let reply = json!({"ok":true,"result":{"Payload":STANDARD.encode(payload)}}).to_string();
    let code = format!(
        " else if(!strcmp(method,\"executor.execute\")) {{ if(!strstr(input,\"\\\"Model\\\":\\\"agent-original\\\"\")) return 1; rc=reply(out,{}); }}",
        json!(reply)
    );
    let mut plugin = PluginFixture::with_code(&code).await;
    let coordinator = coordinator(vec![credential("c1", "fixture")], RetryConfig::default());
    install_plugin(&coordinator, &plugin);
    let logs = directory.path().join("logs");
    let logger = Arc::new(oxyproxy_api::logging::Logger::new(
        oxyproxy_api::logging::LoggingConfig {
            request_log: true,
            commercial_mode: false,
            error_logs_max_files: 10,
            logs_max_total_size_mb: 0,
            directory: logs.clone(),
            version: "test".into(),
        },
    ));
    coordinator.set_logger(logger.clone());
    let mut scoped = (*context()).clone();
    scoped.requested_model = "agent-original".into();
    let capture = logger
        .begin(oxyproxy_api::logging::RequestInfo::new(
            "/v1/completions".into(),
            "POST".into(),
            HeaderMap::new(),
            scoped.request_id.to_string(),
        ))
        .unwrap()
        .unwrap();
    capture.request_body_complete();
    scoped.request_capture = Some(capture.clone());
    let mut request = request("normal");
    request.model = "agent-original".into();
    request
        .metadata
        .insert("auth_selection_model".into(), json!("public"));
    request
        .metadata
        .insert("forced_provider".into(), json!("fixture"));
    let response = coordinator
        .execute_with_response_transform(
            request,
            Arc::new(scoped),
            CancellationToken::new(),
            oxyproxy_api::core::execution::ResponseTransform::Function(transform_client_response),
            None,
        )
        .await
        .unwrap();
    let expected = format!("client-visible:{payload}");
    assert_eq!(
        response.body.collect().await.unwrap().to_bytes().as_ref(),
        expected.as_bytes()
    );
    plugin.completed().await;
    assert!(capture.is_closed());
    let path = std::fs::read_dir(logs)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert!(std::fs::read_to_string(path).unwrap().contains(&expected));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_auth_refresh_keeps_native_inference_and_applies_refreshed_attributes() {
    let (sent, mut seen) = mpsc::unbounded_channel();
    let router = Router::new().route("/chat/completions", post(move |headers:HeaderMap| { let sent=sent.clone(); async move {
        sent.send(headers["authorization"].to_str().unwrap().to_owned()).unwrap();
        axum::Json(json!({"id":"chat","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"native"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}))
    }}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let refreshed = STANDARD.encode(json!({"refresh_token":"refresh","expires_at":0}).to_string());
    let code = plugin_reply_code(
        "auth.refresh",
        json!({"Auth":{"StorageJSON":refreshed,"Attributes":{"api_key":"fresh-key"}},"NextRefreshAfter":"2099-01-01T00:00:00Z"}),
    );
    let mut plugin = PluginFixture::with_code(&code).await;
    let mut auth = credential("c1", "fixture");
    auth.attributes.insert("base_url".into(), base);
    auth.attributes
        .insert("api_key".into(), "expired-key".into());
    auth.metadata
        .insert("refresh_token".into(), json!("refresh"));
    auth.metadata.insert("expires_at".into(), json!(0));
    let coordinator = coordinator(vec![auth], RetryConfig::default());
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    coordinator
        .register_plugin_auth_provider("fixture".into(), plugin.adapter.clone())
        .unwrap();
    coordinator.register_executor(
        "fixture".into(),
        Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
            "fixture".into(),
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        ))),
    );
    let scoped = (*context()).clone();
    let response = coordinator
        .execute(
            request("normal"),
            Arc::new(scoped),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&response.body.collect().await.unwrap().to_bytes())
            .contains("native")
    );
    plugin.completed().await;
    assert_eq!(seen.recv().await.unwrap(), "Bearer fresh-key");
    let refreshed = coordinator.scheduler.credential("c1").unwrap();
    let response = coordinator
        .execute(request("normal"), context(), CancellationToken::new())
        .await
        .unwrap();
    response.body.collect().await.unwrap();
    assert_eq!(seen.recv().await.unwrap(), "Bearer fresh-key");
    assert_eq!(
        coordinator
            .scheduler
            .credential("c1")
            .unwrap()
            .credential_version,
        refreshed.credential_version
    );
    assert_eq!(
        plugin.state().await["c1"],
        0,
        "plugin must not replace native inference"
    );
    server.abort();
}

fn install_native_generation(coordinator: &Coordinator, provider: &str) {
    coordinator.register_executor(
        provider.into(),
        Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
            provider.into(),
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        ))),
    );
}

#[tokio::test(start_paused = true)]
async fn standalone_retry_waits_for_transient_pool_recovery_before_spending_the_round() {
    for (cap, retries) in [(0, 1), (1, 1), (0, 2), (1, 2)] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = calls.clone();
        let router = Router::new().route("/chat/completions", post(move || {
            let seen = seen.clone();
            async move {
                let mut calls = seen.lock().unwrap();
                calls.push(tokio::time::Instant::now());
                if calls.len() < retries as usize + 1 {
                    (StatusCode::INTERNAL_SERVER_ERROR, Body::from("temporary failure"))
                } else {
                    (StatusCode::OK, Body::from(r#"{"id":"ok","object":"chat.completion","model":"public","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}"#))
                }
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut auth = credential("c1", "compatible");
        auth.attributes.insert(
            "base_url".into(),
            format!("http://{}", listener.local_addr().unwrap()),
        );
        auth.attributes.insert("api_key".into(), "c1".into());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let coordinator = coordinator(
            vec![auth],
            RetryConfig {
                request_retry: retries,
                max_retry_interval: Duration::from_secs(90),
                max_retry_credentials: cap,
            },
        );
        install_native_generation(&coordinator, "compatible");
        let running = coordinator.clone();
        let execution = tokio::spawn(async move {
            let response = running
                .execute(
                    request("round-recovery"),
                    context(),
                    CancellationToken::new(),
                )
                .await?;
            let status = response.status;
            response.body.collect().await.unwrap();
            Ok::<_, oxyproxy_api::core::ExecutionError>(status)
        });
        // Keep the runtime runnable: network I/O must not auto-advance the paused clock.
        for round in 0..retries as usize {
            let mut cooling = false;
            for _ in 0..100_000 {
                tokio::task::yield_now().await;
                if calls.lock().unwrap().len() == round + 1
                    && !coordinator
                        .scheduler
                        .cooldowns(tokio::time::Instant::now().into_std())
                        .is_empty()
                {
                    cooling = true;
                    break;
                }
                assert!(
                    !execution.is_finished(),
                    "retry returned before recovery, cap={cap}"
                );
            }
            assert!(
                cooling,
                "upstream attempt did not install its cooldown, cap={cap}"
            );
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            tokio::time::advance(Duration::from_secs(59)).await;
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert_eq!(calls.lock().unwrap().len(), round + 1);
            assert!(!execution.is_finished());
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        for _ in 0..100_000 {
            if execution.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            execution.is_finished(),
            "retry did not execute after recovery, cap={cap}"
        );
        assert_eq!(execution.await.unwrap().unwrap(), StatusCode::OK);
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), retries as usize + 1);
        for pair in calls.windows(2) {
            assert_eq!(pair[1] - pair[0], Duration::from_secs(60));
        }
        drop(calls);
        coordinator.tasks.join().await.unwrap();
        server.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn standalone_ordinary_quota_retry_obeys_ten_second_floor_and_wait_ceiling() {
    for ceiling in [5, 15] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = calls.clone();
        let router = Router::new().route("/chat/completions", post(move || {
            let seen = seen.clone();
            async move {
                let mut calls = seen.lock().unwrap();
                calls.push(tokio::time::Instant::now());
                if calls.len() == 1 {
                    (StatusCode::TOO_MANY_REQUESTS, Body::from("quota exceeded"))
                } else {
                    (StatusCode::OK, Body::from(r#"{"id":"ok","object":"chat.completion","model":"public","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}"#))
                }
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut auth = credential("c1", "compatible");
        auth.attributes.insert("api_key".into(), "c1".into());
        auth.attributes.insert(
            "base_url".into(),
            format!("http://{}", listener.local_addr().unwrap()),
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let coordinator = coordinator(
            vec![auth],
            RetryConfig {
                request_retry: 1,
                max_retry_interval: Duration::from_secs(ceiling),
                ..Default::default()
            },
        );
        install_native_generation(&coordinator, "compatible");
        let running = coordinator.clone();
        let start = tokio::time::Instant::now();
        let execution = tokio::spawn(async move {
            let response = running
                .execute(request("quota-floor"), context(), CancellationToken::new())
                .await?;
            let status = response.status;
            response.body.collect().await.unwrap();
            Ok::<_, oxyproxy_api::core::ExecutionError>(status)
        });
        let mut cooling = false;
        for _ in 0..100_000 {
            tokio::task::yield_now().await;
            if !coordinator
                .scheduler
                .cooldowns(tokio::time::Instant::now().into_std())
                .is_empty()
            {
                cooling = true;
                break;
            }
        }
        assert!(cooling);
        for _ in 0..100_000 {
            if ceiling > 5 || execution.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        if ceiling == 5 {
            assert!(
                execution.is_finished(),
                "five-second ceiling must refuse the retry"
            );
            assert_eq!(
                execution.await.unwrap().unwrap_err().status,
                StatusCode::TOO_MANY_REQUESTS
            );
            assert_eq!(calls.lock().unwrap().len(), 1);
            assert_eq!(tokio::time::Instant::now(), start);
        } else {
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            tokio::time::advance(Duration::from_secs(9)).await;
            for _ in 0..10 {
                tokio::task::yield_now().await;
            }
            assert_eq!(calls.lock().unwrap().len(), 1);
            assert!(!execution.is_finished());
            tokio::time::advance(Duration::from_secs(1)).await;
            for _ in 0..100_000 {
                if execution.is_finished() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(execution.is_finished());
            assert_eq!(execution.await.unwrap().unwrap(), StatusCode::OK);
            let calls = calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            assert_eq!(calls[1] - calls[0], Duration::from_secs(10));
        }
        coordinator.tasks.join().await.unwrap();
        server.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn standalone_never_round_recovery_only_retries_the_bound_credential() {
    for source in ["explicit", "lcp"] {
        for cap in [0, 1] {
            for outcome in ["transient", "exhausted", "quota"] {
                let calls = Arc::new(Mutex::new(Vec::new()));
                let seen = calls.clone();
                let router = Router::new().route("/chat/completions", post(move |headers: HeaderMap| {
                    let seen = seen.clone();
                    async move {
                        let mut calls = seen.lock().unwrap();
                        calls.push((headers["authorization"].to_str().unwrap().to_owned(), tokio::time::Instant::now()));
                        if calls.len() == 1 {
                            (if outcome == "quota" { StatusCode::TOO_MANY_REQUESTS } else { StatusCode::INTERNAL_SERVER_ERROR }, Body::from("temporary failure"))
                        } else {
                            (StatusCode::OK, Body::from(r#"{"id":"ok","object":"chat.completion","model":"public","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}"#))
                        }
                    }
                }));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let base = format!("http://{}", listener.local_addr().unwrap());
                let server =
                    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
                let mut auths = vec![
                    credential("c1", "compatible"),
                    credential("c2", "compatible"),
                ];
                for auth in &mut auths {
                    auth.attributes
                        .insert("api_key".into(), auth.id.to_string());
                    auth.attributes.insert("base_url".into(), base.clone());
                }
                if outcome == "exhausted" {
                    auths[0].metadata.insert("request_retry".into(), json!(0));
                }
                let retry = RetryConfig {
                    request_retry: 1,
                    max_retry_interval: Duration::from_secs(90),
                    max_retry_credentials: cap,
                };
                let coordinator = coordinator(auths, retry);
                coordinator.scheduler.configure(SchedulerConfig {
                    strategy: Strategy::FillFirst,
                    retry,
                    affinity: oxyproxy_api::scheduler::AffinityConfig {
                        enabled: true,
                        rebind: oxyproxy_api::scheduler::RebindPolicy::Never,
                        ..Default::default()
                    },
                    ..Default::default()
                });
                install_native_generation(&coordinator, "compatible");
                let mut input = request("never-recovery");
                if source == "explicit" {
                    input
                        .headers
                        .insert("x-session-id", "same-session".parse().unwrap());
                }
                let start = tokio::time::Instant::now();
                let running = coordinator.clone();
                let execution = tokio::spawn(async move {
                    let response = running
                        .execute(input, context(), CancellationToken::new())
                        .await?;
                    response.body.collect().await.unwrap();
                    Ok::<_, oxyproxy_api::core::ExecutionError>(response.status)
                });
                if outcome == "transient" {
                    let mut cooling = false;
                    for _ in 0..100_000 {
                        tokio::task::yield_now().await;
                        if !coordinator
                            .scheduler
                            .cooldowns(tokio::time::Instant::now().into_std())
                            .is_empty()
                        {
                            cooling = true;
                            break;
                        }
                    }
                    assert!(cooling, "{source}/{cap}: no bound cooldown");
                    for _ in 0..10 {
                        tokio::task::yield_now().await;
                    }
                    assert!(
                        !execution.is_finished(),
                        "{source}/{cap}: spent round on unbound ready credential"
                    );
                    tokio::time::advance(Duration::from_secs(59)).await;
                    for _ in 0..10 {
                        tokio::task::yield_now().await;
                    }
                    assert!(!execution.is_finished());
                    assert_eq!(calls.lock().unwrap().len(), 1);
                    tokio::time::advance(Duration::from_secs(1)).await;
                }
                for _ in 0..100_000 {
                    if execution.is_finished() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                assert!(
                    execution.is_finished(),
                    "{source}/{cap}/{outcome}: waited for wrong credential"
                );
                let result = execution.await.unwrap();
                let calls = calls.lock().unwrap();
                assert!(
                    calls.iter().all(|(key, _)| key == "Bearer c1"),
                    "{source}/{cap}/{outcome}"
                );
                if outcome == "transient" {
                    assert_eq!(result.unwrap(), StatusCode::OK);
                    assert_eq!(calls.len(), 2);
                    assert_eq!(calls[1].1 - calls[0].1, Duration::from_secs(60));
                } else {
                    assert_eq!(
                        result.unwrap_err().status,
                        if outcome == "quota" {
                            StatusCode::TOO_MANY_REQUESTS
                        } else {
                            StatusCode::INTERNAL_SERVER_ERROR
                        }
                    );
                    assert_eq!(calls.len(), 1);
                    assert_eq!(tokio::time::Instant::now(), start);
                }
                drop(calls);
                coordinator.tasks.join().await.unwrap();
                server.abort();
            }
        }
    }
}

#[tokio::test]
async fn standalone_round_error_eligibility_preserves_same_round_failover_and_immediate_retries() {
    for (cap, status) in [
        (0, StatusCode::PAYMENT_REQUIRED),
        (1, StatusCode::PAYMENT_REQUIRED),
        (0, StatusCode::INTERNAL_SERVER_ERROR),
        (1, StatusCode::INTERNAL_SERVER_ERROR),
    ] {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = calls.clone();
        let router = Router::new().route(
            "/chat/completions",
            post(move |headers: HeaderMap| {
                let seen = seen.clone();
                async move {
                    seen.lock()
                        .unwrap()
                        .push(headers["authorization"].to_str().unwrap().to_owned());
                    (status, "upstream failure")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let mut auths = vec![
            credential("c1", "compatible"),
            credential("c2", "compatible"),
        ];
        for auth in &mut auths {
            auth.attributes
                .insert("api_key".into(), auth.id.to_string());
            auth.attributes.insert("base_url".into(), base.clone());
            auth.metadata.insert("disable_cooling".into(), json!(true));
        }
        let coordinator = coordinator(
            auths,
            RetryConfig {
                request_retry: 2,
                max_retry_credentials: cap,
                ..Default::default()
            },
        );
        install_native_generation(&coordinator, "compatible");
        let error = coordinator
            .execute(
                request("nonretryable-round"),
                context(),
                CancellationToken::new(),
            )
            .await
            .err()
            .expect("upstream failure should remain an error");
        assert_eq!(error.status, status);
        let round = if cap == 0 {
            vec!["Bearer c1", "Bearer c2"]
        } else {
            vec!["Bearer c1"]
        };
        assert_eq!(
            *calls.lock().unwrap(),
            round.repeat(if status == StatusCode::PAYMENT_REQUIRED {
                1
            } else {
                3
            })
        );
        coordinator.tasks.join().await.unwrap();
        server.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn standalone_round_recovery_ignores_unreachable_credentials_and_excessive_waits() {
    for constraint in [
        "scope", "pin", "provider", "model", "disabled", "budget", "ceiling",
    ] {
        let calls = Arc::new(Mutex::new(0));
        let seen = calls.clone();
        let router = Router::new().route(
            "/chat/completions",
            post(move || {
                let seen = seen.clone();
                async move {
                    *seen.lock().unwrap() += 1;
                    (StatusCode::INTERNAL_SERVER_ERROR, "temporary failure")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let mut first = credential("c1", "compatible");
        first.attributes.insert("api_key".into(), "c1".into());
        first.attributes.insert("base_url".into(), base);
        first.metadata.insert(
            "request_retry".into(),
            json!(if constraint == "ceiling" { 1 } else { 0 }),
        );
        let mut unreachable = credential(
            "c2",
            if constraint == "provider" {
                "other"
            } else {
                "compatible"
            },
        );
        if constraint == "model" {
            unreachable.models = Arc::from([Arc::from("different")]);
        }
        if constraint == "budget" {
            unreachable
                .metadata
                .insert("request_retry".into(), json!(0));
        }
        let coordinator = coordinator(
            vec![first, unreachable],
            RetryConfig {
                request_retry: 2,
                max_retry_interval: Duration::from_secs(if constraint == "ceiling" {
                    59
                } else {
                    90
                }),
                ..Default::default()
            },
        );
        install_native_generation(&coordinator, "compatible");
        install_native_generation(&coordinator, "other");
        // A cooling credential must not cause a wait if this request cannot ever select it.
        if constraint != "model" {
            let lease = coordinator
                .scheduler
                .acquire(
                    &SelectionRequest {
                        provider: if constraint == "provider" {
                            "other"
                        } else {
                            "compatible"
                        }
                        .into(),
                        model: "public".into(),
                        pinned: Some("c2".into()),
                        ..Default::default()
                    },
                    tokio::time::Instant::now().into_std(),
                )
                .unwrap();
            coordinator.scheduler.complete_at(
                lease,
                oxyproxy_api::core::AttemptOutcome {
                    status: Some(500),
                    ..Default::default()
                },
                tokio::time::Instant::now().into_std(),
            );
        }
        if constraint == "disabled" {
            let mut disabled = (*coordinator.scheduler.credential("c2").unwrap()).clone();
            disabled.disabled = true;
            coordinator.scheduler.register(Arc::new(disabled)).unwrap();
        }
        let mut input = request("unreachable-recovery");
        if constraint == "pin" {
            input.metadata.insert("auth_id".into(), json!("c1"));
        }
        if constraint == "provider" {
            input
                .metadata
                .insert("forced_provider".into(), json!("compatible"));
        }
        let mut supplied = context();
        if constraint == "scope" || constraint == "ceiling" {
            Arc::make_mut(&mut supplied).scope.credentials =
                Some(Arc::new([Arc::from("c1")].into_iter().collect()));
        }
        let start = tokio::time::Instant::now();
        let running = coordinator.clone();
        let execution = tokio::spawn(async move {
            running
                .execute(input, supplied, CancellationToken::new())
                .await
        });
        for _ in 0..100_000 {
            if execution.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            execution.is_finished(),
            "waited for unreachable recovery: {constraint}"
        );
        assert_eq!(
            execution
                .await
                .unwrap()
                .err()
                .expect("500 must fail")
                .status,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(*calls.lock().unwrap(), 1, "{constraint}");
        assert_eq!(tokio::time::Instant::now(), start, "{constraint}");
        coordinator.tasks.join().await.unwrap();
        server.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn standalone_round_recovery_checks_the_blocked_credentials_stored_failure() {
    for credential_scoped in [false, true] {
        for (status, wait) in [(404, 0), (403, 1800), (429, 1), (500, 60)] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let seen = calls.clone();
            let router = Router::new().route("/chat/completions", post(move |headers: HeaderMap| {
                let seen = seen.clone();
                async move {
                    let authorization = headers["authorization"].to_str().unwrap().to_owned();
                    seen.lock().unwrap().push(authorization.clone());
                    if authorization == "Bearer c1" {
                        (StatusCode::INTERNAL_SERVER_ERROR, Body::from("temporary failure"))
                    } else {
                        (StatusCode::OK, Body::from(r#"{"id":"ok","object":"chat.completion","model":"public","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}"#))
                    }
                }
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            let mut auths = vec![
                credential("c1", "compatible"),
                credential("c2", "compatible"),
            ];
            for auth in &mut auths {
                auth.attributes
                    .insert("api_key".into(), auth.id.to_string());
                auth.attributes.insert("base_url".into(), base.clone());
            }
            auths[0].metadata.insert("request_retry".into(), json!(0));
            let coordinator = coordinator(
                auths,
                RetryConfig {
                    request_retry: 1,
                    max_retry_interval: Duration::from_secs(13 * 3600),
                    ..Default::default()
                },
            );
            install_native_generation(&coordinator, "compatible");
            let now = tokio::time::Instant::now().into_std();
            let lease = coordinator
                .scheduler
                .acquire(
                    &SelectionRequest {
                        provider: "compatible".into(),
                        model: "public".into(),
                        pinned: Some("c2".into()),
                        ..Default::default()
                    },
                    now,
                )
                .unwrap();
            coordinator.scheduler.complete_at(
                lease,
                oxyproxy_api::core::AttemptOutcome {
                    status: Some(status),
                    credential_scoped,
                    ..Default::default()
                },
                now,
            );
            let start = tokio::time::Instant::now();
            let running = coordinator.clone();
            let execution = tokio::spawn(async move {
                let response = running
                    .execute(
                        request("stored-recovery"),
                        context(),
                        CancellationToken::new(),
                    )
                    .await?;
                let status = response.status;
                response.body.collect().await.unwrap();
                Ok::<_, oxyproxy_api::core::ExecutionError>(status)
            });
            let mut attempted = false;
            for _ in 0..100_000 {
                tokio::task::yield_now().await;
                if coordinator
                    .scheduler
                    .cooldowns(tokio::time::Instant::now().into_std())
                    .iter()
                    .any(|record| record.credential_id.as_ref() == "c1")
                {
                    attempted = true;
                    break;
                }
            }
            assert!(attempted);
            if wait == 0 {
                for _ in 0..100_000 {
                    if execution.is_finished() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                assert!(
                    execution.is_finished(),
                    "404 cannot justify waiting for another round"
                );
                assert_eq!(
                    execution.await.unwrap().unwrap_err().status,
                    StatusCode::INTERNAL_SERVER_ERROR
                );
                assert_eq!(*calls.lock().unwrap(), ["Bearer c1"]);
                assert_eq!(tokio::time::Instant::now(), start);
            } else {
                for _ in 0..10 {
                    tokio::task::yield_now().await;
                }
                assert!(!execution.is_finished());
                tokio::time::advance(Duration::from_secs(wait - 1)).await;
                for _ in 0..10 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(*calls.lock().unwrap(), ["Bearer c1"]);
                assert!(!execution.is_finished());
                tokio::time::advance(Duration::from_secs(1)).await;
                for _ in 0..100_000 {
                    if execution.is_finished() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                assert!(
                    execution.is_finished(),
                    "status={status}/credential_scoped={credential_scoped}"
                );
                assert_eq!(execution.await.unwrap().unwrap(), StatusCode::OK);
                assert_eq!(*calls.lock().unwrap(), ["Bearer c1", "Bearer c2"]);
            }
            coordinator.tasks.join().await.unwrap();
            server.abort();
        }
    }
}

#[tokio::test]
async fn standalone_shared_model_uses_cross_provider_priority_rotation_and_weights() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = calls.clone();
    let router = Router::new().route("/chat/completions", post(move |headers: HeaderMap| {
        let seen = seen.clone();
        async move {
            seen.lock().unwrap().push(headers["authorization"].to_str().unwrap().to_owned());
            axum::Json(json!({"id":"ok","object":"chat.completion","model":"public","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    for (strategy, high_priority, weighted) in [
        (Strategy::FillFirst, true, false),
        (Strategy::RoundRobin, false, false),
        (Strategy::WeightedRoundRobin, false, true),
    ] {
        let mut a = credential("a", "a-provider");
        let mut b = credential("b", "b-provider");
        b.priority = if high_priority { 10 } else { 0 };
        a.weight = 1;
        b.weight = if weighted { 3 } else { 1 };
        for auth in [&mut a, &mut b] {
            auth.attributes
                .insert("api_key".into(), auth.id.to_string());
            auth.attributes.insert("base_url".into(), base.clone());
        }
        let coordinator = coordinator(vec![a, b], RetryConfig::default());
        coordinator.scheduler.set_strategy(strategy);
        install_native_generation(&coordinator, "a-provider");
        install_native_generation(&coordinator, "b-provider");
        calls.lock().unwrap().clear();
        for _ in 0..8 {
            let response = coordinator
                .execute(
                    request("cross-provider"),
                    context(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert_eq!(response.status, StatusCode::OK);
            response.body.collect().await.unwrap();
            coordinator.tasks.join().await.unwrap();
        }
        let calls = calls.lock().unwrap();
        let a = calls
            .iter()
            .filter(|auth| auth.as_str() == "Bearer a")
            .count();
        let b = calls
            .iter()
            .filter(|auth| auth.as_str() == "Bearer b")
            .count();
        assert_eq!(
            (a, b),
            if high_priority {
                (0, 8)
            } else if weighted {
                (2, 6)
            } else {
                (4, 4)
            },
            "{strategy:?}"
        );
    }
    for marker in ["downstream", "legacy", "none"] {
        let mut http = credential("http", "codex");
        let mut websocket = credential("websocket", "codex");
        http.priority = 10;
        websocket.metadata.insert("websockets".into(), json!(true));
        for auth in [&mut http, &mut websocket] {
            auth.attributes
                .insert("api_key".into(), auth.id.to_string());
            auth.attributes.insert("base_url".into(), base.clone());
        }
        let coordinator = coordinator(vec![http, websocket], RetryConfig::default());
        install_native_generation(&coordinator, "codex");
        let mut input = request("websocket-preference");
        if marker == "downstream" {
            input
                .metadata
                .insert("downstream_websocket".into(), json!(true));
            input.metadata.insert("transport".into(), json!("http"));
        } else if marker == "legacy" {
            input.metadata.insert("transport".into(), json!("ws"));
        }
        calls.lock().unwrap().clear();
        let response = coordinator
            .execute(input, context(), CancellationToken::new())
            .await
            .unwrap();
        response.body.collect().await.unwrap();
        coordinator.tasks.join().await.unwrap();
        assert_eq!(
            *calls.lock().unwrap(),
            [if marker == "none" {
                "Bearer http"
            } else {
                "Bearer websocket"
            }],
            "{marker}"
        );
    }
    server.abort();
}

fn generation_policy_credential(
    id: &str,
    base: &str,
    status: u16,
    text: &str,
    action: &str,
) -> CredentialSnapshot {
    let mut credential = credential(id, "compatible");
    credential.attributes.insert("api_key".into(), id.into());
    credential.attributes.insert("base_url".into(), base.into());
    credential.metadata.insert(
        "request_scoped_errors".into(),
        json!([{
            "status": status, "match": [text], "action": action,
        }]),
    );
    credential
}

fn generation_credential_available(coordinator: &Coordinator, id: &str) -> bool {
    coordinator
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "compatible".into(),
                model: "public".into(),
                scope: ScopeSnapshot {
                    credentials: Some(Arc::new([Arc::from(id)].into_iter().collect())),
                    ..Default::default()
                },
                ..Default::default()
            },
            Instant::now(),
        )
        .is_ok()
}

#[tokio::test]
async fn generation_request_scoped_actions_control_retry_and_credential_cooldown() {
    for status in [400, 401, 429] {
        for action in [
            "stop",
            "continue",
            "stop-and-cooldown",
            "continue-and-cooldown",
        ] {
            let calls = Arc::new(Mutex::new(Vec::new()));
            let seen = calls.clone();
            let router = Router::new().route("/chat/completions", post(move |headers: HeaderMap| {
                let seen = seen.clone();
                async move {
                    let auth = headers["authorization"].to_str().unwrap().to_owned();
                    seen.lock().unwrap().push(auth.clone());
                    if auth == "Bearer c1" {
                        (StatusCode::from_u16(status).unwrap(), [("retry-after", "60"), ("x-upstream-error", "kept")], Body::from("configured generation failure"))
                    } else {
                        (StatusCode::OK, [("content-type", "application/json"), ("x-upstream-error", "none")], Body::from(r#"{"id":"ok","object":"chat.completion","model":"public","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}"#))
                    }
                }
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            let coordinator = coordinator(
                vec![
                    generation_policy_credential(
                        "c1",
                        &base,
                        status,
                        "configured generation failure",
                        action,
                    ),
                    generation_policy_credential(
                        "c2",
                        &base,
                        status,
                        "configured generation failure",
                        action,
                    ),
                ],
                RetryConfig {
                    request_retry: 2,
                    ..Default::default()
                },
            );
            install_native_generation(&coordinator, "compatible");
            let result = coordinator
                .execute(
                    request("generation-policy"),
                    context(),
                    CancellationToken::new(),
                )
                .await;
            if action.starts_with("continue") {
                let response = result.unwrap();
                assert_eq!(response.status, StatusCode::OK);
                response.body.collect().await.unwrap();
                assert_eq!(
                    *calls.lock().unwrap(),
                    ["Bearer c1", "Bearer c2"],
                    "{status} {action}"
                );
            } else {
                let error = result
                    .err()
                    .expect("stop must return original upstream error");
                assert_eq!(error.status.as_u16(), status);
                assert_eq!(error.body, "configured generation failure");
                assert_eq!(error.headers["x-upstream-error"], "kept");
                assert_eq!(error.headers["retry-after"], "60");
                assert_eq!(*calls.lock().unwrap(), ["Bearer c1"], "{status} {action}");
            }
            coordinator.tasks.join().await.unwrap();
            assert_eq!(
                generation_credential_available(&coordinator, "c1"),
                !action.ends_with("cooldown"),
                "{status} {action}"
            );
            assert!(generation_credential_available(&coordinator, "c2"));
            server.abort();
        }
    }
}

#[tokio::test]
async fn generation_preparation_failure_obeys_request_scoped_policy() {
    for action in [
        "stop",
        "continue",
        "stop-and-cooldown",
        "continue-and-cooldown",
    ] {
        let calls = Arc::new(Mutex::new(0));
        let seen = calls.clone();
        let router = Router::new().route(
            "/chat/completions",
            post(move || {
                *seen.lock().unwrap() += 1;
                async {
                    axum::Json(
                        json!({"id":"ok","object":"chat.completion","model":"public","choices":[]}),
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let coordinator = coordinator(
            vec![
                generation_policy_credential("c1", "", 401, "missing provider baseURL", action),
                generation_policy_credential("c2", &base, 401, "missing provider baseURL", action),
            ],
            RetryConfig {
                request_retry: 2,
                ..Default::default()
            },
        );
        install_native_generation(&coordinator, "compatible");
        let result = coordinator
            .execute(
                request("prepare-policy"),
                context(),
                CancellationToken::new(),
            )
            .await;
        if action.starts_with("continue") {
            result.unwrap().body.collect().await.unwrap();
            assert_eq!(*calls.lock().unwrap(), 1);
        } else {
            let error = result.err().unwrap();
            assert_eq!(error.status, StatusCode::UNAUTHORIZED);
            assert_eq!(error.body, "missing provider baseURL");
            assert_eq!(*calls.lock().unwrap(), 0);
        }
        coordinator.tasks.join().await.unwrap();
        assert_eq!(
            generation_credential_available(&coordinator, "c1"),
            !action.ends_with("cooldown"),
            "{action}"
        );
        assert!(generation_credential_available(&coordinator, "c2"));
        server.abort();
    }
}

#[tokio::test]
async fn generation_accepted_body_error_classifies_policy_without_replay() {
    for action in [
        "stop",
        "continue",
        "stop-and-cooldown",
        "continue-and-cooldown",
    ] {
        let calls = Arc::new(Mutex::new(0));
        let seen = calls.clone();
        let router = Router::new().route("/chat/completions", post(move || {
            *seen.lock().unwrap() += 1;
            async { ([("content-type", "text/event-stream")], "data: {\"error\":{\"status\":429,\"message\":\"configured stream failure\"}}\n\n") }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let coordinator = coordinator(
            vec![
                generation_policy_credential("c1", &base, 429, "configured stream failure", action),
                generation_policy_credential("c2", &base, 429, "configured stream failure", action),
            ],
            RetryConfig {
                request_retry: 2,
                ..Default::default()
            },
        );
        install_native_generation(&coordinator, "compatible");
        let mut request = request("body-policy");
        request.stream = true;
        request.payload = Bytes::from_static(br#"{"model":"public","messages":[],"stream":true}"#);
        request.original_payload = request.payload.clone();
        let response = coordinator
            .execute(request, context(), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(response.status, StatusCode::OK);
        assert!(response.body.collect().await.is_err());
        coordinator.tasks.join().await.unwrap();
        assert_eq!(
            *calls.lock().unwrap(),
            1,
            "accepted body must not replay: {action}"
        );
        assert_eq!(
            generation_credential_available(&coordinator, "c1"),
            !action.ends_with("cooldown"),
            "{action}"
        );
        assert!(generation_credential_available(&coordinator, "c2"));
        server.abort();
    }
}

#[tokio::test]
async fn generation_configured_continue_preserves_builtin_terminal_policies() {
    for (reason, cooled) in [("AI_POLICY_REQUIRED", false), ("TOS_VIOLATION", true)] {
        let body = json!({"error":{"code":403,"details":[{
            "@type":"type.googleapis.com/google.rpc.ErrorInfo", "reason":reason,
        }]}})
        .to_string();
        let router = Router::new().route(
            "/chat/completions",
            post(move || {
                let body = body.clone();
                async move { (StatusCode::FORBIDDEN, body) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        let mut selected =
            generation_policy_credential("c1", &base, 403, reason, "continue-and-cooldown");
        selected.provider = "antigravity".into();
        let coordinator = coordinator(
            vec![selected],
            RetryConfig {
                request_retry: 2,
                ..Default::default()
            },
        );
        install_native_generation(&coordinator, "antigravity");
        let error = coordinator
            .execute(
                request("terminal-policy"),
                context(),
                CancellationToken::new(),
            )
            .await
            .err()
            .unwrap();
        assert_eq!(error.status, StatusCode::FORBIDDEN);
        coordinator.tasks.join().await.unwrap();
        assert_eq!(
            coordinator
                .scheduler
                .acquire(
                    &SelectionRequest {
                        provider: "antigravity".into(),
                        model: "public".into(),
                        ..Default::default()
                    },
                    Instant::now()
                )
                .is_err(),
            cooled,
            "{reason}"
        );
        server.abort();
    }
}

#[tokio::test]
async fn home_generation_request_scoped_actions_keep_dispatch_authority_and_release() {
    let local_scheduler = SchedulerFixture::new("home-must-not-pick", true, None).await;
    local_scheduler
        .response(json!({"Handled":true,"Reject":true,"RejectHTTPStatus":418}))
        .await;
    for (action, streaming) in [
        "stop",
        "continue",
        "stop-and-cooldown",
        "continue-and-cooldown",
    ]
    .into_iter()
    .flat_map(|action| [(action, false), (action, true)])
    {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let seen = calls.clone();
        let router = Router::new().route("/chat/completions", post(move |headers: HeaderMap| {
            let seen = seen.clone();
            async move {
                let auth = headers["authorization"].to_str().unwrap().to_owned();
                seen.lock().unwrap().push(auth.clone());
                if streaming {
                    (StatusCode::OK, if auth == "Bearer c1" {
                        "data: {\"error\":{\"status\":429,\"message\":\"configured Home failure\"}}\n\n".to_owned()
                    } else {
                        "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"home-ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n".to_owned()
                    })
                } else if auth == "Bearer c1" {
                    (StatusCode::TOO_MANY_REQUESTS, "configured Home failure".to_owned())
                } else {
                    (StatusCode::OK, json!({"id":"home","object":"chat.completion","model":"public","choices":[]}).to_string())
                }
            }
        }));
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", upstream.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(upstream, router).await.unwrap();
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut config = HomeConfig::new(listener.local_addr().unwrap().to_string());
        config.cluster_discovery = false;
        let stop = CancellationToken::new();
        let peer_stop = stop.clone();
        let (released, mut releases) = mpsc::unbounded_channel::<ReleaseFrame>();
        let dispatches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let observed_dispatches = dispatches.clone();
        let peer = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! { _ = peer_stop.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
                let stop = peer_stop.clone();
                let base = base.clone();
                let released = released.clone();
                let dispatches = observed_dispatches.clone();
                connections.spawn(async move {
                    let mut connection = Connection::new(socket);
                    loop {
                        let frame = tokio::select! { _ = stop.cancelled() => break, frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => break } };
                        let Frame::Array(Some(args)) = frame else { panic!("expected command"); };
                        let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                        let body = match args[0].as_ref() {
                            b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                            b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                            b"GET" if args[1] == "config" => Bytes::from_static(b"port: 0\n"),
                            b"RPOP" => {
                                dispatches.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                                let request: Value = serde_json::from_slice(&args[1]).unwrap();
                                let excluded = request["excluded_auth_ids"].as_array().unwrap();
                                let id = if excluded.iter().any(|id| id == "c1") { "c2" } else { "c1" };
                                Bytes::from(json!({"selection_id":id,"model":"public","provider":"compatible","auth_index":id,
                                    "concurrency":{"accounted":true,"credential_id":id,"model":"public"},
                                    "auth":{"id":id,"provider":"compatible","status":"active",
                                        "metadata":{"request_scoped_errors":[{"status":429,"match":["configured Home failure"],"action":action}]},
                                        "attributes":{"base_url":base,"api_key":id}}
                                }).to_string())
                            }
                            b"LPUSH" => {
                                if args[1] == "concurrency-release" { released.send(serde_json::from_slice(&args[2]).unwrap()).unwrap(); }
                                connection.stream.write_all(b":1\r\n").await.unwrap();
                                continue;
                            }
                            _ => panic!("unexpected command {args:?}"),
                        };
                        let mut wire = format!("${}\r\n", body.len()).into_bytes();
                        wire.extend_from_slice(&body);
                        wire.extend_from_slice(b"\r\n");
                        connection.stream.write_all(&wire).await.unwrap();
                    }
                });
            }
            connections.abort_all();
            while connections.join_next().await.is_some() {}
        });
        let client = HomeClient::new(
            config,
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        let subscription_stop = CancellationToken::new();
        let subscribing = subscription_stop.clone();
        let subscribed = client.clone();
        let (ready, ready_rx) = oneshot::channel();
        let subscription = tokio::spawn(async move {
            subscribed
                .run_subscription(
                    subscribing,
                    |_| async { Ok(()) },
                    || {
                        let _ = ready.send(());
                    },
                )
                .await
        });
        ready_rx.await.unwrap();
        let flusher = ReleaseFlusher::new(
            client.clone(),
            Duration::from_secs(60),
            Duration::from_secs(60),
        );
        let release_worker = tokio::spawn(flusher.clone().run(stop.clone()));
        let coordinator = coordinator(vec![], RetryConfig::default());
        coordinator.set_config(Arc::new(
            Config::parse_yaml(
                b"home:\n  enabled: true\nrequests:\n  streaming: {bootstrap-retries: 5}\n",
            )
            .unwrap(),
        ));
        coordinator.set_home(client.clone(), flusher.clone());
        install_native_generation(&coordinator, "compatible");
        coordinator.set_plugins(Arc::from([local_scheduler.adapter.clone()]));
        let mut input = request("home-policy");
        let result = if streaming {
            input.stream = true;
            input.source_format = "openai-response".into();
            input.response_format = "openai-response".into();
            input.payload =
                Bytes::from_static(br#"{"model":"public","input":"hello","stream":true}"#);
            input.original_payload = input.payload.clone();
            coordinator
                .execute_with_response_transform(
                    input,
                    context(),
                    CancellationToken::new(),
                    oxyproxy_api::core::execution::ResponseTransform::Function(
                        oxyproxy_api::http::public::responses::http::responses_stream,
                    ),
                    None,
                )
                .await
        } else {
            coordinator
                .execute(input, context(), CancellationToken::new())
                .await
        };
        let expected = if action.starts_with("continue") {
            result.unwrap().body.collect().await.unwrap();
            assert_eq!(*calls.lock().unwrap(), ["Bearer c1", "Bearer c2"]);
            2
        } else {
            let error = result.err().unwrap();
            assert_eq!(
                error.status,
                StatusCode::TOO_MANY_REQUESTS,
                "{action} streaming={streaming}: {error:?}"
            );
            if streaming {
                assert!(String::from_utf8_lossy(&error.body).contains("configured Home failure"));
            } else {
                assert_eq!(error.body, "configured Home failure");
            }
            assert_eq!(*calls.lock().unwrap(), ["Bearer c1"]);
            1
        };
        coordinator.tasks.join().await.unwrap();
        assert_eq!(
            dispatches.load(std::sync::atomic::Ordering::SeqCst),
            expected,
            "only the existing inner Home loop may dispatch"
        );
        assert!(coordinator.scheduler.credentials().is_empty());
        assert!(
            local_scheduler.picks.is_empty(),
            "Home is the frozen scheduling authority"
        );
        flusher.flush_once(&CancellationToken::new()).await;
        for _ in 0..expected {
            let release = tokio::time::timeout(Duration::from_secs(5), releases.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(release.release_seq, 1);
        }
        coordinator.clear_home();
        coordinator.tasks.shutdown().await.unwrap();
        subscription_stop.cancel();
        subscription.await.unwrap().unwrap();
        client.close();
        stop.cancel();
        release_worker.await.unwrap().unwrap();
        peer.await.unwrap();
        server.abort();
    }
}

#[tokio::test]
async fn home_retry_rounds_follow_dispatch_limits_selection_errors_and_pending_cooldowns() {
    struct Case {
        mode: &'static str,
        responses: Vec<Value>,
        retry: u32,
        cap: usize,
        pinned: bool,
        rounds: Vec<u32>,
        attempts: u64,
        status: StatusCode,
    }
    let auth = |aggregate, credential_limit| {
        json!({"selection_id":"retry-selection","executor_plugin":"coordinator-contract",
            "request_retry":aggregate,"model":"public","auth_index":"c1",
            "concurrency":{"accounted":true,"credential_id":"c1","model":"public"},
            "auth":{"id":"c1","provider":"fixture","status":"active",
                "metadata":{"request_retry":credential_limit}}})
    };
    let rejection = json!({"error":{"type":"scheduler_rejected","code":"policy_denied","message":"policy denied"}});
    let cooldown = |delay, limit| json!({"error":{"type":"model_cooldown","message":"cooling down","retry_after_ms":delay,"request_retry":limit}});
    let credits =
        json!({"error":{"type":"user_credits_insufficient","message":"credits exhausted"}});
    for count in [false, true] {
        let mut cases = vec![
            Case {
                mode: "home-retry-pinned",
                responses: vec![auth(3, 1), auth(3, 1)],
                retry: 0,
                cap: 1,
                pinned: true,
                rounds: vec![0, 1],
                attempts: 2,
                status: StatusCode::BAD_GATEWAY,
            },
            Case {
                mode: "home-retry-aggregate",
                responses: vec![auth(1, 0), auth(1, 0)],
                retry: 0,
                cap: 1,
                pinned: false,
                rounds: vec![0, 1],
                attempts: 2,
                status: StatusCode::OK,
            },
            Case {
                mode: "home-retry-release-ack-gate",
                responses: vec![auth(1, 1), auth(1, 1)],
                retry: 1,
                cap: 1,
                pinned: false,
                rounds: vec![0, 1],
                attempts: 2,
                status: StatusCode::OK,
            },
            Case {
                mode: "home-retry-rejection",
                responses: vec![auth(1, 1), rejection.clone(), auth(1, 1)],
                retry: 1,
                cap: 0,
                pinned: false,
                rounds: vec![0, 0, 1],
                attempts: 2,
                status: StatusCode::OK,
            },
            Case {
                mode: "home-retry-round-limit",
                responses: vec![auth(0, 0), rejection.clone()],
                retry: 0,
                cap: 0,
                pinned: false,
                rounds: vec![0, 0],
                attempts: 1,
                status: StatusCode::INTERNAL_SERVER_ERROR,
            },
            Case {
                mode: "home-retry-initial-rejection",
                responses: vec![rejection.clone()],
                retry: 1,
                cap: 0,
                pinned: false,
                rounds: vec![0],
                attempts: 0,
                status: StatusCode::SERVICE_UNAVAILABLE,
            },
            Case {
                mode: "home-retry-pending",
                responses: vec![auth(1, 1), cooldown(1, 1), auth(1, 1)],
                retry: 1,
                cap: 1,
                pinned: false,
                rounds: vec![0, 1, 1],
                attempts: 2,
                status: StatusCode::OK,
            },
            Case {
                mode: "home-retry-one-wait",
                responses: vec![auth(3, 3), cooldown(1, 3), cooldown(1, 3)],
                retry: 3,
                cap: 1,
                pinned: false,
                rounds: vec![0, 1, 1],
                attempts: 1,
                status: StatusCode::TOO_MANY_REQUESTS,
            },
            Case {
                mode: "home-retry-wait-limit",
                responses: vec![auth(1, 1), cooldown(2000, 1)],
                retry: 1,
                cap: 1,
                pinned: false,
                rounds: vec![0, 1],
                attempts: 1,
                status: StatusCode::TOO_MANY_REQUESTS,
            },
            Case {
                mode: "home-retry-credits",
                responses: vec![auth(1, 1), credits.clone()],
                retry: 1,
                cap: 0,
                pinned: false,
                rounds: vec![0, 0],
                attempts: 1,
                status: StatusCode::PAYMENT_REQUIRED,
            },
            Case {
                mode: "home-retry-pending-credits",
                responses: vec![auth(1, 1), credits.clone()],
                retry: 1,
                cap: 1,
                pinned: false,
                rounds: vec![0, 1],
                attempts: 1,
                status: StatusCode::PAYMENT_REQUIRED,
            },
        ];
        for model in [Value::Null, json!("  ")] {
            cases.push(Case {
                mode: "home-retry-plugin-model",
                responses: vec![
                    json!({"executor_plugin":"coordinator-contract","model":model,
                    "auth":{"id":"c1","provider":"fixture","status":"active"}}),
                ],
                retry: 0,
                cap: 0,
                pinned: false,
                rounds: vec![0],
                attempts: 0,
                status: StatusCode::BAD_GATEWAY,
            });
        }
        for code in [
            "auth_not_found",
            "auth_unavailable",
            "request_retry_exceeded",
        ] {
            cases.push(Case {
                mode: "home-retry-selection-exhausted",
                responses: vec![auth(1, 1), json!({"error":{"type":code}}), auth(1, 1)],
                retry: 1,
                cap: 0,
                pinned: false,
                rounds: vec![0, 0, 1],
                attempts: 2,
                status: StatusCode::OK,
            });
        }
        for case in cases {
            let mut plugin = PluginFixture::with_code(r#"
 else if((!strcmp(method,"executor.execute") || !strcmp(method,"executor.count_tokens")) && strstr(input,"home-retry")) {
  atomic_fetch_add(first ? &c1_count : &c2_count,1);
  unsigned attempt=atomic_fetch_add(&changed,1);
  if(strstr(input,"home-retry-pinned")) rc=reply(out,"{\"ok\":false,\"error\":{\"code\":\"upstream_error\",\"message\":\"pinned upstream failed\",\"http_status\":502}}");
  else if(attempt==0) rc=reply(out,"{\"ok\":false,\"error\":{\"code\":\"upstream_error\",\"message\":\"first upstream failed\",\"http_status\":500}}");
  else rc=reply(out,"{\"ok\":true,\"result\":{\"Payload\":\"b2s6YzE=\"}}");
 }
"#).await;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = HomeConfig::new(listener.local_addr().unwrap().to_string());
            config.cluster_discovery = false;
            let stop = CancellationToken::new();
            let peer_stop = stop.clone();
            let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
            let observed_requests = requests.clone();
            let (released, mut releases) = mpsc::unbounded_channel::<ReleaseFrame>();
            let (dispatch_seen, mut dispatch_seen_rx) = mpsc::unbounded_channel();
            let dispatch_events = dispatch_seen.clone();
            let (release_seen, mut release_seen_rx) = mpsc::unbounded_channel();
            let release_events = release_seen.clone();
            let (release_ack, release_ack_rx) = oneshot::channel();
            let release_ack_rx = Arc::new(tokio::sync::Mutex::new(Some(release_ack_rx)));
            let gate_release_ack = case.mode == "home-retry-release-ack-gate";
            let responses = Arc::new(case.responses);
            let peer = tokio::spawn(async move {
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    let socket = tokio::select! { _ = peer_stop.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
                    let stop = peer_stop.clone();
                    let requests = observed_requests.clone();
                    let responses = responses.clone();
                    let dispatch_events = dispatch_events.clone();
                    let release_events = release_events.clone();
                    let release_ack_rx = release_ack_rx.clone();
                    let gate_release_ack = gate_release_ack;
                    let released = released.clone();
                    connections.spawn(async move {
                        let mut connection = Connection::new(socket);
                        loop {
                            let frame = tokio::select! { _ = stop.cancelled() => break, frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => break } };
                            let Frame::Array(Some(args)) = frame else { panic!("expected command"); };
                            let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                            let body = match args[0].as_ref() {
                                b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                                b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                                b"GET" if args[1] == "config" => Bytes::from_static(b"port: 0\n"),
                                b"RPOP" => {
                                    let request: Value = serde_json::from_slice(&args[1]).unwrap();
                                    let mut requests = requests.lock().unwrap();
                                    let index = requests.len();
                                    requests.push(request);
                                    dispatch_events.send(index).unwrap();
                                    Bytes::from(responses[index].to_string())
                                }
                                b"LPUSH" => {
                                    if args[1] == "concurrency-release" {
                                        let release = serde_json::from_slice::<ReleaseFrame>(&args[2]).unwrap();
                                        released.send(release.clone()).unwrap();
                                        if gate_release_ack && release.release_seq == 1 {
                                            release_events.send(release).unwrap();
                                            if let Some(gate) = release_ack_rx.lock().await.take() {
                                                let _ = gate.await;
                                            }
                                        }
                                    }
                                    connection.stream.write_all(b":1\r\n").await.unwrap();
                                    continue;
                                }
                                _ => panic!("unexpected command {args:?}"),
                            };
                            let mut wire = format!("${}\r\n", body.len()).into_bytes();
                            wire.extend_from_slice(&body);
                            wire.extend_from_slice(b"\r\n");
                            connection.stream.write_all(&wire).await.unwrap();
                        }
                    });
                }
                connections.abort_all();
                while connections.join_next().await.is_some() {}
            });
            let client = HomeClient::new(
                config,
                Arc::new(Transport::new(Default::default()).unwrap()),
            );
            let subscription_stop = CancellationToken::new();
            let subscribing = subscription_stop.clone();
            let subscribed = client.clone();
            let (ready, ready_rx) = oneshot::channel();
            let subscription = tokio::spawn(async move {
                subscribed
                    .run_subscription(
                        subscribing,
                        |_| async { Ok(()) },
                        || {
                            let _ = ready.send(());
                        },
                    )
                    .await
            });
            ready_rx.await.unwrap();
            let flusher = ReleaseFlusher::new(
                client.clone(),
                Duration::from_secs(60),
                Duration::from_secs(60),
            );
            let release_worker = tokio::spawn(flusher.clone().run(stop.clone()));
            let coordinator = coordinator(
                vec![],
                RetryConfig {
                    request_retry: case.retry,
                    max_retry_credentials: case.cap,
                    max_retry_interval: Duration::from_secs(1),
                },
            );
            coordinator.set_config(Arc::new(
                Config::parse_yaml(b"home:\n  enabled: true\n").unwrap(),
            ));
            coordinator.set_home(client.clone(), flusher.clone());
            install_plugin(&coordinator, &plugin);
            let mut input = request(case.mode);
            input.payload = Bytes::from_static(br#"{"session_id":"child","parent_session_id":"parent","labels":{"cascade_id":"cascade"}}"#);
            input.original_payload = input.payload.clone();
            input
                .metadata
                .insert("node_kind".into(), json!("compaction"));
            if case.pinned {
                input.metadata.insert("auth_id".into(), json!("c1"));
            }
            let request = tokio::spawn({
                let coordinator = coordinator.clone();
                async move {
                    if count {
                        coordinator
                            .count_tokens(input, context(), CancellationToken::new())
                            .await
                    } else {
                        coordinator
                            .execute(input, context(), CancellationToken::new())
                            .await
                    }
                }
            });
            if gate_release_ack {
                let release = tokio::time::timeout(Duration::from_secs(3), release_seen_rx.recv())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(release.release_seq, 1);
                assert_eq!(dispatch_seen_rx.recv().await, Some(0));
                assert!(
                    tokio::time::timeout(Duration::from_millis(50), dispatch_seen_rx.recv())
                        .await
                        .is_err(),
                    "Home redispatched before the release acknowledgement"
                );
                release_ack.send(()).unwrap();
            }
            let result = tokio::time::timeout(Duration::from_secs(3), request)
                .await
                .unwrap()
                .unwrap();
            let status = match result {
                Ok(response) => {
                    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok:c1");
                    StatusCode::OK
                }
                Err(error) => {
                    if case.status == StatusCode::PAYMENT_REQUIRED {
                        let body: Value = serde_json::from_slice(&error.body).unwrap();
                        assert_eq!(body["error"]["code"], "user_credits_insufficient");
                    }
                    error.status
                }
            };
            assert_eq!(status, case.status, "{} count={count}", case.mode);
            plugin.completed().await;
            coordinator.tasks.join().await.unwrap();
            let state = plugin.state().await;
            assert_eq!(state["c1"], case.attempts, "{} count={count}", case.mode);
            assert_eq!(state["c2"], 0);
            {
                let requests = requests.lock().unwrap();
                let rounds: Vec<_> = requests
                    .iter()
                    .map(|request| request["retry_round"].as_u64().unwrap() as u32)
                    .collect();
                assert_eq!(rounds, case.rounds, "{} count={count}", case.mode);
                for (index, request) in requests.iter().enumerate() {
                    assert_eq!(
                        request["executor_plugins"],
                        json!({"coordinator-contract":["fixture"]})
                    );
                    assert_eq!(request["node_kind"], "compaction");
                    assert_eq!(request["headers"]["x-node-kind"], "compaction");
                    if count {
                        assert_eq!(request.get("session_id"), None);
                        assert_eq!(request.get("parent_session_id"), None);
                        assert_eq!(request.get("session_aliases"), None);
                    } else {
                        assert_eq!(request["session_id"], "session:cascade");
                        assert_eq!(request["parent_session_id"], "session:parent");
                    }
                    assert_eq!(
                        request["pinned_auth_id"].as_str().unwrap_or_default(),
                        if case.pinned { "c1" } else { "" }
                    );
                    let excluded = request["excluded_auth_ids"].as_array().unwrap();
                    if index > 0 && rounds[index] == 0 {
                        assert_eq!(excluded, &[json!("c1")]);
                    } else {
                        assert!(excluded.is_empty());
                    }
                }
            }
            flusher.flush_once(&CancellationToken::new()).await;
            if case.attempts > 0 {
                let mut release = tokio::time::timeout(Duration::from_secs(3), releases.recv())
                    .await
                    .unwrap()
                    .unwrap();
                while release.release_seq < case.attempts as i64 {
                    release = tokio::time::timeout(Duration::from_secs(3), releases.recv())
                        .await
                        .unwrap()
                        .unwrap();
                }
                assert_eq!(release.credential_id, "c1");
                assert_eq!(release.model, "public");
                assert_eq!(release.release_seq, case.attempts as i64);
            }
            assert!(flusher.idle());
            coordinator.clear_home();
            coordinator.tasks.shutdown().await.unwrap();
            subscription_stop.cancel();
            subscription.await.unwrap().unwrap();
            client.close();
            stop.cancel();
            release_worker.await.unwrap().unwrap();
            peer.await.unwrap();
        }
    }
}

#[tokio::test]
async fn typed_stream_preparation_owns_after_auth_snapshots_without_rewriting_original() {
    use oxyproxy_api::core::{
        execution::ResponseTransform,
        stream_preparation::{AttemptStreamPreparation, StreamPreparationFuture},
    };

    fn prepare(attempt: AttemptStreamPreparation) -> StreamPreparationFuture {
        let capture = attempt.after_auth_capture().expect("after-auth capture");
        assert_eq!(capture.request.headers["x-fixture-mode"], "snapshots");
        assert_eq!(capture.request.metadata["selected_auth_id"], "c1");
        assert_eq!(capture.request.original_payload, "immutable original");
        assert_eq!(capture.original_request, "immutable original");
        assert!(!capture.original_request_replaced);
        assert!(capture.request.payload.starts_with(br#"{"model":"public""#));
        Box::pin(attempt.bootstrap())
    }

    let mut plugin = PluginFixture::new().await;
    let coordinator = coordinator(vec![credential("c1", "fixture")], RetryConfig::default());
    install_plugin(&coordinator, &plugin);
    let mut input = request("snapshots");
    input.original_payload = Bytes::from_static(b"immutable original");
    let response = coordinator
        .execute_with_response_transform(
            input,
            context(),
            CancellationToken::new(),
            ResponseTransform::Streaming(prepare),
            None,
        )
        .await
        .unwrap();
    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok:c1");
    plugin.completed().await;
    let state = plugin.state().await;
    assert_eq!(state["before"], 1);
    assert_eq!(state["after"], 1);
    assert_eq!(state["complete"], 1);
}

struct SchedulerFixture {
    _directory: tempfile::TempDir,
    adapter: Arc<PluginAdapter>,
    picks: mpsc::UnboundedReceiver<(Value, Option<Arc<RequestContext>>)>,
}

impl SchedulerFixture {
    async fn new(id: &str, across: bool, callback: Option<Arc<HostDispatcher>>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let library = directory
            .path()
            .join(format!("scheduler.{}", std::env::consts::DLL_EXTENSION));
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC", "-pthread"][..]
            } else {
                &["-shared", "-fPIC", "-pthread"][..]
            })
            .arg("tests/fixtures/plugin/scheduler.c")
            .arg("-o")
            .arg(&library)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (send, picks) = mpsc::unbounded_channel();
        let native = NativePlugin::load(
            id,
            &library,
            Arc::new(move |context, method, bytes| {
                let value: Value = serde_json::from_slice(bytes).unwrap();
                if value.get("Candidates").is_some() {
                    send.send((value, context.request_context.clone())).unwrap();
                }
                if let Some(callback) = &callback {
                    callback(context, method, bytes)
                } else {
                    Ok(br#"{"ok":true,"result":null}"#.to_vec())
                }
            }),
        )
        .unwrap();
        native.rpc::<Value>(CancellationToken::new(), "fixture.registration", &json!({"ok":true,"result":{
            "schema_version":11,"metadata":{"name":id,"version":"fixture","author":"fixture","githubrepository":"https://example.invalid/fixture"},
            "capabilities":{"scheduler":true,"scheduler_across_priorities":across,"scheduler_pick_cancel":true}
        }})).await.unwrap();
        let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
            .await
            .unwrap();
        Self {
            _directory: directory,
            adapter,
            picks,
        }
    }

    async fn response(&self, response: Value) {
        self.adapter
            .native
            .rpc::<Value>(
                CancellationToken::new(),
                "fixture.pick",
                &json!({"ok":true,"result":response}),
            )
            .await
            .unwrap();
    }
}

async fn scheduler_runtime() -> (
    Coordinator,
    mpsc::UnboundedReceiver<String>,
    tokio::task::JoinHandle<()>,
) {
    let (send, received) = mpsc::unbounded_channel();
    let router = Router::new().route("/chat/completions", post(move |headers: HeaderMap| {
        let send = send.clone();
        async move {
            let auth = headers["authorization"].to_str().unwrap().to_owned();
            send.send(auth.clone()).unwrap();
            axum::Json(json!({"id":"loopback","object":"chat.completion","model":"public",
                "choices":[{"index":0,"message":{"role":"assistant","content":auth},"finish_reason":"stop"}]}))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let credentials = ["c1", "c2", "outside"]
        .into_iter()
        .map(|id| {
            let mut value = credential(id, "compatible");
            value.attributes.insert("api_key".into(), id.into());
            value.attributes.insert("base_url".into(), base.clone());
            value
                .metadata
                .insert("access_token".into(), json!("never-project"));
            value.priority = if id == "c1" { 10 } else { 0 };
            value
        })
        .collect();
    let coordinator = coordinator(credentials, RetryConfig::default());
    install_native_generation(&coordinator, "compatible");
    (coordinator, received, server)
}

fn scheduler_scope() -> Arc<RequestContext> {
    let mut context = (*context()).clone();
    context.scope.providers = Some(Arc::new([Arc::from("compatible")].into_iter().collect()));
    context.scope.credentials = Some(Arc::new(
        [Arc::from("c1"), Arc::from("c2")].into_iter().collect(),
    ));
    Arc::new(context)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_scope_priority_delegate_exclusions_and_rejection() {
    let (coordinator, mut outbound, server) = scheduler_runtime().await;
    let mut first = SchedulerFixture::new("first", false, None).await;
    let mut second = SchedulerFixture::new("second", false, None).await;
    first
        .response(json!({"Handled":false,"ExcludeCandidates":["c1","c1"]}))
        .await;
    second
        .response(json!({"Handled":true,"DelegateBuiltin":"fill-first"}))
        .await;
    coordinator.set_plugins(Arc::from([first.adapter.clone(), second.adapter.clone()]));
    let scope = scheduler_scope();
    coordinator
        .execute(
            request("scheduler"),
            scope.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .body
        .collect()
        .await
        .unwrap();
    assert_eq!(outbound.recv().await.unwrap(), "Bearer c2");
    let (offered, bound) = first.picks.recv().await.unwrap();
    assert_eq!(bound.unwrap().request_id, scope.request_id);
    assert_eq!(offered["Candidates"].as_array().unwrap().len(), 1);
    assert_eq!(offered["Candidates"][0]["ID"], "c1");
    assert!(
        offered["Candidates"][0]["Attributes"]
            .get("api_key")
            .is_none()
    );
    assert!(
        offered["Candidates"][0]["Metadata"]
            .as_object()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        second.picks.recv().await.unwrap().0["Candidates"][0]["ID"],
        "c2"
    );
    first
        .response(json!({"Handled":true,"Reject":true,"RejectHTTPStatus":418,
        "RejectCode":"scheduler_policy","RejectReason":"blocked","RejectRetryAfterSeconds":7,
        "RejectBody":{"error":{"code":"custom-body"}}}))
        .await;
    let error = coordinator
        .execute(
            request("scheduler"),
            scheduler_scope(),
            CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(error.status.as_u16(), 418);
    assert_eq!(error.retry_after, Some(Duration::from_secs(7)));
    assert_eq!(error.headers["retry-after"], "7");
    assert_eq!(
        serde_json::from_slice::<Value>(&error.body).unwrap()["error"]["code"],
        "custom-body"
    );
    assert!(outbound.try_recv().is_err());
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_chosen_identity_and_unhandled_rr_do_not_prereserve() {
    let (coordinator, mut outbound, server) = scheduler_runtime().await;
    coordinator.scheduler.set_strategy(Strategy::RoundRobin);
    let mut first = (*coordinator.scheduler.credential("c1").unwrap()).clone();
    first.priority = 0;
    coordinator.scheduler.register(Arc::new(first)).unwrap();
    let plugin = SchedulerFixture::new("pick", true, None).await;
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    plugin.response(json!({"Handled":true,"AuthID":"c2"})).await;
    coordinator
        .execute(
            request("scheduler"),
            scheduler_scope(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .body
        .collect()
        .await
        .unwrap();
    assert_eq!(outbound.recv().await.unwrap(), "Bearer c2");
    plugin.response(json!({"Handled":false})).await;
    for expected in ["Bearer c1", "Bearer c2"] {
        coordinator
            .execute(
                request("scheduler"),
                scheduler_scope(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap();
        assert_eq!(outbound.recv().await.unwrap(), expected);
    }
    plugin
        .response(json!({"Handled":true,"DelegateBuiltin":"round-robin"}))
        .await;
    coordinator
        .execute(
            request("scheduler"),
            scheduler_scope(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .body
        .collect()
        .await
        .unwrap();
    assert_eq!(outbound.recv().await.unwrap(), "Bearer c1");
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_replacement_retry_once_and_preserves_valid_handled_pick() {
    for handled in [false, true] {
        let (coordinator, mut outbound, server) = scheduler_runtime().await;
        let replacement = SchedulerFixture::new("same-id", true, None).await;
        replacement
            .response(json!({"Handled":true,"AuthID":"c2"}))
            .await;
        let replacing = coordinator.clone();
        let adapter = replacement.adapter.clone();
        let callback: Arc<HostDispatcher> = Arc::new(move |_, _, bytes| {
            if serde_json::from_slice::<Value>(bytes)
                .unwrap()
                .get("Candidates")
                .is_some()
            {
                let boundary = replacing.begin_plugin_scheduler_reload();
                replacing.set_plugins(Arc::from([adapter.clone()]));
                drop(boundary);
            }
            Ok(br#"{"ok":true,"result":null}"#.to_vec())
        });
        let mut original = SchedulerFixture::new("same-id", true, Some(callback)).await;
        original
            .response(json!({"Handled":handled,"AuthID":"c1"}))
            .await;
        coordinator.set_plugins(Arc::from([original.adapter.clone()]));
        coordinator
            .execute(
                request("reload"),
                scheduler_scope(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap();
        assert_eq!(
            outbound.recv().await.unwrap(),
            if handled { "Bearer c1" } else { "Bearer c2" }
        );
        assert!(original.picks.try_recv().is_ok());
        if handled {
            assert!(replacement.picks.is_empty());
        } else {
            assert_eq!(replacement.picks.len(), 1);
        }
        server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_changed_generation_reobserves_without_stale_auth() {
    let (coordinator, mut outbound, server) = scheduler_runtime().await;
    let scheduler = coordinator.scheduler.clone();
    let once = std::sync::atomic::AtomicBool::new(false);
    let callback: Arc<HostDispatcher> = Arc::new(move |_, _, bytes| {
        if serde_json::from_slice::<Value>(bytes)
            .unwrap()
            .get("Candidates")
            .is_some()
            && !once.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            let mut credential = (*scheduler.credential("c1").unwrap()).clone();
            credential
                .attributes
                .insert("api_key".into(), "refreshed-c1".into());
            scheduler.register(Arc::new(credential)).unwrap();
        }
        Ok(br#"{"ok":true,"result":null}"#.to_vec())
    });
    let mut plugin = SchedulerFixture::new("generation", true, Some(callback)).await;
    plugin.response(json!({"Handled":true,"AuthID":"c1"})).await;
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    coordinator
        .execute(
            request("generation"),
            scheduler_scope(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .body
        .collect()
        .await
        .unwrap();
    assert_eq!(outbound.recv().await.unwrap(), "Bearer refreshed-c1");
    assert!(plugin.picks.try_recv().is_ok());
    assert!(plugin.picks.try_recv().is_ok());
    assert!(plugin.picks.try_recv().is_err());
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_context_cancellation() {
    let (coordinator, mut outbound, server) = scheduler_runtime().await;
    let cancel = CancellationToken::new();
    let stopping = cancel.clone();
    let callback: Arc<HostDispatcher> = Arc::new(move |context, _, bytes| {
        if serde_json::from_slice::<Value>(bytes)
            .unwrap()
            .get("Candidates")
            .is_some()
        {
            assert_eq!(
                context.request_context.unwrap().caller_scope.as_ref(),
                "client"
            );
            stopping.cancel();
        }
        Ok(br#"{"ok":true,"result":null}"#.to_vec())
    });
    let plugin = SchedulerFixture::new("cancel", true, Some(callback)).await;
    plugin.response(json!({"Handled":true,"AuthID":"c1"})).await;
    plugin
        .adapter
        .native
        .rpc::<Value>(
            CancellationToken::new(),
            "fixture.wait_for_cancel",
            &json!({}),
        )
        .await
        .unwrap();
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    let error = coordinator
        .execute(request("cancel"), scheduler_scope(), cancel)
        .await
        .err()
        .unwrap();
    assert_eq!(error.status, StatusCode::REQUEST_TIMEOUT);
    assert!(outbound.try_recv().is_err());
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_reload_wait_refreshes_same_id_before_callback() {
    let (coordinator, mut outbound, server) = scheduler_runtime().await;
    let (release, released) = oneshot::channel();
    let released = Mutex::new(Some(released));
    let runtime = tokio::runtime::Handle::current();
    let callback: Arc<HostDispatcher> = Arc::new(move |_, _, bytes| {
        if serde_json::from_slice::<Value>(bytes)
            .unwrap()
            .get("Candidates")
            .is_some()
        {
            let gate = released.lock().unwrap().take().unwrap();
            runtime.block_on(gate).unwrap();
        }
        Ok(br#"{"ok":true,"result":null}"#.to_vec())
    });
    let mut original = SchedulerFixture::new("waiting", false, Some(callback)).await;
    original.response(json!({"Handled":false})).await;
    let mut replacement = SchedulerFixture::new("waiting", true, None).await;
    replacement
        .response(json!({"Handled":true,"AuthID":"c2"}))
        .await;
    coordinator.set_plugins(Arc::from([original.adapter.clone()]));
    let executing = coordinator.clone();
    let response = tokio::spawn(async move {
        executing
            .execute(
                request("waiting"),
                scheduler_scope(),
                CancellationToken::new(),
            )
            .await
    });
    original.picks.recv().await.unwrap();
    let boundary = coordinator.begin_plugin_scheduler_reload();
    release.send(()).unwrap();
    coordinator.set_plugins(Arc::from([replacement.adapter.clone()]));
    drop(boundary);
    response
        .await
        .unwrap()
        .unwrap()
        .body
        .collect()
        .await
        .unwrap();
    assert_eq!(outbound.recv().await.unwrap(), "Bearer c2");
    assert!(original.picks.try_recv().is_err());
    assert_eq!(
        replacement.picks.recv().await.unwrap().0["Candidates"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_delegate_preserves_builtin_session_affinity() {
    let (coordinator, mut outbound, server) = scheduler_runtime().await;
    coordinator.scheduler.configure(SchedulerConfig {
        strategy: Strategy::RoundRobin,
        affinity: oxyproxy_api::scheduler::AffinityConfig {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    });
    let plugin = SchedulerFixture::new("affinity", true, None).await;
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    plugin.response(json!({"Handled":true,"AuthID":"c2"})).await;
    for delegate in [false, true] {
        if delegate {
            plugin
                .response(json!({"Handled":true,"DelegateBuiltin":"round-robin"}))
                .await;
        }
        let mut input = request("affinity");
        input
            .headers
            .insert("x-session-id", "same-session".parse().unwrap());
        coordinator
            .execute(input, scheduler_scope(), CancellationToken::new())
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap();
        assert_eq!(outbound.recv().await.unwrap(), "Bearer c2");
    }
    server.abort();
}

#[tokio::test(start_paused = true)]
async fn runtime_native_scheduler_reload_timeout_does_not_hold_execution_forever() {
    let coordinator = coordinator(vec![credential("c1", "fixture")], RetryConfig::default());
    let executor = PluginFixture::new().await;
    install_plugin(&coordinator, &executor);
    let mut plugin = SchedulerFixture::new("bounded-wait", true, None).await;
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    let boundary = coordinator.begin_plugin_scheduler_reload();
    let executing = coordinator.clone();
    let pending = tokio::spawn(async move {
        executing
            .execute(request("waiting"), context(), CancellationToken::new())
            .await
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(11)).await;
    let response = pending.await.unwrap().unwrap();
    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok:c1");
    assert!(plugin.picks.try_recv().is_err());
    drop(boundary);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_enrichment_keeps_affinity_separate_from_execution_authority() {
    let coordinator = coordinator(vec![credential("c1", "fixture")], RetryConfig::default());
    let mut plugin = PluginFixture::new().await;
    install_plugin(&coordinator, &plugin);
    let trusted = Arc::<str>::from(Uuid::new_v4().to_string());
    for source in ["header", "prompt", "inherited"] {
        for execution_session in [None, Some(trusted.clone())] {
            let mut input = request("normal");
            let mut supplied = (*context()).clone();
            supplied.execution_session_id = execution_session.clone();
            supplied.parent_session_id = Some("outer-parent".into());
            supplied.client_key_hash = Some(Sha256::digest(b"caller-a").into());
            let canonical = match source {
                "header" => {
                    input
                        .headers
                        .insert("session_id", "shared".parse().unwrap());
                    "codex:shared"
                }
                "prompt" => {
                    let mut body: Value = serde_json::from_slice(&input.payload).unwrap();
                    body["prompt_cache_key"] = json!("shared");
                    input.payload = Bytes::from(body.to_string());
                    input.original_payload = input.payload.clone();
                    "pck:shared"
                }
                _ => {
                    supplied.session_id = Some("outer-session".into());
                    input.payload = Bytes::from_static(br#"{"model":"public","messages":[]}"#);
                    input.original_payload = input.payload.clone();
                    input
                        .metadata
                        .insert("skip_interceptor_plugin_id".into(), json!("outer"));
                    "outer-session"
                }
            };
            let response = coordinator
                .execute(input, Arc::new(supplied.clone()), CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok:c1");
            let observed = loop {
                let (event, context) = plugin.events.recv().await.unwrap();
                if event == "execute" {
                    break context.unwrap();
                }
            };
            assert_eq!(observed.session_id.as_deref(), Some(canonical), "{source}");
            assert_eq!(observed.parent_session_id, supplied.parent_session_id);
            assert_eq!(observed.execution_session_id, execution_session, "{source}");
            assert_eq!(observed.client_key_hash, supplied.client_key_hash);
            assert_eq!(observed.caller_scope, supplied.caller_scope);
            plugin.completed().await;
        }
    }
}

#[tokio::test]
async fn coordinator_kimi_replay_fences_client_sessions_by_caller_and_disables_anonymous() {
    let cached = json!([
        {"type":"thinking","thinking":"caller-a-private-reasoning","signature":"signed-reasoning"},
        {"type":"text","text":"hello"},
        {"type":"tool_use","id":"call-1","name":"f","input":{"x":1}}
    ]);
    let (sent, mut seen) = mpsc::unbounded_channel();
    let router = Router::new().route(
        "/v1/messages",
        post(move |axum::Json(body): axum::Json<Value>| {
            let seed = body["messages"][0]["content"][0]["text"] == "seed";
            sent.send(body).unwrap();
            let content = if seed {
                cached.clone()
            } else {
                json!([{"type":"text","text":"done"}])
            };
            async move {
                axum::Json(json!({
                    "id":"msg-fixture","type":"message","role":"assistant","model":"k3",
                    "content":content,"stop_reason":if seed {"tool_use"} else {"end_turn"},
                    "usage":{"input_tokens":1,"output_tokens":1}
                }))
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut auth = credential("kimi-fixture", "kimi");
    auth.models = Arc::from([Arc::from("kimi-k3")]);
    auth.attributes.insert(
        "base_url".into(),
        format!("http://{}/v1", listener.local_addr().unwrap()),
    );
    auth.attributes
        .insert("api_key".into(), "native-token".into());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let coordinator = coordinator(vec![auth], RetryConfig::default());
    coordinator.registry.register(
        "kimi-fixture".into(),
        "kimi".into(),
        Arc::from([Arc::new(ModelInfo {
            id: "kimi-k3".into(),
            ..Default::default()
        })]),
    );
    let directory = tempfile::tempdir().unwrap();
    let state = ClaudeState::Local(Arc::new(
        BoltStore::open(&directory.path().join("kv.db")).unwrap(),
    ));
    let transport = Arc::new(Transport::new(Default::default()).unwrap());
    let config = Arc::new(json!({}));
    let catalogs = Arc::new(Catalogs::embedded().unwrap());
    let claude = Arc::new(ClaudeProvider::new(
        transport.clone(),
        None,
        config.clone(),
        catalogs.clone(),
        state.clone(),
    ));
    coordinator.register_executor(
        "kimi".into(),
        Arc::new(ProviderExecutor::Kimi(KimiProvider::new(
            transport, None, config, catalogs, None, claude, state,
        ))),
    );
    for source in ["session_id", "prompt_cache_key"] {
        // Only actual upstream responses seed replay; no direct cache writes or provider shortcuts.
        for (caller, seed, restored) in [
            ("caller-a", true, false),
            ("caller-b", false, false),
            ("", false, false),
            ("caller-a", false, true),
            ("", true, false),
            ("", false, false),
        ] {
            let messages = if seed {
                json!([{"role":"user","content":[{"type":"text","text":"seed"}]}])
            } else {
                json!([
                    {"role":"assistant","content":[
                        {"type":"text","text":"hello"},
                        {"type":"tool_use","id":"call-1","name":"f","input":{"x":1}}
                    ]},
                    {"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":"ok"}]}
                ])
            };
            let mut body = json!({"model":"kimi-k3","max_tokens":100,"messages":messages});
            let mut input = request("normal");
            if source == "session_id" {
                input
                    .headers
                    .insert("session_id", "shared".parse().unwrap());
            } else {
                body["prompt_cache_key"] = json!("shared");
            }
            input.model = "kimi-k3".into();
            input.source_format = "claude".into();
            input.response_format = "claude".into();
            input.path = "/v1/messages".into();
            input.payload = Bytes::from(body.to_string());
            input.original_payload = input.payload.clone();
            input.proxy_override = Some("direct".into());
            let mut supplied = (*context()).clone();
            supplied.requested_model = input.model.clone();
            supplied.caller_scope = caller.into();
            supplied.access.principal = caller.into();
            supplied.client_key_hash =
                (!caller.is_empty()).then(|| Sha256::digest(caller.as_bytes()).into());
            let response = coordinator
                .execute(input, Arc::new(supplied), CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(response.status, StatusCode::OK);
            response.body.collect().await.unwrap();
            let wire = seen.recv().await.unwrap();
            let thinking = wire["messages"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|message| message["content"].as_array().into_iter().flatten())
                .find(|part| part["type"] == "thinking");
            assert_eq!(
                thinking.is_some(),
                restored,
                "{source}, caller={caller:?}, seed={seed}"
            );
            if let Some(thinking) = thinking {
                assert_eq!(thinking["thinking"], "caller-a-private-reasoning");
            }
        }
    }
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn force_mapping_uses_upstream_model_and_restores_client_model_for_stream_and_body() {
    for (streaming, upstream_body) in [
        (
            false,
            r#"{"model":"upstream-model","response":{"model":"upstream-model"},"usage":{"total_tokens":4}}"#,
        ),
        (
            true,
            "data: {\"model\":\"upstream-model\",\"response\":{\"model\":\"upstream-model\"}}\n\n",
        ),
    ] {
        let result = if streaming {
            json!({"chunks":[{"Payload":STANDARD.encode(upstream_body)}]})
        } else {
            json!({"Payload":STANDARD.encode(upstream_body)})
        };
        let reply = json!({"ok":true,"result":result});
        let method = if streaming {
            "executor.execute_stream"
        } else {
            "executor.execute"
        };
        let code = format!(
            " else if(!strcmp(method,{})) {{ if(!strstr(input,\"\\\"Model\\\":\\\"upstream-model\\\"\")) return 1; rc=reply(out,{}); }}",
            json!(method),
            json!(reply.to_string())
        );
        let mut plugin = PluginFixture::with_code(&code).await;
        let mut auth = credential("c1", "fixture");
        auth.metadata.insert(
            "models".into(),
            json!([{"name":"upstream-model","alias":"public","force-mapping":true}]),
        );
        let coordinator = coordinator(vec![auth], RetryConfig::default());
        install_plugin(&coordinator, &plugin);
        let mut input = request("normal");
        input.stream = streaming;
        input
            .metadata
            .insert("forced_provider".into(), json!("fixture"));
        let response = coordinator
            .execute(input, context(), CancellationToken::new())
            .await
            .unwrap();
        let bytes = response.body.collect().await.unwrap().to_bytes();
        let value: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["model"], "public");
        assert_eq!(value["response"]["model"], "public");
        if !streaming {
            assert_eq!(value["usage"]["total_tokens"], 4);
        }
        plugin.completed().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn home_selected_metadata_reaches_interceptors_execution_control_and_usage() {
    let mut plugin = PluginFixture::with_code(r#"
 else if(!strcmp(method,"executor.execute") && strstr(input,"selected-metadata")) {
  if(!strstr(input,"canonical_session_id") && !strstr(input,"selected-clear")) rc=1;
  else if(strstr(input,"selected-after-auth") && first && strstr(input,"selected-clear") && (strstr(input,"canonical_session_id") || strstr(input,"parent_session_id") || strstr(input,"lcp_affinity_session_id"))) rc=1;
  else if(strstr(input,"selected-after-auth") && first && !strstr(input,"selected-clear") && !strstr(input,strstr(input,"selected-header") ? "\"canonical_session_id\":\"header:after-auth\"" : "\"canonical_session_id\":\"session:after-auth\"")) rc=1;
  else if(strstr(input,"selected-after-auth") && first && !strstr(input,"selected-clear") && !strstr(input,strstr(input,"selected-header") ? "\"parent_session_id\":\"header:after-auth-parent\"" : "\"parent_session_id\":\"session:after-auth-parent\"")) rc=1;
  else if(strstr(input,"selected-after-auth") && !first && !strstr(input,strstr(input,"selected-header") ? "\"canonical_session_id\":\"header:header-dispatch\"" : strstr(input,"selected-clear") ? "\"canonical_session_id\":\"session:clear-dispatch\"" : "\"canonical_session_id\":\"session:after-auth-dispatch\"")) rc=1;
  else if(!first && !strstr(input,"selected-binding") && !strstr(input,"\"cross_account_failover\":true")) rc=1;
  else if(strstr(input,"selected-history") && !strstr(input,"\"cross_account_failover\":true")) rc=1;
  else {
   rc=callback("{\"event\":\"selected-execute\"}");
   if(!rc && first && strstr(input,"selected-failover")) rc=reply(out,"{\"ok\":false,\"error\":{\"code\":\"upstream_error\",\"message\":\"switch auth\",\"http_status\":500}}");
   else if(!rc) rc=reply(out,"{\"ok\":true,\"result\":{\"Payload\":\"b2s=\"}}");
  }
 }
 else if(!strcmp(method,"executor.http_request") && strstr(input,"selected-control")) {
  rc=callback("{\"event\":\"selected-control\"}");
  if(!rc) rc=reply(out,"{\"ok\":true,\"result\":{\"StatusCode\":200,\"Body\":\"b2s=\"}}");
 }
"#).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = HomeConfig::new(listener.local_addr().unwrap().to_string());
    config.cluster_discovery = false;
    let stop = CancellationToken::new();
    let peer_stop = stop.clone();
    let (dispatched, mut dispatches) = mpsc::unbounded_channel::<Value>();
    let (published, mut usages) = mpsc::unbounded_channel::<Value>();
    let peer = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! { _ = peer_stop.cancelled() => break, socket = listener.accept() => socket.unwrap().0 };
            let stop = peer_stop.clone();
            let dispatched = dispatched.clone();
            let published = published.clone();
            connections.spawn(async move {
                let mut connection = Connection::new(socket);
                loop {
                    let frame = tokio::select! { _ = stop.cancelled() => break, frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => break } };
                    let Frame::Array(Some(args)) = frame else { panic!("expected command"); };
                    let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                    let body = match args[0].as_ref() {
                        b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                        b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                        b"GET" => Bytes::from_static(b"port: 0\n"),
                        b"RPOP" => {
                            let request: Value = serde_json::from_slice(&args[1]).unwrap();
                            let binding_check = request["pinned_auth_id"] == "c2";
                            let id = if binding_check || request["excluded_auth_ids"].as_array().is_some_and(|ids| ids.contains(&json!("c1"))) { "c2" } else { "c1" };
                            let provider = if request["session_id"].as_str().is_some_and(|id| id.contains("after-auth-dispatch") || id.contains("header-dispatch") || id.contains("clear-dispatch")) { "antigravity" } else { "fixture" };
                            dispatched.send(request).unwrap();
                            Bytes::from(json!({"executor_plugin":"coordinator-contract","model":"public","auth":{"id":id,"provider":provider,"status":"active"}}).to_string())
                        }
                        b"LPUSH" => {
                            if args[1] == "usage" { published.send(serde_json::from_slice(&args[2]).unwrap()).unwrap(); }
                            connection.stream.write_all(b":1\r\n").await.unwrap(); continue;
                        }
                        _ => panic!("unexpected command {args:?}"),
                    };
                    connection.stream.write_all(format!("${}\r\n{}\r\n", body.len(), String::from_utf8_lossy(&body)).as_bytes()).await.unwrap();
                }
            });
        }
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    });
    let client = HomeClient::new(
        config,
        Arc::new(Transport::new(Default::default()).unwrap()),
    );
    let subscription_stop = CancellationToken::new();
    let (ready, ready_rx) = oneshot::channel();
    let subscription = tokio::spawn(client.clone().run_subscription(
        subscription_stop.clone(),
        |_| async { Ok(()) },
        || {
            let _ = ready.send(());
        },
    ));
    ready_rx.await.unwrap();
    let flusher = ReleaseFlusher::new(
        client.clone(),
        Duration::from_secs(1),
        Duration::from_secs(5),
    );
    let coordinator = coordinator(
        vec![],
        RetryConfig {
            request_retry: 1,
            ..Default::default()
        },
    );
    coordinator.scheduler.configure(SchedulerConfig {
        affinity: oxyproxy_api::scheduler::AffinityConfig {
            enabled: true,
            ..Default::default()
        },
        retry: RetryConfig {
            request_retry: 1,
            ..Default::default()
        },
        ..Default::default()
    });
    coordinator.set_config(Arc::new(
        Config::parse_yaml(b"home:\n  enabled: true\n").unwrap(),
    ));
    coordinator.set_home(client.clone(), flusher);
    install_plugin(&coordinator, &plugin);
    coordinator.register_plugin_executor(
        "antigravity".into(),
        plugin.adapter.clone(),
        StreamBridge::new(
            tokio::runtime::Handle::current(),
            Arc::new(|_, _, _| unreachable!()),
        ),
        Catalogs::embedded().unwrap().into(),
        Arc::from([]),
    );
    let trajectory = |last: &str| json!({"messages":[{"role":"user","content":"common"},{"role":"assistant","content":"answer"},{"role":"user","content":last}]});
    for (index, mut payload) in [
        json!({"session_id":"canonical"}),
        json!({"session_id":"alias","labels":{"cascade_id":"canonical"},"parent_session_id":"parent"}),
        trajectory("branch-a"), trajectory("branch-b"), trajectory("branch-b"),
        json!({"session_id":"failover"}), json!({"session_id":"failover"}),
        trajectory("branch-b"), trajectory("branch-c"),
        json!({"session_id":"after-auth-dispatch","parent_session_id":"dispatch-parent"}),
        json!({"session_id":"after-auth-dispatch","parent_session_id":"dispatch-parent"}),
        json!({"session_id":"header-dispatch","parent_session_id":"dispatch-parent"}),
        json!({"session_id":"header-dispatch","parent_session_id":"dispatch-parent"}),
        json!({"session_id":"clear-dispatch","parent_session_id":"dispatch-parent"}),
        json!({"session_id":"clear-dispatch","parent_session_id":"dispatch-parent"}),
    ].into_iter().enumerate() {
        let control = index == 8;
        let binding_check = matches!(index, 10 | 12 | 14);
        let keepalive = index == 4 || binding_check;
        if keepalive { payload["labels"] = json!({"prompt_cache_keep_alive":true}); }
        let mut input = request("selected-metadata");
        input.payload = Bytes::from(payload.to_string());
        input.original_payload = input.payload.clone();
        if index == 1 { input.headers.insert("session_id", "alias".parse().unwrap()); }
        if index == 5 { input.headers.insert("selected-failover", "true".parse().unwrap()); }
        if index == 6 { input.headers.insert("selected-history", "true".parse().unwrap()); }
        let after_auth = matches!(index, 9 | 11 | 13);
        if after_auth {
            input.headers.insert("selected-after-auth", "true".parse().unwrap());
            input.headers.insert("selected-failover", "true".parse().unwrap());
        }
        if index == 11 {
            input.headers.insert("selected-header", "true".parse().unwrap());
            input.headers.insert("x-session-id", "header-dispatch".parse().unwrap());
        }
        if index == 12 {
            input.headers.insert("x-session-id", "header-dispatch".parse().unwrap());
        }
        if index == 13 { input.headers.insert("selected-clear", "true".parse().unwrap()); }
        if binding_check { input.headers.insert("selected-binding", "true".parse().unwrap()); }
        let mut supplied = (*context()).clone();
        if index == 5 || keepalive || after_auth {
            supplied.client_metadata.is_compaction = true;
            supplied.client_metadata.node_kind = "compaction".into();
        }
        let result = if control {
            coordinator.http_request(PreparedRequest { method: Method::POST, url: "http://127.0.0.1/selected-control".parse().unwrap(), headers: input.headers, body: input.payload, proxy_override: None }, Arc::new(supplied), CancellationToken::new()).await
        } else {
            coordinator.execute(input, Arc::new(supplied), CancellationToken::new()).await
        };
        assert_eq!(result.unwrap().body.collect().await.unwrap().to_bytes(), "ok");
        coordinator.tasks.join().await.unwrap();
        let mut selected = dispatches.recv().await.unwrap();
        if index == 1 { assert_eq!(selected["session_id"], "session:canonical"); }
        if index == 7 { assert_eq!(selected["pinned_auth_id"], "c1"); }
        if index == 3 || control { assert_eq!(selected["node_kind"], "fork"); }
        if keepalive {
            assert_eq!(selected.get("node_kind"), None);
            assert_eq!(selected.get("parent_session_id"), None);
            assert_eq!(selected.get("session_aliases"), None);
            assert_eq!(selected["pinned_auth_id"], if binding_check { "c2" } else { "c1" });
        }
        if index == 5 { assert_eq!(selected["node_kind"], "compaction"); }
        if index == 9 || index == 10 { assert_eq!(selected["session_id"], "session:after-auth-dispatch"); }
        if index == 11 || index == 12 { assert_eq!(selected["session_id"], "header:header-dispatch"); }
        if index == 13 || index == 14 { assert_eq!(selected["session_id"], "session:clear-dispatch"); }
        if after_auth { assert_eq!(selected["node_kind"], "compaction"); }
        let mut consumers = 0;
        while let Some((event, context)) = plugin.events.recv().await {
            if event == "complete" { break; }
            if !event.starts_with("selected-") { continue; }
            if (index == 5 || after_auth) && consumers == 2 {
                let retried = dispatches.recv().await.unwrap();
                assert_eq!(retried["session_id"], selected["session_id"]);
                assert_eq!(retried["parent_session_id"], selected["parent_session_id"]);
                selected = retried;
            }
            let context = context.unwrap();
            let edited = after_auth && consumers == 1;
            let expected_session = if edited {
                if index == 13 { None } else { Some(if index == 11 { "header:after-auth" } else { "session:after-auth" }) }
            } else { selected["session_id"].as_str() };
            let expected_parent = if edited {
                if index == 13 { None } else { Some(if index == 11 { "header:after-auth-parent" } else { "session:after-auth-parent" }) }
            } else { selected.get("parent_session_id").and_then(Value::as_str) };
            assert_eq!(context.session_id.as_deref(), expected_session, "{index} {event}");
            assert_eq!(context.parent_session_id.as_deref(), expected_parent, "{index} {event}");
            assert_eq!(context.client_metadata.node_kind.as_ref(), selected["node_kind"].as_str().unwrap_or_default(), "{index} {event}");
            assert_eq!(context.client_metadata.is_fork, index == 3 || control);
            assert_eq!(context.client_metadata.is_compaction, index == 5 || after_auth);
            consumers += 1;
        }
        assert_eq!(consumers, if control { 1 } else if index == 5 || after_auth { 4 } else { 2 });
        if !control {
            for attempt in 0..if index == 5 || after_auth { 2 } else { 1 } {
                let usage = tokio::time::timeout(Duration::from_secs(3), usages.recv()).await.unwrap().unwrap();
                if index == 13 && attempt == 0 {
                    assert_eq!(usage.get("session_id"), None);
                    assert_eq!(usage.get("parent_session_id"), None);
                    assert_eq!(usage["node_kind"], "compaction");
                    assert_eq!(usage["is_compaction"], true);
                    continue;
                }
                let identity = if after_auth && attempt == 0 {
                    if index == 11 { "header:after-auth" } else { "session:after-auth" }
                } else { selected["session_id"].as_str().unwrap() };
                let identity = identity.strip_prefix("session:").or_else(|| identity.strip_prefix("header:")).or_else(|| identity.strip_prefix("lcp:v1:")).unwrap_or(identity);
                let digest = Sha256::digest([b"cpa:canonical-uuid:v1\0".as_slice(), identity.as_bytes()].concat());
                let mut uuid = [0; 16];
                uuid.copy_from_slice(&digest[..16]);
                uuid[6] = (uuid[6] & 0x0f) | 0x80;
                uuid[8] = (uuid[8] & 0x3f) | 0x80;
                assert_eq!(usage["session_id"], Uuid::from_bytes(uuid).to_string());
                assert_eq!(usage["node_kind"].as_str().unwrap_or_default(), selected["node_kind"].as_str().unwrap_or_default());
                assert_eq!(usage["is_fork"].as_bool().unwrap_or(false), index == 3);
                assert_eq!(usage["is_compaction"].as_bool().unwrap_or(false), index == 5 || after_auth);
            }
        }
    }
    coordinator.clear_home();
    coordinator.tasks.shutdown().await.unwrap();
    subscription_stop.cancel();
    subscription.await.unwrap().unwrap();
    client.close();
    stop.cancel();
    peer.await.unwrap();
}
