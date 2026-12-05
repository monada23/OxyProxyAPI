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
    providers::{ProviderExecutor, openai::OpenAiCompatProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::{RetryConfig, Scheduler, SchedulerConfig, Strategy},
    store::{CredentialInfo, Inventory, KeyCreate, PriceCreate, ProviderInfo, Store},
    transport::Transport,
    usage::{PriceSpec, PricingMode, TokenRates},
};
use serde_json::{Value, json};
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
    async fn new(policy: Option<(Arc<Store>, i64)>) -> Self {
        Self::with_code(policy, "").await
    }
    async fn with_code(policy: Option<(Arc<Store>, i64)>, code: &str) -> Self {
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
        let runtime = tokio::runtime::Handle::current();
        let callback: Arc<HostDispatcher> =
            Arc::new(move |context: HostCallContext, method, bytes| {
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
                if event == "policy" {
                    let (store, group) = policy.as_ref().unwrap();
                    runtime
                        .block_on(store.patch_credential_group(
                            *group,
                            None,
                            Some(vec!["c2".into()]),
                        ))
                        .unwrap();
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

fn coordinator(
    store: Option<Arc<Store>>,
    credentials: Vec<CredentialSnapshot>,
    retry: RetryConfig,
) -> Coordinator {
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
        store,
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
        key_id: None,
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
        request_capture: None,
    })
}
fn install_plugin(coordinator: &Coordinator, plugin: &PluginFixture) {
    install_plugin_format(coordinator, plugin, "openai");
}
fn install_plugin_format(coordinator: &Coordinator, plugin: &PluginFixture, format: &str) {
    let bridge = StreamBridge::new(
        tokio::runtime::Handle::current(),
        Arc::new(|_, _, _| unreachable!()),
    );
    coordinator.register_plugin_executor(
        "fixture".into(),
        plugin.adapter.clone(),
        bridge,
        format.into(),
    );
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn credential_rejection_fails_over_without_cooling_and_completes_once_for_execute_and_count()
{
    for count in [false, true] {
        let mut plugin = PluginFixture::new(None).await;
        let coordinator = coordinator(
            None,
            vec![credential("c1", "fixture"), credential("c2", "fixture")],
            RetryConfig {
                request_retry: 2,
                max_retry_credentials: 5,
                ..Default::default()
            },
        );
        install_plugin(&coordinator, &plugin);
        let response = if count {
            coordinator
                .count_tokens(request("reject-first"), context(), CancellationToken::new())
                .await
        } else {
            coordinator
                .execute(request("reject-first"), context(), CancellationToken::new())
                .await
        }
        .unwrap();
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
        let mut plugin = PluginFixture::new(None).await;
        let coordinator = coordinator(
            None,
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
    let mut plugin = PluginFixture::new(None).await;
    let coordinator = coordinator(
        None,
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
async fn policy_changed_releases_reselects_reprepares_and_reprices_without_a_provider_retry() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("ledger.sqlite3")).unwrap();
    store
        .set_inventory(Inventory {
            providers: vec![ProviderInfo {
                provider_id: "compatible".into(),
                display_name: "Compatible".into(),
            }],
            credentials: ["c1", "c2"]
                .into_iter()
                .map(|id| CredentialInfo {
                    credential_id: id.into(),
                    provider_id: "compatible".into(),
                    name: id.into(),
                    auth_index: id.into(),
                })
                .collect(),
        })
        .await
        .unwrap();
    let group = store
        .create_credential_group("allowed".into(), vec!["c1".into()])
        .await
        .unwrap();
    let key = store
        .create_key(
            KeyCreate {
                name: "client".into(),
                credential_group_id: Some(group.id),
                quota_usd: Some("1".into()),
                ..Default::default()
            },
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
    for (model, input) in [("wire-c1", "1"), ("wire-c2", "3")] {
        store
            .create_price(PriceCreate {
                provider_id: "compatible".into(),
                upstream_model: model.into(),
                service_tier: "".into(),
                operation: "generate".into(),
                spec: PriceSpec {
                    mode: PricingMode::Local,
                    reported_field: None,
                    token_rates: Some(TokenRates {
                        input_uncached: input.into(),
                        input_cache_read: "0".into(),
                        input_cache_write: "0".into(),
                        output_non_reasoning: "2".into(),
                        output_reasoning: "0".into(),
                        unclassified: "0".into(),
                    }),
                    metric_rates: vec![],
                },
            })
            .await
            .unwrap();
    }
    let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
    let captured = seen.clone();
    let router = Router::new().route("/chat/completions", post(move |axum::Json(body): axum::Json<Value>| { let captured = captured.clone(); async move { captured.lock().unwrap().push(body.clone()); axum::Json(json!({"id":"chatcmpl-contract","object":"chat.completion","model":body["model"],"choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":40,"total_tokens":140}})) } }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    let credentials = ["c1", "c2"]
        .into_iter()
        .map(|id| {
            let mut credential = credential(id, "compatible");
            credential.attributes.insert("api_key".into(), id.into());
            credential
                .attributes
                .insert("base_url".into(), base.clone());
            credential.metadata.insert(
                "models".into(),
                json!([{"alias":"public","name":format!("wire-{id}")} ]),
            );
            credential
        })
        .collect();
    let coordinator = coordinator(Some(store.clone()), credentials, RetryConfig::default());
    let transport = Arc::new(Transport::new(Default::default()).unwrap());
    coordinator.register_executor(
        "compatible".into(),
        Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
            "compatible".into(),
            transport,
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        ))),
    );
    let mut plugin = PluginFixture::new(Some((store.clone(), group.id))).await;
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    let mut scoped = (*context()).clone();
    scoped.key_id = Some(key.resource.id);
    let response = coordinator
        .execute(
            request("policy-change"),
            Arc::new(scoped),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let _ = response.body.collect().await.unwrap();
    plugin.completed().await;
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0]["model"], "wire-c2");
    drop(seen);
    let usage = store
        .usage(key.resource.id, None, None, chrono::Utc::now().timestamp())
        .await
        .unwrap();
    assert_eq!(usage.totals.requests, 1);
    assert_eq!(usage.totals.attempts, 1);
    assert_eq!(usage.quota.used_usd, "0.00038000");
    assert_eq!(usage.unresolved_attempts, 0);
    let state = plugin.state().await;
    assert_eq!(state["after"], 2);
    assert_eq!(state["complete"], 1);
    let lease = coordinator
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "compatible".into(),
                model: "public".into(),
                pinned: Some("c1".into()),
                ..Default::default()
            },
            Instant::now(),
        )
        .unwrap();
    drop(lease);
    server.abort();
    store.shutdown().await.unwrap();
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
            connections.spawn(async move {
                let mut connection = Connection::new(socket);
                loop {
                    let frame = tokio::select! { _ = cancel.cancelled() => break, frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => break } };
                    let Frame::Array(Some(args)) = frame else { panic!("expected RESP command"); };
                    let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                    let body = match args[0].as_ref() {
                        b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                        b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                        b"GET" if args[1] == "config" => Bytes::from_static(b"port: 0\n"),
                        b"RPOP" => {
                            let request: Value = serde_json::from_slice(&args[1]).unwrap();
                            assert_eq!(request["concurrency_protocol"], 1);
                            if request["executor_plugins"].as_object().is_none_or(|plugins| plugins.is_empty()) {
                                assert_eq!(request["headers"]["Authorization"], "Bearer client-home-key");
                            }
                            Bytes::from(json!({"selection_id":"home-selection","user_api_key":"downstream-key","model":"public","provider":"fixture","auth_index":"home-auth","concurrency":{"accounted":true,"credential_id":"home-auth","model":"public"},"auth":{"id":"home-auth","provider":"fixture","status":"active","metadata":{"email":"source@example.test"},"attributes":{"base_url":base,"api_key":"home-key"}}}).to_string())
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
    let coordinator = coordinator(None, vec![], RetryConfig::default());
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
    let mut plugin = PluginFixture::new(None).await;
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
    let first_call = tokio::spawn({
        let coordinator = coordinator.clone();
        let request = first_request.clone();
        async move {
            coordinator
                .execute(request, context(), CancellationToken::new())
                .await
        }
    });
    let first_send = tokio::time::timeout(Duration::from_secs(5), opened.recv())
        .await
        .expect("waiting for opened")
        .unwrap();
    first_send.send(Ok(Bytes::from_static(b"data: {\"id\":\"one\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n"))).await.unwrap();
    let mut first = first_call.await.unwrap().unwrap();
    assert!(first.body.frame().await.unwrap().is_ok());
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
    second_send.send(Ok(Bytes::from_static(b"data: {\"id\":\"two\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n"))).await.unwrap();
    let mut second = second_call.await.unwrap().unwrap();
    assert!(second.body.frame().await.unwrap().is_ok());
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
    assert!(
        retried_push.get("tokens").is_none(),
        "unknown usage must not become zero tokens"
    );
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
    assert_eq!(usage["source"], "source@example.test");
    {
        use sha2::Digest;
        assert_eq!(
            usage["api_key"],
            format!("sha256:{:x}", sha2::Sha256::digest(b"downstream-key"))
        );
    }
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
    let mut image_plugin = PluginFixture::with_code(None, &code).await;
    install_plugin_format(&coordinator, &image_plugin, "codex");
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
    // Failure halfway through a batch retains its unsent child, and shutdown owns drain.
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
    assert_eq!(retried_primary["source"], "source@example.test");
    assert_eq!(retried_primary["tokens"]["total_tokens"], 5);
    let child = tokio::time::timeout(Duration::from_secs(5), usage_frames.recv())
        .await
        .expect("waiting for usage_frames")
        .unwrap();
    assert_eq!(child["model"], "gpt-image-2");
    assert_eq!(child["tokens"]["total_tokens"], 3);
    assert_eq!(child["cost_details"]["cost"], "0.04");
    assert_eq!(child["selection_id"], "home-selection");
    assert_eq!(
        child["home_selection"],
        json!({"reused":false,"model":"public","additional":true})
    );
    assert_ne!(child["execution_id"], retried_primary["execution_id"]);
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
        2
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
    let mut plugin = PluginFixture::new(None).await;
    let coordinator = coordinator(
        None,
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
    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "http:c2");
    plugin.completed().await;
    assert_eq!(plugin.state().await["complete"], 1);
    assert_eq!(plugin.state().await["before"], 0);
}

async fn plugin_ledger(spec: PriceSpec, image_price: bool) -> (tempfile::TempDir, Arc<Store>, i64) {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("ledger.sqlite3")).unwrap();
    store
        .set_inventory(Inventory {
            providers: vec![ProviderInfo {
                provider_id: "fixture".into(),
                display_name: "Fixture".into(),
            }],
            credentials: ["c1", "c2"]
                .into_iter()
                .map(|id| CredentialInfo {
                    credential_id: id.into(),
                    provider_id: "fixture".into(),
                    name: id.into(),
                    auth_index: id.into(),
                })
                .collect(),
        })
        .await
        .unwrap();
    store
        .create_price(PriceCreate {
            provider_id: "fixture".into(),
            upstream_model: "public".into(),
            service_tier: "".into(),
            operation: "generate".into(),
            spec,
        })
        .await
        .unwrap();
    if image_price {
        store
            .create_price(PriceCreate {
                provider_id: "fixture".into(),
                upstream_model: "image-model".into(),
                service_tier: "".into(),
                operation: "images".into(),
                spec: PriceSpec {
                    mode: PricingMode::Local,
                    reported_field: None,
                    token_rates: Some(TokenRates {
                        input_uncached: "0".into(),
                        input_cache_read: "0".into(),
                        input_cache_write: "0".into(),
                        output_non_reasoning: "0".into(),
                        output_reasoning: "0".into(),
                        unclassified: "0".into(),
                    }),
                    metric_rates: vec![oxyproxy_api::usage::MetricRate {
                        metric: "image_count".into(),
                        per: 1,
                        usd: "0.04".into(),
                    }],
                },
            })
            .await
            .unwrap();
    }
    let key = store
        .create_key(
            KeyCreate {
                name: "client".into(),
                quota_usd: Some("1".into()),
                ..Default::default()
            },
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
    (directory, store, key.resource.id)
}

fn local_spec() -> PriceSpec {
    PriceSpec {
        mode: PricingMode::Local,
        reported_field: None,
        metric_rates: vec![],
        token_rates: Some(TokenRates {
            input_uncached: "1".into(),
            input_cache_read: "0.1".into(),
            input_cache_write: "0".into(),
            output_non_reasoning: "2".into(),
            output_reasoning: "0".into(),
            unclassified: "0".into(),
        }),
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
async fn plugin_native_usage_preserves_pretty_json_and_replaces_stream_snapshots_with_image_child()
{
    for streaming in [false, true] {
        let (_directory, store, key) = plugin_ledger(local_spec(), true).await;
        let final_value = json!({
            "id":"response-final","object":"response","output":[{"type":"image_generation_call","status":"completed","result":"image"}],
            "usage":{"input_tokens":120,"input_tokens_details":{"cached_tokens":20},"output_tokens":40,"total_tokens":160},
            "tool_usage":{"image_gen":{"input_tokens":2,"output_tokens":3,"total_tokens":5,"cost":"0.04"}}
        });
        let pretty = serde_json::to_string_pretty(&final_value).unwrap();
        let wire = if streaming {
            format!(
                "data: {{\"response\":{{\"usage\":{{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}}}}\n\ndata: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                json!({"type":"response.completed","response":final_value}),
                json!({"type":"response.completed","response":final_value})
            )
        } else {
            pretty
        };
        let result = if streaming {
            json!({"chunks":wire.as_bytes().chunks(17).map(|chunk| json!({"Payload":STANDARD.encode(chunk)})).collect::<Vec<_>>()})
        } else {
            json!({"Payload":STANDARD.encode(&wire)})
        };
        let code = plugin_reply_code(
            if streaming {
                "executor.execute_stream"
            } else {
                "executor.execute"
            },
            result,
        );
        let mut plugin = PluginFixture::with_code(None, &code).await;
        let coordinator = coordinator(
            Some(store.clone()),
            vec![credential("c1", "fixture")],
            RetryConfig::default(),
        );
        install_plugin_format(&coordinator, &plugin, "codex");
        let mut scoped = (*context()).clone();
        scoped.key_id = Some(key);
        let mut request = request("normal");
        request.stream = streaming;
        request.payload = Bytes::from(
            json!({"model":"public","tools":[{"type":"image_generation","model":"image-model"}]})
                .to_string(),
        );
        request.original_payload = request.payload.clone();
        let response = coordinator
            .execute(request, Arc::new(scoped), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            response.body.collect().await.unwrap().to_bytes().as_ref(),
            wire.as_bytes()
        );
        plugin.completed().await;
        let usage = store
            .usage(key, None, None, chrono::Utc::now().timestamp())
            .await
            .unwrap();
        assert_eq!(usage.totals.requests, 1);
        assert_eq!(usage.totals.attempts, 1);
        assert_eq!(
            usage.quota.used_usd, "0.04018200",
            "latest snapshots/child are charged once"
        );
        assert_eq!(usage.unresolved_attempts, 0);
        store.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_reported_cost_is_exact_and_missing_usage_or_body_error_stays_pending() {
    for (payload, streaming_error, expected) in [
        (
            r#"{"usage":{"cost":0.000000010000000001}}"#,
            false,
            "0.00000002",
        ),
        (r#"{"usage":{"cost":0}}"#, false, "0.00000000"),
        (r#"{"choices":[]}"#, false, "pending"),
        (r#"{"usage":{"cost":"0.1"}}"#, true, "pending"),
    ] {
        let (_directory, store, key) = plugin_ledger(
            PriceSpec {
                mode: PricingMode::Reported,
                reported_field: Some("cost".into()),
                token_rates: None,
                metric_rates: vec![],
            },
            false,
        )
        .await;
        let result = if streaming_error {
            json!({"chunks":[{"Payload":STANDARD.encode(format!("data: {payload}\n\n"))},{"Payload":"!invalid-base64!"}]})
        } else {
            json!({"Payload":STANDARD.encode(payload)})
        };
        let code = plugin_reply_code(
            if streaming_error {
                "executor.execute_stream"
            } else {
                "executor.execute"
            },
            result,
        );
        let mut plugin = PluginFixture::with_code(None, &code).await;
        let coordinator = coordinator(
            Some(store.clone()),
            vec![credential("c1", "fixture")],
            RetryConfig::default(),
        );
        install_plugin(&coordinator, &plugin);
        let mut scoped = (*context()).clone();
        scoped.key_id = Some(key);
        let mut call_request = request("normal");
        call_request.stream = streaming_error;
        let response = coordinator
            .execute(call_request, Arc::new(scoped), CancellationToken::new())
            .await
            .unwrap();
        let body = response.body.collect().await;
        if streaming_error {
            assert!(body.is_err(), "native body errors must reach the consumer");
        } else {
            assert_eq!(body.unwrap().to_bytes().as_ref(), payload.as_bytes());
        }
        plugin.completed().await;
        let usage = store
            .usage(key, None, None, chrono::Utc::now().timestamp())
            .await
            .unwrap();
        if expected == "pending" {
            assert_eq!(usage.unresolved_attempts, 1);
            assert!(
                coordinator
                    .execute(
                        request("normal"),
                        {
                            let mut scoped = (*context()).clone();
                            scoped.key_id = Some(key);
                            Arc::new(scoped)
                        },
                        CancellationToken::new()
                    )
                    .await
                    .is_err()
            );
        } else {
            assert_eq!(usage.quota.used_usd, expected);
            assert_eq!(usage.unresolved_attempts, 0);
        }
        store.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scoped_http_rechecks_policy_after_refresh_reselects_and_never_charges_management() {
    let (_directory, store, key) = plugin_ledger(local_spec(), false).await;
    let group = store
        .create_credential_group("allowed".into(), vec!["c1".into()])
        .await
        .unwrap();
    store
        .patch_key(
            key,
            oxyproxy_api::store::KeyPatch {
                credential_group_id: Some(Some(group.id)),
                ..Default::default()
            },
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap();
    let storage =
        STANDARD.encode(json!({"refresh_token":"refresh","expires_at":4102444800i64}).to_string());
    let reply = json!({"ok":true,"result":{"Auth":{"StorageJSON":storage}}}).to_string();
    let code = format!(
        " else if(!strcmp(method,\"auth.refresh\")) {{ rc=callback(\"{{\\\"event\\\":\\\"policy\\\"}}\"); if(!rc) rc=reply(out,{}); }}",
        json!(reply)
    );
    let mut plugin = PluginFixture::with_code(Some((store.clone(), group.id)), &code).await;
    let mut c1 = credential("c1", "fixture");
    c1.metadata.insert("refresh_token".into(), json!("refresh"));
    c1.metadata.insert("expires_at".into(), json!(0));
    let coordinator = coordinator(
        Some(store.clone()),
        vec![
            c1,
            credential("c2", "fixture"),
            credential("outside", "other"),
        ],
        RetryConfig::default(),
    );
    install_plugin(&coordinator, &plugin);
    let mut scoped = (*context()).clone();
    scoped.key_id = Some(key);
    scoped.scope.providers = Some(Arc::new([Arc::from("fixture")].into_iter().collect()));
    scoped.scope.credentials = Some(Arc::new(
        [Arc::from("c1"), Arc::from("c2")].into_iter().collect(),
    ));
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
    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "http:c2");
    plugin.completed().await;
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
    drop(lease);
    let usage = store
        .usage(key, None, None, chrono::Utc::now().timestamp())
        .await
        .unwrap();
    assert_eq!(usage.totals.requests, 0);
    assert_eq!(usage.totals.attempts, 0);
    assert_eq!(usage.quota.used_usd, "0.00000000");
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_settles_then_finalizes_one_persisted_request_log() {
    let (directory, store, key) = plugin_ledger(local_spec(), false).await;
    let code = plugin_reply_code("executor.execute_stream", json!({"chunks":[]}));
    let mut plugin = PluginFixture::with_code(None, &code).await;
    let coordinator = coordinator(
        Some(store.clone()),
        vec![credential("c1", "fixture")],
        RetryConfig::default(),
    );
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
    scoped.key_id = Some(key);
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
    let usage = store
        .usage(key, None, None, chrono::Utc::now().timestamp())
        .await
        .unwrap();
    assert_eq!(usage.totals.requests, 1);
    assert_eq!(usage.totals.attempts, 1);
    assert_eq!(
        usage.unresolved_attempts, 1,
        "cancellation cannot make accepted consumption free"
    );
    store.shutdown().await.unwrap();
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
async fn selection_only_model_preserves_wire_billing_and_transformed_log_identity() {
    let (directory, store, key) = plugin_ledger(local_spec(), false).await;
    store
        .create_price(PriceCreate {
            provider_id: "fixture".into(),
            upstream_model: "agent-original".into(),
            service_tier: "".into(),
            operation: "generate".into(),
            spec: local_spec(),
        })
        .await
        .unwrap();
    let payload = r#"{"usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}"#;
    let reply = json!({"ok":true,"result":{"Payload":STANDARD.encode(payload)}}).to_string();
    let code = format!(
        " else if(!strcmp(method,\"executor.execute\")) {{ if(!strstr(input,\"\\\"Model\\\":\\\"agent-original\\\"\")) return 1; rc=reply(out,{}); }}",
        json!(reply)
    );
    let mut plugin = PluginFixture::with_code(None, &code).await;
    let coordinator = coordinator(
        Some(store.clone()),
        vec![credential("c1", "fixture")],
        RetryConfig::default(),
    );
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
    scoped.key_id = Some(key);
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
    let records = store.usage_records(key, None, 10).await.unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].model, "agent-original");
    assert_eq!(records[0].requested_model, "agent-original");
    assert_eq!(
        store
            .usage(key, None, None, chrono::Utc::now().timestamp())
            .await
            .unwrap()
            .quota
            .used_usd,
        "0.00000800"
    );
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_auth_refresh_keeps_native_inference_and_applies_refreshed_attributes() {
    let (_directory, store, key) = plugin_ledger(local_spec(), false).await;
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
    let refreshed =
        STANDARD.encode(json!({"refresh_token":"refresh","expires_at":4102444800i64}).to_string());
    let code = plugin_reply_code(
        "auth.refresh",
        json!({"Auth":{"StorageJSON":refreshed,"Attributes":{"api_key":"fresh-key"}}}),
    );
    let mut plugin = PluginFixture::with_code(None, &code).await;
    let mut auth = credential("c1", "fixture");
    auth.attributes.insert("base_url".into(), base);
    auth.attributes
        .insert("api_key".into(), "expired-key".into());
    auth.metadata
        .insert("refresh_token".into(), json!("refresh"));
    auth.metadata.insert("expires_at".into(), json!(0));
    let coordinator = coordinator(Some(store.clone()), vec![auth], RetryConfig::default());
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
    let mut scoped = (*context()).clone();
    scoped.key_id = Some(key);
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
    assert_eq!(
        plugin.state().await["c1"],
        0,
        "plugin must not replace native inference"
    );
    assert_eq!(
        store
            .usage(key, None, None, chrono::Utc::now().timestamp())
            .await
            .unwrap()
            .quota
            .used_usd,
        "0.00000300"
    );
    server.abort();
    store.shutdown().await.unwrap();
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

fn generation_policy_credential(id: &str, base: &str, status: u16, text: &str, action: &str) -> CredentialSnapshot {
    let mut credential = credential(id, "compatible");
    credential.attributes.insert("api_key".into(), id.into());
    credential.attributes.insert("base_url".into(), base.into());
    credential.metadata.insert("request_scoped_errors".into(), json!([{
        "status": status, "match": [text], "action": action,
    }]));
    credential
}

fn generation_credential_available(coordinator: &Coordinator, id: &str) -> bool {
    coordinator.scheduler.acquire(&SelectionRequest {
        provider: "compatible".into(),
        model: "public".into(),
        scope: ScopeSnapshot {
            credentials: Some(Arc::new([Arc::from(id)].into_iter().collect())),
            ..Default::default()
        },
        ..Default::default()
    }, Instant::now()).is_ok()
}

#[tokio::test]
async fn generation_request_scoped_actions_control_retry_and_credential_cooldown() {
    for status in [400, 401, 429] {
        for action in ["stop", "continue", "stop-and-cooldown", "continue-and-cooldown"] {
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
            let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap(); });
            let coordinator = coordinator(None, vec![
                generation_policy_credential("c1", &base, status, "configured generation failure", action),
                generation_policy_credential("c2", &base, status, "configured generation failure", action),
            ], RetryConfig { request_retry: 2, ..Default::default() });
            install_native_generation(&coordinator, "compatible");
            let result = coordinator.execute(request("generation-policy"), context(), CancellationToken::new()).await;
            if action.starts_with("continue") {
                let response = result.unwrap();
                assert_eq!(response.status, StatusCode::OK);
                response.body.collect().await.unwrap();
                assert_eq!(*calls.lock().unwrap(), ["Bearer c1", "Bearer c2"], "{status} {action}");
            } else {
                let error = result.err().expect("stop must return original upstream error");
                assert_eq!(error.status.as_u16(), status);
                assert_eq!(error.body, "configured generation failure");
                assert_eq!(error.headers["x-upstream-error"], "kept");
                assert_eq!(error.headers["retry-after"], "60");
                assert_eq!(*calls.lock().unwrap(), ["Bearer c1"], "{status} {action}");
            }
            coordinator.tasks.join().await.unwrap();
            assert_eq!(generation_credential_available(&coordinator, "c1"), !action.ends_with("cooldown"), "{status} {action}");
            assert!(generation_credential_available(&coordinator, "c2"));
            server.abort();
        }
    }
}

#[tokio::test]
async fn generation_preparation_failure_obeys_request_scoped_policy() {
    for action in ["stop", "continue", "stop-and-cooldown", "continue-and-cooldown"] {
        let calls = Arc::new(Mutex::new(0));
        let seen = calls.clone();
        let router = Router::new().route("/chat/completions", post(move || {
            *seen.lock().unwrap() += 1;
            async { axum::Json(json!({"id":"ok","object":"chat.completion","model":"public","choices":[]})) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap(); });
        let coordinator = coordinator(None, vec![
            generation_policy_credential("c1", "", 401, "missing provider baseURL", action),
            generation_policy_credential("c2", &base, 401, "missing provider baseURL", action),
        ], RetryConfig { request_retry: 2, ..Default::default() });
        install_native_generation(&coordinator, "compatible");
        let result = coordinator.execute(request("prepare-policy"), context(), CancellationToken::new()).await;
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
        assert_eq!(generation_credential_available(&coordinator, "c1"), !action.ends_with("cooldown"), "{action}");
        assert!(generation_credential_available(&coordinator, "c2"));
        server.abort();
    }
}

#[tokio::test]
async fn generation_accepted_body_error_classifies_policy_without_replay() {
    for action in ["stop", "continue", "stop-and-cooldown", "continue-and-cooldown"] {
        let calls = Arc::new(Mutex::new(0));
        let seen = calls.clone();
        let router = Router::new().route("/chat/completions", post(move || {
            *seen.lock().unwrap() += 1;
            async { ([("content-type", "text/event-stream")], "data: {\"error\":{\"status\":429,\"message\":\"configured stream failure\"}}\n\n") }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap(); });
        let coordinator = coordinator(None, vec![
            generation_policy_credential("c1", &base, 429, "configured stream failure", action),
            generation_policy_credential("c2", &base, 429, "configured stream failure", action),
        ], RetryConfig { request_retry: 2, ..Default::default() });
        install_native_generation(&coordinator, "compatible");
        let mut request = request("body-policy");
        request.stream = true;
        request.payload = Bytes::from_static(br#"{"model":"public","messages":[],"stream":true}"#);
        request.original_payload = request.payload.clone();
        let response = coordinator.execute(request, context(), CancellationToken::new()).await.unwrap();
        assert_eq!(response.status, StatusCode::OK);
        assert!(response.body.collect().await.is_err());
        coordinator.tasks.join().await.unwrap();
        assert_eq!(*calls.lock().unwrap(), 1, "accepted body must not replay: {action}");
        assert_eq!(generation_credential_available(&coordinator, "c1"), !action.ends_with("cooldown"), "{action}");
        assert!(generation_credential_available(&coordinator, "c2"));
        server.abort();
    }
}

#[tokio::test]
async fn generation_configured_continue_preserves_builtin_terminal_policies() {
    for (reason, cooled) in [("AI_POLICY_REQUIRED", false), ("TOS_VIOLATION", true)] {
        let body = json!({"error":{"code":403,"details":[{
            "@type":"type.googleapis.com/google.rpc.ErrorInfo", "reason":reason,
        }]}}).to_string();
        let router = Router::new().route("/chat/completions", post(move || {
            let body = body.clone();
            async move { (StatusCode::FORBIDDEN, body) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap(); });
        let mut selected = generation_policy_credential("c1", &base, 403, reason, "continue-and-cooldown");
        selected.provider = "antigravity".into();
        let coordinator = coordinator(None, vec![selected], RetryConfig { request_retry: 2, ..Default::default() });
        install_native_generation(&coordinator, "antigravity");
        let error = coordinator.execute(request("terminal-policy"), context(), CancellationToken::new()).await.err().unwrap();
        assert_eq!(error.status, StatusCode::FORBIDDEN);
        coordinator.tasks.join().await.unwrap();
        assert_eq!(coordinator.scheduler.acquire(&SelectionRequest {
            provider: "antigravity".into(), model: "public".into(), ..Default::default()
        }, Instant::now()).is_err(), cooled, "{reason}");
        server.abort();
    }
}

#[tokio::test]
async fn home_generation_request_scoped_actions_keep_dispatch_authority_and_release() {
    let local_scheduler = SchedulerFixture::new("home-must-not-pick", true, None).await;
    local_scheduler.response(json!({"Handled":true,"Reject":true,"RejectHTTPStatus":418})).await;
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
        let server = tokio::spawn(async move { axum::serve(upstream, router).await.unwrap(); });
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
        let client = HomeClient::new(config, Arc::new(Transport::new(Default::default()).unwrap()));
        let subscription_stop = CancellationToken::new();
        let subscribing = subscription_stop.clone();
        let subscribed = client.clone();
        let (ready, ready_rx) = oneshot::channel();
        let subscription = tokio::spawn(async move {
            subscribed.run_subscription(subscribing, |_| async { Ok(()) }, || { let _ = ready.send(()); }).await
        });
        ready_rx.await.unwrap();
        let flusher = ReleaseFlusher::new(client.clone(), Duration::from_secs(60), Duration::from_secs(60));
        let coordinator = coordinator(None, vec![], RetryConfig::default());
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
        assert!(local_scheduler.picks.is_empty(), "Home is the frozen scheduling authority");
        flusher.flush_once(&CancellationToken::new()).await;
        for _ in 0..expected {
            let release = tokio::time::timeout(Duration::from_secs(5), releases.recv()).await.unwrap().unwrap();
            assert_eq!(release.release_seq, 1);
        }
        coordinator.clear_home();
        coordinator.tasks.shutdown().await.unwrap();
        subscription_stop.cancel();
        subscription.await.unwrap().unwrap();
        client.close();
        stop.cancel();
        peer.await.unwrap();
        server.abort();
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

    let mut plugin = PluginFixture::new(None).await;
    let coordinator = coordinator(None, vec![credential("c1", "fixture")], RetryConfig::default());
    install_plugin(&coordinator, &plugin);
    let mut input = request("snapshots");
    input.original_payload = Bytes::from_static(b"immutable original");
    let response = coordinator.execute_with_response_transform(
        input, context(), CancellationToken::new(), ResponseTransform::Streaming(prepare), None,
    ).await.unwrap();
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
        let library = directory.path().join(format!("scheduler.{}", std::env::consts::DLL_EXTENSION));
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") { &["-dynamiclib", "-fPIC", "-pthread"][..] }
                else { &["-shared", "-fPIC", "-pthread"][..] })
            .arg("tests/fixtures/plugin/scheduler.c").arg("-o").arg(&library).output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let (send, picks) = mpsc::unbounded_channel();
        let native = NativePlugin::load(id, &library, Arc::new(move |context, method, bytes| {
            let value: Value = serde_json::from_slice(bytes).unwrap();
            if value.get("Candidates").is_some() {
                send.send((value, context.request_context.clone())).unwrap();
            }
            if let Some(callback) = &callback { callback(context, method, bytes) }
            else { Ok(br#"{"ok":true,"result":null}"#.to_vec()) }
        })).unwrap();
        native.rpc::<Value>(CancellationToken::new(), "fixture.registration", &json!({"ok":true,"result":{
            "schema_version":11,"metadata":{"name":id,"version":"fixture"},
            "capabilities":{"scheduler":true,"scheduler_across_priorities":across,"scheduler_pick_cancel":true}
        }})).await.unwrap();
        let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}").await.unwrap();
        Self { _directory: directory, adapter, picks }
    }

    async fn response(&self, response: Value) {
        self.adapter.native.rpc::<Value>(CancellationToken::new(), "fixture.pick", &json!({"ok":true,"result":response})).await.unwrap();
    }
}

async fn scheduler_runtime() -> (Coordinator, mpsc::UnboundedReceiver<String>, tokio::task::JoinHandle<()>) {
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
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap(); });
    let credentials = ["c1", "c2", "outside"].into_iter().map(|id| {
        let mut value = credential(id, "compatible");
        value.attributes.insert("api_key".into(), id.into());
        value.attributes.insert("base_url".into(), base.clone());
        value.metadata.insert("access_token".into(), json!("never-project"));
        value.priority = if id == "c1" { 10 } else { 0 };
        value
    }).collect();
    let coordinator = coordinator(None, credentials, RetryConfig::default());
    install_native_generation(&coordinator, "compatible");
    (coordinator, received, server)
}

fn scheduler_scope() -> Arc<RequestContext> {
    let mut context = (*context()).clone();
    context.scope.providers = Some(Arc::new([Arc::from("compatible")].into_iter().collect()));
    context.scope.credentials = Some(Arc::new([Arc::from("c1"), Arc::from("c2")].into_iter().collect()));
    Arc::new(context)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_scope_priority_delegate_exclusions_and_rejection() {
    let (coordinator, mut outbound, server) = scheduler_runtime().await;
    let mut first = SchedulerFixture::new("first", false, None).await;
    let mut second = SchedulerFixture::new("second", false, None).await;
    first.response(json!({"Handled":false,"ExcludeCandidates":["c1","c1"]})).await;
    second.response(json!({"Handled":true,"DelegateBuiltin":"fill-first"})).await;
    coordinator.set_plugins(Arc::from([first.adapter.clone(), second.adapter.clone()]));
    let scope = scheduler_scope();
    coordinator.execute(request("scheduler"), scope.clone(), CancellationToken::new()).await.unwrap().body.collect().await.unwrap();
    assert_eq!(outbound.recv().await.unwrap(), "Bearer c2");
    let (offered, bound) = first.picks.recv().await.unwrap();
    assert_eq!(bound.unwrap().request_id, scope.request_id);
    assert_eq!(offered["Candidates"].as_array().unwrap().len(), 1);
    assert_eq!(offered["Candidates"][0]["ID"], "c1");
    assert!(offered["Candidates"][0]["Attributes"].get("api_key").is_none());
    assert!(offered["Candidates"][0]["Metadata"].as_object().unwrap().is_empty());
    assert_eq!(second.picks.recv().await.unwrap().0["Candidates"][0]["ID"], "c2");
    first.response(json!({"Handled":true,"Reject":true,"RejectHTTPStatus":418,
        "RejectCode":"scheduler_policy","RejectReason":"blocked","RejectRetryAfterSeconds":7,
        "RejectBody":{"error":{"code":"custom-body"}}})).await;
    let error = coordinator.execute(request("scheduler"), scheduler_scope(), CancellationToken::new()).await.err().unwrap();
    assert_eq!(error.status.as_u16(), 418);
    assert_eq!(error.retry_after, Some(Duration::from_secs(7)));
    assert_eq!(error.headers["retry-after"], "7");
    assert_eq!(serde_json::from_slice::<Value>(&error.body).unwrap()["error"]["code"], "custom-body");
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
    coordinator.execute(request("scheduler"), scheduler_scope(), CancellationToken::new()).await.unwrap().body.collect().await.unwrap();
    assert_eq!(outbound.recv().await.unwrap(), "Bearer c2");
    plugin.response(json!({"Handled":false})).await;
    for expected in ["Bearer c1", "Bearer c2"] {
        coordinator.execute(request("scheduler"), scheduler_scope(), CancellationToken::new()).await.unwrap().body.collect().await.unwrap();
        assert_eq!(outbound.recv().await.unwrap(), expected);
    }
    plugin.response(json!({"Handled":true,"DelegateBuiltin":"round-robin"})).await;
    coordinator.execute(request("scheduler"), scheduler_scope(), CancellationToken::new()).await.unwrap().body.collect().await.unwrap();
    assert_eq!(outbound.recv().await.unwrap(), "Bearer c1");
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_replacement_retry_once_and_preserves_valid_handled_pick() {
    for handled in [false, true] {
        let (coordinator, mut outbound, server) = scheduler_runtime().await;
        let replacement = SchedulerFixture::new("same-id", true, None).await;
        replacement.response(json!({"Handled":true,"AuthID":"c2"})).await;
        let replacing = coordinator.clone();
        let adapter = replacement.adapter.clone();
        let callback: Arc<HostDispatcher> = Arc::new(move |_, _, bytes| {
            if serde_json::from_slice::<Value>(bytes).unwrap().get("Candidates").is_some() {
                let boundary = replacing.begin_plugin_scheduler_reload();
                replacing.set_plugins(Arc::from([adapter.clone()]));
                drop(boundary);
            }
            Ok(br#"{"ok":true,"result":null}"#.to_vec())
        });
        let mut original = SchedulerFixture::new("same-id", true, Some(callback)).await;
        original.response(json!({"Handled":handled,"AuthID":"c1"})).await;
        coordinator.set_plugins(Arc::from([original.adapter.clone()]));
        coordinator.execute(request("reload"), scheduler_scope(), CancellationToken::new()).await.unwrap().body.collect().await.unwrap();
        assert_eq!(outbound.recv().await.unwrap(), if handled { "Bearer c1" } else { "Bearer c2" });
        assert!(original.picks.try_recv().is_ok());
        if handled { assert!(replacement.picks.is_empty()); }
        else { assert_eq!(replacement.picks.len(), 1); }
        server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_changed_generation_reobserves_without_stale_auth() {
    let (coordinator, mut outbound, server) = scheduler_runtime().await;
    let scheduler = coordinator.scheduler.clone();
    let once = std::sync::atomic::AtomicBool::new(false);
    let callback: Arc<HostDispatcher> = Arc::new(move |_, _, bytes| {
        if serde_json::from_slice::<Value>(bytes).unwrap().get("Candidates").is_some()
            && !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
            let mut credential = (*scheduler.credential("c1").unwrap()).clone();
            credential.attributes.insert("api_key".into(), "refreshed-c1".into());
            scheduler.register(Arc::new(credential)).unwrap();
        }
        Ok(br#"{"ok":true,"result":null}"#.to_vec())
    });
    let mut plugin = SchedulerFixture::new("generation", true, Some(callback)).await;
    plugin.response(json!({"Handled":true,"AuthID":"c1"})).await;
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    coordinator.execute(request("generation"), scheduler_scope(), CancellationToken::new()).await.unwrap().body.collect().await.unwrap();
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
        if serde_json::from_slice::<Value>(bytes).unwrap().get("Candidates").is_some() {
            assert_eq!(context.request_context.unwrap().caller_scope.as_ref(), "client");
            stopping.cancel();
        }
        Ok(br#"{"ok":true,"result":null}"#.to_vec())
    });
    let plugin = SchedulerFixture::new("cancel", true, Some(callback)).await;
    plugin.response(json!({"Handled":true,"AuthID":"c1"})).await;
    plugin.adapter.native.rpc::<Value>(CancellationToken::new(), "fixture.wait_for_cancel", &json!({})).await.unwrap();
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    let error = coordinator.execute(request("cancel"), scheduler_scope(), cancel).await.err().unwrap();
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
        if serde_json::from_slice::<Value>(bytes).unwrap().get("Candidates").is_some() {
            let gate = released.lock().unwrap().take().unwrap();
            runtime.block_on(gate).unwrap();
        }
        Ok(br#"{"ok":true,"result":null}"#.to_vec())
    });
    let mut original = SchedulerFixture::new("waiting", false, Some(callback)).await;
    original.response(json!({"Handled":false})).await;
    let mut replacement = SchedulerFixture::new("waiting", true, None).await;
    replacement.response(json!({"Handled":true,"AuthID":"c2"})).await;
    coordinator.set_plugins(Arc::from([original.adapter.clone()]));
    let executing = coordinator.clone();
    let response = tokio::spawn(async move {
        executing.execute(request("waiting"), scheduler_scope(), CancellationToken::new()).await
    });
    original.picks.recv().await.unwrap();
    let boundary = coordinator.begin_plugin_scheduler_reload();
    release.send(()).unwrap();
    coordinator.set_plugins(Arc::from([replacement.adapter.clone()]));
    drop(boundary);
    response.await.unwrap().unwrap().body.collect().await.unwrap();
    assert_eq!(outbound.recv().await.unwrap(), "Bearer c2");
    assert!(original.picks.try_recv().is_err());
    assert_eq!(replacement.picks.recv().await.unwrap().0["Candidates"].as_array().unwrap().len(), 2);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_policy_change_reobserves_group_before_outbound() {
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("ledger.sqlite3")).unwrap();
    store.set_inventory(Inventory {
        providers: vec![ProviderInfo { provider_id: "compatible".into(), display_name: "Compatible".into() }],
        credentials: ["c1", "c2", "outside"].into_iter().map(|id| CredentialInfo {
            credential_id: id.into(), provider_id: "compatible".into(), name: id.into(), auth_index: id.into(),
        }).collect(),
    }).await.unwrap();
    let providers = store.create_provider_group("provider-scope".into(), vec!["compatible".into()]).await.unwrap();
    let group = store.create_credential_group("credential-scope".into(), vec!["c1".into()]).await.unwrap();
    let key = store.create_key(KeyCreate {
        name: "client".into(), provider_group_id: Some(providers.id), credential_group_id: Some(group.id),
        ..Default::default()
    }, chrono::Utc::now().timestamp()).await.unwrap();
    let (mut coordinator, mut outbound, server) = scheduler_runtime().await;
    coordinator.store = Some(store.clone());
    let updating = store.clone();
    let runtime = tokio::runtime::Handle::current();
    let once = std::sync::atomic::AtomicBool::new(false);
    let callback: Arc<HostDispatcher> = Arc::new(move |_, _, bytes| {
        if serde_json::from_slice::<Value>(bytes).unwrap().get("Candidates").is_some()
            && !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
            runtime.block_on(updating.patch_credential_group(group.id, None, Some(vec!["c2".into()]))).unwrap();
        }
        Ok(br#"{"ok":true,"result":null}"#.to_vec())
    });
    let mut plugin = SchedulerFixture::new("policy", true, Some(callback)).await;
    plugin.response(json!({"Handled":true,"DelegateBuiltin":"fill-first"})).await;
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    let mut scoped = (*context()).clone();
    scoped.key_id = Some(key.resource.id);
    coordinator.execute(request("policy"), Arc::new(scoped), CancellationToken::new()).await.unwrap().body.collect().await.unwrap();
    assert_eq!(outbound.recv().await.unwrap(), "Bearer c2");
    assert!(outbound.try_recv().is_err());
    assert_eq!(plugin.picks.recv().await.unwrap().0["Candidates"][0]["ID"], "c1");
    assert_eq!(plugin.picks.recv().await.unwrap().0["Candidates"][0]["ID"], "c2");
    coordinator.tasks.join().await.unwrap();
    store.shutdown().await.unwrap();
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_native_scheduler_delegate_preserves_builtin_session_affinity() {
    let (coordinator, mut outbound, server) = scheduler_runtime().await;
    coordinator.scheduler.configure(SchedulerConfig {
        strategy: Strategy::RoundRobin,
        affinity: oxyproxy_api::scheduler::AffinityConfig { enabled: true, ..Default::default() },
        ..Default::default()
    });
    let plugin = SchedulerFixture::new("affinity", true, None).await;
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    plugin.response(json!({"Handled":true,"AuthID":"c2"})).await;
    for delegate in [false, true] {
        if delegate { plugin.response(json!({"Handled":true,"DelegateBuiltin":"round-robin"})).await; }
        let mut input = request("affinity");
        input.headers.insert("x-session-id", "same-session".parse().unwrap());
        coordinator.execute(input, scheduler_scope(), CancellationToken::new()).await.unwrap().body.collect().await.unwrap();
        assert_eq!(outbound.recv().await.unwrap(), "Bearer c2");
    }
    server.abort();
}

#[tokio::test(start_paused = true)]
async fn runtime_native_scheduler_reload_timeout_does_not_hold_execution_forever() {
    let coordinator = coordinator(None, vec![credential("c1", "fixture")], RetryConfig::default());
    let executor = PluginFixture::new(None).await;
    install_plugin(&coordinator, &executor);
    let mut plugin = SchedulerFixture::new("bounded-wait", true, None).await;
    coordinator.set_plugins(Arc::from([plugin.adapter.clone()]));
    let boundary = coordinator.begin_plugin_scheduler_reload();
    let executing = coordinator.clone();
    let pending = tokio::spawn(async move {
        executing.execute(request("waiting"), context(), CancellationToken::new()).await
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(11)).await;
    let response = pending.await.unwrap().unwrap();
    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok:c1");
    assert!(plugin.picks.try_recv().is_err());
    drop(boundary);
}
