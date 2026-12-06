use axum::{
    Router,
    extract::ws::{Message, WebSocketUpgrade},
    routing::get,
};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use http::{HeaderMap, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot, SelectionRequest,
        coordinator::Coordinator,
    },
    providers::{
        ProviderExecutor,
        codex::{CodexProvider, request_from_value},
    },
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::Scheduler,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn request(value: Value) -> ExecutionRequest {
    let mut request = request_from_value(
        "gpt-5.4",
        value.to_string().into(),
        "openai-response".into(),
        "openai-response".into(),
        true,
    );
    request
        .metadata
        .insert("downstream_websocket".into(), json!(true));
    request
}
fn context(session: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: Uuid::new_v4(),
        trace_id: "native-ws".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: "gpt-5.4".into(),
        route: "/v1/responses".into(),
        source_format: "openai-response".into(),
        target_format: "codex-websocket".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: Some(session.into()),
        translation_hooks: None,
        caller_scope: "client".into(),
        client_key_hash: None,
        request_capture: None,
    })
}
fn next_context(context: &RequestContext) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: Uuid::new_v4(),
        ..context.clone()
    })
}
fn coordinator(base: String) -> Coordinator {
    let scheduler = Arc::new(Scheduler::default());
    let registry = Arc::new(ModelRegistry::default());
    let credential = Arc::new(CredentialSnapshot {
        id: "native".into(),
        provider: "codex".into(),
        status: "active".into(),
        capacity: 1,
        proxy_url: "direct".into(),
        models: Arc::from([Arc::from("gpt-5.4")]),
        attributes: BTreeMap::from([
            ("api_key".into(), "test-secret".into()),
            ("base_url".into(), base),
            ("websockets".into(), "true".into()),
        ]),
        ..Default::default()
    });
    scheduler.register(credential).unwrap();
    registry.register(
        "native".into(),
        "codex".into(),
        Arc::from([Arc::new(ModelInfo {
            id: "gpt-5.4".into(),
            ..Default::default()
        })]),
    );
    let coordinator = Coordinator::new(
        Arc::new(
            Config::parse_yaml(
                b"port: 0\napi-keys: [native-client-secret]\ncodex:\n  response-steering: true\n",
            )
            .unwrap(),
        ),
        scheduler,
        registry,
        Arc::new(RuntimeTasks::default()),
    );
    coordinator.register_executor(
        "codex".into(),
        Arc::new(ProviderExecutor::Codex(CodexProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            None,
            Arc::new(json!({"codex":{"response-steering":true}})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        ))),
    );
    coordinator
}
async fn event(
    stream: &mut (impl Stream<Item = Result<Bytes, axum::Error>> + Unpin),
    kind: &str,
    id: &str,
) {
    while let Some(bytes) = stream.next().await {
        let bytes = bytes.unwrap();
        for line in bytes.split(|byte| *byte == b'\n') {
            let Some(line) = line.strip_prefix(b"data: ") else {
                continue;
            };
            let Ok(value) = serde_json::from_slice::<Value>(line) else {
                continue;
            };
            if value["type"] == kind && (id.is_empty() || value["response"]["id"] == id) {
                return;
            }
        }
    }
    panic!("stream ended before {kind} {id}");
}
async fn send(socket: &mut axum::extract::ws::WebSocket, value: Value) {
    socket
        .send(Message::Text(value.to_string().into()))
        .await
        .unwrap();
}
fn terminal(id: &str, kind: &str) -> Value {
    json!({"type":kind,"response":{"id":id,"status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_duplex_turns_reuse_capacity_until_terminal_delivery() {
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let ready = Arc::new(Mutex::new(Some(ready_tx)));
    let (steered_tx, steered_rx) = tokio::sync::oneshot::channel();
    let steered = Arc::new(Mutex::new(Some(steered_tx)));
    let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
    let finish = Arc::new(Mutex::new(Some(finish_rx)));
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let closed = Arc::new(Mutex::new(Some(closed_tx)));
    let app=Router::new().route("/responses",get(move|ws:WebSocketUpgrade| {
        let (ready,steered,finish,closed)=(ready.clone(),steered.clone(),finish.clone(),closed.clone());
        async move {ws.on_upgrade(move|mut socket|async move {
            let initial:Value=serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(initial["type"],"response.create");
            send(&mut socket,json!({"type":"response.created","response":{"id":"r1"}})).await;
            for _ in 0..64 {send(&mut socket,json!({"type":"response.output_text.delta","delta":"x"})).await;}
            if let Some(tx)=ready.lock().unwrap().take(){tx.send(()).unwrap();}
            let interrupt:Value=serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(interrupt["type"],"response.interrupt");
            assert_eq!(interrupt["response_id"],"r1");
            send(&mut socket,terminal("r1","response.incomplete")).await;
            let append:Value=serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(append["previous_response_id"],"r1");
            assert_eq!(append["x_unknown"],json!({"keep":true}));
            send(&mut socket,json!({"type":"response.created","response":{"id":"r2","previous_response_id":"r1"}})).await;
            let steer:Value=serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(steer["type"],"response.steer");
            assert!(steer.get("tools").is_none());
            send(&mut socket,json!({"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r2"}})).await;
            if let Some(tx)=steered.lock().unwrap().take(){tx.send(()).unwrap();}
            let finish=finish.lock().unwrap().take().unwrap();finish.await.unwrap();
            send(&mut socket,terminal("r2","response.completed")).await;
            send(&mut socket,json!({"type":"response.created","response":{"id":"r3","previous_response_id":"r2"}})).await;
            send(&mut socket,terminal("r3","response.completed")).await;
            let explicit:Value=serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(explicit["prompt_cache_key"],"explicit-key");
            send(&mut socket,json!({"type":"response.created","response":{"id":"r4"}})).await;
            send(&mut socket,terminal("r4","response.completed")).await;
            while let Some(Ok(message))=socket.recv().await {if matches!(message,Message::Close(_)){break;}}
            if let Some(tx)=closed.lock().unwrap().take(){let _=tx.send(());}
        })}
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let coordinator = coordinator(format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let session = Uuid::new_v4().to_string();
    let context = context(&session);
    let response = coordinator
        .execute(
            request(json!({"type":"response.create","input":"first"})),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(response.metadata["upstream_websocket"], true);
    let mut body = response.body.into_data_stream();
    event(&mut body, "response.created", "r1").await;
    ready_rx.await.unwrap();
    assert_eq!(coordinator.in_flight_snapshot().0, 1);
    assert_eq!(
        coordinator.in_flight_snapshot().2,
        BTreeMap::from([("codex".into(), 1)])
    );
    coordinator
        .interrupt_execution_session(
            &session,
            Bytes::from_static(br#"{"type":"response.interrupt","response_id":"r1"}"#),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    event(&mut body, "response.incomplete", "r1").await;
    assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));
    coordinator
        .websocket_input(
            &session,
            request(json!({"type":"response.append","input":"second","x_unknown":{"keep":true}})),
            next_context(&context),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    event(&mut body, "response.created", "r2").await;
    coordinator
        .steer_execution_session(
            &session,
            request(json!({"type":"response.steer","previous_response_id":"r2","input":"third"})),
            next_context(&context),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    steered_rx.await.unwrap();
    assert_eq!(coordinator.in_flight_snapshot().0, 2);
    coordinator.websocket_input(&session,request(json!({"type":"response.create","previous_response_id":"r2","prompt_cache_key":"explicit-key","input":"fourth"})),next_context(&context),CancellationToken::new()).await.unwrap();
    finish_tx.send(()).unwrap();
    event(&mut body, "response.completed", "r4").await;
    assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));
    drop(body);
    coordinator.close_execution_session(&session);
    closed_rx.await.unwrap();
    coordinator.tasks.shutdown().await.unwrap();
    assert_eq!(coordinator.in_flight_snapshot(), (0, None, BTreeMap::new()));
    let lease = coordinator
        .scheduler
        .acquire(
            &SelectionRequest {
                provider: "codex".into(),
                model: "gpt-5.4".into(),
                ..Default::default()
            },
            Instant::now(),
        )
        .unwrap();
    drop(lease);
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_drain_settles_every_accepted_turn_after_body_drop_and_shutdown() {
    for shutdown in [false, true] {
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
        let closed = Arc::new(Mutex::new(Some(closed_tx)));
        let app = Router::new().route("/responses", get(move |ws: WebSocketUpgrade| {
            let closed = closed.clone();
            async move { ws.on_upgrade(move |mut socket| async move {
                let _ = socket.recv().await.unwrap().unwrap();
                send(&mut socket, json!({"type":"response.created","response":{"id":"running"}})).await;
                let steer: Value = serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
                assert_eq!(steer["type"], "response.steer");
                send(&mut socket, json!({"type":"response.steer.accepted","steer":{"id":"waiting","previous_response_id":"running"}})).await;
                while let Some(Ok(message)) = socket.recv().await { if matches!(message, Message::Close(_)) { break; } }
                if let Some(tx) = closed.lock().unwrap().take() { let _ = tx.send(()); }
            }) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let coordinator = coordinator(format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let session = Uuid::new_v4().to_string();
        let context = context(&session);
        let response = coordinator
            .execute(
                request(json!({"type":"response.create","input":"start"})),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let mut body = response.body.into_data_stream();
        event(&mut body, "response.created", "running").await;
        coordinator.steer_execution_session(&session,request(json!({"type":"response.steer","previous_response_id":"running","input":"continue"})),next_context(&context),CancellationToken::new()).await.unwrap();
        event(&mut body, "response.steer.accepted", "").await;
        let mut credential = (*coordinator.scheduler.credential("native").unwrap()).clone();
        credential.disabled = true;
        coordinator
            .scheduler
            .register(Arc::new(credential))
            .unwrap();
        let disabled = coordinator
            .interrupt_execution_session(
                &session,
                Bytes::from_static(br#"{"type":"response.interrupt","response_id":"running"}"#),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(disabled.status, StatusCode::FORBIDDEN);
        if shutdown {
            coordinator.tasks.shutdown().await.unwrap();
            drop(body);
        } else {
            drop(body);
            coordinator.close_execution_session(&session);
            coordinator.tasks.shutdown().await.unwrap();
        }
        closed_rx.await.unwrap();
        let mut credential = (*coordinator.scheduler.credential("native").unwrap()).clone();
        credential.disabled = false;
        coordinator
            .scheduler
            .register(Arc::new(credential))
            .unwrap();
        let lease = coordinator
            .scheduler
            .acquire(
                &SelectionRequest {
                    provider: "codex".into(),
                    model: "gpt-5.4".into(),
                    ..Default::default()
                },
                Instant::now(),
            )
            .unwrap();
        drop(lease);
        server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn merged_steers_and_required_input_keep_successor_ownership_and_parent_settings() {
    for mode in ["merged", "failed", "required_input"] {
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
        let closed = Arc::new(Mutex::new(Some(closed_tx)));
        let app = Router::new().route("/responses", get(move |ws: WebSocketUpgrade| {
            let closed = closed.clone();
            async move { ws.on_upgrade(move |mut socket| async move {
                let _ = socket.recv().await.unwrap().unwrap();
                send(&mut socket,json!({"type":"response.created","response":{"id":"parent"}})).await;
                let first:Value = serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
                assert_eq!(first["type"],"response.steer");
                send(&mut socket,json!({"type":"response.steer.accepted","steer":{"id":"z-first","previous_response_id":"parent"}})).await;
                if mode != "required_input" {
                    let second:Value = serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
                    assert_eq!(second["type"],"response.steer");
                    send(&mut socket,json!({"type":"response.steer.accepted","steer":{"id":"a-second","previous_response_id":"parent"}})).await;
                    if mode == "failed" {send(&mut socket,json!({"type":"response.steer.failed","steer":{"id":"a-second","previous_response_id":"parent"},"error":{"code":"invalid_input","message":"second failed"}})).await;}
                }
                send(&mut socket,terminal("parent","response.completed")).await;
                if mode == "required_input" {
                    send(&mut socket,json!({"type":"response.steer.pending","steer":{"id":"z-first","previous_response_id":"parent"},"reason":"waiting_for_required_input","required_input":[{"type":"function_call_output","call_id":"call1"}]})).await;
                    let continuation:Value = serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
                    assert_eq!(continuation["previous_response_id"],"parent");
                    assert_eq!(continuation["prompt_cache_key"],"continuation");
                }
                send(&mut socket,json!({"type":"response.created","response":{"id":"successor","previous_response_id":"parent"}})).await;
                send(&mut socket,terminal("successor","response.completed")).await;
                while let Some(Ok(message))=socket.recv().await {if matches!(message,Message::Close(_)){break;}}
                if let Some(tx)=closed.lock().unwrap().take(){let _=tx.send(());}
            }) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let coordinator = coordinator(format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let session = Uuid::new_v4().to_string();
        let context = context(&session);
        let response = coordinator
            .execute(
                request(json!({"type":"response.create","input":"first"})),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let mut body = response.body.into_data_stream();
        event(&mut body, "response.created", "parent").await;
        coordinator.steer_execution_session(&session,request(json!({"type":"response.steer","previous_response_id":"parent","input":"first steer"})),next_context(&context),CancellationToken::new()).await.unwrap();
        event(&mut body, "response.steer.accepted", "").await;
        if mode == "required_input" {
            coordinator.websocket_input(&session,request(json!({"type":"response.create","previous_response_id":"parent","prompt_cache_key":"continuation","input":[{"type":"function_call_output","call_id":"call1","output":"done"}]})),next_context(&context),CancellationToken::new()).await.unwrap();
        } else {
            coordinator.steer_execution_session(&session,request(json!({"type":"response.steer","previous_response_id":"parent","input":"second steer"})),next_context(&context),CancellationToken::new()).await.unwrap();
        }
        event(&mut body, "response.completed", "successor").await;
        drop(body);
        coordinator.close_execution_session(&session);
        coordinator.tasks.shutdown().await.unwrap();
        closed_rx.await.unwrap();
    }
}

async fn downstream_event(socket: &mut wreq::ws::WebSocket) -> Value {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let message = socket.next().await.unwrap().unwrap();
            if matches!(
                message,
                wreq::ws::message::Message::Text(_) | wreq::ws::message::Message::Binary(_)
            ) {
                return serde_json::from_slice(&message.into_data()).unwrap();
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_native_turns_wait_then_fail_over_after_credential_quota() {
    use oxyproxy_api::{
        http::public::{responses::http::routes, state::PublicState},
        logging::{Logger, LoggingConfig},
        plugin::{NativePlugin, adapters::PluginAdapter},
        scheduler::RetryConfig,
        transport::{
            ConnectionPool, ProxyConfig, TransportProfile, TransportRequest,
            WebSocketUpgrade as Upgrade,
        },
    };
    for retained in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let seen = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
        let upstream_seen = seen.clone();
        let upstream = Router::new().route("/responses", get(move |ws: WebSocketUpgrade, headers: HeaderMap| {
            let seen = upstream_seen.clone();
            async move { ws.on_upgrade(move |mut socket| async move {
                let auth = headers[http::header::AUTHORIZATION].to_str().unwrap().to_owned();
                let warmups = if retained && auth == "Bearer test-secret" { 2 } else { 0 };
                for index in 0..warmups {
                    let request: Value = serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
                    if index == 1 { assert_eq!(request["previous_response_id"], "warm-0"); }
                    seen.lock().unwrap().push((auth.clone(), request));
                    let id = format!("warm-{index}");
                    send(&mut socket, json!({"type":"response.created","response":{"id":id}})).await;
                    send(&mut socket, terminal(&id, "response.completed")).await;
                }
                let request: Value = serde_json::from_slice(&socket.recv().await.unwrap().unwrap().into_data()).unwrap();
                assert_eq!(request["type"], "response.create");
                seen.lock().unwrap().push((auth.clone(), request));
                if auth == "Bearer test-secret" {
                    send(&mut socket, json!({"type":"error","status":429,"error":{"type":"insufficient_quota","message":"credential quota reached"}})).await;
                } else {
                    assert_eq!(auth, "Bearer second-secret");
                    send(&mut socket, json!({"type":"response.created","response":{"id":"replacement"}})).await;
                    send(&mut socket, terminal("replacement", "response.completed")).await;
                }
                while let Some(Ok(message)) = socket.recv().await {
                    if matches!(message, Message::Close(_)) { break; }
                }
            }) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let coordinator = Arc::new(coordinator(format!(
            "http://{}",
            listener.local_addr().unwrap()
        )));
        coordinator.scheduler.set_retry_config(RetryConfig {
            request_retry: 1,
            ..Default::default()
        });
        let mut second = (*coordinator.scheduler.credential("native").unwrap()).clone();
        second.id = "second".into();
        second.registration_epoch = 0;
        second.credential_version = 0;
        second
            .attributes
            .insert("api_key".into(), "second-secret".into());
        coordinator.scheduler.register(Arc::new(second)).unwrap();
        coordinator.registry.register(
            "second".into(),
            "codex".into(),
            Arc::from([Arc::new(ModelInfo {
                id: "gpt-5.4".into(),
                ..Default::default()
            })]),
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, upstream).await.unwrap();
        });
        let library = directory
            .path()
            .join(format!("scheduler.{}", std::env::consts::DLL_EXTENSION));
        let mut compiler =
            std::process::Command::new(std::env::var_os("CC").unwrap_or_else(|| {
                if cfg!(target_env = "msvc") {
                    "cl".into()
                } else {
                    "cc".into()
                }
            }));
        compiler.current_dir(directory.path());
        let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/plugin/scheduler.c");
        if cfg!(target_env = "msvc") {
            compiler
                .args(["/nologo", "/LD"])
                .arg(&source)
                .arg(format!("/Fe{}", library.display()));
        } else {
            compiler
                .args(if cfg!(target_os = "macos") {
                    &["-dynamiclib", "-fPIC", "-pthread"][..]
                } else if cfg!(windows) {
                    &["-shared"][..]
                } else {
                    &["-shared", "-fPIC", "-pthread"][..]
                })
                .arg(&source)
                .arg("-o")
                .arg(&library);
        }
        let output = compiler.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (observed_tx, mut observations) = tokio::sync::mpsc::unbounded_channel();
        let (release, gate) = std::sync::mpsc::channel();
        let gate = Arc::new(Mutex::new(Some(gate)));
        let observed = Arc::new(Mutex::new(Vec::new()));
        let host_observed = observed.clone();
        let native = NativePlugin::load(
            "ws-continuity",
            &library,
            Arc::new(move |context, method, bytes| {
                assert_eq!(method, "host.log");
                let value: Value = serde_json::from_slice(bytes).unwrap();
                let request_id = context
                    .request_context
                    .as_ref()
                    .map(|context| context.request_id);
                host_observed
                    .lock()
                    .unwrap()
                    .push((value.clone(), request_id));
                observed_tx.send(value.clone()).unwrap();
                if value.get("phase").is_some() {
                    let gate = gate.lock().unwrap().take();
                    if let Some(gate) = gate {
                        gate.recv().unwrap();
                    }
                }
                Ok(br#"{"ok":true,"result":null}"#.to_vec())
            }),
        )
        .unwrap();
        for (method, result) in [
            (
                "fixture.registration",
                json!({"schema_version":11,"metadata":{"name":"ws-continuity","version":"fixture"},"capabilities":{"scheduler":true,"scheduler_continuity":true}}),
            ),
            (
                "fixture.pick",
                json!({"handled":true,"delegate_builtin":"fill-first"}),
            ),
            (
                "fixture.continuity",
                json!({"decision":"wait","poll_interval_ms":10,"wait_budget_ms":1000}),
            ),
            ("fixture.continuity_next", json!({"decision":"ready"})),
        ] {
            native
                .rpc::<Value>(
                    CancellationToken::new(),
                    method,
                    &json!({"ok":true,"result":result}),
                )
                .await
                .unwrap();
        }
        let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
            .await
            .unwrap();
        coordinator.set_plugins(Arc::from([adapter.clone()]));
        let config = Arc::new(
            Config::parse_yaml(
                b"port: 0\napi-keys: [native-client-secret]\ncodex:\n  response-steering: true\n",
            )
            .unwrap(),
        );
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: false,
            commercial_mode: false,
            error_logs_max_files: 0,
            logs_max_total_size_mb: 0,
            directory: directory.path().join("logs"),
            version: "fixture".into(),
        }));
        let state = Arc::new(PublicState {
            coordinator: coordinator.clone(),
            logger,
            config: Arc::new(std::sync::RwLock::new(config)),
            catalogs: Arc::new(Catalogs::embedded().unwrap()),
            home: None,
            plugins: Arc::new(std::sync::RwLock::new(Arc::from([adapter]))),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("ws://{}/v1/responses", listener.local_addr().unwrap());
        let frontend = tokio::spawn(async move {
            axum::serve(listener, routes(state)).await.unwrap();
        });
        let transport = Transport::new(TransportConfig::default()).unwrap();
        let Upgrade::Connected { mut socket, .. } = transport
            .websocket(
                TransportRequest {
                    method: http::Method::GET,
                    uri: uri.parse().unwrap(),
                    headers: HeaderMap::from_iter([(
                        http::header::AUTHORIZATION,
                        "Bearer native-client-secret".parse().unwrap(),
                    )]),
                    ordered_headers: vec![],
                    body: Bytes::new(),
                    profile: TransportProfile::Standard,
                    proxy: ProxyConfig::Direct,
                    tls: None,
                    pool: ConnectionPool::Disabled,
                    timeout: None,
                },
                CancellationToken::new(),
            )
            .await
            .unwrap()
        else {
            panic!("public websocket upgrade rejected")
        };
        if retained {
            for index in 0..2 {
                let value = if index == 0 {
                    json!({"type":"response.create","model":"gpt-5.4","input":[]})
                } else {
                    json!({"type":"response.append","previous_response_id":"warm-0","input":[]})
                };
                socket
                    .send(wreq::ws::message::Message::text(value.to_string()))
                    .await
                    .unwrap();
                assert_eq!(
                    downstream_event(&mut socket).await["response"]["id"],
                    format!("warm-{index}")
                );
                assert_eq!(
                    downstream_event(&mut socket).await["type"],
                    "response.completed"
                );
            }
        }
        socket.send(wreq::ws::message::Message::text(json!({"type":"response.create","model":"gpt-5.4","input":[{"role":"user","content":"self-contained"}]}).to_string())).await.unwrap();
        let gate_request = loop {
            let value = observations.recv().await.unwrap();
            if value.get("phase").is_some() {
                break value;
            }
        };
        assert_eq!(gate_request["phase"], "pre_output_429");
        assert_eq!(gate_request["candidates"][0]["id"], "second");

        release.send(()).unwrap();
        assert_eq!(
            downstream_event(&mut socket).await["response"]["id"],
            "replacement"
        );
        assert_eq!(
            downstream_event(&mut socket).await["type"],
            "response.completed"
        );
        socket.close(1000, "finished").await.unwrap();
        coordinator.tasks.shutdown().await.unwrap();
        let seen = seen.lock().unwrap().clone();
        assert_eq!(
            seen.iter()
                .map(|(auth, _)| auth.as_str())
                .collect::<Vec<_>>(),
            if retained {
                vec![
                    "Bearer test-secret",
                    "Bearer test-secret",
                    "Bearer test-secret",
                    "Bearer second-secret",
                ]
            } else {
                vec!["Bearer test-secret", "Bearer second-secret"]
            }
        );
        let observed = observed.lock().unwrap();
        let gates: Vec<_> = observed
            .iter()
            .filter(|(value, _)| value.get("phase").is_some())
            .collect();
        assert_eq!(gates.len(), 2);
        let request_id = gates[0].1.expect("continuity callback request context");
        for (_, context) in gates {
            assert_eq!(*context, Some(request_id));
        }
        drop(observed);
        frontend.abort();
        server.abort();
    }
}
