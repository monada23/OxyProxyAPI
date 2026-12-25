use axum::{
    Router,
    body::{Body, to_bytes},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, ExecutionResponse, coordinator::Coordinator},
    http::public::{
        responses::http::{responses_stream, routes},
        state::PublicState,
    },
    logging::{Logger, LoggingConfig},
    plugin::{HostDispatcher, NativePlugin, adapters::PluginAdapter, stream::StreamBridge},
    registry::{ModelInfo, ModelRegistry, ThinkingSupport},
    runtime::RuntimeTasks,
    scheduler::{Scheduler, SchedulerConfig},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    process::Command,
    sync::{Arc, RwLock},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

#[tokio::test(start_paused = true)]
async fn responses_native_plugin_http_stream_and_compact() {
    let directory = tempfile::tempdir().unwrap();
    let library = directory.path().join(if cfg!(target_os = "macos") {
        "responses.dylib"
    } else {
        "responses.so"
    });
    let output = Command::new("cc")
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/compat/public_responses/native.c")
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let started = Arc::new(std::sync::Mutex::new(
        None::<tokio::sync::oneshot::Sender<()>>,
    ));
    let release = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    struct ReleaseGate(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
    impl Drop for ReleaseGate {
        fn drop(&mut self) {
            *self.0.0.lock().unwrap() = true;
            self.0.1.notify_one();
        }
    }
    let captured = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let callback_started = started.clone();
    let callback_release = release.clone();
    let callback_captured = captured.clone();
    let callback: Arc<HostDispatcher> = Arc::new(move |_, method, bytes| {
        assert_eq!(method, "host.log");
        callback_captured
            .lock()
            .unwrap()
            .push(String::from_utf8_lossy(bytes).into_owned());
        let started = callback_started.lock().unwrap().take();
        if let Some(started) = started {
            started.send(()).unwrap();
            let (lock, condition) = &*callback_release;
            let mut released = lock.lock().unwrap();
            while !*released {
                released = condition.wait(released).unwrap();
            }
            return Err("gated upstream failed".into());
        }
        Ok(br#"{"ok":true,"result":{}}"#.to_vec())
    });
    let bridge = StreamBridge::new(tokio::runtime::Handle::current(), callback);
    let native = NativePlugin::load("responses-fixture", &library, bridge.dispatcher()).unwrap();
    let adapter = PluginAdapter::register(native, CancellationToken::new(), b"plugins: []")
        .await
        .unwrap();
    let config = Arc::new(Config::parse_yaml(b"port: 0\nclient:\n  codex:\n    optimize-multi-agent-v2: true\nupstream:\n  codex:\n    orphan-delegation-compatibility: true\n").unwrap());
    let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
    scheduler
        .register(Arc::new(CredentialSnapshot {
            id: "c1".into(),
            provider: "fixture".into(),
            status: "active".into(),
            models: Arc::from([Arc::from("public")]),
            capacity: 8,
            ..Default::default()
        }))
        .unwrap();
    let registry = Arc::new(ModelRegistry::default());
    registry.register(
        "c1".into(),
        "fixture".into(),
        Arc::from([
            Arc::new(ModelInfo {
                id: "public".into(),
                thinking: Some(ThinkingSupport {
                    levels: vec![" HIGH ".into()],
                    ..Default::default()
                }),
                metadata: BTreeMap::from([
                    ("description".into(), json!("Live public description")),
                    ("display_name".into(), json!(" Zulu ")),
                ]),
                ..Default::default()
            }),
            Arc::new(ModelInfo {
                id: "gpt-4.1".into(),
                thinking: Some(ThinkingSupport {
                    levels: vec!["low".into()],
                    ..Default::default()
                }),
                metadata: BTreeMap::from([
                    ("description".into(), json!("Live known-model description")),
                    ("display_name".into(), json!("Alpha")),
                ]),
                ..Default::default()
            }),
            Arc::new(ModelInfo {
                id: "fallback-model".into(),
                metadata: BTreeMap::from([
                    ("description".into(), json!("Inherited default profile")),
                    ("display_name".into(), json!("Middle")),
                ]),
                ..Default::default()
            }),
            Arc::new(ModelInfo {
                id: "template-first".into(),
                ..Default::default()
            }),
            Arc::new(ModelInfo {
                id: "gpt-5.5".into(),
                ..Default::default()
            }),
        ]),
    );
    let coordinator = Arc::new(Coordinator::new(
        config.clone(),
        scheduler.clone(),
        registry,
        Arc::new(RuntimeTasks::default()),
    ));
    coordinator.register_plugin_executor(
        "fixture".into(),
        adapter.clone(),
        bridge,
        Arc::new(oxyproxy_api::registry::catalog::Catalogs::embedded().unwrap()),
        Arc::from([]),
    );
    let logger = Arc::new(Logger::new(LoggingConfig {
        request_log: true,
        commercial_mode: false,
        error_logs_max_files: 10,
        logs_max_total_size_mb: 0,
        directory: directory.path().join("logs"),
        version: "fixture".into(),
    }));
    coordinator.set_logger(logger.clone());
    let state = Arc::new(PublicState {
        coordinator,
        logger,
        config: Arc::new(RwLock::new(config)),
        catalogs: Arc::new(oxyproxy_api::registry::catalog::Catalogs::embedded().unwrap()),
        home: None,
        plugins: Arc::new(RwLock::new(Arc::from([]))),
    });
    let (_, _, templates) = state.catalogs.codex_snapshot();
    let mut default = templates
        .iter()
        .find(|model| model["slug"] == "gpt-5.5")
        .unwrap()
        .clone();
    default["slug"] = json!(" gpt-5.5 ");
    default["description"] = json!("Exact default description");
    default["priority"] = json!(2.0);
    default["default_reasoning_level"] = json!("low");
    default["supported_reasoning_levels"] = json!([{"effort":"low"},{"effort":"high"}]);
    default["service_tiers"] = json!([{"id":"default-tier"},{"id":"default-tier"}]);
    let mut first = default.clone();
    first["slug"] = json!(" template-first ");
    first["description"] = json!("Exact first description");
    first["priority"] = json!(1);
    first["default_reasoning_level"] = json!("high");
    first["supported_reasoning_levels"] = json!([{"effort":"high"}]);
    first["service_tiers"] = json!([{"id":"fast"},{"id":"fast"},{"id":"auto"}]);
    state
        .catalogs
        .publish_codex(&serde_json::to_vec(&json!({"models":[first, default]})).unwrap())
        .unwrap();
    let app = routes(state.clone());
    for path in ["/v1/responses", "/backend-api/codex/responses"] {
        let response = app
            .clone()
            .oneshot(
                Request::post(path)
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"model":"public","input":"hi","stream":true}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let content_type = response.headers().get("content-type").cloned();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body = std::str::from_utf8(&body).unwrap();
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert_eq!(content_type.unwrap(), "text/event-stream");
        assert!(body.contains("event: response.created"));
        assert!(body.contains("event: response.completed"));
        assert!(body.contains("\"delta\":\"hello\""));
        let completed = body
            .lines()
            .filter_map(|line| line.strip_prefix("data: "))
            .filter_map(|data| serde_json::from_str::<Value>(data).ok())
            .find(|event| event["type"] == "response.completed")
            .unwrap();
        assert_eq!(
            completed["response"]["usage"]["input_tokens_details"]["cached_tokens"],
            20
        );
        assert_eq!(
            completed["response"]["usage"]["output_tokens_details"]["reasoning_tokens"],
            0
        );
    }
    let response = app
        .clone()
        .oneshot(
            Request::post("/backend-api/codex/responses/compact")
                .header("content-type", "application/json")
                .body(Body::from(json!({"model":"public","input":[]}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert_eq!(body["object"], "response.compaction");
    assert!(
        body["usage"].is_null(),
        "compaction must not acquire usage details"
    );
    captured.lock().unwrap().clear();
    let response = app
        .clone()
        .oneshot(
            Request::post("/v1/responses/compact")
                .header("content-type", "application/json")
                .header("user-agent", "codex_cli_rs/1.0")
                .header("x-openai-subagent", "collab_spawn")
                .body(Body::from(
                    json!({
                        "model":"public",
                        "tools":[
                            {"type":" function ","name":"send_message","parameters":{"properties":{"message":{"type":"string","encrypted":{"type":"string"}}}}},
                            {"type":" namespace ","name":"collaboration","tools":[{"type":" function ","name":"spawn_agent","description":"Spawns an agent."}]}
                        ],
                        "input":[
                            {"type":"function_call","call_id":"paired","name":"create_thread"},
                            {"type":"function_call_output","call_id":"paired","namespace":"codex_app","name":"create_thread","output":"paired output"},
                            {"type":"function_call_output","call_id":"orphan","namespace":"codex_app","name":"send_message_to_thread","output":"exact orphan text"},
                            {"type":" additional_tools ","tools":[{"type":" function ","name":"followup_task","parameters":{"properties":{"message":{"encrypted":true}}}},{"type":" namespace ","tools":[{"type":" function ","name":"spawn_agent","description":"Spawns an agent."}]}]}
                        ]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let captured_entries = captured.lock().unwrap();
    let upstream = captured_entries
        .last()
        .expect("native plugin captured the compact request");
    let envelope: Value = serde_json::from_str(upstream).unwrap();
    let prepared: Value = serde_json::from_slice(
        &STANDARD
            .decode(envelope["Payload"].as_str().unwrap())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(prepared["input"][1]["output"], "paired output");
    assert_eq!(
        prepared["input"][2],
        json!({"type":"message","role":"user","content":[{"type":"input_text","text":"Tool output from codex_app__send_message_to_thread:\nexact orphan text"}]})
    );
    assert_eq!(
        prepared["tools"][0]["parameters"]["properties"]["message"],
        json!({"type":"string"})
    );
    assert_eq!(
        prepared["input"][3]["tools"][0]["parameters"]["properties"]["message"],
        json!({})
    );
    let description = prepared["tools"][1]["tools"][0]["description"]
        .as_str()
        .unwrap();
    assert!(description.starts_with("Available model overrides (optional; inherited parent model is preferred):\n- `template-first`: Exact first description."), "{description}");
    assert!(description.ends_with("Spawns an agent."), "{description}");
    assert_eq!(
        description.lines().skip(1).take(5).collect::<Vec<_>>(),
        [
            "- `template-first`: Exact first description. Reasoning efforts: high (default). Service tiers: fast, auto.",
            "- `gpt-5.5`: Exact default description. Reasoning efforts: low (default), high. Service tiers: default-tier.",
            "- `gpt-4.1`: Live known-model description. Reasoning efforts: low (default).",
            "- `fallback-model`: Inherited default profile. Reasoning efforts: low (default), high.",
            "- `public`: Live public description. Reasoning efforts: high (default).",
        ]
    );
    assert_eq!(
        prepared["input"][3]["tools"][1]["tools"][0]["description"],
        description
    );
    drop(captured_entries);
    for path in ["/v1/responses", "/v1/responses/compact"] {
        for nested in [false, true] {
            captured.lock().unwrap().clear();
            let conflict = json!({"type":"custom","name":" collaboration-optimize.foo "});
            let mut payload = json!({
                "model":"public",
                "tools":[{"type":"function","name":"spawn_agent","description":"Spawns an agent.","parameters":{"properties":{"message":{"type":"string","encrypted":true}}}}],
                "input":[]
            });
            if nested {
                payload["input"] = json!([{"type":" additional_tools ","tools":[{"type":" namespace ","tools":[conflict]}]}]);
            } else {
                payload["tools"].as_array_mut().unwrap().push(conflict);
            }
            let response = app
                .clone()
                .oneshot(
                    Request::post(path)
                        .header("content-type", "application/json")
                        .header("user-agent", "codex_cli_rs/1.0")
                        .body(Body::from(payload.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let entries = captured.lock().unwrap();
            let envelope: Value = serde_json::from_str(entries.last().unwrap()).unwrap();
            let prepared: Value = serde_json::from_slice(
                &STANDARD
                    .decode(envelope["Payload"].as_str().unwrap())
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(prepared["tools"][0]["description"], "Spawns an agent.");
            assert_eq!(
                prepared["tools"][0]["parameters"]["properties"]["message"],
                json!({"type":"string"})
            );
        }
    }
    for path in ["/v1/responses", "/backend-api/codex/responses"] {
        captured.lock().unwrap().clear();
        let messages = websocket_messages(
            app.clone(),
            path,
            r#"{"type":"response.create","model":"public","tools":[{"type":" function ","name":"send_message","parameters":{"properties":{"message":{"type":"string","encrypted":true}}}},{"type":"function","name":"spawn_agent","description":"Spawns an agent.","parameters":{"properties":{"message":{"type":"string","encrypted":true}}}},{"type":"custom","name":"collaboration-optimize.foo"}],"input":[{"type":"function_call_output","namespace":"codex_app","name":"create_thread","output":"websocket delegation"},{"type":" additional_tools ","tools":[{"type":" function ","name":"followup_task","parameters":{"properties":{"message":{"type":"string","encrypted":true}}}}]}]}"#,
        )
        .await;
        let entries = captured.lock().unwrap();
        let envelope: Value = serde_json::from_str(entries.first().unwrap()).unwrap();
        let prepared: Value = serde_json::from_slice(
            &STANDARD
                .decode(envelope["Payload"].as_str().unwrap())
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            prepared["tools"][0]["parameters"]["properties"]["message"],
            json!({"type":"string"})
        );
        assert_eq!(prepared["tools"][1]["description"], "Spawns an agent.");
        assert_eq!(
            prepared["tools"][1]["parameters"]["properties"]["message"],
            json!({"type":"string"})
        );
        assert_eq!(
            prepared["input"][1]["tools"][0]["parameters"]["properties"]["message"],
            json!({"type":"string"})
        );
        assert_eq!(
            prepared["input"][0]["content"][0]["text"],
            "Tool output from codex_app__create_thread:\nwebsocket delegation"
        );
        drop(entries);
        assert!(
            messages
                .iter()
                .any(|message| message.contains("response.created"))
        );
        assert!(
            messages
                .iter()
                .any(|message| message.contains("\"delta\":\"hello\""))
        );
        assert!(
            messages
                .iter()
                .any(|message| message.contains("response.completed"))
        );
        for event in [
            "response.created",
            "\"delta\":\"hello\"",
            "response.completed",
        ] {
            assert_eq!(
                messages
                    .iter()
                    .filter(|message| message.contains(event))
                    .count(),
                2,
                "{path}: expected {event} for both create and append turns"
            );
        }
    }
    state.coordinator.tasks.join().await.unwrap();
    for streaming in [true, false] {
        // Native RPC failures cool the credential on the scheduler's real clock.
        scheduler.reset_cooldown("c1", None);
        *state.config.write().unwrap() = Arc::new(
            Config::parse_yaml(
                b"port: 0\nrequests:\n  streaming:\n    keepalive-seconds: 1\n    send-keepalive-before-ft: true\n  nonstream-keepalive-interval: 1\n",
            )
            .unwrap(),
        );
        assert_eq!(
            state
                .config
                .read()
                .unwrap()
                .get("streaming.keepalive-seconds"),
            Some(&json!(1))
        );
        assert_eq!(
            state
                .config
                .read()
                .unwrap()
                .get("streaming.send-keepalive-before-ft"),
            Some(&json!(true))
        );
        *release.0.lock().unwrap() = false;
        let _release_on_drop = ReleaseGate(release.clone());
        let (starting, starting_rx) = tokio::sync::oneshot::channel();
        *started.lock().unwrap() = Some(starting);
        let paths: std::collections::HashSet<_> = std::fs::read_dir(directory.path().join("logs"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        let route = if streaming {
            "/v1/responses"
        } else {
            "/v1/responses/compact"
        };
        let request = app.clone().oneshot(
            Request::post(route)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"model":"public","input":"gated","stream":streaming}).to_string(),
                ))
                .unwrap(),
        );
        let mut pending = tokio::spawn(request);
        tokio::select! {
            started = starting_rx => started.unwrap(),
            response = &mut pending => panic!("response escaped before the native gate: {:?}", response.unwrap().unwrap().status()),
        }
        assert!(!pending.is_finished(), "upstream headers escaped the gate");
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        for _ in 0..8 {
            if pending.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            pending.is_finished(),
            "heartbeat did not commit response headers"
        );
        let response = pending.await.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()["content-type"],
            if streaming {
                "text/event-stream"
            } else {
                "application/json"
            }
        );
        let mut response_body = response.into_body().into_data_stream();
        let first = response_body.next().await.unwrap().unwrap();
        assert_eq!(
            first.as_ref(),
            if streaming {
                &b": keep-alive\n\n"[..]
            } else {
                &b" "[..]
            }
        );
        assert!(!*release.0.lock().unwrap());
        *release.0.lock().unwrap() = true;
        release.1.notify_one();
        let mut body = first.to_vec();
        while let Some(chunk) = response_body.next().await {
            body.extend_from_slice(&chunk.unwrap());
        }
        let body = std::str::from_utf8(&body).unwrap();
        if streaming {
            assert!(body.starts_with(": keep-alive\n\n"));
            assert_eq!(body.matches("event: error").count(), 1);
        } else {
            assert!(body.starts_with(' '));
            assert!(
                serde_json::from_str::<Value>(body)
                    .unwrap()
                    .get("error")
                    .is_some()
            );
        }
        state.coordinator.tasks.join().await.unwrap();
        let logs: Vec<_> = std::fs::read_dir(directory.path().join("logs"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| !paths.contains(path))
            .filter(|path| path.extension().is_some_and(|extension| extension == "log"))
            .filter(|path| {
                std::fs::read_to_string(path)
                    .unwrap()
                    .contains("Method: POST\n")
            })
            .collect();
        assert_eq!(logs.len(), 1);
        let log = std::fs::read_to_string(&logs[0]).unwrap();
        let projection = log.split("=== RESPONSE ===").nth(1).unwrap();
        assert!(projection.contains("Status: 200"));
        assert_eq!(projection.matches(body).count(), 1);
    }
    state.coordinator.tasks.shutdown().await.unwrap();
}

#[tokio::test]
async fn home_spawn_lookup_cancellation() {
    use oxyproxy_api::{
        home::{
            HomeClient, HomeConfig,
            lifecycle::HomeRuntime,
            resp::{Connection, Frame},
        },
        transport::Transport,
    };
    use std::time::Duration;
    use tokio::sync::{mpsc, oneshot};
    tokio::time::timeout(Duration::from_secs(5), async {

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = HomeConfig::new(listener.local_addr().unwrap().to_string());
    config.cluster_discovery = false;
    config.operation_timeout = Duration::MAX;
    config.pool_size = 1;
    let client = HomeClient::new(config, Arc::new(Transport::new(Default::default()).unwrap()));
    let stop = CancellationToken::new();
    let peer_stop = stop.clone();
    let (started, mut lookups) = mpsc::unbounded_channel();
    let peer = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! {
                _ = peer_stop.cancelled() => break,
                socket = listener.accept() => socket.unwrap().0,
            };
            let stop = peer_stop.clone();
            let started = started.clone();
            connections.spawn(async move {
                let mut connection = Connection::new(socket);
                loop {
                    let frame = tokio::select! {
                        _ = stop.cancelled() => return,
                        frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => return },
                    };
                    let Frame::Array(Some(args)) = frame else { panic!("expected RESP command") };
                    let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                    match args[0].as_ref() {
                        b"PING" => connection.stream.write_all(b"+PONG\r\n").await.unwrap(),
                        b"SUBSCRIBE" => connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(),
                        b"GET" if args[1] == "config" => {
                            let body = b"home-scheduler-protocol: 2\n";
                            connection.stream.write_all(format!("${}\r\n", body.len()).as_bytes()).await.unwrap();
                            connection.stream.write_all(body).await.unwrap();
                            connection.stream.write_all(b"\r\n").await.unwrap();
                        }
                        b"GET" => {
                            let request: Value = serde_json::from_slice(&args[1]).unwrap();
                            assert_eq!(request["type"], "models");
                            assert_eq!(request["query"], json!({"client_version":""}));
                            let (closed, closing) = oneshot::channel();
                            started.send(closing).unwrap();
                            assert_eq!(connection.stream.read(&mut [0]).await.unwrap(), 0);
                            closed.send(()).unwrap();
                            return;
                        }
                        _ => panic!("unexpected Home command {args:?}"),
                    }
                }
            });
        }
        while let Some(result) = connections.join_next().await { result.unwrap(); }
    });
    let runtime = Arc::new(HomeRuntime::new(client.clone()));
    let mut ready = runtime.subscribe();
    let lifetime_cancel = CancellationToken::new();
    let lifetime = tokio::spawn({
        let runtime = runtime.clone();
        let cancel = lifetime_cancel.clone();
        async move { runtime.run(cancel, |_, _| async { Ok(()) }, |_, _| async { Ok(()) }).await }
    });
    while ready.borrow_and_update().is_none() { ready.changed().await.unwrap(); }
    let directory = tempfile::tempdir().unwrap();
    let config = Arc::new(Config::parse_yaml(b"port: 0\nclient:\n  codex:\n    optimize-multi-agent-v2: true\n").unwrap());
    let coordinator = Arc::new(Coordinator::new(
        config.clone(),
        Arc::new(Scheduler::default()),
        Arc::new(ModelRegistry::default()),
        Arc::new(RuntimeTasks::default()),
    ));
    coordinator.set_home(client.clone(), runtime.releases.clone());
    let app = routes(Arc::new(PublicState {
        coordinator: coordinator.clone(),
        logger: Arc::new(Logger::new(LoggingConfig {
            request_log: false,
            commercial_mode: false,
            error_logs_max_files: 10,
            logs_max_total_size_mb: 0,
            directory: directory.path().join("logs"),
            version: "fixture".into(),
        })),
        config: Arc::new(RwLock::new(config)),
        catalogs: Arc::new(oxyproxy_api::registry::catalog::Catalogs::embedded().unwrap()),
        home: Some(runtime),
        plugins: Arc::new(RwLock::new(Arc::from([]))),
    }));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });
    for (path, websocket) in [
        ("/v1/responses", false),
        ("/v1/responses/compact", false),
        ("/v1/responses", true),
        ("/backend-api/codex/responses", true),
    ] {
        let mut socket = TcpStream::connect(address).await.unwrap();
        let payload = json!({"type":"response.create","model":"public","tools":[{"type":"function","name":"spawn_agent","description":"Spawns an agent."}],"input":[]}).to_string();
        if websocket {
            socket.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nUser-Agent: codex_cli_rs/1.0\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n").as_bytes()).await.unwrap();
            let mut handshake = Vec::new();
            while !handshake.ends_with(b"\r\n\r\n") {
                let mut byte = [0];
                socket.read_exact(&mut byte).await.unwrap();
                handshake.push(byte[0]);
            }
            assert!(handshake.starts_with(b"HTTP/1.1 101"));
            websocket_write(&mut socket, 1, payload.as_bytes()).await;
        } else {
            socket.write_all(format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nUser-Agent: codex_cli_rs/1.0\r\nContent-Length: {}\r\n\r\n{payload}", payload.len()).as_bytes()).await.unwrap();
        }
        let closed = lookups.recv().await.unwrap();
        if websocket {
            for index in 0..32 {
                websocket_write(&mut socket, 1, json!({"type":"response.append","input":[{"type":"message","role":"user","content":index.to_string()}]}).to_string().as_bytes()).await;
            }
            websocket_write(&mut socket, 8, &[]).await;
        }
        drop(socket);
        closed.await.unwrap();
        client.ping(&CancellationToken::new()).await.unwrap();
    }
    server.abort();
    let _ = server.await;
    coordinator.clear_home();
    coordinator.tasks.shutdown().await.unwrap();
    lifetime_cancel.cancel();
    lifetime.await.unwrap().unwrap();
    stop.cancel();
    peer.await.unwrap();
    })
    .await
    .expect("Home model lookup cancellation must release the connection and command pool");
}

async fn websocket_messages(app: Router, path: &str, request: &str) -> Vec<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nUser-Agent: codex_cli_rs/1.0\r\nX-Openai-Subagent: collab_spawn\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
    let mut handshake = Vec::new();
    while !handshake.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        socket.read_exact(&mut byte).await.unwrap();
        handshake.push(byte[0]);
    }
    assert!(handshake.starts_with(b"HTTP/1.1 101"));
    websocket_write(&mut socket, 1, request.as_bytes()).await;
    let mut messages = Vec::new();
    let mut completed = 0;
    loop {
        let mut header = [0; 2];
        socket.read_exact(&mut header).await.unwrap();
        let opcode = header[0] & 0x0f;
        let mut len = u64::from(header[1] & 0x7f);
        if len == 126 {
            let mut extended = [0; 2];
            socket.read_exact(&mut extended).await.unwrap();
            len = u64::from(u16::from_be_bytes(extended));
        } else if len == 127 {
            let mut extended = [0; 8];
            socket.read_exact(&mut extended).await.unwrap();
            len = u64::from_be_bytes(extended);
        }
        let mut payload = vec![0; usize::try_from(len).unwrap()];
        socket.read_exact(&mut payload).await.unwrap();
        if opcode == 8 {
            break;
        }
        if opcode == 1 {
            let message = String::from_utf8(payload).unwrap();
            let terminal = message.contains("response.completed");
            if terminal {
                completed += 1;
            }
            messages.push(message);
            if terminal && completed == 1 {
                websocket_write(
                    &mut socket,
                    1,
                    br#"{"type":"response.append","input":[{"type":"message","role":"user","content":"again"}]}"#,
                )
                .await;
            } else if completed == 2 {
                break;
            }
        }
    }
    websocket_write(&mut socket, 8, &[]).await;
    server.abort();
    messages
}

async fn websocket_write(socket: &mut TcpStream, opcode: u8, payload: &[u8]) {
    let mask = [17, 23, 31, 47];
    let mut header = vec![0x80 | opcode];
    if payload.len() < 126 {
        header.push(0x80 | payload.len() as u8);
    } else if let Ok(length) = u16::try_from(payload.len()) {
        header.push(0x80 | 126);
        header.extend_from_slice(&length.to_be_bytes());
    } else {
        header.push(0x80 | 127);
        header.extend_from_slice(&(payload.len() as u64).to_be_bytes());
    }
    header.extend_from_slice(&mask);
    socket.write_all(&header).await.unwrap();
    let masked: Vec<_> = payload
        .iter()
        .enumerate()
        .map(|(index, byte)| byte ^ mask[index % mask.len()])
        .collect();
    socket.write_all(&masked).await.unwrap();
}

#[tokio::test]
async fn responses_bootstrap_and_terminal_frames_are_task_side() {
    let event=Bytes::from_static(b"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"output\":[]}}\n\n");
    let response = responses_stream(ExecutionResponse {
        status: StatusCode::OK,
        headers: HeaderMap::new(),
        body: Body::from(event),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
    .await
    .unwrap();
    let bytes = to_bytes(response.body, usize::MAX).await.unwrap();
    assert!(bytes.starts_with(b"event: response.completed"));
    assert_eq!(
        bytes
            .windows(b"response.completed".len())
            .filter(|window| *window == b"response.completed")
            .count(),
        2
    );
}

#[tokio::test]
async fn websocket_framer_keeps_ordered_terminal_successors_in_one_body() {
    use futures_util::StreamExt;
    let events = [
        json!({"type":"response.created","response":{"id":"first"}}),
        json!({"type":"response.completed","response":{"id":"first","output":[]}}),
        json!({"type":"response.steer.pending","steer":{"previous_response_id":"first"}}),
        json!({"type":"response.created","response":{"id":"second"}}),
        json!({"type":"response.completed","response":{"id":"second","output":[]}}),
    ];
    let body: String = events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect();
    let response =
        oxyproxy_api::http::public::responses::websocket::websocket_stream(ExecutionResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Body::from(body),
            incomplete: false,
            metadata: BTreeMap::new(),
        })
        .await
        .unwrap();
    let mut body = response.body.into_data_stream();
    for expected in events {
        assert_eq!(
            serde_json::from_slice::<Value>(&body.next().await.unwrap().unwrap()).unwrap(),
            expected
        );
    }
    assert!(body.next().await.is_none());
}

#[tokio::test]
async fn responses_preparation_continues_one_framer_across_empty_and_fragmented_input() {
    let frames = [
        "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"r1\"}}\n\n",
        "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hello\"}\n\n",
        "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"output\":[]}}\n\n",
    ];
    let bytes = Bytes::from(frames.concat());
    let splits = [0, 7, 31, frames[0].len() + 13, bytes.len() - 2, bytes.len()];
    let mut chunks = vec![Ok::<_, std::io::Error>(Bytes::new())];
    for pair in splits.windows(2) {
        chunks.push(Ok(bytes.slice(pair[0]..pair[1])));
        chunks.push(Ok(Bytes::new()));
    }
    let response = responses_stream(ExecutionResponse {
        status: StatusCode::OK,
        headers: HeaderMap::new(),
        body: Body::from_stream(futures_util::stream::iter(chunks)),
        incomplete: false,
        metadata: Default::default(),
    })
    .await
    .unwrap();
    assert_eq!(
        to_bytes(response.body, 4096).await.unwrap(),
        Bytes::from([bytes.as_ref(), b"\n"].concat())
    );
}

#[tokio::test]
async fn responses_http_consumes_plugin_chat_translation_and_normalized_usage() {
    let directory = tempfile::tempdir().unwrap();
    let library = directory.path().join(if cfg!(target_os = "macos") {
        "chat-responses.dylib"
    } else {
        "chat-responses.so"
    });
    let compiled = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("-DOUTPUT_FORMAT=\"openai\"")
        .arg("tests/fixtures/compat/public_responses/native.c")
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        compiled.status.success(),
        "{}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    let callback: Arc<HostDispatcher> = Arc::new(|_, method, _| {
        assert_eq!(method, "host.log");
        Ok(br#"{"ok":true,"result":{}}"#.to_vec())
    });
    let bridge = StreamBridge::new(tokio::runtime::Handle::current(), callback);
    let native = NativePlugin::load("chat-responses", &library, bridge.dispatcher()).unwrap();
    let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
        .await
        .unwrap();
    let config = Arc::new(Config::parse_yaml(b"port: 0\n").unwrap());
    let scheduler = Arc::new(Scheduler::default());
    scheduler
        .register(Arc::new(CredentialSnapshot {
            id: "chat".into(),
            provider: "fixture".into(),
            status: "active".into(),
            models: Arc::from([Arc::from("public")]),
            ..Default::default()
        }))
        .unwrap();
    let registry = Arc::new(ModelRegistry::default());
    let models = Arc::from([Arc::new(ModelInfo {
        id: "public".into(),
        ..Default::default()
    })]);
    registry.register("chat".into(), "fixture".into(), models);
    let tasks = Arc::new(RuntimeTasks::default());
    let coordinator = Arc::new(Coordinator::new(
        config.clone(),
        scheduler,
        registry,
        tasks.clone(),
    ));
    let catalogs = Arc::new(oxyproxy_api::registry::catalog::Catalogs::embedded().unwrap());
    coordinator.register_plugin_executor(
        "fixture".into(),
        adapter,
        bridge,
        catalogs.clone(),
        Arc::from([]),
    );
    let logger = Arc::new(Logger::new(LoggingConfig {
        request_log: false,
        commercial_mode: false,
        error_logs_max_files: 10,
        logs_max_total_size_mb: 0,
        directory: directory.path().join("logs"),
        version: "fixture".into(),
    }));
    let state = Arc::new(PublicState {
        coordinator,
        logger,
        config: Arc::new(RwLock::new(config)),
        catalogs,
        home: None,
        plugins: Arc::new(RwLock::new(Arc::from([]))),
    });
    let response = routes(state)
        .oneshot(
            Request::post("/v1/responses")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"model":"public","input":"hi","stream":true}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    let wire = std::str::from_utf8(&bytes).unwrap();
    assert!(!wire.contains("data: data:"));
    let events: Vec<Value> = wire
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter_map(|data| serde_json::from_str(data).ok())
        .collect();
    assert!(events.iter().any(|event| event["type"] == "response.output_text.delta" && event["delta"] == "hello"));
    let terminal: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "response.completed")
        .collect();
    assert_eq!(terminal.len(), 1, "{wire}");
    assert_eq!(terminal[0]["response"]["usage"]["input_tokens"], 7);
    assert_eq!(
        terminal[0]["response"]["usage"]["output_tokens_details"]["reasoning_tokens"],
        0
    );
    tasks.join().await.unwrap();
}
