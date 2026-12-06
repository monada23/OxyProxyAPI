use axum::{
    Router,
    body::{Body, to_bytes},
};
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
    registry::{ModelInfo, ModelRegistry},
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
    let callback_started = started.clone();
    let callback_release = release.clone();
    let callback: Arc<HostDispatcher> = Arc::new(move |_, method, _| {
        assert_eq!(method, "host.log");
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
    let config = Arc::new(Config::parse_yaml(b"port: 0\n").unwrap());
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
        Arc::from([Arc::new(ModelInfo {
            id: "public".into(),
            ..Default::default()
        })]),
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
        "openai-response".into(),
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
    for path in ["/v1/responses", "/backend-api/codex/responses"] {
        let messages = websocket_messages(
            app.clone(),
            path,
            r#"{"type":"response.create","model":"public","input":[]}"#,
        )
        .await;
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
            .collect();
        assert_eq!(logs.len(), 1);
        let log = std::fs::read_to_string(&logs[0]).unwrap();
        let projection = log.split("=== RESPONSE ===").nth(1).unwrap();
        assert!(projection.contains("Status: 200"));
        assert_eq!(projection.matches(body).count(), 1);
    }
    state.coordinator.tasks.shutdown().await.unwrap();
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
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n").as_bytes(),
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
    assert!(payload.len() < 126);
    let mask = [17, 23, 31, 47];
    socket
        .write_all(&[
            0x80 | opcode,
            0x80 | payload.len() as u8,
            mask[0],
            mask[1],
            mask[2],
            mask[3],
        ])
        .await
        .unwrap();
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
