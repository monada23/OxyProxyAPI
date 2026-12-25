#![recursion_limit = "256"]
use axum::{Router, body::to_bytes, extract::State, routing::post};
use bytes::{Bytes, BytesMut};
use http::{HeaderMap, Method};
use oxyproxy_api::runtime::assembly::{Application, ApplicationOptions};
use oxyproxy_api::{
    config::Config,
    core::{ExecutionRequest, RequestContext, ScopeSnapshot},
    home::{
        HomeConfig,
        resp::{Frame, decode},
    },
    runtime::backends::BackendConfig,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

fn config_bytes(directory: &std::path::Path, upstream: &str, version: &str) -> Vec<u8> {
    serde_json::to_string(&json!({
        "port":8317,"auth-dir":directory.to_string_lossy(),"api-keys":["assembly-client"],
        "routing":{"strategy":"fill-first"},
        "openai-compatibility":[{"name":"Loopback","base-url":upstream,"api-key-entries":[{"api-key":format!("upstream-{version}")}],"models":[{"name":format!("native-{version}"),"alias":format!("public-{version}")}]}],
        "payload":{"override":[{"models":[{"name":format!("native-{version}"),"protocol":"openai"}],"params":{"temperature":if version == "one" {0.25} else {0.75}}}]}
    })).unwrap().into_bytes()
}
fn context(model: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: Uuid::new_v4(),
        trace_id: Arc::from("assembly"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from(model),
        route: Arc::from("/v1/chat/completions"),
        source_format: Arc::from("openai"),
        target_format: Arc::from("openai"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from("assembly"),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}
async fn execute(app: &Application, model: &str) -> Value {
    let body = Bytes::from(
        serde_json::to_vec(&json!({"model":model,"messages":[{"role":"user","content":"hello"}]}))
            .unwrap(),
    );
    let request = ExecutionRequest {
        model: Arc::from(model),
        payload: body.clone(),
        original_payload: body,
        source_format: Arc::from("openai"),
        response_format: Arc::from("openai"),
        stream: false,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/chat/completions"),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: Some(Arc::from("direct")),
    };
    let response = app
        .coordinator
        .execute(request, context(model), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(response.status, http::StatusCode::OK);
    let body = to_bytes(response.body, 1024 * 1024).await.unwrap();
    app.tasks.join().await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compatible_execution_and_reload_publish_real_inventory() {
    let requests = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    async fn upstream(
        State(requests): State<Arc<Mutex<Vec<(String, Value)>>>>,
        headers: HeaderMap,
        body: Bytes,
    ) -> ([(http::header::HeaderName, &'static str); 1], &'static str) {
        requests.lock().unwrap().push((
            headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_owned(),
            serde_json::from_slice(&body).unwrap(),
        ));
        (
            [(http::header::CONTENT_TYPE, "application/json")],
            include_str!("fixtures/compat/assembly/response.json"),
        )
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let cancel = CancellationToken::new();
    let server_cancel = cancel.clone();
    let router = Router::new()
        .route("/v1/chat/completions", post(upstream))
        .with_state(requests.clone());
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(server_cancel.cancelled_owned())
            .await
    });
    let directory = tempfile::tempdir().unwrap();
    let auth_dir = directory.path().join("auth");
    let path = directory.path().join("config.yaml");
    let bytes = config_bytes(&auth_dir, &url, "one");
    std::fs::write(&path, &bytes).unwrap();
    let options = ApplicationOptions {
        watch_interval: Duration::from_secs(3600),
        log_directory: Some(directory.path().join("logs")),
        ..Default::default()
    };
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir: auth_dir.clone(),
            config_path: path.clone(),
        },
        options,
    )
    .await
    .unwrap();
    let response = execute(&app, "public-one").await;
    assert_eq!(response["choices"][0]["message"]["content"], "assembled");
    let before = app.scheduler.credentials();
    assert_eq!(before.len(), 1);
    app.reload().await.unwrap();
    assert!(Arc::ptr_eq(&before[0], &app.scheduler.credentials()[0]));
    assert_eq!(requests.lock().unwrap()[0].0, "Bearer upstream-one");
    assert_eq!(requests.lock().unwrap()[0].1["model"], "native-one");
    assert_eq!(requests.lock().unwrap()[0].1["temperature"], 0.25);
    assert!(!auth_dir.join("oxyproxy.sqlite3").exists());
    assert!(auth_dir.join("kv.db").is_file());
    let next = config_bytes(&auth_dir, &url, "two");
    std::fs::write(&path, &next).unwrap();
    app.reload().await.unwrap();
    execute(&app, "public-two").await;
    let models = app
        .registry
        .available(&ScopeSnapshot::default(), std::time::Instant::now());
    assert!(models.iter().any(|model| model.id.as_ref() == "public-two"));
    assert!(!models.iter().any(|model| model.id.as_ref() == "public-one"));
    assert_ne!(before[0].id, app.scheduler.credentials()[0].id);
    assert_eq!(requests.lock().unwrap()[1].0, "Bearer upstream-two");
    assert_eq!(requests.lock().unwrap()[1].1["model"], "native-two");
    assert_eq!(requests.lock().unwrap()[1].1["temperature"], 0.75);
    assert_eq!(
        app.config.read().unwrap().value["openai-compatibility"][0]["models"][0]["alias"],
        "public-two"
    );
    app.shutdown().await.unwrap();
    cancel.cancel();
    server.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unchanged_retained_secret_reuses_runtime_and_observes_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let auth_dir = directory.path().join("auth");
    let path = directory.path().join("config.yaml");
    let bytes =
        b"port: 8317\nremote-management: {secret-key: reload-fixture}\ncopy: reload-fixture\n";
    std::fs::write(&path, bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(bytes).unwrap(),
        BackendConfig::Local {
            auth_dir: auth_dir.clone(),
            config_path: path.clone(),
        },
        ApplicationOptions {
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let initial = app.config.read().unwrap().clone();
    app.reload().await.unwrap();
    assert_eq!(app.config.read().unwrap().as_ref(), initial.as_ref());
    std::fs::write(auth_dir.join("fixture.json"), serde_json::to_vec(&json!({"type":"claude", "access_token":"fixture-token", "email":"fixture@example.test"})).unwrap()).unwrap();
    app.reload().await.unwrap();
    assert_eq!(app.config.read().unwrap().as_ref(), initial.as_ref());
    assert!(
        app.scheduler
            .credentials()
            .iter()
            .any(|auth| auth.provider.as_ref() == "claude")
    );
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn home_config_and_kv_remain_remote_across_reload_and_shutdown() {
    let directory = tempfile::tempdir().unwrap();
    let forbidden = directory.path().join("must-not-exist");
    let node=Config::parse_yaml(serde_json::to_string(&json!({"port":8317,"auth-dir":forbidden,"home":{"enabled":true},"api-keys":["local-key"]})).unwrap().as_bytes()).unwrap();
    let remote = Arc::new(RwLock::new(
        b"port: 9999\nrequest-retry: 2\napi-keys: [remote-key]\n".to_vec(),
    ));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let cancel = CancellationToken::new();
    let peer_cancel = cancel.clone();
    let snapshot = remote.clone();
    let peer = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _=peer_cancel.cancelled()=>break,
                connection=listener.accept()=>{
                    let (mut stream,_)=connection.unwrap();
                    let snapshot=snapshot.clone(); let cancel=peer_cancel.clone();
                    connections.spawn(async move {
                        let mut input=BytesMut::new();
                        loop {
                            let frame=loop {
                                if let Some(frame)=decode(&mut input).unwrap(){break frame;}
                                let count=tokio::select!{_=cancel.cancelled()=>return,result=stream.read_buf(&mut input)=>result.unwrap()};
                                if count==0{return;}
                            };
                            let Frame::Array(Some(args))=frame else{panic!("expected command")};
                            let args:Vec<_>=args.into_iter().map(|arg|arg.bytes().unwrap().unwrap()).collect();
                            if args[0].as_ref()==b"SUBSCRIBE" {
                                stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap();
                                tokio::select!{_=cancel.cancelled()=>{},_=stream.read_buf(&mut input)=>{}};
                                return;
                            }
                            if args[0].as_ref()==b"PING" {stream.write_all(b"+PONG\r\n").await.unwrap();continue;}
                            if args[0].as_ref()==b"GET" && args[1].as_ref()==b"plugin-tasks" {stream.write_all(b"$-1\r\n").await.unwrap();continue;}
                            let bytes=if args[1].as_ref()==b"config" {snapshot.read().unwrap().clone()} else {b"remote-value".to_vec()};
                            stream.write_all(format!("${}\r\n",bytes.len()).as_bytes()).await.unwrap();stream.write_all(&bytes).await.unwrap();stream.write_all(b"\r\n").await.unwrap();
                        }
                    });
                }
            }
        }
        while let Some(result) = connections.join_next().await {
            result.unwrap();
        }
    });
    let app = Application::open(
        node,
        BackendConfig::Home,
        ApplicationOptions {
            home: Some(HomeConfig::new(authority)),
            log_directory: Some(forbidden.join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut ready = app.home.as_ref().unwrap().subscribe();
    tokio::time::timeout(Duration::from_secs(2), async {
        while ready.borrow().is_none() {
            ready.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
    let client = ready.borrow().clone().unwrap();
    assert_eq!(
        client
            .kv_get("shared", &CancellationToken::new())
            .await
            .unwrap()
            .unwrap(),
        "remote-value"
    );
    assert!(app.authority.is_none() && app.credentials.is_none() && app.config_manager.is_none());
    assert!(!forbidden.exists());
    assert_eq!(app.config.read().unwrap().port(), 8317);
    assert_eq!(app.config.read().unwrap().value["api-keys"], json!([]));
    assert!(
        app.registry
            .available(&ScopeSnapshot::default(), std::time::Instant::now())
            .is_empty()
    );
    *remote.write().unwrap() = b"port: 9999\nrequest-retry: 5\napi-keys: [changed-key]\n".to_vec();
    app.reload().await.unwrap();
    assert_eq!(app.config.read().unwrap().value["request-retry"], 5);
    assert_eq!(
        client
            .kv_get("shared", &CancellationToken::new())
            .await
            .unwrap()
            .unwrap(),
        "remote-value"
    );
    app.shutdown().await.unwrap();
    assert!(!forbidden.exists());
    cancel.cancel();
    peer.await.unwrap();
}

// Avoid paused-time auto-advancing transport deadlines while loopback I/O is pending.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn home_reconnect_retains_stream_and_shutdown_delivers_final_usage_and_release() {
    use http_body_util::BodyExt;
    use oxyproxy_api::home::resp::Connection;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::mpsc;
    use tower::ServiceExt;

    tokio::time::timeout(Duration::from_secs(30), async {
        let directory = tempfile::tempdir().unwrap();
        let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", upstream.local_addr().unwrap());
        let (opened, mut streams) = mpsc::unbounded_channel();
        let upstream_stop = CancellationToken::new();
        let server_stop = upstream_stop.clone();
        let upstream = tokio::spawn(async move {
            let router = Router::new().route("/chat/completions", post(move || {
                let opened = opened.clone();
                async move {
                    let (sender, receiver) = mpsc::channel::<Result<Bytes, std::io::Error>>(4);
                    opened.send(sender).unwrap();
                    let body = axum::body::Body::from_stream(futures_util::stream::unfold(
                        receiver,
                        |mut receiver| async move {
                            receiver.recv().await.map(|item| (item, receiver))
                        },
                    ));
                    http::Response::builder()
                        .header("content-type", "text/event-stream")
                        .body(body)
                        .unwrap()
                }
            }));
            axum::serve(upstream, router)
                .with_graceful_shutdown(server_stop.cancelled_owned())
                .await
                .unwrap();
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut settings = HomeConfig::new(listener.local_addr().unwrap().to_string());
        settings.lifecycle_revision = 1;
        settings.cluster_discovery = false;
        settings.operation_timeout = Duration::from_secs(30);
        let stop = CancellationToken::new();
        let peer_stop = stop.clone();
        let reconnect = CancellationToken::new();
        let disconnect = reconnect.clone();
        let (usage, mut usages) = mpsc::unbounded_channel::<Value>();
        let (release, mut releases) = mpsc::unbounded_channel::<Value>();
        let (subscribed, mut subscriptions) = mpsc::unbounded_channel();
        let generation = Arc::new(AtomicUsize::new(0));
        let hold_ping = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hold_next_ping = hold_ping.clone();
        let (ping_seen, mut blocked_pings) = mpsc::unbounded_channel();
        let peer = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let socket = tokio::select! {
                    _ = peer_stop.cancelled() => break,
                    socket = listener.accept() => socket.unwrap().0,
                };
                let stop = peer_stop.clone();
                let disconnect = disconnect.clone();
                let usage = usage.clone();
                let release = release.clone();
                let subscribed = subscribed.clone();
                let generation = generation.clone();
                let base = base.clone();
                let hold_ping = hold_next_ping.clone();
                let ping_seen = ping_seen.clone();
                connections.spawn(async move {
                    let mut connection = Connection::new(socket);
                    loop {
                        let frame = tokio::select! {
                            _ = stop.cancelled() => return,
                            frame = connection.receive() => match frame {
                                Ok(frame) => frame,
                                Err(_) => return,
                            },
                        };
                        let Frame::Array(Some(args)) = frame else { panic!("expected command") };
                        let args: Vec<_> = args.into_iter()
                            .map(|arg| arg.bytes().unwrap().unwrap()).collect();
                        let body = match args[0].as_ref() {
                            b"PING" => {
                                if hold_ping.swap(false, Ordering::AcqRel) {
                                    ping_seen.send(()).unwrap();
                                    let _ = connection.receive().await;
                                    return;
                                }
                                connection.stream.write_all(b"+PONG\r\n").await.unwrap();
                                continue;
                            }
                            b"SUBSCRIBE" => {
                                let index = generation.fetch_add(1, Ordering::AcqRel);
                                connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap();
                                subscribed.send(index).unwrap();
                                if index == 0 {
                                    tokio::select! {
                                        _ = stop.cancelled() => {},
                                        _ = disconnect.cancelled() => {},
                                    }
                                    return;
                                }
                                continue;
                            }
                            b"GET" if args[1] == "config" => Bytes::from_static(b"port: 0\nhome:\n  enabled: true\ncredential-concurrency: {cpa-cancel-bound: 50ms}\n"),
                            b"GET" if args[1] == "plugin-tasks" => {
                                connection.stream.write_all(b"$-1\r\n").await.unwrap();
                                continue;
                            }
                            b"RPOP" => Bytes::from(json!({
                                "model":"public", "auth_index":"home-stream",
                                "selection_id":"shutdown-selection",
                                "concurrency":{"accounted":true,"credential_id":"home-stream","model":"public"},
                                "auth":{"id":"home-stream","provider":"openai-compatibility","status":"active",
                                    "attributes":{"base_url":base,"api_key":"upstream"}}
                            }).to_string()),
                            b"LPUSH" | b"RPUSH" => {
                                if args[1] == "usage" {
                                    usage.send(serde_json::from_slice(&args[2]).unwrap()).unwrap();
                                } else if args[1] == "concurrency-release" {
                                    release.send(serde_json::from_slice(&args[2]).unwrap()).unwrap();
                                }
                                connection.stream.write_all(b":1\r\n").await.unwrap();
                                continue;
                            }
                            _ => panic!("unexpected Home command {args:?}"),
                        };
                        connection.stream.write_all(format!("${}\r\n", body.len()).as_bytes()).await.unwrap();
                        connection.stream.write_all(&body).await.unwrap();
                        connection.stream.write_all(b"\r\n").await.unwrap();
                    }
                });
            }
            while let Some(result) = connections.join_next().await {
                result.unwrap();
            }
        });
        let node = Config::parse_yaml(serde_json::to_string(&json!({
            "port":0, "auth-dir":directory.path(), "home":{"enabled":true}
        })).unwrap().as_bytes()).unwrap();
        let app = Application::open(node, BackendConfig::Home, ApplicationOptions {
            home: Some(settings),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        }).await.unwrap();
        assert_eq!(subscriptions.recv().await.unwrap(), 0);
        let mut ready = app.home.as_ref().unwrap().subscribe();
        while ready.borrow().is_none() {
            ready.changed().await.unwrap();
        }
        let first = ready.borrow_and_update().clone().unwrap();
        while app.coordinator.execution_authority(Some(&first)).is_err() {
            tokio::task::yield_now().await;
        }
        let body = Bytes::from_static(b"{\"model\":\"public\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":true}");
        let request = ExecutionRequest {
            model: Arc::from("public"), payload: body.clone(), original_payload: body,
            source_format: Arc::from("openai"), response_format: Arc::from("openai"),
            stream: true, operation: Arc::from("generate"), method: Method::POST,
            path: Arc::from("/v1/chat/completions"), headers: HeaderMap::new(),
            query: Vec::new(), metadata: BTreeMap::new(), proxy_override: Some(Arc::from("direct")),
        };
        let execution = tokio::spawn({
            let request = request.clone();
            let app = app.clone();
            async move {
                app.coordinator.execute(request, context("public"), CancellationToken::new()).await
            }
        });
        let sender = streams.recv().await.unwrap();
        sender.send(Ok(Bytes::from_static(b"data: {\"id\":\"home\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n"))).await.unwrap();
        let mut response = execution.await.unwrap().unwrap();
        assert_eq!(response.status, http::StatusCode::OK);
        assert!(response.body.frame().await.unwrap().is_ok());
        hold_ping.store(true, Ordering::Release);
        let blocked_dispatch = tokio::spawn({
            let request = request.clone();
            let app = app.clone();
            async move {
                app.coordinator.execute(request, context("public"), CancellationToken::new()).await
            }
        });
        blocked_pings.recv().await.unwrap();
        reconnect.cancel();
        assert_eq!(subscriptions.recv().await.unwrap(), 1);
        while ready.borrow().as_ref().is_none_or(|client| Arc::ptr_eq(client, &first)) {
            ready.changed().await.unwrap();
        }
        let second = ready.borrow().clone().unwrap();
        while app.coordinator.execution_authority(Some(&second)).is_err() {
            tokio::task::yield_now().await;
        }
        assert!(blocked_dispatch.await.unwrap().is_err());
        sender.send(Ok(Bytes::from_static(b"data: {\"id\":\"home\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"retained\"}}]}\n\n"))).await.unwrap();
        assert!(response.body.frame().await.unwrap().is_ok());
        second.abort_ambiguous();
        assert_eq!(subscriptions.recv().await.unwrap(), 2);
        while ready.borrow().as_ref().is_none_or(|client| Arc::ptr_eq(client, &second)) {
            ready.changed().await.unwrap();
        }
        let recovered = ready.borrow().clone().unwrap();
        while app.coordinator.execution_authority(Some(&recovered)).is_err() {
            tokio::task::yield_now().await;
        }
        let redis = Arc::new(oxyproxy_api::runtime::redis_output::RedisOutput::new(
            app.config.clone(),
            oxyproxy_api::http::legacy::ManagementAuth::new(
                oxyproxy_api::http::legacy::ManagementAuthConfig::default(),
            ),
            oxyproxy_api::runtime::usage_output::UsageOutput::default(),
        ));
        let router = oxyproxy_api::runtime::http::router(app.clone(), redis, None, None).await.unwrap();
        let health = router.oneshot(http::Request::builder().uri("/healthz").body(axum::body::Body::empty()).unwrap()).await.unwrap();
        assert_eq!(health.status(), http::StatusCode::OK);
        let settled = usages.recv().await.unwrap();
        assert_eq!(settled["auth_id"], "home-stream");
        assert_eq!(settled["selection_id"], "shutdown-selection");
        let fresh = tokio::spawn({
            let app = app.clone();
            let request = request.clone();
            async move {
                app.coordinator.execute(request, context("public"), CancellationToken::new()).await
            }
        });
        let fresh_sender = streams.recv().await.unwrap();
        fresh_sender.send(Ok(Bytes::from_static(b"data: {\"id\":\"recovered\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"fresh\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n"))).await.unwrap();
        drop(fresh_sender);
        let fresh = fresh.await.unwrap().unwrap();
        assert_eq!(fresh.status, http::StatusCode::OK);
        let fresh_body = axum::body::to_bytes(fresh.body, usize::MAX).await.unwrap();
        assert!(String::from_utf8_lossy(&fresh_body).contains("fresh"));
        let fresh_usage = usages.recv().await.unwrap();
        assert_eq!(fresh_usage["tokens"]["total_tokens"], 2);
        let fresh_release = releases.recv().await.unwrap();
        assert_eq!(fresh_release["credential_id"], "home-stream");
        assert_eq!(fresh_release["release_seq"], 1);
        let final_execution = tokio::spawn({
            let app = app.clone();
            async move {
                app.coordinator.execute(request, context("public"), CancellationToken::new()).await
            }
        });
        let final_sender = streams.recv().await.unwrap();
        final_sender.send(Ok(Bytes::from_static(b"data: {\"id\":\"final\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"shutdown\"}}]}\n\n"))).await.unwrap();
        let mut final_response = final_execution.await.unwrap().unwrap();
        assert!(final_response.body.frame().await.unwrap().is_ok());
        app.shutdown().await.unwrap();
        let usage = usages.recv().await.unwrap();
        assert_eq!(usage["auth_id"], "home-stream");
        assert_eq!(usage["model"], "public");
        assert_eq!(usage["selection_id"], "shutdown-selection");
        let release = releases.recv().await.unwrap();
        assert_eq!(release["credential_id"], "home-stream");
        assert_eq!(release["model"], "public");
        assert_eq!(release["release_seq"], 2);
        drop(response);
        drop(sender);
        drop(final_response);
        drop(final_sender);
        stop.cancel();
        peer.await.unwrap();
        upstream_stop.cancel();
        upstream.await.unwrap();
    }).await.expect("Home reconnect and final accounting complete within the drain bound");
}

#[cfg(unix)]
#[tokio::test]
async fn home_fatal_pending_bound_retains_admitted_usage_callback_and_queues_release_once() {
    use oxyproxy_api::home::resp::Connection;
    use std::{
        os::fd::AsRawFd,
        process::Command,
        sync::atomic::{AtomicBool, Ordering},
    };
    use tokio::{net::UnixStream, sync::mpsc};
    use tower::ServiceExt;

    async fn bulk(stream: &mut tokio::net::TcpStream, bytes: &[u8]) {
        stream
            .write_all(format!("${}\r\n", bytes.len()).as_bytes())
            .await
            .unwrap();
        stream.write_all(bytes).await.unwrap();
        stream.write_all(b"\r\n").await.unwrap();
    }

    let directory = tempfile::tempdir().unwrap();
    let (_, _, extension) = oxyproxy_api::runtime::plugin_store::current_platform();
    let library = directory
        .path()
        .join(format!("admitted-v1.0.0.{extension}"));
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/compat/home_plugins/admitted_usage.c")
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let upstream = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", upstream.local_addr().unwrap());
    let stop = CancellationToken::new();
    let upstream_stop = stop.clone();
    let upstream = tokio::spawn(async move {
        axum::serve(upstream, Router::new().route("/chat/completions", post(|| async {
            axum::Json(json!({
                "id":"admitted", "object":"chat.completion", "model":"public",
                "choices":[{"index":0,"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}],
                "usage":{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}
            }))
        })))
        .with_graceful_shutdown(upstream_stop.cancelled_owned()).await.unwrap();
    });
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_address = target.local_addr().unwrap();
    let target_stop = stop.clone();
    let target = tokio::spawn(async move {
        let (socket, _) = tokio::select! {
            _ = target_stop.cancelled() => return,
            socket = target.accept() => socket.unwrap(),
        };
        let mut connection = Connection::new(socket);
        let Frame::Array(Some(args)) = connection.receive().await.unwrap() else {
            panic!("expected target PING")
        };
        assert_eq!(args[0].clone().bytes().unwrap().unwrap(), "PING");
        connection.stream.write_all(b"+PONG\r\n").await.unwrap();
    });

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut settings = HomeConfig::new(listener.local_addr().unwrap().to_string());
    settings.lifecycle_revision = 1;
    settings.heartbeat_timeout = Duration::from_secs(60);
    settings.operation_timeout = Duration::from_secs(30);
    let remote = serde_json::to_vec(&json!({
        "port":0, "home":{"enabled":true},
        "credential-concurrency":{"cpa-cancel-bound":"1s"},
        "plugins":{"enabled":true,"dir":directory.path(),"configs":{"admitted":{"enabled":true,"store":{"version":"1.0.0"}}}}
    })).unwrap();
    let hold_ping = Arc::new(AtomicBool::new(false));
    let block_ping = hold_ping.clone();
    let (ping_seen, mut pings) = mpsc::unbounded_channel();
    let (subscribed, mut subscriptions) = mpsc::unbounded_channel();
    let (usage, mut usages) = mpsc::unbounded_channel::<Value>();
    let (release, mut releases) = mpsc::unbounded_channel::<Value>();
    let peer_stop = stop.clone();
    let peer = tokio::spawn(async move {
        let mut connections = tokio::task::JoinSet::new();
        loop {
            let socket = tokio::select! {
                _ = peer_stop.cancelled() => break,
                socket = listener.accept() => socket.unwrap().0,
            };
            let stop = peer_stop.clone();
            let remote = remote.clone();
            let base = base.clone();
            let block_ping = block_ping.clone();
            let ping_seen = ping_seen.clone();
            let subscribed = subscribed.clone();
            let usage = usage.clone();
            let release = release.clone();
            connections.spawn(async move {
                let mut connection = Connection::new(socket);
                loop {
                    let frame = tokio::select! {
                        _ = stop.cancelled() => return,
                        frame = connection.receive() => match frame { Ok(frame) => frame, Err(_) => return },
                    };
                    let Frame::Array(Some(args)) = frame else { panic!("expected Home command") };
                    let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                    match (args[0].as_ref(), args.get(1).map(Bytes::as_ref)) {
                        (b"PING", _) => {
                            if block_ping.swap(false, Ordering::AcqRel) {
                                ping_seen.send(()).unwrap();
                                // Keep preflight pending through rebalance's drain, not an ambiguous RPOP.
                                tokio::select! { _ = stop.cancelled() => {}, _ = connection.receive() => {} }
                                return;
                            }
                            connection.stream.write_all(b"+PONG\r\n").await.unwrap();
                        }
                        (b"CLUSTER", Some(b"NODES")) => bulk(&mut connection.stream, b"[]").await,
                        (b"CLUSTER", Some(b"BALANCE")) => bulk(&mut connection.stream, br#"{"ok":true}"#).await,
                        (b"GET", Some(b"config")) => bulk(&mut connection.stream, &remote).await,
                        (b"GET", Some(b"plugin-sync")) => bulk(&mut connection.stream, br#"{"schema_version":1,"expires_at":"2099-01-01T00:00:00Z","items":[]}"#).await,
                        (b"GET", Some(b"plugin-tasks")) => connection.stream.write_all(b"$-1\r\n").await.unwrap(),
                        (b"SUBSCRIBE", _) => {
                            connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap();
                            subscribed.send(connection.stream).unwrap();
                            return;
                        }
                        (b"RPOP", _) => bulk(&mut connection.stream, json!({
                            "model":"public", "auth_index":"admitted-auth", "selection_id":"admitted-selection", "user_api_key":"home-principal",
                            "concurrency":{"accounted":true,"credential_id":"admitted-auth","model":"public"},
                            "auth":{"id":"admitted-auth","provider":"openai-compatibility","status":"active","attributes":{"base_url":base,"api_key":"upstream"}}
                        }).to_string().as_bytes()).await,
                        (b"LPUSH" | b"RPUSH", Some(queue)) => {
                            if queue == b"usage" {
                                usage.send(serde_json::from_slice(&args[2]).unwrap()).unwrap();
                            } else if queue == b"concurrency-release" {
                                release.send(serde_json::from_slice(&args[2]).unwrap()).unwrap();
                            }
                            connection.stream.write_all(b":1\r\n").await.unwrap();
                        }
                        _ => panic!("unexpected Home command {args:?}"),
                    }
                }
            });
        }
        while let Some(result) = connections.join_next().await {
            result.unwrap();
        }
    });
    let node = Config::parse_yaml(
        serde_json::to_vec(&json!({
            "port":0,"auth-dir":directory.path().join("no-local-authority"),"home":{"enabled":true}
        }))
        .unwrap()
        .as_slice(),
    )
    .unwrap();
    let app = Application::open(
        node,
        BackendConfig::Home,
        ApplicationOptions {
            home: Some(settings),
            local_model: true,
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut subscription = subscriptions.recv().await.unwrap();
    let mut ready = app.home.as_ref().unwrap().subscribe();
    while ready.borrow().is_none() {
        ready.changed().await.unwrap();
    }
    let client = ready.borrow_and_update().clone().unwrap();
    while app.coordinator.execution_authority(Some(&client)).is_err() {
        tokio::task::yield_now().await;
    }
    assert!(client.cluster.lock().unwrap().registered);
    let native = app.plugins.read().unwrap()[0].native.clone();
    let (gate, native_gate) = std::os::unix::net::UnixStream::pair().unwrap();
    native
        .call(
            CancellationToken::new(),
            "fixture.gate",
            &native_gate.as_raw_fd().to_ne_bytes(),
        )
        .await
        .unwrap();
    drop(native_gate);
    gate.set_nonblocking(true).unwrap();
    let mut gate = UnixStream::from_std(gate).unwrap();
    let probe = native
        .call(CancellationToken::new(), "fixture.state", b"{}")
        .await
        .unwrap();
    let state = unsafe {
        std::mem::transmute::<usize, unsafe extern "C" fn(*mut u32)>(usize::from_ne_bytes(
            probe.try_into().unwrap(),
        ))
    };
    let redis = Arc::new(oxyproxy_api::runtime::redis_output::RedisOutput::new(
        app.config.clone(),
        oxyproxy_api::http::legacy::ManagementAuth::new(Default::default()),
        oxyproxy_api::runtime::usage_output::UsageOutput::default(),
    ));
    let router = oxyproxy_api::runtime::http::router(app.clone(), redis, None, None)
        .await
        .unwrap();
    let response = router
        .clone()
        .oneshot(
            http::Request::builder()
                .method(Method::POST)
                .uri("/v1/chat/completions")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    r#"{"model":"public","messages":[{"role":"user","content":"hello"}]}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), http::StatusCode::OK);
    let completed_body =
        tokio::spawn(async move { to_bytes(response.into_body(), usize::MAX).await.unwrap() });
    assert_eq!(gate.read_u8().await.unwrap(), b'E');
    let final_usage = usages.recv().await.unwrap();
    assert_eq!(final_usage["selection_id"], "admitted-selection");
    assert_eq!(final_usage["auth_id"], "admitted-auth");
    assert_eq!(final_usage["tokens"]["total_tokens"], 5);
    assert!(app.home.as_ref().unwrap().releases.idle());

    hold_ping.store(true, Ordering::Release);
    let pending = tokio::spawn({
        let router = router.clone();
        async move {
            router.oneshot(http::Request::builder().method(Method::POST)
            .uri("/v1/chat/completions").header("content-type", "application/json")
            .body(axum::body::Body::from(r#"{"model":"public","messages":[{"role":"user","content":"pending"}]}"#)).unwrap()).await.unwrap()
        }
    });
    pings.recv().await.unwrap();
    let instruction = serde_json::to_vec(&json!({
        "id":"fatal-pending", "term":1,
        "target":{"ip":target_address.ip().to_string(),"port":target_address.port()}
    }))
    .unwrap();
    subscription
        .write_all(b"*3\r\n$7\r\nmessage\r\n$9\r\nrebalance\r\n")
        .await
        .unwrap();
    bulk(&mut subscription, &instruction).await;
    while ready.borrow().is_some() {
        ready.changed().await.unwrap();
    }

    // Only pause after loopback handshakes: advancing the drain must not expire transport I/O.
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(500)).await;
    assert!(
        !pending.is_finished(),
        "pending preflight must survive the first half of the Home bound"
    );
    let mut counts = [0; 4];
    unsafe {
        state(counts.as_mut_ptr());
    }
    assert_eq!(counts, [1, 0, 0, 0]);
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::time::resume();
    assert_eq!(
        pending.await.unwrap().status(),
        http::StatusCode::SERVICE_UNAVAILABLE
    );
    assert!(app.home.as_ref().unwrap().current().is_none());
    let unavailable = router
        .oneshot(
            http::Request::builder()
                .uri("/healthz")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unavailable.status(), http::StatusCode::SERVICE_UNAVAILABLE);

    let shutdown = tokio::spawn({
        let app = app.clone();
        async move { app.shutdown().await }
    });
    app.tasks.cancel.cancelled().await;
    assert!(
        !shutdown.is_finished(),
        "application must retain the admitted completion owner"
    );
    assert!(
        !completed_body.is_finished(),
        "HTTP EOF must retain completion ownership too"
    );
    unsafe {
        state(counts.as_mut_ptr());
    }
    assert_eq!(counts, [1, 0, 0, 0]);
    assert!(!native.is_closed());
    assert!(
        app.home.as_ref().unwrap().releases.idle(),
        "no release before usage callback returns"
    );
    assert!(releases.try_recv().is_err());
    gate.write_all(b"R").await.unwrap();
    let failure = shutdown.await.unwrap().unwrap_err().to_string();
    let body = completed_body.await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("done"));
    assert!(failure.contains("timed out"), "{failure}");
    unsafe {
        state(counts.as_mut_ptr());
    }
    assert_eq!(counts, [1, 1, 0, 1]);
    assert!(native.is_closed());
    // Fatal source fencing prevents ACK; completion still queues its owned release exactly once.
    assert!(!app.home.as_ref().unwrap().releases.idle());
    assert!(releases.try_recv().is_err());
    assert!(usages.try_recv().is_err());
    assert_eq!(app.shutdown().await.unwrap_err().to_string(), failure);
    native.shutdown();
    unsafe {
        state(counts.as_mut_ptr());
    }
    assert_eq!(counts, [1, 1, 0, 1]);

    drop(subscription);
    stop.cancel();
    peer.await.unwrap();
    target.await.unwrap();
    upstream.await.unwrap();
}
