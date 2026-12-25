use axum::body::to_bytes;
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, ScopeSnapshot},
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::{finish_router, router},
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
    transport::{
        ConnectionPool, ProxyConfig, Transport, TransportProfile, TransportRequest,
        WebSocketUpgrade,
    },
};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use wreq::ws::{WebSocket, message::Message as Frame};

const KEY: &str = "relay-loopback-client";

fn request(method: Method, uri: &str, key: Option<&str>, body: Bytes) -> TransportRequest {
    let mut headers = HeaderMap::new();
    headers.insert("content-type", HeaderValue::from_static("application/json"));
    if let Some(key) = key {
        headers.insert(
            "authorization",
            HeaderValue::from_str(&format!("Bearer {key}")).unwrap(),
        );
    }
    TransportRequest {
        method,
        uri: uri.parse().unwrap(),
        headers,
        ordered_headers: Vec::new(),
        body,
        profile: TransportProfile::Standard,
        proxy: ProxyConfig::Direct,
        tls: None,
        pool: ConnectionPool::Disabled,
        timeout: Some(Duration::from_secs(5)),
    }
}

async fn connect(app: &Application, url: &str, key: Option<&str>) -> WebSocketUpgrade {
    app.transport
        .websocket(
            request(Method::GET, url, key, Bytes::new()),
            CancellationToken::new(),
        )
        .await
        .unwrap()
}

async fn inventory(app: &Application, count: usize) -> Vec<Arc<CredentialSnapshot>> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let credentials = app.scheduler.credentials();
            let models = app
                .registry
                .available(&ScopeSnapshot::default(), Instant::now());
            if credentials.len() == count
                && app.relay.providers().len() == count
                && models.is_empty() == (count == 0)
            {
                return credentials;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("relay callbacks did not publish credential/model lifecycle")
}

async fn relay_request(socket: &mut WebSocket) -> Value {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Frame::Ping(data) => socket.send(Frame::Pong(data)).await.unwrap(),
                Frame::Pong(_) => {}
                frame => return serde_json::from_slice(&frame.into_data()).unwrap(),
            }
        }
    })
    .await
    .expect("inference never reached the connected relay")
}

async fn http(transport: Arc<Transport>, url: String, body: Option<Value>) -> (StatusCode, Bytes) {
    let method = if body.is_some() {
        Method::POST
    } else {
        Method::GET
    };
    let body = body
        .map(|body| Bytes::from(body.to_string()))
        .unwrap_or_default();
    let response = transport
        .send(request(method, &url, Some(KEY), body))
        .await
        .unwrap();
    let status = response.status;
    (status, to_bytes(response.body, 1024 * 1024).await.unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn application_aistudio_route_inference_auth_reload_and_disconnect() {
    let directory = tempfile::tempdir().unwrap();
    let auth_dir = directory.path().join("auth");
    let config_path = directory.path().join("config.yaml");
    let mut config = json!({
        "port":8317,
        "auth-dir":auth_dir,
        "api-keys":[KEY],
        "ws-auth":true,
        "request-retry":0,
        "oauth-excluded-models":{"aistudio":["gemini-2.5-pro"]},
        "oauth-model-alias":{"aistudio":[{"name":"gemini-2.5-flash","alias":"studio-loopback"}]}
    });
    let bytes = serde_json::to_vec(&config).unwrap();
    std::fs::write(&config_path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir: auth_dir.clone(),
            config_path: config_path.clone(),
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let redis = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let routes = router(app.clone(), redis, None, None).await.unwrap();
    let routes = finish_router(routes, app.config.clone(), false);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let websocket_url = format!("ws://{address}/v1/ws");
    let http_url = format!("http://{address}");
    let stop = CancellationToken::new();
    let server_stop = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            routes.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(server_stop.cancelled_owned())
        .await
        .unwrap();
    });

    for key in [None, Some("invalid-key")] {
        let WebSocketUpgrade::Rejected(response) = connect(&app, &websocket_url, key).await else {
            panic!("authenticated relay accepted an unauthorized client");
        };
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    }
    assert!(app.scheduler.credentials().is_empty());
    let WebSocketUpgrade::Connected { mut socket, .. } =
        connect(&app, &websocket_url, Some(KEY)).await
    else {
        panic!("production relay route rejected a valid API key");
    };
    let credentials = inventory(&app, 1).await;
    let credential = &credentials[0];
    assert!(credential.id.starts_with("aistudio-"));
    assert_eq!(credential.id.len(), 25);
    assert_eq!(credential.provider.as_ref(), "aistudio");
    assert_eq!(credential.label, credential.id);
    assert_eq!(
        credential
            .attributes
            .get("runtime_only")
            .map(String::as_str),
        Some("true")
    );
    assert_eq!(
        credential.metadata["email"].as_str(),
        Some(credential.id.as_ref())
    );
    let session_id = credential.id.clone();
    let epoch = credential.registration_epoch;

    let (status, body) = http(app.transport.clone(), format!("{http_url}/v1/models"), None).await;
    assert_eq!(status, StatusCode::OK);
    let models: Value = serde_json::from_slice(&body).unwrap();
    let models = models["data"].as_array().unwrap();
    assert!(models.iter().any(|model| model["id"] == "studio-loopback"));
    assert!(!models.iter().any(|model| model["id"] == "gemini-2.5-pro"));

    config["debug"] = json!(true);
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
    app.reload().await.unwrap();
    let reloaded = inventory(&app, 1).await;
    assert_eq!(reloaded[0].id, session_id);
    assert_eq!(reloaded[0].registration_epoch, epoch);
    assert!(app.relay.connected(&session_id));
    socket
        .send(Frame::text(json!({"type":"ping"}).to_string()))
        .await
        .unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Frame::Ping(data) => socket.send(Frame::Pong(data)).await.unwrap(),
                Frame::Pong(_) => {}
                frame => break serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
            }
        }
    })
    .await
    .expect("relay did not answer ping");
    assert_eq!(pong["id"], "");
    assert_eq!(pong["type"], "pong");

    let upstream = json!({
        "candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"local relay answer"}]},"finishReason":"STOP"}],
        "usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":4,"totalTokenCount":7},
        "modelVersion":"gemini-2.5-flash"
    });
    for action in [
        "generateContent",
        "countTokens",
        "streamGenerateContent?alt=sse",
    ] {
        let pending = tokio::spawn(http(
            app.transport.clone(),
            format!("{http_url}/v1beta/models/studio-loopback:{action}"),
            Some(json!({"contents":[{"role":"user","parts":[{"text":"local request"}]}]})),
        ));
        let message = relay_request(&mut socket).await;
        assert_eq!(message["type"], "http_request");
        assert_eq!(message["payload"]["method"], "POST");
        let url = message["payload"]["url"].as_str().unwrap();
        assert!(url.starts_with(
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:"
        ));
        let request_body: Value =
            serde_json::from_str(message["payload"]["body"].as_str().unwrap()).unwrap();
        assert_eq!(
            request_body["contents"][0]["parts"][0]["text"],
            "local request"
        );
        assert!(!message["payload"].to_string().contains(KEY));
        let id = message["id"].as_str().unwrap();
        if action.starts_with("stream") {
            assert!(url.ends_with("streamGenerateContent?alt=sse"));
            for (kind, payload) in [
                (
                    "stream_start",
                    json!({"status":200,"headers":{"Content-Type":["text/event-stream"]}}),
                ),
                (
                    "stream_chunk",
                    json!({"data":format!("data: {upstream}\n\n")}),
                ),
                ("stream_end", json!({})),
            ] {
                socket
                    .send(Frame::text(
                        json!({"id":id,"type":kind,"payload":payload}).to_string(),
                    ))
                    .await
                    .unwrap();
            }
        } else {
            let response = if action == "countTokens" {
                assert!(url.ends_with(":countTokens"));
                json!({"totalTokens":3})
            } else {
                assert!(url.ends_with(":generateContent"));
                upstream.clone()
            };
            socket.send(Frame::text(json!({"id":id,"type":"http_response","payload":{"status":200,"body":response.to_string()}}).to_string())).await.unwrap();
        }
        let (status, body) = pending.await.unwrap();
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        if action == "countTokens" {
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap()["totalTokens"],
                3
            );
        } else if action.starts_with("stream") {
            assert!(String::from_utf8_lossy(&body).contains("local relay answer"));
        } else {
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap()["candidates"][0]["content"]["parts"]
                    [0]["text"],
                "local relay answer"
            );
        }
    }
    app.tasks.join().await.unwrap();

    config["ws-auth"] = json!(false);
    config["oauth-model-alias"]["aistudio"][0]["alias"] = json!("studio-reloaded");
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
    app.reload().await.unwrap();
    assert!(
        app.relay.connected(&session_id),
        "disabling auth must retain established sessions"
    );
    let models = app
        .registry
        .available(&ScopeSnapshot::default(), Instant::now());
    assert!(
        models
            .iter()
            .any(|model| model.id.as_ref() == "studio-reloaded")
    );
    assert!(
        !models
            .iter()
            .any(|model| model.id.as_ref() == "studio-loopback")
    );

    let pending = tokio::spawn(http(
        app.transport.clone(),
        format!("{http_url}/v1beta/models/studio-reloaded:generateContent"),
        Some(json!({"contents":[{"role":"user","parts":[{"text":"disconnect in flight"}]}]})),
    ));
    assert_eq!(relay_request(&mut socket).await["type"], "http_request");
    socket.send(Frame::Close(None)).await.unwrap();
    let (status, _) = tokio::time::timeout(Duration::from_secs(5), pending)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    inventory(&app, 0).await;
    app.tasks.join().await.unwrap();
    assert!(!app.relay.connected(&session_id));
    assert!(!auth_dir.join(format!("{session_id}.json")).exists());

    let WebSocketUpgrade::Connected {
        socket: anonymous, ..
    } = connect(&app, &websocket_url, None).await
    else {
        panic!("ws-auth false must allow an anonymous websocket");
    };
    let anonymous_id = inventory(&app, 1).await[0].id.clone();
    assert_ne!(anonymous_id, session_id);
    config["ws-auth"] = json!(true);
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
    app.reload().await.unwrap();
    inventory(&app, 0).await;
    assert!(
        !app.relay.connected(&anonymous_id),
        "enabling auth must evict existing sessions"
    );
    drop(anonymous);
    let WebSocketUpgrade::Rejected(response) = connect(&app, &websocket_url, None).await else {
        panic!("auth reload did not protect the route");
    };
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);

    let WebSocketUpgrade::Connected {
        socket: authenticated,
        ..
    } = connect(&app, &websocket_url, Some(KEY)).await
    else {
        panic!("manager must accept fresh authenticated sessions after auth reset");
    };
    inventory(&app, 1).await;
    app.shutdown().await.unwrap();
    inventory(&app, 0).await;
    drop(authenticated);
    stop.cancel();
    server.await.unwrap();
}
