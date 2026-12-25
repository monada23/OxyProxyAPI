use axum::{
    Router,
    body::Body,
    extract::{ConnectInfo, WebSocketUpgrade},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use http::{Request, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::{body_limit, router},
        redis_output::RedisOutput,
        server,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};
use tokio_util::sync::CancellationToken;

struct Server {
    address: SocketAddr,
    config: Arc<RwLock<Arc<Config>>>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<oxyproxy_api::runtime::Result<()>>,
}
impl Server {
    async fn start(
        router: Router,
        config: Arc<RwLock<Arc<Config>>>,
        redis: Arc<RedisOutput>,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let startup = config.read().unwrap().clone();
        let task = tokio::spawn(server::serve(
            listener,
            startup,
            config.clone(),
            router,
            redis,
            stop.clone(),
        ));
        Self {
            address,
            config,
            stop,
            task,
        }
    }
    async fn consumers(max: usize) -> Self {
        let config = Arc::new(RwLock::new(Arc::new(
            Config::parse_yaml(format!("port: 0\nmax-request-body-bytes: {max}\n").as_bytes())
                .unwrap(),
        )));
        let redis = Arc::new(RedisOutput::new(
            config.clone(),
            ManagementAuth::new(ManagementAuthConfig::default()),
            UsageOutput::default(),
        ));
        let routes = Router::new()
            .route("/read", post(read))
            .route(
                "/extract",
                post(|bytes: bytes::Bytes| async move { bytes.len().to_string() }),
            )
            .route(
                "/one-frame",
                post(|request: Request<Body>| async move {
                    let mut body = request.into_body();
                    let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
                    frame.len().to_string()
                }),
            )
            .route(
                "/early",
                post(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move {
                    (
                        StatusCode::UNAUTHORIZED,
                        [("x-peer", peer.to_string())],
                        "denied",
                    )
                }),
            )
            .route(
                "/upgrade",
                get(|upgrade: WebSocketUpgrade| async move {
                    upgrade.on_upgrade(|mut socket| async move {
                        socket
                            .send(axum::extract::ws::Message::Text("ready".into()))
                            .await
                            .unwrap();
                        let _ = socket.recv().await;
                    })
                }),
            );
        Self::start(body_limit::apply(routes, config.clone()), config, redis).await
    }
    async fn wire(&self) -> Wire {
        Wire(BufReader::new(
            TcpStream::connect(self.address).await.unwrap(),
        ))
    }
    async fn finish(self) {
        self.stop.cancel();
        self.task.await.unwrap().unwrap();
    }
}

async fn read(ConnectInfo(peer): ConnectInfo<SocketAddr>, request: Request<Body>) -> Response {
    let mut body = request.into_body();
    let mut bytes = 0;
    while let Some(frame) = body.frame().await {
        match frame {
            Ok(frame) => bytes += frame.data_ref().map_or(0, |data| data.len()),
            Err(error) => {
                return (
                    StatusCode::PAYLOAD_TOO_LARGE,
                    axum::Json(json!({"read":bytes,"error":error.to_string()})),
                )
                    .into_response();
            }
        }
    }
    (
        [("x-peer", peer.to_string())],
        axum::Json(json!({"read":bytes})),
    )
        .into_response()
}

struct Wire(BufReader<TcpStream>);
struct Reply {
    status: u16,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}
impl Reply {
    fn value(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }
    fn closes(&self) -> bool {
        self.headers.get("connection").is_some_and(|v| v == "close")
    }
}
impl Wire {
    async fn send(&mut self, request: &[u8]) {
        self.0.get_mut().write_all(request).await.unwrap();
    }
    async fn reply(&mut self) -> Reply {
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut line = String::new();
            self.0.read_line(&mut line).await.unwrap();
            let status = line.split_whitespace().nth(1).unwrap().parse().unwrap();
            let mut headers = HashMap::new();
            loop {
                line.clear();
                assert_ne!(self.0.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                headers.insert(name.to_ascii_lowercase(), value.trim().to_owned());
            }
            let length = headers
                .get("content-length")
                .map(|v| v.parse::<usize>().unwrap())
                .unwrap_or(0);
            let mut body = vec![0; length];
            self.0.read_exact(&mut body).await.unwrap();
            Reply {
                status,
                headers,
                body,
            }
        })
        .await
        .expect("response must not wait for an unconsumed upload")
    }
    async fn eof(&mut self) {
        let read = tokio::time::timeout(Duration::from_secs(2), self.0.read(&mut [0]))
            .await
            .unwrap();
        assert!(
            matches!(read, Ok(0)) || read.is_err(),
            "unconsumed upload connection remains open"
        );
    }
}

#[tokio::test]
async fn known_length_precheck_and_unread_upload_close_without_draining() {
    let server = Server::consumers(4).await;
    for (path, length, status) in [("read", 5, 413), ("early", 4, 401)] {
        let mut wire = server.wire().await;
        wire.send(
            format!("POST /{path} HTTP/1.1\r\nHost: local\r\nContent-Length: {length}\r\n\r\n")
                .as_bytes(),
        )
        .await;
        let response = wire.reply().await;
        assert_eq!(response.status, status);
        assert!(response.closes());
        if status == 413 {
            assert_eq!(
                response.value(),
                json!({"error":"http: request body too large"})
            );
        }
        wire.eof().await;
    }
    let mut wire = server.wire().await;
    wire.send(b"POST /early HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n")
        .await;
    assert!(wire.reply().await.closes());
    wire.eof().await;
    server.finish().await;
}

#[tokio::test]
async fn consumed_known_and_chunked_bodies_reuse_connection_and_read_current_config() {
    let server = Server::consumers(4).await;
    let mut wire = server.wire().await;
    // A known-length body is complete after its final bytes, without an explicit EOF poll.
    wire.send(b"POST /one-frame HTTP/1.1\r\nHost: local\r\nContent-Length: 4\r\n\r\nabcd")
        .await;
    let response = wire.reply().await;
    assert_eq!(response.body, b"4");
    assert!(!response.closes());
    wire.send(b"POST /read HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nabcd\r\n0\r\n\r\n").await;
    let response = wire.reply().await;
    assert_eq!(response.value(), json!({"read":4}));
    assert!(!response.closes());
    for max in [8, 0] {
        *server.config.write().unwrap() = Arc::new(
            Config::parse_yaml(format!("max-request-body-bytes: {max}\n").as_bytes()).unwrap(),
        );
        wire.send(b"POST /read HTTP/1.1\r\nHost: local\r\nContent-Length: 6\r\n\r\nabcdef")
            .await;
        let response = wire.reply().await;
        assert_eq!(response.status, 200);
        assert_eq!(response.value(), json!({"read":6}));
        assert!(!response.closes());
    }
    *server.config.write().unwrap() =
        Arc::new(Config::parse_yaml(b"max-request-body-bytes: 4\n").unwrap());
    wire.send(b"POST /read HTTP/1.1\r\nHost: local\r\nContent-Length: 6\r\n\r\n")
        .await;
    assert_eq!(wire.reply().await.status, 413);
    wire.eof().await;
    server.finish().await;
}

#[tokio::test]
async fn streaming_limit_delivers_at_most_max_and_partial_reads_close() {
    let server = Server::consumers(4).await;
    let mut wire = server.wire().await;
    wire.send(b"POST /read HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\n\r\n8\r\nabcdefgh\r\n0\r\n\r\n").await;
    let response = wire.reply().await;
    assert_eq!(response.status, 413);
    assert_eq!(
        response.value(),
        json!({"read":4,"error":"http: request body too large"})
    );
    assert!(response.closes());
    wire.eof().await;
    let mut wire = server.wire().await;
    wire.send(b"POST /one-frame HTTP/1.1\r\nHost: local\r\nContent-Length: 4\r\n\r\nab")
        .await;
    let response = wire.reply().await;
    assert_eq!(response.body, b"2");
    assert!(response.closes());
    wire.eof().await;
    server.finish().await;
}

#[tokio::test]
async fn configured_limit_is_not_replaced_by_axums_default_extractor_limit() {
    let max = (2 << 20) + 1;
    let server = Server::consumers(max).await;
    let response = wreq::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("http://{}/extract", server.address))
        .body(vec![b'x'; max])
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.unwrap(), max.to_string());
    server.finish().await;
}

#[tokio::test]
async fn http2_does_not_close_the_connection_and_websocket_upgrade_is_untouched() {
    let server = Server::consumers(4).await;
    let client = wreq::Client::builder()
        .no_proxy()
        .http2_only()
        .build()
        .unwrap();
    let response = client
        .post(format!("http://{}/early", server.address))
        .body("abcd")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 401);
    assert!(!response.headers().contains_key("connection"));
    let peer = response.headers()["x-peer"].clone();
    response.text().await.unwrap();
    let response = client
        .post(format!("http://{}/read", server.address))
        .body("abcd")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["x-peer"], peer);
    assert_eq!(response.text().await.unwrap(), r#"{"read":4}"#);
    let mut wire = server.wire().await;
    wire.send(b"GET /upgrade HTTP/1.1\r\nHost: local\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nContent-Length: 4\r\n\r\n").await;
    let response = wire.reply().await;
    assert_eq!(response.status, 101);
    assert_eq!(
        response.headers["connection"].to_ascii_lowercase(),
        "upgrade"
    );
    let mut frame = [0; 7];
    tokio::time::timeout(Duration::from_secs(2), wire.0.read_exact(&mut frame))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&frame, b"\x81\x05ready");
    drop(wire);
    server.finish().await;
}

#[tokio::test]
async fn production_management_and_public_consumers_preserve_source_error_statuses() {
    let directory = tempfile::tempdir().unwrap();
    let auth_dir = directory.path().join("auth");
    let config_path = directory.path().join("config.yaml");
    let yaml = format!(
        "port: 0\nauth-dir: {}\napi-keys: [client-secret]\nmax-request-body-bytes: 4\n",
        auth_dir.display()
    );
    std::fs::write(&config_path, &yaml).unwrap();
    let app = Application::open(
        Config::parse_yaml(yaml.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path,
        },
        ApplicationOptions {
            local_model: true,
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
    let routes = router(
        app.clone(),
        redis.clone(),
        None,
        Some("management-secret".into()),
    )
    .await
    .unwrap();
    let routes = oxyproxy_api::runtime::http::finish_router(routes, app.config.clone(), false);
    let server = Server::start(routes, app.config.clone(), redis).await;
    for (method, path, status, expected) in [
        (
            "PUT",
            "/v8/management/config",
            413,
            json!({"error":"invalid_body"}),
        ),
        (
            "PUT",
            "/v0/management/config.yaml",
            400,
            json!({"error":"invalid_yaml","message":"cannot read request body"}),
        ),
        (
            "POST",
            "/v0/management/auth-files?name=fixture.json",
            413,
            json!({"error":"failed to read body"}),
        ),
        (
            "DELETE",
            "/v8/management/credentials",
            413,
            json!({"error":"http: request body too large"}),
        ),
        (
            "POST",
            "/v8/management/oauth/auth-url?provider=codex",
            413,
            json!({"error":"invalid request body"}),
        ),
        (
            "POST",
            "/v8/management/credentials/verify",
            413,
            json!({"error":"invalid request body"}),
        ),
        (
            "POST",
            "/v1/chat/completions",
            413,
            json!({"error":{"message":"Invalid request: http: request body too large","type":"invalid_request_error"}}),
        ),
    ] {
        let mut wire = server.wire().await;
        let secret = if path.starts_with("/v1/") {
            "client-secret"
        } else {
            "management-secret"
        };
        wire.send(format!("{method} {path} HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer {secret}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\n\r\n8\r\nabcdefgh\r\n0\r\n\r\n").as_bytes()).await;
        let response = wire.reply().await;
        assert_eq!(response.status, status, "{path}: {:?}", response.body);
        assert_eq!(response.value(), expected, "{path}");
        assert!(response.closes());
        wire.eof().await;
    }
    let files = app.logger.reader(false).error_logs().unwrap();
    let public_log = files
        .iter()
        .find_map(|file| {
            let text =
                std::fs::read_to_string(directory.path().join("logs").join(&file.name)).unwrap();
            text.contains("URL: /v1/chat/completions").then_some(text)
        })
        .unwrap();
    assert!(public_log.contains("Status: 413"));
    assert!(public_log.contains("REQUEST BODY CAPTURE INCOMPLETE"));
    let mut wire = server.wire().await;
    wire.send(b"PUT /v8/management/config HTTP/1.1\r\nHost: local\r\nContent-Length: 4\r\n\r\n")
        .await;
    let response = wire.reply().await;
    assert_eq!(response.status, 401);
    assert!(response.closes());
    wire.eof().await;
    let mut wire = server.wire().await;
    wire.send(b"PUT /v8/management/config HTTP/1.1\r\nHost: local\r\nContent-Length: 5\r\n\r\n")
        .await;
    let response = wire.reply().await;
    assert_eq!(response.status, 413);
    assert!(!response.headers.contains_key("access-control-allow-origin"));
    wire.eof().await;
    let mut wire = server.wire().await;
    wire.send(b"POST /v0/management/auth-files HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer management-secret\r\nContent-Type: multipart/form-data; boundary=upload\r\nTransfer-Encoding: chunked\r\n\r\n8\r\n--upload\r\n0\r\n\r\n").await;
    let response = wire.reply().await;
    assert_eq!(response.status, 413);
    let value = response.value();
    assert!(
        value["error"]
            .as_str()
            .unwrap()
            .starts_with("invalid multipart form:")
    );
    assert!(response.closes());
    wire.eof().await;
    for authorization in ["", "Authorization: Bearer incorrect\r\n"] {
        let mut wire = server.wire().await;
        wire.send(format!("POST /v1/chat/completions HTTP/1.1\r\nHost: local\r\n{authorization}Content-Length: 4\r\n\r\n").as_bytes()).await;
        let response = wire.reply().await;
        assert_eq!(response.status, 401);
        assert!(response.closes());
        wire.eof().await;
    }
    // A body-aware native authenticator still receives the original body; denial closes
    // even after all known-length bytes were consumed (the explicit abort contract).
    let library = directory.path().join(if cfg!(target_os = "macos") {
        "frontend.dylib"
    } else {
        "frontend.so"
    });
    let output = std::process::Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC", "-pthread"][..]
        } else {
            &["-shared", "-fPIC", "-pthread"][..]
        })
        .arg("tests/fixtures/compat/public_text/native.c")
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (events, mut observed) = tokio::sync::mpsc::unbounded_channel();
    let callback: Arc<oxyproxy_api::plugin::HostDispatcher> = Arc::new(move |_, method, bytes| {
        assert_eq!(method, "host.log");
        events
            .send(serde_json::from_slice::<Value>(bytes).unwrap())
            .unwrap();
        Ok(br#"{"ok":true,"result":{}}"#.to_vec())
    });
    let bridge = oxyproxy_api::plugin::stream::StreamBridge::new(
        tokio::runtime::Handle::current(),
        callback,
    );
    let native =
        oxyproxy_api::plugin::NativePlugin::load("frontend-limit", &library, bridge.dispatcher())
            .unwrap();
    let adapter = oxyproxy_api::plugin::adapters::PluginAdapter::register(
        native,
        CancellationToken::new(),
        b"plugins: []",
    )
    .await
    .unwrap();
    *app.plugins.write().unwrap() = Arc::from([adapter.clone()]);
    let mut wire = server.wire().await;
    wire.send(b"POST /v1/chat/completions HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer incorrect\r\nContent-Length: 4\r\n\r\nnull").await;
    let response = wire.reply().await;
    assert_eq!(response.status, 401);
    assert!(response.closes());
    wire.eof().await;
    let event = observed.recv().await.unwrap();
    assert_eq!(event["event"], "frontend");
    assert_eq!(event["request"]["Body"], "bnVsbA==");
    let mut wire = server.wire().await;
    wire.send(b"POST /v1/chat/completions HTTP/1.1\r\nHost: local\r\nAuthorization: Bearer front-secret\r\nContent-Length: 4\r\n\r\nnull").await;
    let response = wire.reply().await;
    assert_eq!(response.status, 400);
    assert!(
        !response.closes(),
        "a fully consumed non-auth error remains reusable"
    );
    wire.send(b"GET /healthz HTTP/1.1\r\nHost: local\r\n\r\n")
        .await;
    assert_eq!(wire.reply().await.status, 200);
    *app.plugins.write().unwrap() = Arc::from([]);
    adapter.native.shutdown();
    server.finish().await;
    app.shutdown().await.unwrap();
}
