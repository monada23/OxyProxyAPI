use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{
        State,
        ws::{Message, WebSocketUpgrade},
    },
    routing::{get, post},
};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, coordinator::Coordinator},
    http::public::{realtime::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    providers::{ProviderExecutor, codex::CodexProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, realtime::ClientSecrets},
    scheduler::{Scheduler, SchedulerConfig},
    transport::{
        ConnectionPool, ProxyConfig, Transport, TransportProfile, TransportRequest,
        WebSocketUpgrade as Upgraded,
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};
use tokio::sync::{Semaphore, mpsc};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

struct Publisher(mpsc::UnboundedSender<oxyproxy_api::plugin::services::UsageRecord>);
impl oxyproxy_api::core::usage_publication::UsagePublisher for Publisher {
    fn publish<'a>(
        &'a self,
        record: oxyproxy_api::plugin::services::UsageRecord,
        _: CancellationToken,
    ) -> oxyproxy_api::core::usage_publication::PublishFuture<'a> {
        Box::pin(async move {
            self.0.send(record).unwrap();
        })
    }
}
struct Server {
    url: String,
    cancel: CancellationToken,
    task: tokio::task::JoinHandle<()>,
}
impl Server {
    async fn start(router: Router) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let cancel = CancellationToken::new();
        let stop = cancel.clone();
        let task = tokio::spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await
                .unwrap();
        });
        Self { url, cancel, task }
    }
    async fn close(self) {
        self.cancel.cancel();
        self.task.await.unwrap();
    }
}
#[derive(Clone)]
struct Upstream {
    events: mpsc::UnboundedSender<Value>,
    completion: Arc<Semaphore>,
    credential_id: &'static str,
    authorization: &'static str,
    handshake_status: Arc<RwLock<Option<StatusCode>>>,
}
async fn upstream_socket(
    State(state): State<Upstream>,
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> axum::response::Response {
    assert_eq!(headers["authorization"], state.authorization);
    if let Some(status) = *state.handshake_status.read().unwrap() {
        let mut response = axum::response::Response::new(Body::from("upstream handshake detail"));
        *response.status_mut() = status;
        for (name, value) in [
            ("content-type", "text/plain"),
            ("retry-after", "7"),
            ("x-request-id", "upstream-request-1"),
            ("x-request-id", "upstream-request-2"),
            ("openai-request-id", "openai-request"),
            ("x-upstream-secret", "upstream-only"),
            ("set-cookie", "upstream-only=true"),
        ] {
            response.headers_mut().append(name, value.parse().unwrap());
        }
        return response;
    }
    upgrade.protocols(["realtime"]).on_upgrade(move |mut socket| async move {
        socket.send(Message::Text(json!({"type":"session.created","path":uri.path(),"credential_id":state.credential_id}).to_string().into())).await.unwrap();
        let mut sequence = 0;
        while let Some(Ok(message)) = socket.next().await {
            match message {
                Message::Text(text) => {
                    let value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
                    state.events.send(value.clone()).unwrap();
                    if value["type"] == "response.create" {
                        sequence += 1; let id = format!("r{sequence}");
                        socket.send(Message::Text(json!({"type":"response.created","response":{"id":id}}).to_string().into())).await.unwrap();
                        if value["stall"] != true {
                            if value["wait_for_completion"] == true { state.completion.acquire().await.unwrap().forget(); }
                            let input = value["input_tokens"].as_u64().unwrap_or(120);
                            socket.send(Message::Text(json!({"type":"response.done","response":{"id":id,"status":"completed","usage":{"input_tokens":input,"input_tokens_details":{"cached_tokens":20},"output_tokens":40,"total_tokens":input+40}}}).to_string().into())).await.unwrap();
                        }
                    } else if value.is_null() {
                        socket.send(Message::Text(json!({"type":"error","error":{"code":"invalid_json","message":"Invalid JSON"}}).to_string().into())).await.unwrap();
                    }
                },
                Message::Binary(bytes) => { state.events.send(json!({"binary":bytes.len()})).unwrap(); if socket.send(Message::Binary(bytes)).await.is_err(){break;} },
                Message::Close(_) => break,
                _ => {}
            }
        }
    })
}
async fn bootstrap(
    State(state): State<Upstream>,
    headers: HeaderMap,
    body: Bytes,
) -> axum::response::Response {
    assert_eq!(headers["authorization"], "Bearer local-oauth");
    let value: Value = serde_json::from_slice(&body).unwrap();
    state.events.send(value).unwrap();
    let mut response = axum::response::Response::new(Body::from("v=0\r\ns=answer\r\n"));
    *response.status_mut() = StatusCode::CREATED;
    response
        .headers_mut()
        .insert("location", "/v1/live/rtc_local".parse().unwrap());
    response
        .headers_mut()
        .insert("content-type", "application/sdp".parse().unwrap());
    response
}
async fn hangup(State(state): State<Upstream>, body: Bytes) -> StatusCode {
    state
        .events
        .send(json!({"hangup":String::from_utf8_lossy(&body)}))
        .unwrap();
    StatusCode::OK
}
struct Fixture {
    directory: tempfile::TempDir,
    public: Arc<PublicState>,
    app: Router,
    upstream: Server,
    events: mpsc::UnboundedReceiver<Value>,
    completion: Arc<Semaphore>,
    handshake_status: Arc<RwLock<Option<StatusCode>>>,
}
impl Fixture {
    async fn new() -> Self {
        let (events, receiver) = mpsc::unbounded_channel();
        let completion = Arc::new(Semaphore::new(0));
        let handshake_status = Arc::new(RwLock::new(None));
        let upstream = Server::start(
            Router::new()
                .route("/realtime", get(upstream_socket))
                .route("/live/{id}", get(upstream_socket))
                .route("/realtime/calls", post(bootstrap))
                .route("/realtime/calls/{id}", get(upstream_socket))
                .route("/realtime/calls/{id}/hangup", post(hangup))
                .with_state(Upstream {
                    events,
                    completion: completion.clone(),
                    credential_id: "c1",
                    authorization: "Bearer local-oauth",
                    handshake_status: handshake_status.clone(),
                }),
        )
        .await;
        let directory = tempfile::tempdir().unwrap();
        let config = Arc::new(
            Config::parse_yaml(b"port: 0\napi-keys: [downstream-a, downstream-b]\n").unwrap(),
        );
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
        let credential = Arc::new(CredentialSnapshot {
            id: "c1".into(),
            provider: "codex".into(),
            status: "active".into(),
            models: vec![Arc::from("gpt-live-1-codex")].into(),
            capacity: 1,
            attributes: BTreeMap::from([("base_url".into(), upstream.url.clone())]),
            metadata: BTreeMap::from([("access_token".into(), json!("local-oauth"))]),
            ..Default::default()
        });
        scheduler.register(credential).unwrap();
        let registry = Arc::new(ModelRegistry::default());
        registry.register(
            "c1".into(),
            "codex".into(),
            vec![Arc::new(ModelInfo {
                id: "gpt-live-1-codex".into(),
                ..Default::default()
            })]
            .into(),
        );
        let coordinator = Arc::new(Coordinator::new(
            config.clone(),
            scheduler,
            registry,
            Arc::new(RuntimeTasks::default()),
        ));
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        coordinator.register_executor(
            "codex".into(),
            Arc::new(ProviderExecutor::Codex(CodexProvider::new(
                Arc::new(Transport::new(Default::default()).unwrap()),
                None,
                None,
                Arc::new(json!({})),
                catalogs.clone(),
                None,
            ))),
        );
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: false,
            commercial_mode: false,
            error_logs_max_files: 1,
            logs_max_total_size_mb: 0,
            directory: directory.path().join("logs"),
            version: "test".into(),
        }));
        coordinator.set_logger(logger.clone());
        let public = Arc::new(PublicState {
            coordinator,
            logger,
            config: Arc::new(RwLock::new(config)),
            catalogs,
            home: None,
            plugins: Arc::new(RwLock::new(Arc::from([]))),
        });
        let app = routes(public.clone());
        Self {
            directory,
            public,
            app,
            upstream,
            events: receiver,
            completion,
            handshake_status,
        }
    }
    async fn request(&self, path: &str, key: &str, body: Value) -> (StatusCode, HeaderMap, Value) {
        let response = self
            .app
            .clone()
            .oneshot(
                Request::post(path)
                    .header("authorization", format!("Bearer {key}"))
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), 16 << 20).await.unwrap();
        (
            status,
            headers,
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| json!({"raw":String::from_utf8_lossy(&bytes)})),
        )
    }
    async fn close(self) {
        self.public.coordinator.tasks.shutdown().await.unwrap();
        self.upstream.close().await;
        drop(self.directory);
    }
}
async fn connect(url: &str, key: &str) -> Upgraded {
    connect_headers(url, key, HeaderMap::new()).await
}
async fn connect_headers(url: &str, key: &str, mut headers: HeaderMap) -> Upgraded {
    headers.insert("authorization", format!("Bearer {key}").parse().unwrap());
    headers.insert("sec-websocket-protocol", "realtime".parse().unwrap());
    Transport::new(Default::default())
        .unwrap()
        .websocket(
            TransportRequest {
                method: http::Method::GET,
                uri: url.replacen("http:", "ws:", 1).parse().unwrap(),
                headers,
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
}
async fn next(socket: &mut wreq::ws::WebSocket) -> Value {
    let message = socket.next().await.unwrap().unwrap();
    serde_json::from_slice(&message.into_data()).unwrap()
}
#[tokio::test]
async fn native_websocket_protocol_binary_turn_usage_and_retained_capacity() {
    let mut fixture = Fixture::new().await;
    let (published, publications) = mpsc::unbounded_channel();
    fixture
        .public
        .coordinator
        .set_usage_publisher(Some(Arc::new(Publisher(published))));
    let (status, _, session) = fixture
        .request(
            "/v1/realtime/sessions",
            "downstream-a",
            json!({
                "model":"gpt-realtime", "voice":"alloy", "instructions":"Keep this instruction",
                "id":"client-id", "object":"client-object", "expires_at":1,
                "client_secret":{"value":"client-metadata"}
            }),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(session["model"], "gpt-realtime");
    assert_eq!(session["voice"], "alloy");
    assert!(session["id"].as_str().unwrap().starts_with("sess_"));
    assert_eq!(session["object"], "realtime.session");
    assert!(session["expires_at"].as_i64().unwrap() > chrono::Utc::now().timestamp());
    let token = session["client_secret"]["value"].as_str().unwrap();
    assert!(token.starts_with("ek_"));
    let server = Server::start(fixture.app.clone()).await;
    let Upgraded::Connected { mut socket, .. } = connect(
        &format!("{}/v1/realtime?model=gpt-realtime", server.url),
        token,
    )
    .await
    else {
        panic!("websocket rejected")
    };
    assert_eq!(socket.protocol().unwrap(), "realtime");
    assert_eq!(next(&mut socket).await["type"], "session.created");
    assert_eq!(
        fixture.events.recv().await.unwrap(),
        json!({"type":"session.update","session":{"type":"realtime","voice":"alloy","instructions":"Keep this instruction"}})
    );
    assert_eq!(fixture.public.coordinator.in_flight_snapshot().0, 0);
    for _ in 0..2 {
        socket
            .send(wreq::ws::message::Message::text(
                r#"{"type":"response.create"}"#,
            ))
            .await
            .unwrap();
        assert_eq!(next(&mut socket).await["type"], "response.created");
        assert_eq!(next(&mut socket).await["type"], "response.done");
    }
    assert_eq!(publications.len(), 0);
    socket
        .send(wreq::ws::message::Message::Binary(Bytes::from_static(&[
            0, 1, 255,
        ])))
        .await
        .unwrap();
    assert_eq!(
        socket.next().await.unwrap().unwrap().into_data(),
        Bytes::from_static(&[0, 1, 255])
    );
    socket
        .send(wreq::ws::message::Message::text("invalid json"))
        .await
        .unwrap();
    assert_eq!(next(&mut socket).await["error"]["code"], "invalid_json");
    let (status, _, _) = fixture
        .request("/v1/realtime/calls", "downstream-b", json!({"sdp":"v=0"}))
        .await;
    assert!(!status.is_success());

    socket
        .send(wreq::ws::message::Message::Close(None))
        .await
        .unwrap();
    drop(socket);
    server.close().await;
    assert_eq!(
        fixture.events.recv().await.unwrap()["type"],
        "response.create"
    );
    fixture.close().await;
}

#[tokio::test]
async fn retained_realtime_config_reload_preserves_started_turn_and_caller() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut fixture = Fixture::new().await;
        let server = Server::start(fixture.app.clone()).await;
        let url = format!("{}/v1/realtime?model=gpt-realtime", server.url);
        let Upgraded::Connected { mut socket, .. } = connect(&url, "downstream-a").await else {
            panic!("websocket rejected")
        };
        assert_eq!(next(&mut socket).await["credential_id"], "c1");
        let first = json!({"type":"response.create","wait_for_completion":true});
        socket
            .send(wreq::ws::message::Message::text(first.to_string()))
            .await
            .unwrap();
        assert_eq!(next(&mut socket).await["type"], "response.created");
        assert_eq!(fixture.events.recv().await.unwrap(), first);
        let config = Arc::new(Config::parse_yaml(b"port: 0\napi-keys: [downstream-b]\n").unwrap());
        *fixture.public.config.write().unwrap() = config.clone();
        fixture.public.coordinator.set_config(config);
        fixture.completion.add_permits(1);
        assert_eq!(next(&mut socket).await["type"], "response.done");
        socket
            .send(wreq::ws::message::Message::text(
                r#"{"type":"response.create"}"#,
            ))
            .await
            .unwrap();
        assert_eq!(next(&mut socket).await["type"], "response.created");
        assert_eq!(next(&mut socket).await["type"], "response.done");
        assert_eq!(
            fixture.events.recv().await.unwrap()["type"],
            "response.create"
        );
        let Upgraded::Rejected(response) = connect(&url, "downstream-a").await else {
            panic!("removed config key opened a new socket")
        };
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
        socket
            .send(wreq::ws::message::Message::Close(None))
            .await
            .unwrap();
        drop(socket);
        server.close().await;
        fixture.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn sdp_call_owner_secret_scope_sideband_and_hangup() {
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/public_realtime/oracle.json")).unwrap();
    let call = oracle["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["path"] == "/v1/realtime/calls")
        .unwrap();
    for (create_path, ephemeral, sideband_path) in [
        ("/v1/live", false, "/v1/live/rtc_local"),
        ("/v1/realtime", true, "/v1/live/rtc_local"),
        ("/v1/realtime", false, "/v1/realtime/calls/rtc_local"),
        ("/v1/realtime/calls", true, "/v1/realtime/calls/rtc_local"),
        ("/v1/live", false, "/v1/realtime/calls/rtc_local"),
    ] {
        let mut fixture = Fixture::new().await;
        let (status,headers,secret)=fixture.request("/v1/realtime/client_secrets","downstream-a",json!({"session":{"model":"gpt-realtime","voice":"alloy"},"expires_after":{"anchor":"created_at","seconds":10}})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers["cache-control"], "no-store");
        assert_eq!(secret["session"]["model"], "gpt-realtime");
        let token = secret["value"].as_str().unwrap();
        let (status, _, value) = fixture.request("/v1/live", token, json!({})).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(value["error"].is_string());
        let server = Server::start(fixture.app.clone()).await;
        let Upgraded::Rejected(response) =
            connect(&format!("{}/v1/live/rtc_local", server.url), token).await
        else {
            panic!("live accepted an ephemeral secret")
        };
        assert_eq!(response.status, StatusCode::UNAUTHORIZED);
        for id in ["invalid.id", "%2F"] {
            let Upgraded::Rejected(response) =
                connect(&format!("{}/v1/live/{id}", server.url), "downstream-a").await
            else {
                panic!("invalid live call ID accepted")
            };
            assert_eq!(response.status, StatusCode::BAD_REQUEST);
        }
        let request = Request::get("/v1/live/rtc_local")
            .header("authorization", "Bearer downstream-a")
            .body(Body::empty())
            .unwrap();
        let response = fixture.app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::UPGRADE_REQUIRED);
        assert_eq!(response.headers()["upgrade"], "websocket");
        let key = if ephemeral { token } else { "downstream-a" };
        let body = if ephemeral {
            json!({"sdp":"v=0\r\ns=real-offer\r\n","model":"unauthorized-root","session":{"model":"wrong"}})
        } else {
            serde_json::from_str(call["body"].as_str().unwrap()).unwrap()
        };
        let (status, headers, answer) = fixture.request(create_path, key, body).await;
        assert_eq!(status.as_u16(), call["status"].as_u64().unwrap() as u16);
        assert_eq!(answer, call["response"]);
        assert_eq!(
            headers["location"],
            if create_path == "/v1/live" {
                "/v1/live/rtc_local"
            } else {
                "/v1/realtime/calls/rtc_local"
            }
        );
        let mut expected_payload = call["upstream_payload"].clone();
        if ephemeral {
            expected_payload["model"] = json!("unauthorized-root");
            let secret_case = oracle["cases"]
                .as_array()
                .unwrap()
                .iter()
                .find(|case| {
                    case["path"] == "/v1/realtime/client_secrets"
                        && case["response"]["session"]["voice"] == "alloy"
                })
                .unwrap();
            expected_payload["session"]["type"] =
                secret_case["response"]["session"]["type"].clone();
        }
        assert_eq!(fixture.events.recv().await.unwrap(), expected_payload);
        let (status, _, value) = fixture
            .request(
                "/v1/realtime/calls/rtc_local/hangup",
                "downstream-b",
                json!({}),
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(value["error"]["code"], "realtime_call_scope_mismatch");
        let Upgraded::Rejected(response) =
            connect(&format!("{}{sideband_path}", server.url), "downstream-b").await
        else {
            panic!("foreign owner joined call")
        };
        assert_eq!(response.status, StatusCode::FORBIDDEN);
        if !ephemeral {
            let Upgraded::Rejected(response) = connect(
                &format!("{}/v1/realtime/calls/rtc_local", server.url),
                token,
            )
            .await
            else {
                panic!("unbound secret joined live call")
            };
            assert_eq!(response.status, StatusCode::FORBIDDEN);
        }
        let sideband_key = if sideband_path.starts_with("/v1/live/") {
            "downstream-a"
        } else {
            key
        };
        let connect_path = if create_path == "/v1/live" && sideband_path.starts_with("/v1/live/") {
            "/v1/live/%20rtc_local%20"
        } else {
            sideband_path
        };
        let Upgraded::Connected { mut socket, .. } =
            connect(&format!("{}{connect_path}", server.url), sideband_key).await
        else {
            panic!("sideband rejected")
        };
        let created = next(&mut socket).await;
        assert_eq!(created["type"], "session.created");
        assert_eq!(created["path"], sideband_path.trim_start_matches("/v1"));
        let busy_path = if sideband_path.starts_with("/v1/live/") {
            "/v1/realtime/calls/rtc_local"
        } else {
            "/v1/live/rtc_local"
        };
        let Upgraded::Rejected(response) =
            connect(&format!("{}{busy_path}", server.url), "downstream-a").await
        else {
            panic!("alias bypassed active sideband claim")
        };
        assert_eq!(response.status, StatusCode::CONFLICT);
        socket
            .send(wreq::ws::message::Message::text(
                r#"{"type":"response.create"}"#,
            ))
            .await
            .unwrap();
        assert_eq!(next(&mut socket).await["type"], "response.created");
        assert_eq!(next(&mut socket).await["type"], "response.done");

        let (status, _, _) = fixture
            .request(
                "/v1/realtime/calls/rtc_local/hangup",
                "downstream-a",
                json!({"reason":"finished"}),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert!(socket.next().await.is_none_or(
            |value| value.is_err() || matches!(value, Ok(wreq::ws::message::Message::Close(_)))
        ));
        drop(socket);
        for path in ["/v1/live/rtc_local", "/v1/realtime/calls/rtc_local"] {
            let Upgraded::Rejected(response) =
                connect(&format!("{}{path}", server.url), "downstream-a").await
            else {
                panic!("hangup retained an alias")
            };
            assert_eq!(response.status, StatusCode::NOT_FOUND);
        }
        server.close().await;
        fixture.close().await;
    }
}

#[tokio::test]
async fn http_call_model_precedence_reaches_upstream() {
    for (body, expected) in [
        (
            json!({"sdp":"v=0", "model":"unavailable-root", "session":{"model":" gpt-realtime "}}),
            json!({"sdp":"v=0", "model":"unavailable-root", "session":{"model":"gpt-live-1-codex"}}),
        ),
        (
            json!({"sdp":"v=0", "model":"gpt-realtime", "session":{"model":" \t"}}),
            json!({"sdp":"v=0", "model":"gpt-realtime", "session":{"model":"gpt-live-1-codex"}}),
        ),
        (
            json!({"sdp":"v=0", "model":" gpt-realtime "}),
            json!({"sdp":"v=0", "model":"gpt-live-1-codex"}),
        ),
        (json!({"sdp":"v=0"}), json!({"sdp":"v=0"})),
    ] {
        let mut fixture = Fixture::new().await;
        let (status, headers, _) = fixture
            .request("/v1/realtime/calls", "downstream-a", body)
            .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(headers["location"], "/v1/realtime/calls/rtc_local");
        assert_eq!(fixture.events.recv().await.unwrap(), expected);
        fixture.close().await;
    }
}

#[tokio::test]
async fn websocket_handshake_status_headers_and_recovery_follow_direct_or_sideband_contract() {
    for upstream_status in [
        StatusCode::NOT_FOUND,
        StatusCode::NOT_IMPLEMENTED,
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::UNAUTHORIZED,
    ] {
        for path in [
            "/v1/realtime",
            "/v1/realtime/calls/rtc_local",
            "/v1/live/rtc_local",
            "/v1/realtime?call_id=rtc_local",
        ] {
            let mut fixture = Fixture::new().await;
            let sideband = path != "/v1/realtime";
            if sideband {
                let (status, _, _) = fixture
                    .request("/v1/realtime/calls", "downstream-a", json!({"sdp":"v=0"}))
                    .await;
                assert_eq!(status, StatusCode::CREATED);
                assert_eq!(fixture.events.recv().await.unwrap(), json!({"sdp":"v=0"}));
            }
            *fixture.handshake_status.write().unwrap() = Some(upstream_status);
            let server = Server::start(fixture.app.clone()).await;
            let Upgraded::Rejected(response) =
                connect(&format!("{}{path}", server.url), "downstream-a").await
            else {
                panic!("upstream rejection became a successful handshake: {path}");
            };
            let expected_status = if !sideband && upstream_status == StatusCode::NOT_FOUND {
                StatusCode::NOT_IMPLEMENTED
            } else {
                upstream_status
            };
            assert_eq!(response.status, expected_status, "{path}");
            assert_eq!(response.headers["retry-after"], "7");
            assert_eq!(
                response
                    .headers
                    .get_all("x-request-id")
                    .iter()
                    .map(|value| value.to_str().unwrap())
                    .collect::<Vec<_>>(),
                ["upstream-request-1", "upstream-request-2"]
            );
            assert_eq!(response.headers["openai-request-id"], "openai-request");
            assert!(!response.headers.contains_key("x-upstream-secret"));
            assert!(!response.headers.contains_key("set-cookie"));
            let bytes = to_bytes(response.body, 64 << 10).await.unwrap();
            if upstream_status == StatusCode::UNAUTHORIZED {
                assert_eq!(response.headers["content-type"], "text/plain");
                assert_eq!(bytes, "upstream handshake detail");
            } else {
                assert_eq!(
                    response.headers["content-type"]
                        .to_str()
                        .unwrap()
                        .split(';')
                        .next()
                        .unwrap(),
                    "application/json"
                );
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                if sideband && path.starts_with("/v1/live/") {
                    assert_eq!(
                        body,
                        json!({"error":"Codex live sideband upstream unavailable"})
                    );
                } else if sideband {
                    assert_eq!(
                        body["error"]["message"],
                        "Codex live sideband upstream unavailable"
                    );
                    assert_eq!(body["error"]["code"], "realtime_request_failed");
                } else {
                    assert_eq!(
                        body["error"]["code"],
                        if expected_status == StatusCode::NOT_IMPLEMENTED {
                            "realtime_capability_not_supported"
                        } else {
                            "realtime_websocket_upstream_unavailable"
                        }
                    );
                }
            }
            *fixture.handshake_status.write().unwrap() = None;
            let Upgraded::Connected { mut socket, .. } =
                connect(&format!("{}{path}", server.url), "downstream-a").await
            else {
                panic!("rejected handshake retained the call claim or credential capacity: {path}");
            };
            assert_eq!(next(&mut socket).await["type"], "session.created");
            socket
                .send(wreq::ws::message::Message::text(
                    r#"{"type":"response.create"}"#,
                ))
                .await
                .unwrap();
            assert_eq!(next(&mut socket).await["type"], "response.created");
            assert_eq!(next(&mut socket).await["type"], "response.done");
            socket
                .send(wreq::ws::message::Message::Close(None))
                .await
                .unwrap();
            drop(socket);
            server.close().await;
            fixture.close().await;
        }
    }
}

#[tokio::test]
async fn ephemeral_issuer_expiry_scope_and_source_capabilities() {
    let fixture = Fixture::new().await;
    let (_, _, secret) = fixture
        .request("/v1/realtime/client_secrets", "downstream-a", json!({}))
        .await;
    let server = Server::start(fixture.app.clone()).await;
    let token = secret["value"].as_str().unwrap();
    let Upgraded::Rejected(response) = connect(
        &format!("{}/v1/realtime?model=unrelated", server.url),
        token,
    )
    .await
    else {
        panic!("out-of-scope model accepted")
    };
    assert_eq!(response.status, StatusCode::FORBIDDEN);
    let config = Arc::new(Config::parse_yaml(b"port: 0\napi-keys: [downstream-b]\n").unwrap());
    *fixture.public.config.write().unwrap() = config.clone();
    fixture.public.coordinator.set_config(config);
    let Upgraded::Rejected(response) = connect(&format!("{}/v1/realtime", server.url), token).await
    else {
        panic!("removed issuer accepted")
    };
    assert_eq!(response.status, StatusCode::UNAUTHORIZED);
    for path in [
        "/v1/realtime/translations",
        "/v1/realtime/translations/client_secrets",
        "/v1/realtime/transcription_sessions",
        "/v1/realtime/calls/rtc_local/accept",
        "/v1/realtime/calls/rtc_local/reject",
        "/v1/realtime/calls/rtc_local/refer",
    ] {
        let (status, _, value) = fixture.request(path, "downstream-b", json!({})).await;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{path}");
        assert_eq!(value["error"]["code"], "realtime_capability_not_supported");
    }
    let secrets = ClientSecrets::default();
    let now = chrono::Utc::now();
    let (token, _) = secrets
        .create(
            json!({"type":"realtime"}),
            Some(std::time::Duration::from_secs(10)),
            "issuer".into(),
            "".into(),
            now,
        )
        .unwrap();
    assert!(
        secrets
            .authenticate(&token, now + chrono::Duration::seconds(9))
            .is_ok()
    );
    assert!(
        secrets
            .authenticate(&token, now + chrono::Duration::seconds(10))
            .is_err()
    );
    server.close().await;
    fixture.close().await;
}
#[tokio::test]
async fn accepted_cancellation_releases_retained_capacity() {
    let fixture = Fixture::new().await;
    let server = Server::start(fixture.app.clone()).await;
    let Upgraded::Connected { mut socket, .. } =
        connect(&format!("{}/v1/realtime", server.url), "downstream-a").await
    else {
        panic!("websocket rejected")
    };
    next(&mut socket).await;
    socket
        .send(wreq::ws::message::Message::text(
            r#"{"type":"response.create","stall":true}"#,
        ))
        .await
        .unwrap();
    assert_eq!(next(&mut socket).await["type"], "response.created");
    socket
        .send(wreq::ws::message::Message::Close(None))
        .await
        .unwrap();
    drop(socket);
    server.close().await;
    fixture.public.coordinator.tasks.join().await.unwrap();
    let lease = fixture
        .public
        .coordinator
        .scheduler
        .acquire(
            &oxyproxy_api::core::SelectionRequest {
                provider: "codex".into(),
                model: "gpt-live-1-codex".into(),
                ..Default::default()
            },
            std::time::Instant::now(),
        )
        .expect("cancelled connection must release its slot");
    drop(lease);
    fixture.close().await;
}

#[path = "fixtures/compat/public_realtime/peer.rs"]
mod peer;
#[tokio::test]
async fn http_sdp_real_ice_dtls_opus_and_data_channel_turn_usage() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        use webrtc::peer_connection::RTCSessionDescription;
        let fixture = Fixture::new().await;
        let desktop = Arc::new(tokio::sync::Mutex::new(peer::Endpoint::new(3001).await));
        let upstream = Arc::new(tokio::sync::Mutex::new(peer::Endpoint::new(3002).await));
        let endpoint = upstream.clone();
        let supplier = Server::start(Router::new().route("/realtime/calls", post(move |body: Bytes| {
            let endpoint = endpoint.clone();
            async move {
                let mut endpoint = endpoint.lock().await;
                let value: Value = serde_json::from_slice(&body).unwrap();
                endpoint.pc.set_remote_description(RTCSessionDescription::offer(value["sdp"].as_str().unwrap().into()).unwrap()).await.unwrap();
                let answer = endpoint.pc.create_answer(None).await.unwrap();
                endpoint.pc.set_local_description(answer).await.unwrap();
                let answer = endpoint.gathered().await;
                let mut response = axum::response::Response::new(Body::from(answer));
                *response.status_mut() = StatusCode::CREATED;
                response.headers_mut().insert("location", "/v1/realtime/calls/rtc_media".parse().unwrap());
                response.headers_mut().insert("content-type", "application/sdp".parse().unwrap());
                response
            }
        }))).await;
        let mut credential = (*fixture.public.coordinator.scheduler.credential("c1").unwrap()).clone();
        credential.attributes.insert("base_url".into(), supplier.url.clone());
        fixture.public.coordinator.scheduler.register(Arc::new(credential)).unwrap();
        let config = Arc::new(Config::parse_yaml(b"port: 0\napi-keys: [downstream-a, downstream-b]\ncodex:\n  live-media-relay:\n    enabled: true\n    max-sessions: 1\n").unwrap());
        *fixture.public.config.write().unwrap() = config.clone();
        fixture.public.coordinator.set_config(config);
        let mut desktop = desktop.lock().await;
        let channel = desktop.pc.create_data_channel("oai-events", None).await.unwrap();
        let offer = desktop.pc.create_offer(None).await.unwrap();
        desktop.pc.set_local_description(offer).await.unwrap();
        let offer = desktop.gathered().await;
        let response = fixture.app.clone().oneshot(Request::post("/v1/realtime/calls").header("authorization", "Bearer downstream-a").header("content-type", "application/json").body(Body::from(json!({"sdp":offer}).to_string())).unwrap()).await.unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
        let answer = String::from_utf8(to_bytes(response.into_body(),16<<20).await.unwrap().to_vec()).unwrap();
        desktop.pc.set_remote_description(RTCSessionDescription::answer(answer).unwrap()).await.unwrap();
        desktop.connected().await;
        let mut upstream = upstream.lock().await;
        upstream.connected().await;
        peer::opened(&channel).await;
        let upstream_channel = upstream.announced().await;
        peer::opened(&upstream_channel).await;
        channel.send_text(r#"{"type":"response.create"}"#).await.unwrap();
        assert_eq!(peer::message(&upstream_channel).await,r#"{"type":"response.create"}"#);
        upstream_channel.send_text(r#"{"type":"response.created","response":{"id":"media-turn"}}"#).await.unwrap();
        assert!(peer::message(&channel).await.contains("response.created"));
        upstream_channel.send_text(r#"{"type":"response.done","response":{"id":"media-turn","usage":{"input_tokens":120,"input_tokens_details":{"cached_tokens":20},"output_tokens":40,"total_tokens":160}}}"#).await.unwrap();
        assert!(peer::message(&channel).await.contains("response.done"));
        desktop.send_opus(b"\xf8\xff\xfe").await;
        assert_eq!(upstream.packets.recv().await.unwrap(),Bytes::from_static(b"\xf8\xff\xfe"));

        desktop.pc.close().await.unwrap(); upstream.pc.close().await.unwrap();
        drop(desktop); drop(upstream);
        fixture.public.coordinator.tasks.cancel.cancel();
        supplier.close().await;
        fixture.close().await;
    }).await.unwrap();
}

#[tokio::test]
async fn websocket_offered_subprotocol_can_be_declined_by_real_upstream() {
    let server = Server::start(Router::new().route(
        "/",
        get(|upgrade: WebSocketUpgrade| async move {
            upgrade.on_upgrade(|mut socket| async move {
                socket
                    .send(Message::Text("without-subprotocol".into()))
                    .await
                    .unwrap();
            })
        }),
    ))
    .await;
    let Upgraded::Connected { mut socket, .. } =
        connect(&format!("{}/", server.url), "downstream-a").await
    else {
        panic!("optional subprotocol rejected");
    };
    assert!(socket.protocol().is_none());
    assert_eq!(
        socket.next().await.unwrap().unwrap().into_data(),
        Bytes::from_static(b"without-subprotocol")
    );
    drop(socket);
    server.close().await;
}

#[path = "fixtures/compat/public_realtime/home.rs"]
mod home;

#[tokio::test]
async fn home_realtime_retains_one_grant_orders_usage_and_never_rebinds_after_fencing() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        for disconnect in [false, true] {
            let mut fixture = Fixture::new().await;
            let mut home = home::HomePeer::start(&mut fixture).await;
            let server = Server::start(fixture.app.clone()).await;
            let Upgraded::Connected { mut socket, .. } = connect(
                &format!("{}/v1/realtime?model=gpt-realtime", server.url),
                "downstream-a",
            )
            .await
            else {
                panic!("Home websocket rejected")
            };
            assert_eq!(next(&mut socket).await["type"], "session.created");
            let dispatch = home.dispatches.recv().await.unwrap();
            assert_eq!(dispatch["concurrency_protocol"], 1);
            assert_eq!(dispatch["headers"]["authorization"], "Bearer downstream-a");
            assert_eq!(dispatch["scheduler_context"]["entry_protocol"], "realtime");
            for input in [120, 121] {
                socket
                    .send(wreq::ws::message::Message::text(
                        json!({"type":"response.create","input_tokens":input}).to_string(),
                    ))
                    .await
                    .unwrap();
                assert_eq!(next(&mut socket).await["type"], "response.created");
                assert_eq!(next(&mut socket).await["type"], "response.done");
                assert_eq!(
                    fixture.public.coordinator.in_flight_snapshot().0,
                    0,
                    "Home executions must not enter local logical observation"
                );
                assert!(
                    home.releases.try_recv().is_err(),
                    "per-turn settlement must retain the connection grant"
                );
                assert_eq!(fixture.events.recv().await.unwrap()["input_tokens"], input);
            }
            assert_eq!(home.usage.try_recv().ok(), None);

            if disconnect {
                home.cancel.cancel();
                home.draining.recv().await.unwrap();
                assert!(!home.client.heartbeat_ok());
            } else {
                fixture
                    .public
                    .coordinator
                    .set_home(home.client.clone(), home.runtime.releases.clone());
            }
            socket
                .send(wreq::ws::message::Message::text(
                    r#"{"type":"response.create"}"#,
                ))
                .await
                .unwrap();
            if disconnect {
                let rejected = next(&mut socket).await;
                assert_eq!(rejected["type"], "error");
                assert_eq!(rejected["error"]["type"], "server_error");
            } else {
                assert_eq!(next(&mut socket).await["type"], "response.created");
                assert_eq!(next(&mut socket).await["type"], "response.done");
                assert_eq!(
                    fixture.events.recv().await.unwrap()["type"],
                    "response.create"
                );
            }
            drop(socket);
            server.close().await;
            assert_eq!(home.usage.try_recv().ok(), None);
            let released = home.releases.recv().await.unwrap();
            assert_eq!(
                (
                    released.credential_id.as_str(),
                    released.model.as_str(),
                    released.release_seq
                ),
                ("home-codex", "gpt-live-1-codex", 1)
            );
            assert!(
                fixture.events.try_recv().is_err(),
                "a fenced turn must not reach the retained or local upstream"
            );
            assert!(
                home.dispatches.try_recv().is_err(),
                "a fenced connection must not redispatch under new authority"
            );
            if disconnect {
                home.drained.notify_one();
            }
            assert!(home.releases.try_recv().is_err());
            home.close().await;
            fixture.close().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn home_responses_keep_selection_across_turns_and_safe_takeover_but_fence_replacement() {
    async fn next_unique_usage(home: &mut home::HomePeer, records: &mut Vec<Value>) -> Value {
        loop {
            let record = tokio::select! {
                biased;
                release = home.releases.recv() => panic!("selection released before socket close: {release:?}"),
                record = home.usage.recv() => record.unwrap(),
            };
            assert_eq!(record["executor_type"], "CodexWebsocketsExecutor");
            if let Some(previous) = records
                .iter()
                .find(|previous| previous["execution_id"] == record["execution_id"])
            {
                assert_eq!(previous, &record);
                continue;
            }
            records.push(record.clone());
            return record;
        }
    }
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
      for steering in [false, true] {
        let mut fixture = Fixture::new().await;
        let (turns, mut upstream_turns) = mpsc::unbounded_channel();
        let upstream = Server::start(Router::new().route("/responses", get(move |ws: WebSocketUpgrade| {
          let turns = turns.clone();
          async move { ws.on_upgrade(move |mut socket| async move {
                let mut sequence = 0;
                while let Some(Ok(Message::Text(text))) = socket.next().await {
                    let value: Value = serde_json::from_str(&text).unwrap();
                    if value["type"] == "response.interrupt" {
                        turns.send(value).unwrap();
                        socket.send(Message::Text(json!({"type":"response.completed","response":{"id":"home-turn-4","status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}}).to_string().into())).await.unwrap();
                        continue;
                    }
                    assert_eq!(value["type"], "response.create");
                    turns.send(value).unwrap();
                    sequence += 1;
                    let id = format!("home-turn-{sequence}");
                    for value in [
                        json!({"type":"response.created","response":{"id":id}}),
                        json!({"type":"response.completed","response":{"id":id,"status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}}),
                    ] {
                        socket.send(Message::Text(value.to_string().into())).await.unwrap();
                        if sequence == 4 { break; }
                    }
                }
            }) }
        }))).await;
        let old_upstream = std::mem::replace(&mut fixture.upstream, upstream);
        old_upstream.close().await;
        let mut home = home::HomePeer::start_application(&mut fixture, steering).await;
        let mut usage_records = Vec::new();
        let server = Server::start(oxyproxy_api::http::public::responses::http::routes(fixture.public.clone())).await;
        let Upgraded::Connected { mut socket, .. } = connect(
            &format!("{}/v1/responses", server.url), "downstream-a"
        ).await else { panic!("Home Responses websocket rejected") };
        for sequence in 1..=2 {
            socket.send(wreq::ws::message::Message::text(json!({
                "type":"response.create", "model":"gpt-live-1-codex", "input":[{"role":"user","content":"hello"}]
            }).to_string())).await.unwrap();
            let created = next(&mut socket).await;
            assert_eq!(created["type"], "response.created", "{created}");
            let completed = next(&mut socket).await;
            assert_eq!(completed["type"], "response.completed");
            assert_eq!(completed["response"]["id"], format!("home-turn-{sequence}"));
            let record = next_unique_usage(&mut home, &mut usage_records).await;
            assert_eq!(record["selection_id"], "realtime-home");
            assert_eq!(record["home_selection"]["reused"], sequence > 1);
            assert_eq!(record["api_key"], "downstream-a");
            assert_eq!(record["tokens"]["total_tokens"], 5);
            upstream_turns.recv().await.unwrap();
        }
        assert_eq!(home.dispatches.recv().await.unwrap()["model"], "gpt-live-1-codex");
        assert!(home.dispatches.try_recv().is_err(), "the second turn must reuse the selected grant");
        home.reconnect().await;
        socket.send(wreq::ws::message::Message::text(json!({
            "type":"response.create", "model":"gpt-live-1-codex", "input":[{"role":"user","content":"after takeover"}]
        }).to_string())).await.unwrap();
        assert_eq!(next(&mut socket).await["type"], "response.created");
        assert_eq!(next(&mut socket).await["response"]["id"], "home-turn-3");
        upstream_turns.recv().await.unwrap();
        let record = next_unique_usage(&mut home, &mut usage_records).await;
        assert_eq!(record["home_selection"]["reused"], true);
        assert_eq!(record["tokens"]["total_tokens"], 5);
        assert!(home.dispatches.try_recv().is_err());
        socket.send(wreq::ws::message::Message::text(json!({
            "type":"response.create", "model":"gpt-live-1-codex", "input":[{"role":"user","content":"interrupt after takeover"}]
        }).to_string())).await.unwrap();
        assert_eq!(next(&mut socket).await["response"]["id"], "home-turn-4");
        upstream_turns.recv().await.unwrap();
        home.reconnect().await;
        socket.send(wreq::ws::message::Message::text(r#"{"type":"response.interrupt","response_id":"home-turn-4"}"#)).await.unwrap();
        assert_eq!(upstream_turns.recv().await.unwrap()["type"], "response.interrupt");
        assert_eq!(next(&mut socket).await["type"], "response.completed");
        let record = next_unique_usage(&mut home, &mut usage_records).await;
        assert_eq!(record["home_selection"]["reused"], true);
        assert!(home.dispatches.try_recv().is_err(), "executor replacement must retain the socket and its grant");
        let (replacement_stop, replacement) = home.replace_publication(&fixture).await;
        socket.send(wreq::ws::message::Message::text(json!({
            "type":"response.create", "model":"gpt-live-1-codex", "input":[{"role":"user","content":"must be fenced"}]
        }).to_string())).await.unwrap();
        match socket.next().await {
            Some(Ok(message @ wreq::ws::message::Message::Text(_))) => {
                let rejected: Value = serde_json::from_slice(&message.into_data()).unwrap();
                assert_eq!(rejected["type"], "error", "{rejected}");
            }
            closed => assert!(!steering, "duplex replacement should report its fence: {closed:?}"),
        }
        assert!(home.dispatches.try_recv().is_err());
        drop(socket);
        server.close().await;
        let release = home.releases.recv().await.unwrap();
        assert_eq!(release.credential_id, "home-codex");
        assert_eq!(release.release_seq, 1);
        assert!(upstream_turns.try_recv().is_err(), "unsafe publication must not reach upstream");
        while let Ok(record) = home.usage.try_recv() {
            assert!(usage_records.contains(&record), "unexpected usage after fencing: {record:?}");
        }
        replacement_stop.cancel();
        replacement.await.unwrap().unwrap();
        home.close().await;
        fixture.close().await;
      }
    }).await.unwrap();
}

#[tokio::test]
async fn home_ended_idle_responses_socket_waits_for_release_ack_before_redispatch() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut fixture = Fixture::new().await;
        let disconnect = CancellationToken::new();
        let upstream_disconnect = disconnect.clone();
        let upstream = Server::start(Router::new().route("/responses", get(move |ws: WebSocketUpgrade| {
            let disconnect = upstream_disconnect.clone();
            async move { ws.on_upgrade(move |mut socket| async move {
                while let Some(Ok(Message::Text(_))) = socket.next().await {
                    for value in [
                        json!({"type":"response.created","response":{"id":"idle-turn"}}),
                        json!({"type":"response.completed","response":{"id":"idle-turn","status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}}),
                    ] {
                        socket.send(Message::Text(value.to_string().into())).await.unwrap();
                    }
                    if !disconnect.is_cancelled() {
                        disconnect.cancelled().await;
                        socket.send(Message::Close(None)).await.unwrap();
                        return;
                    }
                }
            }) }
        }))).await;
        let old_upstream = std::mem::replace(&mut fixture.upstream, upstream);
        old_upstream.close().await;
        let mut home = home::HomePeer::start_application(&mut fixture, false).await;
        let server = Server::start(oxyproxy_api::http::public::responses::http::routes(fixture.public.clone())).await;
        let Upgraded::Connected { mut socket, .. } = connect(&format!("{}/v1/responses", server.url), "downstream-a").await
        else { panic!("Home Responses websocket rejected") };
        let create = json!({"type":"response.create","model":"gpt-live-1-codex","input":[{"role":"user","content":"full context"}]}).to_string();
        socket.send(wreq::ws::message::Message::text(create.clone())).await.unwrap();
        assert_eq!(next(&mut socket).await["type"], "response.created");
        assert_eq!(next(&mut socket).await["type"], "response.completed");
        home.dispatches.recv().await.unwrap();
        home.usage.recv().await.unwrap();
        home.pause_release_acks();
        disconnect.cancel();
        assert_eq!(home.releases.recv().await.unwrap().release_seq, 1);
        socket.send(wreq::ws::message::Message::text(create)).await.unwrap();
        assert!(tokio::time::timeout(std::time::Duration::from_millis(50), home.dispatches.recv()).await.is_err(), "redispatch must wait for Home to acknowledge the ended grant");
        home.release_acks.add_permits(1);
        home.dispatches.recv().await.unwrap();
        assert_eq!(next(&mut socket).await["type"], "response.created");
        assert_eq!(next(&mut socket).await["type"], "response.completed");
        home.usage.recv().await.unwrap();
        home.release_acks.add_permits(1);
        drop(socket);
        server.close().await;
        assert_eq!(home.releases.recv().await.unwrap().release_seq, 2);
        home.close().await;
        fixture.close().await;
    }).await.unwrap();
}

#[tokio::test]
async fn nonsteering_home_queues_native_instruction_reuse_and_rejects_new_steering() {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut fixture = Fixture::new().await;
        let completion = Arc::new(Semaphore::new(0));
        let finish = completion.clone();
        let (turns, mut upstream_turns) = mpsc::unbounded_channel();
        let upstream = Server::start(Router::new().route("/responses", get(move |ws: WebSocketUpgrade| {
            let finish = finish.clone();
            let turns = turns.clone();
            async move { ws.on_upgrade(move |mut socket| async move {
                for sequence in 1..=2 {
                    let Some(Ok(Message::Text(text))) = socket.next().await else { panic!("continuation must reuse the same upstream socket") };
                    let value: Value = serde_json::from_str(&text).unwrap();
                    turns.send(value.clone()).unwrap();
                    let parent = value["previous_response_id"].as_str().unwrap_or("");
                    let id = format!("queued-{sequence}");
                    socket.send(Message::Text(json!({"type":"response.created","response":{"id":id,"previous_response_id":parent}}).to_string().into())).await.unwrap();
                    if sequence == 1 { finish.acquire().await.unwrap().forget(); }
                    socket.send(Message::Text(json!({"type":"response.completed","response":{"id":id,"previous_response_id":parent,"status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}}).to_string().into())).await.unwrap();
                }
                while let Some(Ok(message)) = socket.next().await { if matches!(message, Message::Close(_)) { break; } }
            }) }
        }))).await;
        let old = std::mem::replace(&mut fixture.upstream, upstream);
        old.close().await;
        let mut home = home::HomePeer::start_application(&mut fixture, false).await;
        let server = Server::start(oxyproxy_api::http::public::responses::http::routes(fixture.public.clone())).await;
        let Upgraded::Connected { mut socket, .. } = connect_headers(&format!("{}/v1/responses", server.url), "downstream-a", HeaderMap::from_iter([("session-id".parse().unwrap(), "queued-session".parse().unwrap())])).await else { panic!("websocket rejected") };
        socket.send(wreq::ws::message::Message::text(json!({"type":"response.create","model":"gpt-live-1-codex","instructions":"queued baseline","input":[],"client_metadata":{"cpa_session_instructions":"start"}}).to_string())).await.unwrap();
        assert_eq!(next(&mut socket).await["type"], "response.created");
        let first = upstream_turns.recv().await.unwrap();
        assert_eq!(first["input"][0]["content"][0]["text"], "queued baseline");
        fixture.public.coordinator.set_config(Arc::new(Config::parse_yaml(b"port: 0\nhome:\n  enabled: true\ncodex:\n  response-steering: true\n").unwrap()));
        socket.send(wreq::ws::message::Message::text(json!({"type":"response.create","previous_response_id":"queued-1","input":[{"role":"user","content":"continue"}],"client_metadata":{"cpa_session_instructions":"reuse"}}).to_string())).await.unwrap();
        socket.send(wreq::ws::message::Message::text(json!({"type":"response.steer","previous_response_id":"queued-1","input":[]}).to_string())).await.unwrap();
        let rejected = next(&mut socket).await;
        assert_eq!(rejected["type"], "error", "{rejected}");
        assert_eq!(rejected["status"], 409);
        completion.add_permits(1);
        assert_eq!(next(&mut socket).await["response"]["id"], "queued-1");
        assert_eq!(next(&mut socket).await["type"], "response.created");
        let completed = next(&mut socket).await;
        assert_eq!(completed["type"], "response.completed", "{completed}");
        assert_eq!(completed["response"]["id"], "queued-2");
        let second = upstream_turns.recv().await.unwrap();
        assert_eq!(second["previous_response_id"], "queued-1");
        assert_eq!(second["input"].as_array().unwrap().len(), 1);
        assert!(second["client_metadata"].get("cpa_session_instructions").is_none());
        home.dispatches.recv().await.unwrap();
        assert!(home.dispatches.try_recv().is_err());
        drop(socket);
        server.close().await;
        home.close().await;
        fixture.close().await;
    }).await.unwrap();
}

#[tokio::test]
async fn pinned_go_routes_secrets_and_actual_call_payload_match() {
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/public_realtime/oracle.json")).unwrap();
    assert_eq!(
        oracle["source_sha"],
        "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd"
    );
    for case in oracle["cases"].as_array().unwrap() {
        let mut fixture = Fixture::new().await;
        let request = Request::builder()
            .method(case["method"].as_str().unwrap())
            .uri(case["path"].as_str().unwrap())
            .header("authorization", "Bearer downstream-a")
            .header("content-type", "application/json")
            .body(Body::from(case["body"].as_str().unwrap().to_owned()))
            .unwrap();
        let response = fixture.app.clone().oneshot(request).await.unwrap();
        assert_eq!(
            response.status().as_u16(),
            case["status"].as_u64().unwrap() as u16,
            "{case}"
        );
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|value| value.to_str().ok())
                .unwrap_or(""),
            case["cache_control"].as_str().unwrap()
        );
        if let Some(location) = case["location"].as_str() {
            assert_eq!(
                response
                    .headers()
                    .get("location")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or(""),
                location.replace("call-123", "rtc_local")
            );
        }
        if let Some(upgrade) = case["upgrade"].as_str() {
            assert_eq!(
                response
                    .headers()
                    .get("upgrade")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or(""),
                upgrade
            );
        }
        let bytes = to_bytes(response.into_body(), 16 << 20).await.unwrap();
        let mut body: Value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| json!({"raw":String::from_utf8_lossy(&bytes)}));
        for pointer in ["", "/session", "/client_secret"] {
            if let Some(object) = body.pointer_mut(pointer).and_then(Value::as_object_mut) {
                if let Some(value) = object.get_mut("value") {
                    assert!(value.as_str().unwrap().starts_with("ek_"));
                    *value = json!("ek_<random>");
                }
                if let Some(value) = object.get_mut("expires_at") {
                    assert!(value.as_i64().unwrap() > chrono::Utc::now().timestamp());
                    *value = json!(0);
                }
                if let Some(value) = object.get_mut("id") {
                    *value = json!("sess_<random>");
                }
            }
        }
        assert_eq!(body, case["response"], "{case}");
        if let Some(payload) = case.get("upstream_payload") {
            assert_eq!(&fixture.events.recv().await.unwrap(), payload);
        }
        fixture.close().await;
    }
}
