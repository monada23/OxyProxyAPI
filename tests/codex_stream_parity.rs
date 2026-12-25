use axum::{
    Router,
    body::{Body, to_bytes},
    routing::post,
};
use bytes::Bytes;
use futures_util::SinkExt;
use http::{HeaderMap, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot,
        coordinator::Coordinator,
        usage_publication::{PublishFuture, UsagePublisher},
    },
    http::public::{inference::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    plugin::services::UsageRecord,
    providers::{ProviderExecutor, codex::CodexProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::{Scheduler, SchedulerConfig, Strategy},
    transport::Transport,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

struct Publisher(mpsc::UnboundedSender<UsageRecord>);
impl UsagePublisher for Publisher {
    fn publish<'a>(&'a self, record: UsageRecord, _: CancellationToken) -> PublishFuture<'a> {
        Box::pin(async move {
            self.0.send(record).unwrap();
        })
    }
}
struct Fixture {
    state: Arc<PublicState>,
    records: mpsc::UnboundedReceiver<UsageRecord>,
    calls: Arc<AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    async fn new(
        first: String,
        first_status: StatusCode,
        policy: Value,
        credentials: usize,
    ) -> Self {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let upstream = Router::new().route(
            "/responses",
            post(move |headers: HeaderMap, body: Bytes| {
                let first = first.clone();
                let calls = counted.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let request: Value = serde_json::from_slice(&body).unwrap();
                    if headers
                        .get("authorization")
                        .is_some_and(|h| h == "Bearer upstream-0")
                        && request["model"] == "gpt-5.4"
                    {
                        (
                            first_status,
                            [
                                ("content-type", "text/event-stream"),
                                ("x-attempt", "original"),
                            ],
                            first,
                        )
                    } else {
                        (
                            StatusCode::OK,
                            [
                                ("content-type", "text/event-stream"),
                                ("x-attempt", "retry"),
                            ],
                            success("response.completed", true),
                        )
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
        let config = Arc::new(Config::parse_yaml(b"api-keys: [client-secret]\nrequest-retry: 0\nstreaming:\n  bootstrap-retries: 1\n").unwrap());
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
            strategy: Strategy::FillFirst,
            ..Default::default()
        }));
        let registry = Arc::new(ModelRegistry::default());
        for index in 0..credentials {
            let id: Arc<str> = format!("codex-{index}").into();
            scheduler
                .register(Arc::new(CredentialSnapshot {
                    id: id.clone(),
                    provider: "codex".into(),
                    status: "active".into(),
                    capacity: 4,
                    proxy_url: "direct".into(),
                    models: Arc::from([Arc::from("gpt-5.4"), Arc::from("gpt-5.3")]),
                    attributes: BTreeMap::from([
                        ("api_key".into(), format!("upstream-{index}")),
                        ("base_url".into(), base.clone()),
                    ]),
                    ..Default::default()
                }))
                .unwrap();
            registry.register(
                id,
                "codex".into(),
                Arc::from([
                    Arc::new(ModelInfo {
                        id: "gpt-5.4".into(),
                        ..Default::default()
                    }),
                    Arc::new(ModelInfo {
                        id: "gpt-5.3".into(),
                        ..Default::default()
                    }),
                ]),
            );
        }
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
                Arc::new(policy),
                catalogs.clone(),
                None,
            ))),
        );
        let (send, records) = mpsc::unbounded_channel();
        coordinator.set_usage_publisher(Some(Arc::new(Publisher(send))));
        let directory = tempfile::tempdir().unwrap();
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: false,
            commercial_mode: true,
            error_logs_max_files: 0,
            logs_max_total_size_mb: 0,
            directory: directory.path().into(),
            version: "codex-stream-parity".into(),
        }));
        let state = Arc::new(PublicState {
            coordinator,
            logger,
            config: Arc::new(RwLock::new(config)),
            catalogs,
            home: None,
            plugins: Arc::new(RwLock::new(Arc::from([]))),
        });
        Self {
            state,
            records,
            calls,
            server,
            _directory: directory,
        }
    }
    async fn call(&self, path: &str, stream: bool, model: &str) -> (StatusCode, String) {
        let payload = if path == "/v1/responses" {
            json!({"model":model,"input":"hello","stream":stream})
        } else {
            json!({"model":model,"messages":[{"role":"user","content":"hello"}],"max_tokens":32,"stream":stream})
        };
        let response = routes(self.state.clone())
            .merge(oxyproxy_api::http::public::responses::http::routes(
                self.state.clone(),
            ))
            .oneshot(
                Request::post(path)
                    .header("authorization", "Bearer client-secret")
                    .header("content-type", "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 4 << 20).await.unwrap();
        self.state.coordinator.tasks.join().await.unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }
}
fn event(value: Value) -> String {
    format!("data: {value}\n\n")
}
fn success(kind: &str, trailing_separator: bool) -> String {
    let value = json!({"type":kind,"response":{"id":"resp-success","model":"served-model","status":"completed","output":[{"type":"message","id":"msg-1","role":"assistant","content":[{"type":"output_text","text":"hello"}]}],"usage":{"input_tokens":7,"output_tokens":4,"total_tokens":11}}});
    if trailing_separator {
        event(value)
    } else {
        format!("data: {value}")
    }
}
fn policy() -> Value {
    json!({"upstream":{"codex":{"stream-bootstrap-buffering":true,"stream-bootstrap-timeout":"5s"}}})
}

#[tokio::test]
async fn committed_delta_then_failed_is_protocol_error_and_failed_usage() {
    for path in ["/v1/chat/completions", "/v1/messages", "/v1/responses"] {
        let wire = event(
            json!({"type":"response.created","response":{"id":"r","model":"served-model"}}),
        ) + &event(
            json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"partial"}),
        ) + &event(
            json!({"type":"response.failed","response":{"id":"r","error":{"code":"server_error","message":"generation failed"},"usage":{"input_tokens":7,"output_tokens":2,"total_tokens":9}}}),
        );
        let mut fixture = Fixture::new(wire, StatusCode::OK, json!({}), 2).await;
        let (status, body) = fixture.call(path, true, "gpt-5.4").await;
        assert_eq!(status, StatusCode::OK, "{path}: {body}");
        assert!(
            body.contains("partial") && body.contains("generation failed"),
            "{path}: {body}"
        );
        assert_eq!(
            fixture.calls.load(Ordering::SeqCst),
            1,
            "committed work must not replay"
        );
        let record = fixture.records.try_recv().unwrap();
        assert!(record.failed);
        assert_eq!(record.detail["output_tokens"], 2);
        assert_eq!(record.response_model, "served-model");
    }
}

#[tokio::test]
async fn response_done_normalizes_before_translation_usage_and_unterminated_tail() {
    for stream in [false, true] {
        for separator in [false, true] {
            for path in ["/v1/chat/completions", "/v1/messages", "/v1/responses"] {
                let mut wire = success("response.done", separator);
                if stream {
                    wire = event(
                        json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"hello"}),
                    ) + &wire;
                }
                let upstream_size = wire.len().to_string();
                let mut fixture = Fixture::new(wire, StatusCode::OK, json!({}), 1).await;
                let (status, body) = fixture.call(path, stream, "gpt-5.4").await;
                assert_eq!(status, StatusCode::OK, "{body}");
                assert!(body.contains("hello"), "{path}: {body}");
                assert!(!body.contains("response.done"));
                if stream && path == "/v1/chat/completions" {
                    assert!(body.contains("finish_reason"));
                }
                if stream && path == "/v1/messages" {
                    assert!(body.contains("message_stop"));
                }
                let record = fixture.records.try_recv().unwrap();
                assert!(!record.failed);
                assert_eq!(record.detail["output_tokens"], 4);
                assert_eq!(
                    record.response_headers["Content-Type"],
                    ["text/event-stream"]
                );
                assert_eq!(record.response_headers["Content-Length"], [upstream_size]);
                assert_eq!(record.response_model, "served-model");
            }
        }
    }
}

#[tokio::test]
async fn truncated_eof_renders_public_error_after_buffered_tail() {
    for path in ["/v1/chat/completions", "/v1/messages"] {
        let wire = event(json!({"type":"response.created","response":{"id":"r"}}))
            + "data: {\"type\":\"response.output_text.delta\",\"delta\":\"tail\",\"output_index\":0,\"content_index\":0}";
        let mut fixture = Fixture::new(wire, StatusCode::OK, json!({}), 1).await;
        let (status, body) = fixture.call(path, true, "gpt-5.4").await;
        assert_eq!(status, StatusCode::OK);
        assert!(
            body.find("tail").unwrap() < body.find("before a terminal").unwrap(),
            "{body}"
        );
        assert!(fixture.records.try_recv().unwrap().failed);
    }
}

#[tokio::test]
async fn incomplete_rejection_requires_exact_numeric_zero_and_no_generated_content() {
    for (tokens, output, prefix, rejected) in [
        (json!(0), json!([]), String::new(), true),
        (json!(0.0), json!([]), String::new(), false),
        (Value::Null, json!([]), String::new(), false),
        (json!("0"), json!([]), String::new(), false),
        (
            json!(0),
            json!([{"type":"message","role":"assistant","content":[]}]),
            String::new(),
            false,
        ),
        (
            json!(0),
            json!([]),
            event(json!({"type":"response.output_text.delta","delta":"usable"})),
            false,
        ),
        (
            json!(0),
            json!([]),
            event(json!({"type":"response.output_text.delta","delta":"  "})),
            true,
        ),
    ] {
        let wire = prefix
            + &event(
                json!({"type":"response.incomplete","response":{"id":"r","status":"incomplete","output":output,"usage":{"input_tokens":1,"output_tokens":tokens}}}),
            );
        let fixture = Fixture::new(wire, StatusCode::OK, json!({}), 1).await;
        let (status, body) = fixture.call("/v1/responses", false, "gpt-5.4").await;
        assert_eq!(status == StatusCode::BAD_GATEWAY, rejected, "{body}");
        if rejected {
            assert!(body.contains("incomplete empty response"));
        }
    }
}

#[tokio::test]
async fn bootstrap_holds_approved_handshake_but_not_side_effects_or_exhausted_budgets() {
    let failure = event(
        json!({"type":"response.failed","response":{"error":{"code":"server_is_overloaded","message":"overloaded"}}}),
    );
    for (prefix, replay) in [
        (
            event(json!({"type":"response.created","response":{"id":"r"}}))
                + &event(json!({"type":"response.metadata","metadata":{}})),
            true,
        ),
        (
            event(
                json!({"type":"response.output_item.added","item":{"type":"web_search_call","status":"in_progress"}}),
            ),
            false,
        ),
        (
            event(json!({"type":"response.in_progress"})).repeat(25),
            false,
        ),
        (
            event(json!({"type":"response.in_progress","padding":"x".repeat(1 << 20)})),
            false,
        ),
        (
            "data: {\n".to_owned()
                + &"data: \n".repeat(49)
                + "data: \"type\":\"response.in_progress\"}\n\n",
            false,
        ),
    ] {
        let mut fixture = Fixture::new(prefix + &failure, StatusCode::OK, policy(), 2).await;
        let (status, body) = fixture.call("/v1/responses", true, "gpt-5.4").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            fixture.calls.load(Ordering::SeqCst),
            if replay { 2 } else { 1 },
            "{body}"
        );
        assert_eq!(body.contains("hello"), replay, "{body}");
        let first = fixture.records.try_recv().unwrap();
        assert_eq!(first.response_headers["X-Attempt"], ["original"]);
        if replay {
            let retry = fixture.records.try_recv().unwrap();
            assert_eq!(retry.response_headers["X-Attempt"], ["retry"]);
        }
    }
}

#[tokio::test]
async fn usage_limits_cool_only_effective_model_but_billing_cools_credential() {
    for (cooling, kind, other_available) in [
        (true, "usage_limit_reached", true),
        (false, "usage_limit_reached", false),
        (true, "insufficient_quota", false),
    ] {
        for terminal in [false, true] {
            let failure =
                json!({"error":{"type":kind,"message":"quota exhausted","resets_in_seconds":60}});
            let wire = if terminal {
                event(json!({"type":"response.failed","response":failure}))
            } else {
                failure.to_string()
            };
            let fixture = Fixture::new(
                wire,
                if terminal {
                    StatusCode::OK
                } else {
                    StatusCode::TOO_MANY_REQUESTS
                },
                json!({"upstream":{"codex":{"model-level-cooling":cooling}}}),
                1,
            )
            .await;
            let (status, _) = fixture.call("/v1/responses", false, "gpt-5.4").await;
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
            let (status, body) = fixture.call("/v1/responses", false, "gpt-5.3").await;
            assert_eq!(
                status == StatusCode::OK,
                other_available,
                "{kind} cooling={cooling}: {body}"
            );
            assert_eq!(
                fixture.calls.load(Ordering::SeqCst),
                if other_available { 2 } else { 1 }
            );
        }
    }
}

#[tokio::test]
async fn independent_websocket_reader_observes_done_failure_incomplete_and_closed_eof() {
    use axum::{
        extract::ws::{Message, WebSocketUpgrade},
        routing::get,
    };
    use http_body_util::BodyExt;
    use oxyproxy_api::core::{ExecutionObservation, RequestContext, ScopeSnapshot};
    use oxyproxy_api::providers::codex::request_from_value;
    for (terminal, rejected, delta) in [
        (
            Some(
                json!({"type":"response.done","response":{"id":"r","status":"completed","model":"served-model","output":[],"usage":{"input_tokens":2,"output_tokens":3}}}),
            ),
            false,
            true,
        ),
        (
            Some(
                json!({"type":"response.failed","response":{"id":"r","error":{"code":"server_error","message":"failed after delta"},"usage":{"input_tokens":2,"output_tokens":3}}}),
            ),
            true,
            true,
        ),
        (
            Some(
                json!({"type":"response.incomplete","response":{"id":"r","status":"incomplete","output":[],"usage":{"output_tokens":0}}}),
            ),
            false,
            true,
        ),
        (
            Some(
                json!({"type":"response.incomplete","response":{"id":"r","status":"incomplete","output":[],"usage":{"output_tokens":0}}}),
            ),
            true,
            false,
        ),
        (
            Some(
                json!({"type":"error","status":429,"error":{"message":"limited"},"headers":{"Retry-After":"19","X-Ratelimit-Remaining-Requests":0,"X-Codex-Turn-State":"private","Set-Cookie":"private"}}),
            ),
            true,
            true,
        ),
        (None, true, true),
    ] {
        let error_frame = terminal
            .as_ref()
            .is_some_and(|event| event["type"] == "error");
        let app = Router::new().route("/responses", get(move |ws: WebSocketUpgrade| {
            let terminal = terminal.clone();
            async move { ws.on_upgrade(move |mut socket| async move {
                socket.recv().await.unwrap().unwrap();
                for value in [
                    json!({"type":"response.created","response":{"id":"r","model":"served-model"}}),
                    json!({"type":"response.metadata","response_id":"r"}),
                ].into_iter().chain(delta.then(|| json!({"type":"response.output_text.delta","response_id":"r","delta":"partial"}))) {
                    socket.send(Message::Text(value.to_string().into())).await.unwrap();
                }
                if let Some(value) = terminal { socket.send(Message::Text(value.to_string().into())).await.unwrap(); }
                socket.close().await.unwrap();
            }) }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let provider = CodexProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let credential = Arc::new(CredentialSnapshot {
            id: "websocket-key".into(),
            provider: "codex".into(),
            credential_version: 1,
            proxy_url: "direct".into(),
            attributes: BTreeMap::from([
                ("base_url".into(), base),
                ("api_key".into(), "fixture".into()),
                ("websockets".into(), "true".into()),
            ]),
            ..Default::default()
        });
        let context = Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: "ws-stream-parity".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: ScopeSnapshot::default(),
            requested_model: "gpt-5.4".into(),
            route: "/v1/responses".into(),
            source_format: "openai-response".into(),
            target_format: "codex-websocket".into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: Some("ws-stream-parity".into()),
            translation_hooks: None,
            caller_scope: "caller".into(),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
        });
        let request = request_from_value(
            "gpt-5.4",
            Bytes::from_static(br#"{"input":"hello"}"#),
            "openai-response".into(),
            "openai-response".into(),
            true,
        );
        let mut prepared = provider
            .prepare(
                request,
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let observation = ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        let response = provider
            .execute(prepared, credential, context, CancellationToken::new())
            .await
            .unwrap();
        let body = response.body.collect().await;
        assert_eq!(body.is_err(), rejected);
        if let Ok(body) = body {
            let text = String::from_utf8_lossy(&body.to_bytes()).into_owned();
            assert!(text.contains("response.completed") || text.contains("response.incomplete"));
        }
        let usage = observation.take();
        assert_eq!(usage.failed, rejected);
        if error_frame {
            assert_eq!(usage.response_headers["retry-after"], "19");
            assert_eq!(
                usage.response_headers["x-ratelimit-remaining-requests"],
                "0"
            );
            assert!(!usage.response_headers.contains_key("x-codex-turn-state"));
            assert!(!usage.response_headers.contains_key("set-cookie"));
        }
        assert!(usage.first_byte.is_some() && usage.first_token_event.is_some());
        assert_eq!(
            usage.primary_detail.as_ref().unwrap()["response_model"],
            "served-model"
        );
        if !rejected {
            assert!(usage.terminal);
        }
        server.abort();
    }
}

#[tokio::test]
async fn duplex_failed_turn_settles_classified_quota_usage_and_scheduler_cooling() {
    use axum::{
        extract::ws::{Message, WebSocketUpgrade},
        routing::get,
    };
    use http_body_util::BodyExt;
    use oxyproxy_api::core::{RequestContext, ScopeSnapshot, SelectionRequest};
    use oxyproxy_api::providers::codex::request_from_value;
    for (kind, other_available) in [("usage_limit_reached", true), ("insufficient_quota", false)] {
        let upstream = Router::new().route("/responses", get(move |ws: WebSocketUpgrade| async move {
            let mut response = ws.on_upgrade(move |mut socket| async move {
                socket.recv().await.unwrap().unwrap();
                for value in [
                    json!({"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":81,"window_minutes":300,"reset_after_seconds":30}},"metered_limit_name":"spark"}),
                    json!({"type":"response.created","response":{"id":"r","model":"served-model"}}),
                    json!({"type":"codex.rate_limits","credits":{"has_credits":false,"balance":"0"},"additional_rate_limits":{"GPT-5.3-Codex-Spark":{"allowed":true}}}),
                    json!({"type":"response.output_text.delta","response_id":"r","delta":"partial"}),
                    json!({"type":"response.failed","response":{"id":"r","error":{"type":kind,"message":"quota exhausted","resets_in_seconds":60},"usage":{"input_tokens":7,"output_tokens":3,"total_tokens":10}}}),
                ] { socket.send(Message::Text(value.to_string().into())).await.unwrap(); }
                socket.close().await.unwrap();
            });
            response.headers_mut().insert("x-request-id", "handshake".parse().unwrap());
            response.headers_mut().insert("x-codex-primary-used-percent", "2".parse().unwrap());
            response
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
        let mut fixture = Fixture::new(success("response.completed", true), StatusCode::OK,
            json!({"codex":{"response-steering":true},"upstream":{"codex":{"model-level-cooling":true}}}), 1).await;
        fixture.state.coordinator.set_config(Arc::new(
            Config::parse_yaml(b"request-retry: 0\ncodex:\n  response-steering: true\n  model-level-cooling: true\n").unwrap(),
        ));
        fixture
            .state
            .coordinator
            .scheduler
            .replace(vec![Arc::new(CredentialSnapshot {
                id: "codex-0".into(),
                provider: "codex".into(),
                status: "active".into(),
                capacity: 1,
                proxy_url: "direct".into(),
                models: Arc::from([Arc::from("gpt-5.4"), Arc::from("gpt-5.3")]),
                attributes: BTreeMap::from([
                    ("api_key".into(), "fixture".into()),
                    ("base_url".into(), base),
                    ("websockets".into(), "true".into()),
                ]),
                ..Default::default()
            })])
            .unwrap();
        let session = uuid::Uuid::new_v4().to_string();
        let context = Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: "duplex-quota".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: ScopeSnapshot::default(),
            requested_model: "gpt-5.4".into(),
            route: "/v1/responses".into(),
            source_format: "openai-response".into(),
            target_format: "codex-websocket".into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: Some(session.clone().into()),
            translation_hooks: None,
            caller_scope: "caller".into(),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
        });
        let mut request = request_from_value(
            "gpt-5.4",
            Bytes::from_static(br#"{"type":"response.create","input":"hello"}"#),
            "openai-response".into(),
            "openai-response".into(),
            true,
        );
        request
            .metadata
            .insert("downstream_websocket".into(), json!(true));
        let response = fixture
            .state
            .coordinator
            .execute(request, context, CancellationToken::new())
            .await
            .unwrap();
        let body = response.body.collect().await;
        assert!(body.is_err());
        assert!(body.unwrap_err().to_string().contains("quota exhausted"));
        fixture.state.coordinator.close_execution_session(&session);
        fixture.state.coordinator.tasks.join().await.unwrap();
        let record = fixture.records.try_recv().unwrap();
        assert!(record.failed);
        assert_eq!(record.failure["StatusCode"], 429);
        let headers = &record.response_headers;
        assert_eq!(headers["X-Request-Id"], ["handshake"]);
        assert_eq!(headers["X-Codex-Primary-Used-Percent"], ["81"]);
        assert_eq!(headers["X-Codex-Active-Limit"], ["spark"]);
        assert_eq!(headers["X-Codex-Credits-Has-Credits"], ["false"]);
        assert_eq!(
            headers["X-Codex-Additional-Gpt-5.3-Codex-Spark-Allowed"],
            ["true"]
        );
        assert_eq!(
            fixture
                .state
                .coordinator
                .scheduler
                .auth_observation("codex-0", std::time::Instant::now(), chrono::Utc::now())
                .unwrap()
                .quota
                .signals["X-Codex-Primary-Used-Percent"],
            "81"
        );
        assert!(
            record.failure["Body"]
                .as_str()
                .unwrap()
                .contains("quota exhausted")
        );
        assert_eq!(record.detail["output_tokens"], 3);
        for (model, available) in [("gpt-5.4", false), ("gpt-5.3", other_available)] {
            let lease = fixture.state.coordinator.scheduler.acquire(
                &SelectionRequest {
                    provider: "codex".into(),
                    model: model.into(),
                    ..Default::default()
                },
                std::time::Instant::now(),
            );
            assert_eq!(lease.is_ok(), available, "{kind} {model}: {lease:?}");
            drop(lease);
        }
        assert_eq!(fixture.state.coordinator.in_flight_snapshot().0, 0);
        server.abort();
    }
}
