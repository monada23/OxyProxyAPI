use axum::{
    Router,
    body::{Body, to_bytes},
    routing::post,
};
use bytes::Bytes;
use http::{Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, coordinator::Coordinator},
    http::public::{inference::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    providers::{ProviderExecutor, openai::OpenAiCompatProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::{Scheduler, SchedulerConfig},
    translate::openai,
    transport::Transport,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};
use tokio::sync::mpsc;
use tower::ServiceExt;

struct Fixture {
    state: Arc<PublicState>,
    requests: mpsc::UnboundedReceiver<Value>,
    server: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}

impl Fixture {
    async fn new() -> Self {
        let (send, requests) = mpsc::unbounded_channel();
        let upstream = Router::new().route("/chat/completions", post(move |body: Bytes| {
            let send = send.clone();
            async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                let answer = request["messages"].as_array().unwrap().iter()
                    .filter_map(|message| message.pointer("/content/0/text").and_then(Value::as_str))
                    .find(|text| text.starts_with("<system-reminder>"))
                    .unwrap_or("ok").to_owned();
                let streaming = request["stream"] == true;
                send.send(request).unwrap();
                if streaming {
                    let frames = [
                        json!({"id":"chat-fixed","model":"named-model","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}),
                        json!({"id":"chat-fixed","model":"named-model","choices":[{"index":0,"delta":{"content":answer},"finish_reason":null}]}),
                        json!({"id":"chat-fixed","model":"named-model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}),
                        json!({"id":"chat-fixed","model":"named-model","choices":[],"usage":{"prompt_tokens":17,"completion_tokens":2,"total_tokens":19}}),
                    ];
                    let mut body = frames.iter().map(|frame| format!("data: {frame}\n\n")).collect::<String>();
                    body.push_str("data: [DONE]\n\n");
                    ([("content-type", "text/event-stream")], body)
                } else {
                    ([("content-type", "application/json")], json!({
                        "id":"chat-fixed","model":"named-model","object":"chat.completion",
                        "choices":[{"index":0,"message":{"role":"assistant","content":answer},"finish_reason":"stop"}],
                        "usage":{"prompt_tokens":17,"completion_tokens":2,"total_tokens":19}
                    }).to_string())
                }
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
        let config = Arc::new(Config::parse_yaml(b"api-keys: [client-secret]\n").unwrap());
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
        scheduler
            .register(Arc::new(CredentialSnapshot {
                id: "named-key".into(),
                provider: "named".into(),
                status: "active".into(),
                capacity: 1,
                proxy_url: "direct".into(),
                models: Arc::from([Arc::from("named-model")]),
                attributes: BTreeMap::from([
                    ("base_url".into(), base),
                    ("api_key".into(), "upstream-secret".into()),
                ]),
                ..Default::default()
            }))
            .unwrap();
        let registry = Arc::new(ModelRegistry::default());
        registry.register(
            "named-key".into(),
            "named".into(),
            Arc::from([Arc::new(ModelInfo {
                id: "named-model".into(),
                ..Default::default()
            })]),
        );
        let coordinator = Arc::new(Coordinator::new(
            config.clone(),
            scheduler,
            registry,
            Arc::new(RuntimeTasks::default()),
        ));
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        coordinator.register_executor(
            "named".into(),
            Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
                "named".into(),
                Arc::new(Transport::new(Default::default()).unwrap()),
                None,
                Arc::new(json!({})),
                catalogs.clone(),
                None,
            ))),
        );
        let directory = tempfile::tempdir().unwrap();
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: false,
            commercial_mode: true,
            error_logs_max_files: 0,
            logs_max_total_size_mb: 0,
            directory: directory.path().into(),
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
        Self {
            state,
            requests,
            server,
            _directory: directory,
        }
    }

    async fn call(&self, path: &str, payload: &Value) -> Bytes {
        let response = routes(self.state.clone())
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(path)
                    .header("content-type", "application/json")
                    .header("x-api-key", "client-secret")
                    .body(Body::from(payload.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        self.state.coordinator.tasks.join().await.unwrap();
        body
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn events(body: &[u8]) -> Vec<Value> {
    let mut decoder = openai::SseDecoder::default();
    decoder
        .push(body)
        .iter()
        .map(|frame| serde_json::from_slice(&openai::event_data(frame)).unwrap())
        .collect()
}

#[tokio::test]
async fn public_claude_stream_starts_with_original_input_estimate_not_final_upstream_usage() {
    let mut fixture = Fixture::new().await;
    let body = fixture
        .call(
            "/v1/messages",
            &json!({
                "model":"named-model","max_tokens":32,"stream":true,
                "messages":[{"role":"user","content":"hello"}]
            }),
        )
        .await;
    let events = events(&body);
    assert_eq!(events[0]["type"], "message_start");
    // Pinned helps/claude_input_tokens.go counts O200kBase("user\nhello").
    assert_eq!(events[0]["message"]["usage"]["input_tokens"], 3);
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "message_start")
            .count(),
        1
    );
    let final_usage = &events
        .iter()
        .find(|event| event["type"] == "message_delta")
        .unwrap()["usage"];
    assert_eq!(final_usage["input_tokens"], 17);
    assert_eq!(final_usage["output_tokens"], 2);
    assert_eq!(events.last().unwrap()["type"], "message_stop");
    assert_eq!(
        fixture.requests.recv().await.unwrap()["messages"],
        json!([{"role":"user","content":"hello"}])
    );
}

#[tokio::test]
async fn public_claude_message_system_reminders_survive_named_compat_roundtrip() {
    let mut fixture = Fixture::new().await;
    for streaming in [false, true] {
        for content in [
            json!("hello"),
            json!([
                {"type":"text","text":"x-anthropic-billing-header: ignored"},
                {"type":"text","text":"hello"},
                {"type":"image","text":"ignored non-text"}
            ]),
        ] {
            let body = fixture.call("/v1/messages", &json!({
                "model":"named-model","max_tokens":32,"stream":streaming,
                "messages":[{"role":"user","content":"hello"},{"role":"system","content":content},{"role":"user","content":"hello"}]
            })).await;
            let reminder = "<system-reminder>\nhello\n</system-reminder>";
            let upstream = fixture.requests.recv().await.unwrap();
            assert_eq!(
                upstream["messages"],
                json!([
                    {"role":"user","content":"hello"},
                    {"role":"user","content":[{"type":"text","text":reminder}]},
                    {"role":"user","content":"hello"}
                ])
            );
            if streaming {
                let events = events(&body);
                assert_eq!(events[0]["type"], "message_start");
                // The estimate uses original roles/text, never the translated reminder envelope.
                let segments = if content.is_string() {
                    "user\nhello\nsystem\nhello\nuser\nhello"
                } else {
                    "user\nhello\nsystem\nx-anthropic-billing-header: ignored\nhello\nuser\nhello"
                };
                let expected = tiktoken_rs::o200k_base_singleton().count_ordinary(segments);
                assert_eq!(events[0]["message"]["usage"]["input_tokens"], expected);
                assert!(
                    events
                        .iter()
                        .any(|event| event["delta"]["text"] == reminder)
                );
            } else {
                let message: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(message["content"][0]["text"], reminder);
            }
        }
    }
}

#[tokio::test]
async fn public_claude_count_includes_translated_message_system_reminder() {
    let mut fixture = Fixture::new().await;
    let body = fixture.call("/v1/messages/count_tokens", &json!({
        "model":"named-model","max_tokens":32,
        "messages":[{"role":"user","content":"hello"},{"role":"system","content":"hello"},{"role":"user","content":"hello"}]
    })).await;
    let count: Value = serde_json::from_slice(&body).unwrap();
    // Pinned ordinary compatibility CountTokens counts the translated chat request.
    let expected = tiktoken_rs::o200k_base_singleton().count_ordinary(
        "user\nhello\nuser\n<system-reminder>\nhello\n</system-reminder>\nuser\nhello",
    );
    assert_eq!(count["input_tokens"], expected);
    assert!(
        fixture.requests.try_recv().is_err(),
        "local count must not call upstream"
    );
}
