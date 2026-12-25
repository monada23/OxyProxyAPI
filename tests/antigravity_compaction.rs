use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    response::Response,
    routing::post,
};
use http::{Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, coordinator::Coordinator},
    http::public::{responses::http::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    providers::{ProviderExecutor, antigravity::AntigravityProvider, claude::compaction::unseal},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::{Scheduler, SchedulerConfig},
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::sync::{Arc, RwLock};
use tokio::sync::Mutex;
use tower::ServiceExt;

const MODEL: &str = "gemini-2.5-flash";
const SUMMARY: &str = "The project uses Rust. Preserve its public protocol.";

#[derive(Clone)]
struct Upstream {
    calls: Arc<Mutex<Vec<(String, Value)>>>,
    response: Value,
}
async fn upstream(State(state): State<Upstream>, request: Request<Body>) -> Response {
    let path = request.uri().path().to_owned();
    let raw = to_bytes(request.into_body(), 1 << 20).await.unwrap();
    let value: Value = serde_json::from_slice(&raw).unwrap();
    state.calls.lock().await.push((path.clone(), value));
    let response = if path.ends_with(":fetchAvailableModels") {
        json!({"models":{(MODEL):{"displayName":"Flash"}}})
    } else if path.ends_with(":loadCodeAssist") {
        json!({"cloudaicompanionProject":"fixture-project"})
    } else {
        state.response.clone()
    };
    Response::builder()
        .header("content-type", "application/json")
        .body(Body::from(response.to_string()))
        .unwrap()
}
struct Fixture {
    app: Router,
    peer: Upstream,
    tasks: Arc<RuntimeTasks>,
    server: tokio::task::JoinHandle<()>,
    _directory: tempfile::TempDir,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    async fn new(config: Value, response: Value) -> Self {
        let peer = Upstream {
            calls: Default::default(),
            response,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let router = Router::new()
            .route("/{*path}", post(upstream))
            .with_state(peer.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let config = Arc::new(Config::parse_yaml(config.to_string().as_bytes()).unwrap());
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
        let credential = Arc::new(CredentialSnapshot {
            id: "compact-fixture".into(),
            provider: "antigravity".into(),
            status: "active".into(),
            models: Arc::from([Arc::from(MODEL)]),
            capacity: 8,
            attributes: [("base_url".into(), base)].into_iter().collect(),
            metadata: [
                ("access_token".into(), json!("fixture-token")),
                ("project_id".into(), json!("fixture-project")),
                ("expired".into(), json!("2099-01-01T00:00:00Z")),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        });
        scheduler.register(credential).unwrap();
        let registry = Arc::new(ModelRegistry::default());
        registry.register(
            "compact-fixture".into(),
            "antigravity".into(),
            Arc::from([Arc::new(ModelInfo {
                id: MODEL.into(),
                ..Default::default()
            })]),
        );
        let tasks = Arc::new(RuntimeTasks::default());
        let coordinator = Arc::new(Coordinator::new(
            config.clone(),
            scheduler,
            registry,
            tasks.clone(),
        ));
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        coordinator.register_executor(
            "antigravity".into(),
            Arc::new(ProviderExecutor::Antigravity(AntigravityProvider::new(
                Arc::new(Transport::new(TransportConfig::default()).unwrap()),
                None,
                Arc::new(config.value.clone()),
                catalogs.clone(),
                None,
            ))),
        );
        let directory = tempfile::tempdir().unwrap();
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: false,
            commercial_mode: false,
            error_logs_max_files: 1,
            logs_max_total_size_mb: 0,
            directory: directory.path().join("logs"),
            version: "fixture".into(),
        }));
        let app = routes(Arc::new(PublicState {
            coordinator,
            logger,
            config: Arc::new(RwLock::new(config)),
            catalogs,
            home: None,
            plugins: Arc::new(RwLock::new(Arc::from([]))),
        }));
        Self {
            app,
            peer,
            tasks,
            server,
            _directory: directory,
        }
    }
    async fn call(&self, path: &str, value: Value) -> (StatusCode, http::HeaderMap, bytes::Bytes) {
        let response = self
            .app
            .clone()
            .oneshot(
                Request::post(path)
                    .header("content-type", "application/json")
                    .body(Body::from(value.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        self.tasks.join().await.unwrap();
        (status, headers, body)
    }
    async fn generations(&self) -> Vec<(String, Value)> {
        self.peer
            .calls
            .lock()
            .await
            .iter()
            .filter(|(path, _)| {
                path.ends_with(":generateContent") || path.ends_with(":streamGenerateContent")
            })
            .cloned()
            .collect()
    }
}
fn summary_response() -> Value {
    json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":SUMMARY}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":11,"cachedContentTokenCount":2,"candidatesTokenCount":7,"thoughtsTokenCount":3,"totalTokenCount":21}}})
}

#[tokio::test]
async fn public_compact_preserves_inert_declarations_and_resumes_capsules() {
    let fixture = Fixture::new(json!({"port":0}), summary_response()).await;
    let (status, _, bytes) = fixture.call("/v1/responses/compact", json!({
        "model":MODEL,"previous_response_id":"private-response","metadata":{"private":"metadata"},
        "tools":[{"type":"function","name":"top","parameters":{"type":"object"}}],
        "additional_tools":[{"type":"function","name":"extra","parameters":{"type":"object"}}],
        "tool_choice":"required",
        "input":[
            {"type":"additional_tools","tools":[{"type":"function","name":"inline","parameters":{"type":"object"}}]},
            {"type":"reasoning","encrypted_content":"private-test-reasoning"},
            {"role":"user","content":"Remember project facts"}
        ]
    })).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    let compact: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(compact["object"], "response.compaction");
    assert_eq!(compact["status"], "completed");
    assert_eq!(compact["model"], MODEL);
    assert_eq!(compact["usage"]["input_tokens"], 11);
    assert_eq!(compact["usage"]["output_tokens"], 10);
    assert_eq!(compact["usage"]["total_tokens"], 21);
    assert_eq!(compact["usage"]["input_tokens_details"]["cached_tokens"], 2);
    assert_eq!(
        compact["usage"]["output_tokens_details"]["reasoning_tokens"],
        3
    );
    let item = compact["output"][0].clone();
    assert_eq!(item["type"], "compaction");
    assert_eq!(
        unseal(item["encrypted_content"].as_str().unwrap()).unwrap(),
        SUMMARY
    );
    let calls = fixture.generations().await;
    assert_eq!(calls.len(), 1);
    let wire = &calls[0].1;
    assert_eq!(
        wire["request"]["toolConfig"]["functionCallingConfig"]["mode"], "NONE",
        "{wire}"
    );
    let mut names: Vec<_> = wire["request"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|tool| {
            tool["functionDeclarations"]
                .as_array()
                .into_iter()
                .flatten()
        })
        .map(|declaration| declaration["name"].as_str().unwrap())
        .collect();
    names.sort_unstable();
    assert_eq!(names, ["extra", "inline", "top"]);
    let raw = wire.to_string();
    for excluded in [
        "private-test-reasoning",
        "private-response",
        "private\":\"metadata",
        "compaction_trigger",
    ] {
        assert!(!raw.contains(excluded), "{raw}");
    }
    assert!(raw.contains("Please provide a concise and comprehensive summary"));
    let (status, _, bytes) = fixture.call("/v1/responses", json!({"model":MODEL,"input":[item,{"type":"compaction","encrypted_content":"foreign-capsule"},{"role":"user","content":"Continue the task"}]})).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    let resumed: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(resumed["object"], "response");
    let calls = fixture.generations().await;
    assert_eq!(calls.len(), 2);
    let resumed = calls[1].1.to_string();
    assert!(
        resumed.contains("Context summary from previous turns:"),
        "{resumed}"
    );
    assert!(resumed.contains(SUMMARY), "{resumed}");
    assert!(!resumed.contains("foreign-capsule"));
    assert!(!resumed.contains("cpa-ag-compact-v1:"));
}

#[tokio::test]
async fn public_trigger_stream_is_synthetic_and_compact_endpoint_never_streams() {
    let fixture = Fixture::new(json!({"port":0}), summary_response()).await;
    let (status, _, _) = fixture
        .call(
            "/v1/responses/compact",
            json!({"model":MODEL,"input":[],"stream":true}),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(fixture.peer.calls.lock().await.is_empty());
    let (status, headers, bytes) = fixture.call("/v1/responses", json!({"model":MODEL,"stream":true,"input":[{"role":"user","content":"Remember facts"},{"type":"compaction_trigger"}]})).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(headers["content-type"], "text/event-stream");
    let text = std::str::from_utf8(&bytes).unwrap();
    let events: Vec<Value> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str(data).unwrap())
        .collect();
    assert_eq!(
        events
            .iter()
            .map(|event| event["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "response.created",
            "response.in_progress",
            "response.output_item.added",
            "response.output_item.done",
            "response.completed"
        ]
    );
    for (index, event) in events.iter().enumerate() {
        assert_eq!(event["sequence_number"], index);
    }
    assert_eq!(events[4]["response"]["object"], "response");
    assert_eq!(events[4]["response"]["usage"]["total_tokens"], 21);
    assert_eq!(
        events[4]["response"]["usage"]["output_tokens_details"]["reasoning_tokens"],
        3
    );
    assert_eq!(
        unseal(
            events[4]["response"]["output"][0]["encrypted_content"]
                .as_str()
                .unwrap()
        )
        .unwrap(),
        SUMMARY
    );
    let calls = fixture.generations().await;
    assert_eq!(calls.len(), 1);
    assert!(calls[0].0.ends_with(":generateContent"));
    assert!(!calls[0].1.to_string().contains("compaction_trigger"));
}

#[tokio::test]
async fn public_compaction_rejects_unsafe_payload_overrides_without_sending() {
    for params in [
        json!({"toolConfig.functionCallingConfig.mode":"ANY"}),
        json!({"tool_config":{"function_calling_config":{"mode":"NONE"}}}),
        json!({"tools":[{"googleSearch":{}}]}),
        json!({"continuationToken":"unrelated-upstream-turn"}),
    ] {
        let fixture = Fixture::new(
            json!({"port":0,"payload":{"override":[{"models":[{"name":"*"}],"params":params}]}}),
            summary_response(),
        )
        .await;
        let (status, _, body) = fixture.call("/v1/responses/compact", json!({"model":MODEL,"tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}],"input":"Remember facts"})).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{params}: {}",
            String::from_utf8_lossy(&body)
        );
        assert!(fixture.generations().await.is_empty(), "{params}");
    }
    let fixture = Fixture::new(json!({"port":0,"payload":{"filter":[{"models":[{"name":"*"}],"params":["tools","toolConfig"]}]}}), summary_response()).await;
    let (status, _, body) = fixture.call("/v1/responses/compact", json!({"model":MODEL,"tools":[{"type":"function","name":"lookup"}],"input":"Remember facts"})).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let calls = fixture.generations().await;
    assert!(calls[0].1["request"].get("tools").is_none());
    assert!(calls[0].1["request"].get("toolConfig").is_none());
}

#[tokio::test]
async fn public_compaction_rejects_tool_output_incomplete_summaries_and_corrupt_capsules() {
    for (parts, finish) in [
        (
            json!([{"text":"not a summary"},{"functionCall":{"id":"call-1","name":"lookup","args":{}}}]),
            "STOP",
        ),
        (json!([{"text":"unfinished summary"}]), "MAX_TOKENS"),
    ] {
        let fixture = Fixture::new(json!({"port":0}), json!({"response":{"candidates":[{"content":{"role":"model","parts":parts},"finishReason":finish}]}})).await;
        let (status, _, body) = fixture
            .call(
                "/v1/responses/compact",
                json!({"model":MODEL,"input":"Remember facts"}),
            )
            .await;
        assert_eq!(
            status,
            StatusCode::BAD_GATEWAY,
            "{}",
            String::from_utf8_lossy(&body)
        );
        assert!(!String::from_utf8_lossy(&body).contains("cpa-ag-compact-v1:"));
    }
    let fixture = Fixture::new(json!({"port":0}), summary_response()).await;
    let (status, _, _) = fixture.call("/v1/responses", json!({"model":MODEL,"input":[{"type":"compaction","encrypted_content":"cpa-ag-compact-v1:corrupt"}]})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(fixture.peer.calls.lock().await.is_empty());
}

#[tokio::test]
async fn public_compaction_allowed_tools_filters_by_winning_source_identity() {
    for (tools, choice, expected) in [
        (
            json!([{"type":"function","name":"lookup"},{"type":"function","name":"delete_db"}]),
            json!({"type":"allowed_tools","mode":"required","tools":[{"type":"function","name":"lookup"}]}),
            vec!["lookup"],
        ),
        (
            json!([{"type":"function","name":"ops__delete"},{"type":"namespace","name":"ops","tools":[{"type":"function","name":"read"}]}]),
            json!({"type":"allowed_tools","mode":"auto","tools":[{"type":"namespace","name":"ops"}]}),
            vec!["ops__read"],
        ),
        (
            json!([{"type":"function","name":"ops__read"},{"type":"namespace","name":"ops","tools":[{"type":"function","name":"read"}]}]),
            json!({"type":"allowed_tools","mode":"required","tools":[{"type":"function","namespace":"ops","name":"read"}]}),
            vec![],
        ),
        (
            json!([{"type":"function","name":"run"}]),
            json!({"type":"allowed_tools","mode":"required","tools":[{"type":"custom","name":"run"}]}),
            vec![],
        ),
        (
            json!([{"type":"function","name":"lookup"}]),
            json!({"type":"allowed_tools","mode":"none","tools":[]}),
            vec!["lookup"],
        ),
    ] {
        let fixture = Fixture::new(json!({"port":0}), summary_response()).await;
        let (status, _, body) = fixture.call("/v1/responses/compact", json!({"model":MODEL,"input":[{"role":"user","content":"visible history"}],"tools":tools,"tool_choice":choice})).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{choice}: {}",
            String::from_utf8_lossy(&body)
        );
        let calls = fixture.generations().await;
        let wire = &calls[0].1;
        let names: Vec<_> = wire["request"]["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|tool| {
                tool["functionDeclarations"]
                    .as_array()
                    .into_iter()
                    .flatten()
            })
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, expected, "{wire}");
        assert_eq!(
            wire["request"]["toolConfig"]["functionCallingConfig"]["mode"],
            "NONE"
        );
        assert!(wire.to_string().contains("visible history"), "{wire}");
    }
}
