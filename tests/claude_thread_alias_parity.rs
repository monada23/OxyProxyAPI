use axum::{Router, body::Body, extract::State, routing::post};
use bytes::Bytes;
use http::{HeaderMap, Method, Request, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot,
        coordinator::Coordinator,
    },
    http::public::{inference::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    providers::{
        ProviderExecutor,
        claude::{ClaudeProvider, ClaudeState},
    },
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, kv::BoltStore},
    scheduler::{Scheduler, SchedulerConfig},
    translate::claude::{SseDecoder, event_data},
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, RwLock},
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

#[derive(Clone, Copy)]
enum Reply {
    Unary,
    Stream,
    Delimiterless,
    Truncated,
    Refused,
}

struct Upstream {
    replies: VecDeque<Reply>,
    requests: Vec<Value>,
    alias: String,
}

async fn upstream(State(state): State<Arc<Mutex<Upstream>>>, body: Bytes) -> http::Response<Body> {
    let request: Value = serde_json::from_slice(&body).unwrap();
    let mut state = state.lock().unwrap();
    if let Some(alias) = request.pointer("/tools/0/name").and_then(Value::as_str) {
        state.alias = alias.to_owned();
    }
    assert!(state.alias.starts_with("mcp__"));
    let alias = &state.alias;
    let id = format!("msg_{}", state.requests.len() + 1);
    let input = json!({"name":alias,"tool_name":alias,"nested":{"type":"tool_reference","tool_name":alias}});
    let tool = json!({"type":"tool_use","id":"call_1","name":alias,"input":input});
    let message = json!({"id":id,"type":"message","role":"assistant","model":"claude-test","content":[tool],"stop_reason":"tool_use","usage":{"input_tokens":3,"output_tokens":2}});
    let reply = state
        .replies
        .pop_front()
        .expect("unexpected upstream request");
    state.requests.push(request);
    if matches!(reply, Reply::Unary) {
        return http::Response::builder()
            .header("content-type", "application/json")
            .body(Body::from(message.to_string()))
            .unwrap();
    }
    let mut events = vec![
        json!({"type":"message_start","message":{"id":id,"type":"message","role":"assistant","model":"claude-test","content":[],"stop_reason":null,"usage":{"input_tokens":3,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":message["content"][0]}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":2}}),
    ];
    if matches!(reply, Reply::Refused) {
        events.push(json!({"type":"message_delta","delta":{"stop_reason":"refusal","stop_details":{"type":"refusal","explanation":"blocked"}}}));
    }
    if !matches!(reply, Reply::Truncated) {
        events.push(json!({"type":"message_stop"}));
    }
    let mut stream = String::new();
    for event in events {
        stream.push_str(&format!(
            "event: {}\ndata: {event}\n\n",
            event["type"].as_str().unwrap()
        ));
    }
    if matches!(reply, Reply::Delimiterless) {
        stream.truncate(stream.trim_end_matches('\n').len());
    }
    http::Response::builder()
        .header("content-type", "text/event-stream")
        .body(Body::from(stream))
        .unwrap()
}

struct Fixture {
    _directory: tempfile::TempDir,
    server: tokio::task::JoinHandle<()>,
    provider: Arc<ProviderExecutor>,
    credential: Arc<CredentialSnapshot>,
    public: Arc<PublicState>,
    upstream: Arc<Mutex<Upstream>>,
}

impl Fixture {
    async fn new(replies: impl IntoIterator<Item = Reply>) -> Self {
        let upstream = Arc::new(Mutex::new(Upstream {
            replies: replies.into_iter().collect(),
            requests: Vec::new(),
            alias: String::new(),
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let router = Router::new()
            .route("/v1/messages", post(self::upstream))
            .with_state(upstream.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        let provider = Arc::new(ProviderExecutor::Claude(ClaudeProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            Arc::new(json!({})),
            catalogs.clone(),
            ClaudeState::Local(Arc::new(
                BoltStore::open(&directory.path().join("kv.db")).unwrap(),
            )),
        )));
        let credential = Arc::new(CredentialSnapshot {
            id: Arc::from("account-a"),
            provider: Arc::from("claude"),
            status: "active".into(),
            models: vec![Arc::from("claude-test")].into(),
            capacity: 8,
            attributes: BTreeMap::from([
                ("api_key".into(), "fixture-key".into()),
                ("fingerprint_profile".into(), "claude-code-cli".into()),
                ("base_url".into(), endpoint),
            ]),
            ..Default::default()
        });
        let config =
            Arc::new(Config::parse_yaml(b"port: 0\napi-keys: [client-a, client-b]\n").unwrap());
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
        scheduler.register(credential.clone()).unwrap();
        let registry = Arc::new(ModelRegistry::default());
        registry.register(
            credential.id.clone(),
            credential.provider.clone(),
            Arc::from([Arc::new(ModelInfo {
                id: Arc::from("claude-test"),
                owned_by: Arc::from("claude"),
                ..Default::default()
            })]),
        );
        let coordinator = Arc::new(Coordinator::new(
            config.clone(),
            scheduler,
            registry,
            Arc::new(RuntimeTasks::default()),
        ));
        coordinator.register_executor(Arc::from("claude"), provider.clone());
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: false,
            commercial_mode: false,
            error_logs_max_files: 1,
            logs_max_total_size_mb: 0,
            directory: directory.path().join("logs"),
            version: "fixture".into(),
        }));
        let public = Arc::new(PublicState {
            coordinator,
            logger,
            config: Arc::new(RwLock::new(config)),
            catalogs,
            home: None,
            plugins: Arc::new(RwLock::new(Arc::from([]))),
        });
        Self {
            _directory: directory,
            server,
            provider,
            credential,
            public,
            upstream,
        }
    }

    async fn execute(&self, body: Value) -> Bytes {
        let context = context("caller-a");
        let prepared = self
            .provider
            .prepare(
                request(body),
                self.credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = self
            .provider
            .execute(
                prepared,
                self.credential.clone(),
                context,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(response.status, StatusCode::OK);
        response.body.collect().await.unwrap().to_bytes()
    }

    async fn public(&self, body: Value, key: &str) -> http::Response<Body> {
        routes(self.public.clone())
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/messages")
                    .header("content-type", "application/json")
                    .header("x-api-key", key)
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn context(caller: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("thread-alias"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from("claude-test"),
        route: Arc::from("/v1/messages"),
        source_format: Arc::from("claude"),
        target_format: Arc::from("claude"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from(caller),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}

fn request(body: Value) -> ExecutionRequest {
    let stream = body["stream"] == true;
    let body = Bytes::from(body.to_string());
    ExecutionRequest {
        model: Arc::from("claude-test"),
        original_payload: body.clone(),
        payload: body,
        source_format: Arc::from("claude"),
        response_format: Arc::from("claude"),
        stream,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/messages"),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: Some(Arc::from("direct")),
    }
}

fn create(stream: bool) -> Value {
    json!({"model":"claude-test","max_tokens":64,"stream":stream,"thread":{"type":"create"},"tools":[{"name":"lookup","input_schema":{"type":"object"}}],"messages":[{"role":"user","content":"hello"}]})
}

fn continuation(id: &str, stream: bool) -> Value {
    json!({"model":"claude-test","max_tokens":64,"stream":stream,"thread":{"type":"continue","previous_message_id":id},"messages":[{"role":"user","content":"continue"}]})
}

fn events(bytes: &[u8]) -> Vec<Value> {
    let mut decoder = SseDecoder::default();
    decoder.push(bytes);
    let mut events = Vec::new();
    while let Some(frame) = decoder.next_frame().or_else(|| decoder.finish()) {
        events.push(serde_json::from_slice(&event_data(&frame)).unwrap());
    }
    events
}

fn assert_tool(bytes: &[u8], stream: bool, alias: &str) {
    let tool = if stream {
        let events = events(bytes);
        assert!(events.iter().any(|event| event["type"] == "message_stop"));
        events
            .into_iter()
            .find(|event| event["type"] == "content_block_start")
            .unwrap()["content_block"]
            .clone()
    } else {
        serde_json::from_slice::<Value>(bytes).unwrap()["content"][0].clone()
    };
    assert_eq!(tool["name"], "lookup");
    assert_eq!(
        tool["input"],
        json!({"name":alias,"tool_name":alias,"nested":{"type":"tool_reference","tool_name":alias}})
    );
}

#[tokio::test]
async fn prepare_only_rewrites_protocol_tool_name_paths() {
    let fixture = Fixture::new([]).await;
    let input = json!({"name":"lookup","tool_name":"lookup","nested":{"type":"tool_reference","tool_name":"lookup"}});
    let schema = json!({"type":"object","name":"lookup","tool_name":"lookup","properties":{"name":{"type":"string","default":"lookup","name":"lookup"}}});
    let result =
        json!({"type":"text","text":"result","name":"lookup","tool_name":"lookup","data":input});
    let mut body = create(false);
    body["tools"][0]["input_schema"] = schema.clone();
    body["tool_choice"] = json!({"type":"tool","name":"lookup"});
    body["messages"] = json!([
        {"role":"assistant","content":[{"type":"tool_use","id":"old_call","name":"lookup","input":input}]},
        {"role":"user","content":[
            {"type":"tool_result","tool_use_id":"old_call","content":[result,{"type":"tool_reference","tool_name":"lookup"}]},
            {"type":"tool_reference","tool_name":"lookup"},
            {"type":"tool_search_tool_result","tool_use_id":"search","content":{"tool_references":[{"type":"tool_reference","tool_name":"lookup"}]}},
            {"type":"tool_addition","tool":{"type":"tool_reference","name":"lookup"}},
            {"type":"tool_addition","tool":{"type":"tool_definition","definition":{"name":"lookup","input_schema":schema}}},
            {"type":"tool_removal","tool":{"type":"tool_reference","name":"lookup"}},
            {"type":"tool_addition","tool":{"type":"tool_definition","definition":{"type":"web_search_20250305","name":"lookup"}}}
        ]}
    ]);
    let prepared = fixture
        .provider
        .prepare(
            request(body),
            fixture.credential.clone(),
            context("caller-a"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    let alias = body["tools"][0]["name"].as_str().unwrap();
    assert!(alias.starts_with("mcp__"));
    assert_ne!(alias, "lookup");
    assert_eq!(body["tools"][0]["input_schema"], schema);
    assert_eq!(body["tool_choice"]["name"], alias);
    assert_eq!(body["messages"][0]["content"][0]["name"], alias);
    assert_eq!(body["messages"][0]["content"][0]["input"], input);
    let parts = &body["messages"][1]["content"];
    assert_eq!(parts[0]["content"][0], result);
    assert_eq!(parts[0]["content"][1]["tool_name"], alias);
    // CPA cloaking inserts the date reminder after the leading tool results.
    assert_eq!(parts.as_array().unwrap().len(), 8);
    assert_eq!(parts[1]["type"], "text");
    assert!(
        parts[1]["text"]
            .as_str()
            .unwrap()
            .contains("# currentDate\n")
    );
    assert_eq!(parts[2]["tool_name"], alias);
    assert_eq!(
        parts[3]["content"]["tool_references"][0]["tool_name"],
        alias
    );
    assert_eq!(parts[4]["tool"]["name"], alias);
    assert_eq!(parts[5]["tool"]["definition"]["name"], alias);
    assert_eq!(parts[5]["tool"]["definition"]["input_schema"], schema);
    assert_eq!(parts[6]["tool"]["name"], alias);
    assert_eq!(parts[7]["tool"]["definition"]["name"], "lookup");
}

#[tokio::test]
async fn unary_and_stream_threads_restore_inherited_aliases_without_touching_arguments() {
    for first_stream in [false, true] {
        for next_stream in [false, true] {
            let fixture = Fixture::new([
                if first_stream {
                    Reply::Stream
                } else {
                    Reply::Unary
                },
                if next_stream {
                    Reply::Stream
                } else {
                    Reply::Unary
                },
                Reply::Unary,
            ])
            .await;
            let first = fixture.execute(create(first_stream)).await;
            let alias = fixture.upstream.lock().unwrap().alias.clone();
            assert_tool(&first, first_stream, &alias);
            let mut next = continuation("msg_1", next_stream);
            // Both omitted tools and an explicitly empty declaration inherit the Thread map.
            if next_stream {
                next["tools"] = json!([]);
            }
            assert_tool(&fixture.execute(next).await, next_stream, &alias);
            assert_tool(
                &fixture.execute(continuation("msg_2", false)).await,
                false,
                &alias,
            );
            let state = fixture.upstream.lock().unwrap();
            assert_eq!(state.requests.len(), 3);
            assert!(
                state.requests[1]["tools"]
                    .as_array()
                    .is_none_or(Vec::is_empty)
            );
            assert!(
                state.requests[2]["tools"]
                    .as_array()
                    .is_none_or(Vec::is_empty)
            );
        }
    }
}

#[tokio::test]
async fn public_thread_gate_accepts_delimiterless_stop_and_commits_aliases() {
    for first in [Reply::Stream, Reply::Delimiterless] {
        let fixture = Fixture::new([first, Reply::Delimiterless, Reply::Unary]).await;
        let response = fixture.public(create(true), "client-a").await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        let alias = fixture.upstream.lock().unwrap().alias.clone();
        assert_tool(&body, true, &alias);
        let response = fixture
            .public(continuation("msg_1", true), "client-a")
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_tool(
            &response.into_body().collect().await.unwrap().to_bytes(),
            true,
            &alias,
        );
        let response = fixture
            .public(continuation("msg_2", false), "client-a")
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_tool(
            &response.into_body().collect().await.unwrap().to_bytes(),
            false,
            &alias,
        );
        let response = fixture
            .public(continuation("msg_2", false), "client-b")
            .await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        response.into_body().collect().await.unwrap();
        fixture.public.coordinator.tasks.join().await.unwrap();
        assert_eq!(fixture.upstream.lock().unwrap().requests.len(), 3);
    }
}

#[tokio::test]
async fn failed_thread_gates_do_not_commit_alias_state_or_release_completion() {
    use futures_util::StreamExt;
    for reply in [Reply::Truncated, Reply::Refused] {
        let fixture = Fixture::new([reply]).await;
        let context = context("caller-a");
        let prepared = fixture
            .provider
            .prepare(
                request(create(true)),
                fixture.credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = fixture
            .provider
            .execute(
                prepared,
                fixture.credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let mut stream = response.body.into_data_stream();
        let mut received = Vec::new();
        let mut failed = false;
        while let Some(frame) = stream.next().await {
            match frame {
                Ok(frame) => received.extend_from_slice(&frame),
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        assert!(failed);
        assert!(!events(&received).iter().any(|event| matches!(
            event["type"].as_str(),
            Some("message_delta" | "message_stop")
        )));
        let error = fixture
            .provider
            .prepare(
                request(continuation("msg_1", false)),
                fixture.credential.clone(),
                context,
                CancellationToken::new(),
            )
            .await
            .err()
            .expect("failed turn must not become resumable");
        assert_eq!(error.status, StatusCode::CONFLICT);
    }
}

#[tokio::test]
async fn accepted_aliases_remain_account_endpoint_and_caller_fenced() {
    let fixture = Fixture::new([Reply::Unary]).await;
    fixture.execute(create(false)).await;
    let mut other_account = fixture.credential.as_ref().clone();
    other_account.id = Arc::from("account-b");
    let mut other_endpoint = fixture.credential.as_ref().clone();
    other_endpoint
        .attributes
        .insert("base_url".into(), "http://127.0.0.1:1".into());
    for (credential, caller) in [
        (fixture.credential.clone(), "caller-b"),
        (Arc::new(other_account), "caller-a"),
        (Arc::new(other_endpoint), "caller-a"),
    ] {
        let error = fixture
            .provider
            .prepare(
                request(continuation("msg_1", false)),
                credential,
                context(caller),
                CancellationToken::new(),
            )
            .await
            .err()
            .expect("Thread state must not cross ownership fences");
        assert_eq!(error.status, StatusCode::CONFLICT);
    }
    assert_eq!(fixture.upstream.lock().unwrap().requests.len(), 1);
}
