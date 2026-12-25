use axum::{
    Router,
    body::{Body, to_bytes},
    routing::post,
};
use bytes::Bytes;
use http::{HeaderMap, Method, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot,
        coordinator::Coordinator,
    },
    http::public::{responses::http::routes, state::PublicState},
    logging::{Logger, LoggingConfig},
    providers::{
        ProviderExecutor,
        claude::{ClaudeProvider, ClaudeState, count_input_tokens},
    },
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, kv::BoltStore},
    scheduler::{Scheduler, SchedulerConfig},
    translate::claude,
    transport::Transport,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const MODEL: &str = "claude-sonnet-4-6";
fn results() -> Value {
    json!([{"type":"web_search_result","url":"https://example.invalid/a","title":"Private cached search result with enough words to affect token counting","encrypted_content":"authentic-opaque-result","page_age":null,"future":{"retained":true}}])
}
fn citation() -> Value {
    json!({"type":"web_search_result_location","url":"https://example.invalid/a","title":"A","cited_text":"found a page","encrypted_index":"authentic-opaque-index"})
}
fn native_message() -> Value {
    json!({"id":"msg_search","type":"message","role":"assistant","model":MODEL,"content":[
        {"type":"server_tool_use","id":"srvtoolu_search","name":"web_search","input":{"query":"q"}},
        {"type":"web_search_tool_result","tool_use_id":"srvtoolu_search","content":results()},
        {"type":"text","text":"found a page","citations":[citation()]}
    ],"stop_reason":"end_turn","stop_sequence":null,"usage":{"input_tokens":4,"output_tokens":5}})
}
fn native_sse() -> String {
    let events = vec![
        json!({"type":"message_start","message":{"id":"msg_search","type":"message","role":"assistant","model":MODEL,"content":[],"usage":{"input_tokens":4,"output_tokens":0}}}),
        json!({"type":"content_block_start","index":0,"content_block":{"type":"server_tool_use","id":"srvtoolu_search","name":"web_search","input":{}}}),
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"query\":\"q\"}"}}),
        json!({"type":"content_block_stop","index":0}),
        json!({"type":"content_block_start","index":1,"content_block":{"type":"web_search_tool_result","tool_use_id":"srvtoolu_search","content":results()}}),
        json!({"type":"content_block_stop","index":1}),
        json!({"type":"content_block_start","index":2,"content_block":{"type":"text","text":""}}),
        json!({"type":"content_block_delta","index":2,"delta":{"type":"text_delta","text":"found a page"}}),
        json!({"type":"content_block_delta","index":2,"delta":{"type":"citations_delta","citation":citation()}}),
        json!({"type":"content_block_stop","index":2}),
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn","stop_sequence":null},"usage":{"output_tokens":5}}),
        json!({"type":"message_stop"}),
    ];
    events
        .into_iter()
        .map(|event| {
            format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            )
        })
        .collect()
}
fn context(key: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "search-history".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: MODEL.into(),
        route: "/v1/responses".into(),
        source_format: "openai-response".into(),
        target_format: "openai-response".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: key.into(),
        client_key_hash: (!key.is_empty()).then(|| Sha256::digest(key.as_bytes()).into()),
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}
fn execution(body: Value, session: &str, count: bool) -> ExecutionRequest {
    let mut headers = HeaderMap::new();
    if !session.is_empty() {
        headers.insert("session_id", session.parse().unwrap());
    }
    let payload = Bytes::from(body.to_string());
    ExecutionRequest {
        model: MODEL.into(),
        original_payload: payload.clone(),
        payload,
        source_format: "openai-response".into(),
        response_format: "openai-response".into(),
        stream: false,
        operation: if count { "count_tokens" } else { "generate" }.into(),
        method: Method::POST,
        path: "/v1/responses".into(),
        headers,
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: Some("direct".into()),
    }
}
fn request(input: Value, stream: bool) -> Value {
    json!({"model":MODEL,"stream":stream,"input":input,"tools":[{"type":"web_search"}]})
}
fn replay_items(output: &Value, omit_results: bool) -> Value {
    let mut items = vec![
        json!({"type":"message","role":"user","content":[{"type":"input_text","text":"search for q"}]}),
    ];
    for mut item in output.as_array().unwrap().iter().cloned() {
        if omit_results && item["type"] == "web_search_call" {
            item.as_object_mut().unwrap().remove("results");
        }
        items.push(item);
    }
    items.push(json!({"type":"message","role":"user","content":[{"type":"input_text","text":"summarize the result"}]}));
    json!(items)
}
fn blocks(body: &Value) -> Vec<&Value> {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .collect()
}
fn result_block(body: &Value) -> &Value {
    blocks(body)
        .into_iter()
        .find(|block| block["type"] == "web_search_tool_result")
        .unwrap()
}
fn has_citation(body: &Value) -> bool {
    blocks(body).iter().any(|block| {
        block["type"] == "text"
            && block["citations"]
                .as_array()
                .is_some_and(|values| values.contains(&citation()))
    })
}

struct Fixture {
    _directory: tempfile::TempDir,
    state: Arc<PublicState>,
    cache: ClaudeState,
    credential: Arc<CredentialSnapshot>,
    seen: mpsc::UnboundedReceiver<Value>,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Fixture {
    async fn new(enabled: bool) -> Self {
        let (sender, seen) = mpsc::unbounded_channel();
        let upstream = Router::new().route(
            "/v1/messages",
            post(move |axum::Json(body): axum::Json<Value>| {
                sender.send(body.clone()).unwrap();
                async move {
                    if body["stream"] == true {
                        ([("content-type", "text/event-stream")], native_sse())
                    } else {
                        (
                            [("content-type", "application/json")],
                            native_message().to_string(),
                        )
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let cache = ClaudeState::Local(Arc::new(
            BoltStore::open(&directory.path().join("kv.db")).unwrap(),
        ));
        let mut config = Config::parse_yaml(b"port: 0\napi-keys: [client-a, client-b]\n").unwrap();
        config.value["client"]["codex"]["web-search-result-cache"] =
            json!({"enabled":enabled,"ttl":"30m","limit":1024});
        let config = Arc::new(config);
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
        let registry = Arc::new(ModelRegistry::default());
        let credential = Arc::new(CredentialSnapshot {
            id: format!("search-{}", uuid::Uuid::new_v4()).into(),
            provider: "claude".into(),
            status: "active".into(),
            models: Arc::from([Arc::from(MODEL)]),
            proxy_url: "direct".into(),
            capacity: 8,
            attributes: BTreeMap::from([
                ("api_key".into(), "upstream-fixture-key".into()),
                ("base_url".into(), base),
            ]),
            ..Default::default()
        });
        scheduler.register(credential.clone()).unwrap();
        registry.register(
            credential.id.clone(),
            "claude".into(),
            Arc::from([Arc::new(ModelInfo {
                id: MODEL.into(),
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
            "claude".into(),
            Arc::new(ProviderExecutor::Claude(ClaudeProvider::new(
                Arc::new(Transport::new(Default::default()).unwrap()),
                None,
                Arc::new(config.value.clone()),
                catalogs.clone(),
                cache.clone(),
            ))),
        );
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: false,
            commercial_mode: true,
            error_logs_max_files: 0,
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
        Self {
            _directory: directory,
            state,
            cache,
            credential,
            seen,
            server,
        }
    }
    fn provider(&self, config: Value) -> ClaudeProvider {
        ClaudeProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(config),
            self.state.catalogs.clone(),
            self.cache.clone(),
        )
    }
    async fn call(&self, input: Value, key: &str, session: &str, stream: bool) -> Value {
        let response = routes(self.state.clone())
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/responses")
                    .header("content-type", "application/json")
                    .header("authorization", format!("Bearer {key}"))
                    .header("session_id", session)
                    .body(Body::from(request(input, stream).to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&bytes)
        );
        if !stream {
            return serde_json::from_slice(&bytes).unwrap();
        }
        let mut decoder = claude::SseDecoder::default();
        decoder.push(&bytes);
        let mut completed = None;
        while let Some(frame) = decoder.next_frame().or_else(|| decoder.finish()) {
            let Ok(value) = serde_json::from_slice::<Value>(&claude::event_data(&frame)) else {
                continue;
            };
            assert_ne!(
                value["type"], "response.function_call_arguments.delta",
                "server search input is not a client function call"
            );
            if value["type"] == "response.output_item.added"
                && value["item"]["type"] == "web_search_call"
            {
                assert_eq!(value["item"]["id"], "ws_srvtoolu_search");
                assert_eq!(value["item"]["action"]["query"], "");
                assert!(value["item"].get("results").is_none());
            }
            if value["type"] == "response.completed" {
                completed = Some(value["response"].clone());
            }
        }
        completed.expect("public stream must complete")
    }
}

#[tokio::test]
async fn public_responses_search_followup_restores_results_and_citations_with_session_and_caller_fences()
 {
    for stream in [false, true] {
        let mut fixture = Fixture::new(true).await;
        let first = fixture
            .call(
                json!([{"role":"user","content":"search for q"}]),
                "client-a",
                "session-a",
                stream,
            )
            .await;
        fixture.seen.recv().await.unwrap();
        assert_eq!(first["output"].as_array().unwrap().len(), 2);
        assert_eq!(first["output"][0]["id"], "ws_srvtoolu_search");
        assert_eq!(first["output"][0]["action"]["query"], "q");
        assert_eq!(first["output"][0]["results"], results());
        assert_eq!(
            first["output"][1]["content"][0]["annotations"],
            json!([citation()])
        );
        let history = replay_items(&first["output"], true);
        for (key, session, restored) in [
            ("client-b", "session-a", false),
            ("client-a", "session-b", false),
            ("client-a", "session-a", true),
        ] {
            fixture.call(history.clone(), key, session, stream).await;
            let wire = fixture.seen.recv().await.unwrap();
            assert_eq!(wire["messages"].as_array().unwrap().len(), 3);
            assert_eq!(wire["messages"][1]["role"], "assistant");
            assert_eq!(
                wire["messages"][1]["content"][0],
                json!({"type":"server_tool_use","id":"srvtoolu_search","name":"web_search","input":{"query":"q"}})
            );
            assert_eq!(
                result_block(&wire)["content"],
                if restored { results() } else { json!([]) }
            );
            assert_eq!(has_citation(&wire), restored);
        }
        fixture.state.coordinator.tasks.join().await.unwrap();
    }
}

#[tokio::test]
async fn prepare_count_reuses_cache_across_executor_reload_without_crossing_accounts_or_anonymous_clients()
 {
    let mut fixture = Fixture::new(true).await;
    let first = fixture
        .call(
            json!([{"role":"user","content":"search for q"}]),
            "client-a",
            "count-session",
            false,
        )
        .await;
    fixture.seen.recv().await.unwrap();
    let history = request(replay_items(&first["output"], true), false);
    let config = fixture.state.config.read().unwrap().value.clone();
    let provider = fixture.provider(config.clone());
    let mut other_account = (*fixture.credential).clone();
    other_account.id = format!("other-{}", uuid::Uuid::new_v4()).into();
    let mut restored_count = 0;
    for (credential, key, session, restored) in [
        (
            fixture.credential.clone(),
            "client-a",
            "count-session",
            true,
        ),
        (Arc::new(other_account), "client-a", "count-session", false),
        (fixture.credential.clone(), "", "count-session", false),
        (fixture.credential.clone(), "client-a", "", false),
    ] {
        let input = execution(history.clone(), session, true);
        let original = input.original_payload.clone();
        let prepared = provider
            .prepare(input, credential, context(key), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            prepared.original_payload, original,
            "cached context must not rewrite client history provenance"
        );
        let wire: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert_eq!(
            result_block(&wire)["content"],
            if restored { results() } else { json!([]) }
        );
        assert_eq!(has_citation(&wire), restored);
        let count = count_input_tokens(&prepared.request.body).unwrap();
        if restored {
            restored_count = count;
        } else {
            assert!(
                restored_count > count,
                "count must include restored search context"
            );
        }
    }
    let mut disabled = config.clone();
    disabled["client"]["codex"]["web-search-result-cache"]["enabled"] = json!(false);
    let prepared = fixture
        .provider(disabled)
        .prepare(
            execution(history.clone(), "count-session", true),
            fixture.credential.clone(),
            context("client-a"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let wire: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    assert_eq!(result_block(&wire)["content"], json!([]));
    assert!(!has_citation(&wire));
    let mut filtered = config;
    filtered["payload"] =
        json!({"filter":[{"models":[{"name":MODEL}],"params":["messages.1.content.1.content"]}]});
    let prepared = fixture
        .provider(filtered)
        .prepare(
            execution(history, "count-session", true),
            fixture.credential.clone(),
            context("client-a"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let translated: Value = serde_json::from_slice(&prepared.translated_payload).unwrap();
    let wire: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    assert_eq!(result_block(&translated)["content"], results());
    assert!(
        result_block(&wire).get("content").is_none(),
        "payload rules run after restoration, without a later refill"
    );
    fixture.state.coordinator.tasks.join().await.unwrap();
}

#[test]
fn native_search_history_keeps_encrypted_provenance_sanitizes_ids_and_replays_paused_continuations()
{
    let translate = |items: Value| {
        let translated = claude::translate_request(
            "openai-response",
            MODEL,
            Bytes::from(request(items, false).to_string()),
            false,
            &context("client-a"),
            None,
        )
        .unwrap();
        serde_json::from_slice::<Value>(&translated.body).unwrap()
    };
    let mut typeless_result = results()[0].clone();
    typeless_result.as_object_mut().unwrap().remove("type");
    let replay = translate(json!([
        {"type":"web_search_call","id":"ws_typed","results":[typeless_result]}
    ]));
    assert_eq!(result_block(&replay)["content"], results());
    let wire = translate(json!([
        {"type":"web_search_call","id":"ws_native-a/b","action":{"queries":["native query"]},"results":[{"url":"https://unsafe.invalid","title":"no encryption"},results()[0].clone()]},
        {"role":"assistant","content":[{"type":"output_text","text":"found a page","annotations":[citation(),{"type":"url_citation","url":"https://unsafe.invalid"}]}]}
    ]));
    assert_eq!(
        wire["messages"][0]["content"][0]["id"],
        "srvtoolu_native_a_b"
    );
    assert_eq!(
        wire["messages"][0]["content"][0]["input"]["query"],
        "native query"
    );
    assert_eq!(result_block(&wire)["content"], results());
    assert_eq!(
        wire["messages"][0]["content"][2]["citations"],
        json!([citation()])
    );
    let paused = json!({"type":"web_search_call","id":"ws_srvtoolu_paused","status":"in_progress","action":{"type":"search","query":"original query"}});
    let wire = translate(
        json!([paused.clone(),{"type":"function_call_output","call_id":"tool","output":"ready"}]),
    );
    assert_eq!(
        blocks(&wire)
            .iter()
            .filter(|block| block["type"] == "server_tool_use")
            .count(),
        1
    );
    assert!(
        blocks(&wire)
            .iter()
            .all(|block| block["type"] != "web_search_tool_result")
    );
    let wire = translate(
        json!([paused,{"type":"function_call_output","call_id":"tool","output":"ready"},{"type":"web_search_call","id":"ws_srvtoolu_paused","status":"completed","results":results()}]),
    );
    let uses: Vec<_> = blocks(&wire)
        .into_iter()
        .filter(|block| block["type"] == "server_tool_use")
        .collect();
    assert_eq!(uses.len(), 1);
    assert_eq!(uses[0]["input"]["query"], "original query");
    assert_eq!(result_block(&wire)["content"], results());
}

#[test]
fn unary_native_messages_search_output_roundtrips_without_cache() {
    let source = Bytes::from(json!({"model":MODEL}).to_string());
    let output = claude::translate_nonstream(
        "openai-response",
        MODEL,
        source,
        Bytes::new(),
        Bytes::from(native_message().to_string()),
        &context("client-a"),
        None,
    )
    .unwrap();
    let output: Value = serde_json::from_slice(&output).unwrap();
    assert_eq!(output["output"].as_array().unwrap().len(), 2);
    assert_eq!(output["output"][0]["results"], results());
    assert_eq!(
        output["output"][1]["content"][0]["annotations"],
        json!([citation()])
    );
    let request = request(replay_items(&output["output"], false), false);
    let wire = claude::translate_request(
        "openai-response",
        MODEL,
        Bytes::from(request.to_string()),
        false,
        &context("client-a"),
        None,
    )
    .unwrap();
    let wire: Value = serde_json::from_slice(&wire.body).unwrap();
    assert_eq!(result_block(&wire)["content"], results());
    assert!(has_citation(&wire));
}

#[test]
fn result_only_search_continuations_preserve_terminal_status() {
    let ctx = context("client-a");
    let original = Bytes::from(json!({"model":MODEL}).to_string());
    for (reason, status, terminal) in [
        ("max_tokens", "incomplete", "response.incomplete"),
        ("end_turn", "completed", "response.completed"),
    ] {
        let mut state = claude::ResponseState::new(
            "openai-response",
            MODEL,
            original.clone(),
            Bytes::new(),
            &ctx,
            None,
        );
        let mut events = Vec::new();
        for event in [
            json!({"type":"message_start","message":{"id":"msg_search","model":MODEL,"role":"assistant","content":[],"usage":{"input_tokens":2}}}),
            json!({"type":"content_block_start","index":0,"content_block":{"type":"web_search_tool_result","tool_use_id":"srvtoolu_search","content":results()}}),
            json!({"type":"content_block_stop","index":0}),
            json!({"type":"message_delta","delta":{"stop_reason":reason},"usage":{"output_tokens":3}}),
            json!({"type":"message_stop"}),
        ] {
            for frame in claude::translate_response(
                "openai-response",
                MODEL,
                original.clone(),
                Bytes::new(),
                Bytes::from(format!("data: {event}\n\n")),
                &mut state,
                &ctx,
                None,
            )
            .unwrap()
            {
                events.push(serde_json::from_slice::<Value>(&claude::event_data(&frame)).unwrap());
            }
        }
        let done = events
            .iter()
            .find(|event| event["type"] == "response.output_item.done")
            .unwrap();
        assert_eq!(done["item"]["status"], status);
        assert_eq!(done["item"]["results"], results());
        let response = events
            .iter()
            .find(|event| event["type"] == terminal)
            .unwrap();
        assert_eq!(response["response"]["output"][0], done["item"]);
    }
}

#[test]
fn missing_search_results_strip_only_unbacked_search_citations_until_a_real_user_turn() {
    let other_citation =
        json!({"type":"char_location","encrypted_index":"other-index","cited_text":"kept"});
    let input = request(
        json!([
            {"type":"web_search_call","id":"ws_native","action":{"type":"open_page","url":"https://example.invalid/a"},"results":[{"url":"https://example.invalid/a"}]},
            {"role":"assistant","content":[{"type":"output_text","text":"before tool","annotations":[citation(),other_citation.clone()]}]},
            {"type":"function_call_output","call_id":"tool","output":"ready"},
            {"role":"assistant","content":[{"type":"output_text","text":"after tool","annotations":[citation()]}]},
            {"role":"user","content":"next real turn"},
            {"role":"assistant","content":[{"type":"output_text","text":"new turn","annotations":[citation()]}]}
        ]),
        false,
    );
    let translated = claude::translate_request(
        "openai-response",
        MODEL,
        Bytes::from(input.to_string()),
        false,
        &context("client-a"),
        None,
    )
    .unwrap();
    let wire: Value = serde_json::from_slice(&translated.body).unwrap();
    let parts = blocks(&wire);
    assert_eq!(parts[0]["input"]["query"], "https://example.invalid/a");
    assert_eq!(result_block(&wire)["content"], json!([]));
    let cited: Vec<_> = parts
        .into_iter()
        .filter(|block| block["type"] == "text" && block.get("citations").is_some())
        .collect();
    assert_eq!(cited.len(), 2);
    assert_eq!(cited[0]["citations"], json!([other_citation]));
    assert_eq!(cited[1]["text"], "new turn");
    assert_eq!(cited[1]["citations"], json!([citation()]));
}
