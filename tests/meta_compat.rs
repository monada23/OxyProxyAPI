use axum::{Router, body::Body, extract::State, routing::post};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Method, StatusCode};
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionObservation, ExecutionRequest, RequestContext, ScopeSnapshot,
        SelectionRequest,
        execution::ExecutionTask,
        usage_publication::{PublishFuture, UsagePublisher},
    },
    logging::{Logger, LoggingConfig, RequestInfo},
    plugin::services::UsageRecord,
    providers::{ProviderExecutor, meta::MetaProvider},
    registry::catalog::Catalogs,
    runtime::RuntimeTasks,
    scheduler::{Scheduler, SchedulerConfig},
    transport::{Transport, TransportConfig},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Deserialize)]
struct Fixture {
    revision: String,
    name: String,
    format: String,
    request: Value,
    stream: bool,
    upstream_status: u16,
    upstream_body: String,
    outbound_body: Value,
    outbound_headers: BTreeMap<String, Vec<String>>,
    output: String,
    #[serde(default)]
    chunks: Option<Vec<String>>,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    error_status: Option<u16>,
}
fn context(format: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("meta-fixture"),
        access: Default::default(),
        client_metadata: Default::default(),
        caller_scope: Arc::from(""),
        client_key_hash: None,
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from("muse-ember-1.0"),
        route: Arc::from("/v1/responses"),
        source_format: Arc::from(format),
        target_format: Arc::from("codex"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}
fn provider() -> MetaProvider {
    MetaProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    )
}
fn credential(base: &str) -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: Arc::from("meta-fixture"),
        provider: Arc::from("meta"),
        attributes: BTreeMap::from([
            ("api_key".into(), "fixture-key".into()),
            ("base_url".into(), base.into()),
        ]),
        ..Default::default()
    })
}
fn request(fixture: &Fixture) -> ExecutionRequest {
    let body = Bytes::from(fixture.request.to_string());
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::USER_AGENT,
        http::HeaderValue::from_static("codex fixture"),
    );
    ExecutionRequest {
        model: Arc::from("muse-ember-1.0"),
        payload: body.clone(),
        original_payload: body,
        source_format: Arc::from(fixture.format.as_str()),
        response_format: Arc::from(fixture.format.as_str()),
        stream: fixture.stream,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/responses"),
        headers,
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: Some(Arc::from("direct")),
    }
}

// The Go executor emits protocol chunks; the HTTP handler supplies their SSE delimiters.
// Compare every event name and JSON value in order, without discarding business fields.
fn events(chunks: impl IntoIterator<Item = String>) -> Vec<(Option<String>, Value)> {
    let mut out = vec![];
    let mut name = None;
    for chunk in chunks {
        let chunk = chunk.trim();
        if chunk.is_empty() {
            continue;
        }
        if chunk.starts_with('{') {
            out.push((None, serde_json::from_str(chunk).unwrap()));
            continue;
        }
        for line in chunk.lines() {
            if let Some(event) = line.strip_prefix("event:") {
                name = Some(event.trim().into());
            } else if let Some(data) = line.strip_prefix("data:") {
                if data.trim() == "[DONE]" {
                    out.push((name.take(), json!("[DONE]")));
                } else {
                    out.push((name.take(), serde_json::from_str(data.trim()).unwrap()));
                }
            }
        }
    }
    out
}
async fn run(fixture: Fixture) {
    assert_eq!(fixture.revision, oxyproxy_api::core::UPSTREAM_REVISION);
    let captured = Arc::new(Mutex::new(None));
    let seen = captured.clone();
    let state = fixture.clone();
    let app = Router::new()
        .route(
            "/responses",
            post(
                move |State(fixture): State<Fixture>, headers: HeaderMap, body: Bytes| {
                    let seen = seen.clone();
                    async move {
                        *seen.lock().unwrap() =
                            Some((headers, serde_json::from_slice::<Value>(&body).unwrap()));
                        let mut response = http::Response::new(Body::from(fixture.upstream_body));
                        *response.status_mut() =
                            StatusCode::from_u16(fixture.upstream_status).unwrap();
                        response
                            .headers_mut()
                            .append("x-meta-fixture", http::HeaderValue::from_static("one"));
                        response
                            .headers_mut()
                            .append("x-meta-fixture", http::HeaderValue::from_static("two"));
                        response
                    }
                },
            ),
        )
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    let provider = provider();
    let credential = credential(&base);
    let context = context(&fixture.format);
    let cancel = CancellationToken::new();
    let observation = ExecutionObservation::default();
    let mut prepared = provider
        .prepare(
            request(&fixture),
            credential.clone(),
            context.clone(),
            cancel.clone(),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
        fixture.outbound_body,
        "{} prepared wire",
        fixture.name
    );
    let frozen = prepared.request.clone();
    prepared.observation = Some(observation.clone());
    let mut changed = (*credential).clone();
    changed
        .attributes
        .insert("api_key".into(), "must-not-be-used".into());
    changed
        .attributes
        .insert("base_url".into(), "http://127.0.0.1:1".into());
    let result = provider
        .execute(prepared, Arc::new(changed), context, cancel)
        .await;
    let mut output = vec![];
    let mut failure = None;
    match result {
        Ok(response) => {
            assert_eq!(response.headers.get_all("x-meta-fixture").iter().count(), 2);
            let mut stream = response.body.into_data_stream();
            while let Some(chunk) = stream.next().await {
                match chunk {
                    Ok(chunk) => output.push(String::from_utf8(chunk.to_vec()).unwrap()),
                    Err(err) => {
                        failure = Some(err.to_string());
                        break;
                    }
                }
            }
        }
        Err(err) => {
            if let Some(status) = fixture.error_status {
                assert_eq!(err.status.as_u16(), status, "{} error status", fixture.name);
            }
            if fixture.name == "quota" {
                assert!(!err.request_scoped);
                assert!(err.credential_scoped);
                assert!(err.retry_after.is_some());
            }
            if fixture.name == "not_found" {
                assert_eq!(err.retry_after, Some(std::time::Duration::from_secs(300)));
            }
            failure = Some(err.to_string());
        }
    }
    if let Some(expected) = fixture.error {
        assert!(
            failure
                .as_deref()
                .is_some_and(|actual| actual.contains(&expected)),
            "{} expected {expected:?}, got {failure:?}",
            fixture.name
        );
    } else {
        assert!(failure.is_none(), "{}: {failure:?}", fixture.name);
    }
    if fixture.stream {
        assert_eq!(
            events(output),
            events(fixture.chunks.unwrap_or_default()),
            "{} stream events",
            fixture.name
        );
    } else if !fixture.output.is_empty() {
        assert_eq!(
            serde_json::from_str::<Value>(&output.concat()).unwrap(),
            serde_json::from_str::<Value>(&fixture.output).unwrap(),
            "{} response",
            fixture.name
        );
    }
    let (actual_headers, body) = captured.lock().unwrap().take().unwrap();
    assert_eq!(
        body, fixture.outbound_body,
        "{} actual upstream wire",
        fixture.name
    );
    for (name, expected) in fixture.outbound_headers {
        if matches!(
            name.to_ascii_lowercase().as_str(),
            "accept-encoding" | "content-length"
        ) {
            continue;
        }
        let actual = actual_headers
            .get_all(&name)
            .iter()
            .map(|v| v.to_str().unwrap().to_owned())
            .collect::<Vec<_>>();
        if expected == ["<session>"] {
            assert_eq!(actual.len(), 1);
            assert_eq!(
                uuid::Uuid::parse_str(&actual[0]).unwrap().get_version_num(),
                7
            );
            assert_eq!(
                actual_headers.get("x-tbh-session-id"),
                actual_headers.get(&name)
            );
        } else {
            assert_eq!(actual, expected, "{} header {name}", fixture.name);
        }
    }
    assert_eq!(
        actual_headers[http::header::AUTHORIZATION],
        frozen.headers[http::header::AUTHORIZATION]
    );
    let usage = observation.take();
    if fixture.upstream_status == 200 {
        assert!(usage.accepted);
        if failure.is_none() {
            assert!(usage.terminal);
            assert!(!usage.failed);
            assert!(usage.primary_detail.is_some());
        } else {
            assert!(usage.failed);
            assert_eq!(usage.terminal, fixture.name == "event_error");
        }
    }
    stop.cancel();
    server.await.unwrap();
}
#[tokio::test]
async fn pinned_go_native_meta_wire_and_protocol() {
    for raw in [
        include_str!("fixtures/compat/meta/chat.json"),
        include_str!("fixtures/compat/meta/tools.json"),
        include_str!("fixtures/compat/meta/audio.json"),
        include_str!("fixtures/compat/meta/native_done.json"),
        include_str!("fixtures/compat/meta/refusal_chat.json"),
        include_str!("fixtures/compat/meta/refusal_claude.json"),
        include_str!("fixtures/compat/meta/raw_json.json"),
        include_str!("fixtures/compat/meta/incomplete.json"),
        include_str!("fixtures/compat/meta/truncated.json"),
        include_str!("fixtures/compat/meta/stream_truncated.json"),
        include_str!("fixtures/compat/meta/quota.json"),
        include_str!("fixtures/compat/meta/not_found.json"),
        include_str!("fixtures/compat/meta/event_error.json"),
    ] {
        run(serde_json::from_str(raw).unwrap()).await;
    }
    run(serde_json::from_str(include_str!("fixtures/compat/meta/patch.json")).unwrap()).await;
}
#[tokio::test]
async fn count_auth_and_unsupported_compact_are_local() {
    let provider = provider();
    let credential = credential("http://127.0.0.1:1");
    let context = context("openai-response");
    let fixture: Fixture =
        serde_json::from_str(include_str!("fixtures/compat/meta/raw_json.json")).unwrap();
    let mut req = request(&fixture);
    req.operation = Arc::from("count_tokens");
    let prepared = provider
        .prepare(
            req,
            credential.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&prepared.request.body).unwrap()["stream"],
        false
    );
    let expected =
        oxyproxy_api::providers::codex::count_input_tokens("gpt-4o", &prepared.request.body)
            .unwrap();
    let response = provider
        .execute(
            prepared,
            credential.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let body = axum::body::to_bytes(response.body, usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["response"]["usage"]["input_tokens"],
        expected
    );
    let mut req = request(&fixture);
    req.path = Arc::from("/v1/responses/compact");
    let err = provider
        .prepare(
            req,
            credential.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.status, StatusCode::NOT_IMPLEMENTED);
    let mut config = (*credential).clone();
    config
        .attributes
        .insert("source".into(), "config:meta[fixture]".into());
    config
        .attributes
        .insert("api_key".into(), "dca:must-not-mint".into());
    assert!(!provider.should_prepare_request_auth(&config));
    let err = provider
        .prepare(
            request(&fixture),
            Arc::new(config),
            context,
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn cancelled_preflight_does_not_touch_network() {
    let provider = provider();
    let fixture: Fixture =
        serde_json::from_str(include_str!("fixtures/compat/meta/chat.json")).unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = provider
        .prepare(
            request(&fixture),
            credential("http://127.0.0.1:1"),
            context("openai"),
            cancel,
        )
        .await
        .unwrap_err();
    assert_eq!(err.status, StatusCode::REQUEST_TIMEOUT);
}

#[tokio::test]
async fn go_patch_stream_edges() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/meta/patch_failures.json")).unwrap();
    assert_eq!(
        fixture["source_revision"],
        oxyproxy_api::core::UPSTREAM_REVISION
    );
    for case in fixture["cases"].as_array().unwrap() {
        let upstream = case["upstream"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| format!("data: {}\n\n", value.as_str().unwrap()))
            .collect::<String>();
        let router = Router::new().route(
            "/v1/responses",
            post(move || {
                let body = upstream.clone();
                async move { Body::from(body) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let provider = provider();
        let credential = credential(&base);
        let context = context("openai-response");
        let payload = Bytes::from(fixture["request"].to_string());
        let prepared = provider
            .prepare(
                ExecutionRequest {
                    model: "muse-ember-1.0".into(),
                    payload: payload.clone(),
                    original_payload: payload,
                    source_format: "openai-response".into(),
                    response_format: "openai-response".into(),
                    stream: true,
                    operation: "generate".into(),
                    method: Method::POST,
                    path: "/v1/responses".into(),
                    headers: HeaderMap::new(),
                    query: vec![],
                    metadata: BTreeMap::new(),
                    proxy_override: Some("direct".into()),
                },
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = provider
            .execute(prepared, credential, context, CancellationToken::new())
            .await
            .unwrap();
        let mut stream = response.body.into_data_stream();
        let mut chunks = Vec::new();
        let mut failure = String::new();
        while let Some(chunk) = stream.next().await {
            match chunk {
                Ok(bytes) => chunks.push(String::from_utf8(bytes.to_vec()).unwrap()),
                Err(err) => failure = err.to_string(),
            }
        }
        let actual: Vec<Value> = events(chunks).into_iter().map(|(_, value)| value).collect();
        assert_eq!(
            actual,
            *case["output"].as_array().unwrap(),
            "{}",
            case["name"]
        );
        assert!(
            failure.contains(case["error"].as_str().unwrap()),
            "{}: {failure}",
            case["name"]
        );
        server.abort();
    }
}

struct MetaUsageSink(mpsc::UnboundedSender<UsageRecord>);

impl UsagePublisher for MetaUsageSink {
    fn publish<'a>(&'a self, record: UsageRecord, _: CancellationToken) -> PublishFuture<'a> {
        Box::pin(async move { self.0.send(record).unwrap() })
    }
}

struct MetaConsumer {
    _directory: tempfile::TempDir,
    provider: Arc<ProviderExecutor>,
    scheduler: Arc<Scheduler>,
    context: Arc<RequestContext>,
    tasks: RuntimeTasks,
    publisher: Arc<MetaUsageSink>,
    records: mpsc::UnboundedReceiver<UsageRecord>,
    logger: Logger,
    server: tokio::task::JoinHandle<()>,
}

impl MetaConsumer {
    async fn new(router: Router, config: Value) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let logger = Logger::new(LoggingConfig {
            request_log: true,
            commercial_mode: false,
            error_logs_max_files: 10,
            logs_max_total_size_mb: 0,
            directory: directory.path().to_owned(),
            version: "test".into(),
        });
        let mut context = (*context("openai-response")).clone();
        context.request_capture = logger
            .begin(RequestInfo::new(
                context.route.to_string(),
                "POST".into(),
                HeaderMap::new(),
                context.request_id.to_string(),
            ))
            .unwrap();
        let mut auth = (*credential(&base)).clone();
        auth.status = "active".into();
        auth.capacity = 1;
        auth.models = Arc::from([context.requested_model.clone()]);
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig {
            disable_cooling: true,
            transient_error_cooldown: None,
            ..Default::default()
        }));
        scheduler.register(Arc::new(auth)).unwrap();
        let (sender, records) = mpsc::unbounded_channel();
        Self {
            _directory: directory,
            provider: Arc::new(ProviderExecutor::Meta(MetaProvider::new(
                Arc::new(Transport::new(TransportConfig::default()).unwrap()),
                None,
                Arc::new(config),
                Arc::new(Catalogs::embedded().unwrap()),
                None,
            ))),
            scheduler,
            context: Arc::new(context),
            tasks: RuntimeTasks::default(),
            publisher: Arc::new(MetaUsageSink(sender)),
            records,
            logger,
            server,
        }
    }

    fn selection(&self) -> SelectionRequest {
        SelectionRequest {
            provider: "meta".into(),
            model: self.context.requested_model.clone(),
            scope: self.context.scope.clone(),
            ..Default::default()
        }
    }

    async fn execute(&self, stream: bool) -> oxyproxy_api::core::ExecutionResponse {
        let lease = self
            .scheduler
            .acquire(&self.selection(), std::time::Instant::now())
            .unwrap();
        let payload = Bytes::from(
            json!({
                "model":"muse-ember-1.0", "input":"hello", "stream":stream,
                "reasoning":{"effort":"low"}
            })
            .to_string(),
        );
        let cancel = CancellationToken::new();
        let mut prepared = self
            .provider
            .prepare(
                ExecutionRequest {
                    model: self.context.requested_model.clone(),
                    payload: payload.clone(),
                    original_payload: payload,
                    source_format: "openai-response".into(),
                    response_format: "openai-response".into(),
                    stream,
                    operation: "generate".into(),
                    method: Method::POST,
                    path: "/v1/responses".into(),
                    headers: HeaderMap::new(),
                    query: vec![],
                    metadata: BTreeMap::from([("reasoning_effort".into(), json!("stale"))]),
                    proxy_override: Some("direct".into()),
                },
                lease.credential.clone(),
                self.context.clone(),
                cancel.clone(),
            )
            .await
            .unwrap();
        ExecutionTask::start(
            self.scheduler.clone(),
            lease,
            self.context.clone(),
            &mut prepared,
        )
        .await
        .unwrap()
        .with_usage_publisher(Some(self.publisher.clone()))
        .execute(self.provider.clone(), prepared, &self.tasks, cancel)
        .await
        .unwrap()
    }
}

impl Drop for MetaConsumer {
    fn drop(&mut self) {
        self.tasks.cancel.cancel();
        self.server.abort();
    }
}

#[tokio::test]
async fn terminal_delivery_retains_capacity_and_capture_until_source_eof() {
    meta_terminal_tail(false).await;
}

#[tokio::test]
async fn postterminal_read_error_reaches_consumer_and_usage() {
    meta_terminal_tail(true).await;
}

async fn meta_terminal_tail(fail: bool) {
    let (sender, receiver) = mpsc::unbounded_channel::<Result<Bytes, io::Error>>();
    let receiver = Arc::new(Mutex::new(Some(receiver)));
    let router = Router::new().route(
        "/responses",
        post(move || {
            let receiver = receiver.lock().unwrap().take().unwrap();
            async move {
                Body::from_stream(futures_util::stream::unfold(
                    receiver,
                    |mut receiver| async { receiver.recv().await.map(|item| (item, receiver)) },
                ))
            }
        }),
    );
    let mut fixture = MetaConsumer::new(router, json!({})).await;
    sender
        .send(Ok(Bytes::from(format!(
            "data: {}\n\n",
            json!({
                "type":"response.completed", "response":{
                    "id":"tail", "model":"muse-served", "status":"completed", "output":[],
                    "usage":{"input_tokens":12,"output_tokens":3,"total_tokens":15}
                }
            })
        ))))
        .unwrap();
    let mut body = fixture.execute(true).await.body.into_data_stream();
    loop {
        let chunk = body.next().await.unwrap().unwrap();
        if String::from_utf8_lossy(&chunk).contains("response.completed") {
            break;
        }
    }
    assert!(
        fixture.records.try_recv().is_err(),
        "usage published before source EOF"
    );
    assert!(
        fixture
            .scheduler
            .acquire(&fixture.selection(), std::time::Instant::now())
            .is_err(),
        "terminal delivery released the live upstream lease"
    );
    let tail = ": captured-after-terminal\n\n";
    sender
        .send(Ok(Bytes::from_static(tail.as_bytes())))
        .unwrap();
    let tail = body.next().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&tail).contains("captured-after-terminal"));
    if fail {
        sender
            .send(Err(io::Error::other("postterminal read failure")))
            .unwrap();
    }
    drop(sender);
    let mut failed = false;
    while let Some(chunk) = body.next().await {
        failed |= chunk.is_err();
    }
    assert_eq!(failed, fail);
    fixture.tasks.join().await.unwrap();
    let record = fixture.records.recv().await.unwrap();
    assert_eq!(record.failed, fail);
    assert_eq!(record.response_model, "muse-served");
    assert_eq!(record.detail["input_tokens"], 12);
    assert!(fixture.records.try_recv().is_err());
    let lease = fixture
        .scheduler
        .acquire(&fixture.selection(), std::time::Instant::now())
        .unwrap();
    drop(lease);
    let log = fixture
        .logger
        .finish(fixture.context.request_capture.as_ref().unwrap())
        .await
        .unwrap()
        .unwrap();
    let log = std::fs::read_to_string(log).unwrap();
    assert!(log.contains("captured-after-terminal"));
    if fail {
        assert!(log.contains("upstream response body read failed"));
    }
}

#[tokio::test]
async fn stream_and_nonstream_usage_publish_final_effort_and_validated_response_model() {
    for stream in [false, true] {
        for (reported, terminal_model, expected) in [
            (json!(" muse-created "), None, "muse-created".to_owned()),
            (
                json!("muse-created"),
                Some(json!(" muse-final ")),
                "muse-final".to_owned(),
            ),
            (
                json!("x".repeat(128)),
                Some(json!("é".repeat(65))),
                "x".repeat(128),
            ),
            (json!(false), Some(json!(" ")), String::new()),
        ] {
            let mut terminal = json!({"type":"response.completed","response":{
                "id":"usage", "status":"completed", "output":[],
                "usage":{"input_tokens":12,"output_tokens":3,"total_tokens":15}
            }});
            if let Some(model) = terminal_model {
                terminal["response"]["model"] = model;
            }
            let mut wire = [
                json!({"type":"response.created","response":{"model":reported}}),
                json!({"type":"response.in_progress","response":{"model":42}}),
                terminal,
            ]
            .into_iter()
            .map(|event| format!("data: {event}\n\n"))
            .collect::<String>();
            if expected == "muse-final" {
                wire.push_str("data: {\"type\":\"response.created\",\"response\":{\"model\":\"must-not-replace-terminal-model\"}}\n\n");
            }
            let (sent, mut outbound) = mpsc::unbounded_channel();
            let router = Router::new().route(
                "/responses",
                post(move |axum::Json(payload): axum::Json<Value>| {
                    let sent = sent.clone();
                    let wire = wire.clone();
                    async move {
                        sent.send(payload).unwrap();
                        Body::from(wire)
                    }
                }),
            );
            let mut fixture = MetaConsumer::new(
                router,
                json!({"payload":{"override":[{
                    "models":[{"name":"*"}], "params":{"reasoning.effort":" HIGH "}
                }]}}),
            )
            .await;
            let mut body = fixture.execute(stream).await.body.into_data_stream();
            while let Some(chunk) = body.next().await {
                chunk.unwrap();
            }
            fixture.tasks.join().await.unwrap();
            assert_eq!(
                outbound.recv().await.unwrap()["reasoning"]["effort"],
                " HIGH "
            );
            let record = fixture.records.recv().await.unwrap();
            assert_eq!(record.reasoning_effort, "high");
            assert_eq!(record.response_model, expected);
            assert_eq!(record.detail["input_tokens"], 12);
            assert_eq!(record.detail["output_tokens"], 3);
            assert_eq!(record.stream, stream);
            assert!(!record.failed);
            assert!(fixture.records.try_recv().is_err());
        }
    }
}

#[tokio::test]
async fn explicit_meta_rejection_is_replayable_only_before_output() {
    for (stream, emitted) in [(false, false), (true, false), (true, true)] {
        let rejection =
            "data: {\"type\":\"error\",\"error\":{\"code\":401,\"message\":\"expired key\"}}\n\n";
        let wire = if emitted {
            format!(
                "data: {{\"type\":\"response.output_text.delta\",\"delta\":\"already delivered\"}}\n\n{rejection}"
            )
        } else {
            rejection.to_owned()
        };
        let router = Router::new().route(
            "/responses",
            post(move || {
                let wire = wire.clone();
                async move { Body::from(wire) }
            }),
        );
        let fixture = MetaConsumer::new(router, json!({})).await;
        let auth = fixture
            .scheduler
            .acquire(&fixture.selection(), std::time::Instant::now())
            .unwrap();
        let mut input: Fixture =
            serde_json::from_str(include_str!("fixtures/compat/meta/event_error.json")).unwrap();
        input.stream = stream;
        let mut prepared = fixture
            .provider
            .prepare(
                request(&input),
                auth.credential.clone(),
                fixture.context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let observation = ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        let result = fixture
            .provider
            .execute(
                prepared,
                auth.credential.clone(),
                fixture.context.clone(),
                CancellationToken::new(),
            )
            .await;
        let error = if stream {
            let mut body = result.unwrap().body.into_data_stream();
            let mut failure = None;
            while let Some(chunk) = body.next().await {
                if let Err(error) = chunk {
                    let mut source: &(dyn std::error::Error + 'static) = &error;
                    loop {
                        if let Some(error) =
                            source.downcast_ref::<oxyproxy_api::core::ExecutionError>()
                        {
                            failure = Some(error.clone());
                            break;
                        }
                        source = source
                            .downcast_ref::<io::Error>()
                            .and_then(io::Error::get_ref)
                            .map(|error| error as &(dyn std::error::Error + 'static))
                            .or_else(|| source.source())
                            .expect("typed Meta rejection");
                    }
                    break;
                }
            }
            failure.unwrap()
        } else {
            result.err().unwrap()
        };
        assert_eq!(error.status, StatusCode::UNAUTHORIZED);
        assert!(error.accepted);
        assert_eq!(error.stream_truncated, emitted);
        assert_eq!(
            error.replay,
            if emitted {
                oxyproxy_api::core::ReplayDisposition::Never
            } else {
                oxyproxy_api::core::ReplayDisposition::StructuredRejection
            }
        );
        let usage = observation.take();
        assert!(usage.accepted);
        assert!(usage.failed);
        assert_eq!(usage.terminal, !emitted);
    }
}
