use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    response::Response,
    routing::post,
};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionObservation, ExecutionRequest, RequestContext, ScopeSnapshot,
    },
    providers::gemini::GeminiProvider,
    registry::catalog::Catalogs,
    translate::{antigravity, gemini, interactions},
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

const MODEL: &str = "gemini-2.5-flash";
fn context(source: &str, target: &str) -> RequestContext {
    RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "gemini-fixture".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        caller_scope: "fixture".into(),
        client_key_hash: None,
        request_capture: None,
        scope: ScopeSnapshot::default(),
        requested_model: MODEL.into(),
        route: "/v1/chat/completions".into(),
        source_format: source.into(),
        target_format: target.into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
    }
}
fn bytes(value: &Value) -> Bytes {
    Bytes::from(serde_json::to_vec(value).unwrap())
}
fn normalize_dates(value: &mut Value) {
    match value {
        Value::Array(items) => {
            for item in items {
                normalize_dates(item)
            }
        }
        Value::Object(object) => {
            for (key, item) in object {
                if matches!(key.as_str(), "created_at" | "created" | "updated")
                    && item.as_i64().is_some_and(|n| n > 0)
                {
                    *item = json!(1);
                } else if matches!(key.as_str(), "created" | "updated") && item.as_str().is_some() {
                    *item = json!("<date>");
                } else {
                    normalize_dates(item);
                }
            }
        }
        _ => {}
    }
}
fn equivalent(mut actual: Value, mut expected: Value, label: &str) {
    normalize_dates(&mut actual);
    normalize_dates(&mut expected);
    assert_eq!(actual, expected, "{label}");
}
fn events(chunks: impl IntoIterator<Item = Bytes>) -> Vec<(String, Value)> {
    let mut out = Vec::new();
    for chunk in chunks {
        let raw = String::from_utf8(chunk.to_vec()).unwrap();
        if raw.trim_start().starts_with('{') {
            out.push((String::new(), serde_json::from_str(raw.trim()).unwrap()));
            continue;
        }
        let normalized = raw.replace("\r\n", "\n");
        for frame in normalized.split("\n\n").filter(|s| !s.trim().is_empty()) {
            let mut event = String::new();
            let mut payload = Vec::new();
            for line in frame.lines() {
                if let Some(name) = line.strip_prefix("event:") {
                    event = name.trim().into();
                }
                if let Some(data) = line.strip_prefix("data:") {
                    payload.push(data.trim_start());
                }
            }
            if payload.is_empty() {
                continue;
            }
            let payload = payload.join("\n");
            if payload == "[DONE]" {
                out.push((event, json!("[DONE]")));
            } else {
                out.push((event, serde_json::from_str(&payload).unwrap()));
            }
        }
    }
    out
}

#[test]
fn registered_requests_responses_streams_and_counts_match_pinned_go() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/translators.json")).unwrap();
    assert_eq!(fixture["sha"], oxyproxy_api::core::UPSTREAM_REVISION);
    let chained = fixture["pairs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|pair| pair["scenario"] == "responses-chaining")
        .expect("pinned Responses chaining fixture");
    assert_eq!(chained["input"]["previous_response_id"], "resp_9");
    assert_eq!(chained["request"]["previous_interaction_id"], "resp_9");
    assert_eq!(chained["request"]["environment_id"], "env_7");
    assert_eq!(chained["request"]["agent_config"]["x"].as_i64(), Some(1));
    let interactions_frames = fixture["pairs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|pair| pair["source"] == "interactions" && pair["target"] == "interactions")
        .expect("native Interactions stream fixture")["stream"]
        .as_array()
        .unwrap();
    for pair in fixture["pairs"].as_array().unwrap() {
        let source = pair["source"].as_str().unwrap();
        let target = pair["target"].as_str().unwrap();
        let ctx = context(source, target);
        let input = bytes(&pair["input"]);
        let label = format!("{source}->{target}");
        let request = match target {
            "gemini" => gemini::translate_request(source, MODEL, input.clone(), false, &ctx, None),
            "antigravity" => {
                antigravity::translate_request(source, MODEL, input.clone(), false, &ctx, None)
            }
            "interactions" => {
                interactions::translate_request(source, MODEL, input.clone(), false, &ctx, None)
            }
            _ => unreachable!(),
        }
        .unwrap();
        equivalent(
            serde_json::from_slice(&request.body).unwrap(),
            pair["request"].clone(),
            &format!("request {label}"),
        );
        let upstream = bytes(&pair["upstream"]);
        let actual = match target {
            "gemini" => gemini::translate_nonstream(
                source,
                MODEL,
                input.clone(),
                request.body.clone(),
                upstream.clone(),
                &ctx,
                None,
            ),
            "antigravity" => antigravity::translate_nonstream(
                source,
                MODEL,
                input.clone(),
                request.body.clone(),
                upstream.clone(),
                &ctx,
                None,
            ),
            "interactions" => interactions::translate_nonstream(
                source,
                MODEL,
                input.clone(),
                request.body.clone(),
                upstream.clone(),
                &ctx,
                None,
            ),
            _ => unreachable!(),
        }
        .unwrap();
        equivalent(
            serde_json::from_slice(&actual).unwrap(),
            pair["nonstream"].clone(),
            &format!("response {label}"),
        );
        let raw = Bytes::from_static(b"{\"totalTokens\":15}");
        let count = match target {
            "gemini" => gemini::translate_count(source, 15, raw),
            "antigravity" => antigravity::translate_count(source, 15, raw),
            "interactions" => interactions::translate_count(source, 15, raw),
            _ => unreachable!(),
        };
        equivalent(
            serde_json::from_slice(&count).unwrap(),
            pair["count"].clone(),
            &format!("count {label}"),
        );
        let outputs = if target == "interactions" {
            let mut state = interactions::ResponseState::new(source, MODEL);
            let mut outputs = Vec::new();
            for frame in interactions_frames {
                outputs.extend(
                    interactions::translate_response(
                        source,
                        MODEL,
                        input.clone(),
                        request.body.clone(),
                        Bytes::copy_from_slice(frame.as_str().unwrap().as_bytes()),
                        &mut state,
                        &ctx,
                        None,
                    )
                    .unwrap(),
                );
            }
            outputs
        } else if target == "gemini" {
            let mut state = gemini::ResponseState::new(source, MODEL);
            gemini::translate_response(
                source,
                MODEL,
                input,
                request.body,
                upstream,
                &mut state,
                &ctx,
                None,
            )
            .unwrap()
        } else {
            let mut state = antigravity::ResponseState::new(source, MODEL);
            antigravity::translate_response(
                source,
                MODEL,
                input,
                request.body,
                upstream,
                &mut state,
                &ctx,
                None,
            )
            .unwrap()
        };
        if target == "interactions" {
            assert!(!outputs.is_empty(), "missing stream fixture {label}");
        }
        let expected = pair["stream"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| Bytes::copy_from_slice(s.as_str().unwrap().as_bytes()));
        let actual = events(outputs);
        let expected = events(expected);
        assert_eq!(actual.len(), expected.len(), "event count {label}");
        for (index, ((actual_event, actual), (expected_event, expected))) in
            actual.into_iter().zip(expected).enumerate()
        {
            assert_eq!(actual_event, expected_event, "event type {index} {label}");
            equivalent(actual, expected, &format!("event {index} {label}"));
        }
    }
}

#[test]
fn interactions_responses_created_model_uses_request_precedence_only() {
    let cases = [
        (r#"{"model":"alias"}"#, r#"{"model":"translated"}"#, "alias"),
        (
            r#"{"model":" alias "}"#,
            r#"{"model":"translated"}"#,
            " alias ",
        ),
        (
            r#"{"request":{"model":"nested-alias"}}"#,
            r#"{"model":"translated"}"#,
            "nested-alias",
        ),
        (
            r#"{"model":" ","request":{"model":"nested-alias"}}"#,
            r#"{"model":"translated"}"#,
            "nested-alias",
        ),
        (
            r#"{"model":123}"#,
            r#"{"model":"translated"}"#,
            "translated",
        ),
        (
            "",
            r#"{"request":{"model":"translated-nested"}}"#,
            "translated-nested",
        ),
        (
            r#"{"model":"invalid""#,
            r#"{"model":"translated"}"#,
            "translated",
        ),
        (r#"{"model":" "}"#, r#"{"model":null}"#, MODEL),
    ];
    for source in ["openai-response", "openai-responses", "codex"] {
        let ctx = context(source, "interactions");
        for (original, translated, expected) in cases {
            let mut state = interactions::ResponseState::new(source, MODEL);
            for (event, expected_model) in [
                ("interaction.created", expected),
                ("interaction.completed", "upstream-model"),
            ] {
                let frames = interactions::translate_response(
                    source,
                    MODEL,
                    Bytes::copy_from_slice(original.as_bytes()),
                    Bytes::copy_from_slice(translated.as_bytes()),
                    bytes(&json!({"event_type":event,"interaction":{"id":"model-precedence","model":"upstream-model"}})),
                    &mut state,
                    &ctx,
                    None,
                )
                .unwrap();
                let output = events(frames);
                assert_eq!(output.len(), 1, "{source}: {event}");
                assert_eq!(
                    output[0].1["response"]["model"], expected_model,
                    "{source}: {event}, original={original}, translated={translated}"
                );
            }
        }
    }
}

#[derive(Clone)]
struct Peer {
    calls: Arc<Mutex<Vec<Value>>>,
    response: Value,
    stream: bool,
    error: bool,
}
async fn peer(State(state): State<Peer>, request: http::Request<Body>) -> Response {
    let (path, method, headers) = (
        request.uri().path_and_query().unwrap().as_str().to_owned(),
        request.method().to_string(),
        request.headers().clone(),
    );
    let body = to_bytes(request.into_body(), 1024 * 1024).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    state.calls.lock().await.push(json!({"path":path,"method":method,"api_key":headers.get("x-goog-api-key").and_then(|v|v.to_str().ok()).unwrap_or(""),"body":body}));
    if state.error {
        return Response::builder()
            .status(429)
            .header("retry-after", "0")
            .body(Body::from("{\"error\":{\"message\":\"quota\"}}"))
            .unwrap();
    }
    if path.ends_with(":countTokens") {
        return Response::new(Body::from("{\"totalTokens\":15}"));
    }
    if state.stream {
        let data = if let Some(frames) = state.response.as_array() {
            frames
                .iter()
                .map(|frame| format!("data: {frame}\n\n"))
                .collect::<String>()
        } else {
            format!("data: {}\n\n", state.response)
        };
        let chunks = data
            .as_bytes()
            .chunks(3)
            .map(Bytes::copy_from_slice)
            .map(Ok::<_, std::io::Error>)
            .collect::<Vec<_>>();
        Response::builder()
            .header("content-type", "text/event-stream")
            .body(Body::from_stream(futures_util::stream::iter(chunks)))
            .unwrap()
    } else {
        Response::builder()
            .header("content-type", "application/json")
            .body(Body::from(bytes(&state.response)))
            .unwrap()
    }
}
async fn start_peer(stream: bool, error: bool) -> (String, Peer, tokio::task::JoinHandle<()>) {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/translators.json")).unwrap();
    let state = Peer {
        calls: Default::default(),
        response: fixture["pairs"][0]["upstream"].clone(),
        stream,
        error,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = Router::new()
        .route("/{*path}", post(peer))
        .with_state(state.clone());
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    (format!("http://{address}"), state, task)
}
fn request(source: &str, input: Value, stream: bool, operation: &str) -> ExecutionRequest {
    let payload = bytes(&input);
    ExecutionRequest {
        model: MODEL.into(),
        payload: payload.clone(),
        original_payload: payload,
        source_format: source.into(),
        response_format: source.into(),
        stream,
        operation: operation.into(),
        method: Method::POST,
        path: "/v1/chat/completions".into(),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: Some("direct".into()),
    }
}
fn provider() -> GeminiProvider {
    GeminiProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    )
}

#[tokio::test]
async fn real_loopback_generation_and_count_match_go() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/loopback.json")).unwrap();
    let translators: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/translators.json")).unwrap();
    let (base, state, task) = start_peer(false, false).await;
    let provider = provider();
    let credential = Arc::new(CredentialSnapshot {
        id: "loopback".into(),
        provider: "gemini".into(),
        attributes: BTreeMap::from([
            ("api_key".into(), "loopback-key".into()),
            ("base_url".into(), base),
        ]),
        ..Default::default()
    });
    for result in fixture["results"].as_array().unwrap() {
        let source = result["source"].as_str().unwrap();
        let input = translators["pairs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["source"] == source && p["target"] == "gemini")
            .unwrap()["input"]
            .clone();
        let ctx = Arc::new(context(source, "gemini"));
        for (operation, expected) in [
            ("generate", &result["response"]),
            ("count_tokens", &result["count"]),
        ] {
            let mut req = request(source, input.clone(), false, operation);
            req.headers.insert(
                http::header::AUTHORIZATION,
                HeaderValue::from_static("Bearer downstream-secret"),
            );
            let prepared = provider
                .prepare(
                    req,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert!(
                !prepared
                    .request
                    .headers
                    .contains_key(http::header::AUTHORIZATION)
            );
            let response = provider
                .execute(
                    prepared,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert_eq!(response.status, StatusCode::OK);
            let body = to_bytes(response.body, 1024 * 1024).await.unwrap();
            equivalent(
                serde_json::from_slice(&body).unwrap(),
                expected.clone(),
                source,
            );
        }
    }
    let calls = state.calls.lock().await;
    assert_eq!(calls.len(), fixture["calls"].as_array().unwrap().len());
    for (actual, expected) in calls.iter().zip(fixture["calls"].as_array().unwrap()) {
        assert_eq!(actual, expected);
    }
    task.abort();
}

#[tokio::test]
async fn fragmented_stream_observes_raw_usage_and_terminal_without_collecting() {
    let (base, _state, task) = start_peer(true, false).await;
    let provider = provider();
    let credential = Arc::new(CredentialSnapshot {
        id: "loopback".into(),
        provider: "gemini".into(),
        attributes: BTreeMap::from([("base_url".into(), base)]),
        ..Default::default()
    });
    let ctx = Arc::new(context("openai", "gemini"));
    let mut prepared = provider
        .prepare(
            request(
                "openai",
                json!({"model":MODEL,"messages":[{"role":"user","content":"hello"}]}),
                true,
                "generate",
            ),
            credential.clone(),
            ctx.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let observation = ExecutionObservation::default();
    prepared.observation = Some(observation.clone());
    let response = provider
        .execute(prepared, credential, ctx, CancellationToken::new())
        .await
        .unwrap();
    let body = to_bytes(response.body, 1024 * 1024).await.unwrap();
    assert!(!events([body]).is_empty());
    let observed = observation.take();
    assert!(observed.accepted && observed.terminal);
    assert_eq!(observed.primary_detail.unwrap()["input_tokens"], 11);
    task.abort();
}

#[tokio::test]
async fn upstream_error_retains_explicit_zero_retry_after_and_body() {
    let (base, _state, task) = start_peer(false, true).await;
    let provider = provider();
    let credential = Arc::new(CredentialSnapshot {
        id: "loopback".into(),
        provider: "gemini".into(),
        attributes: BTreeMap::from([("base_url".into(), base)]),
        ..Default::default()
    });
    let ctx = Arc::new(context("gemini", "gemini"));
    let prepared = provider
        .prepare(
            request(
                "gemini",
                json!({"contents":[{"role":"user","parts":[{"text":"hello"}]}]}),
                false,
                "generate",
            ),
            credential.clone(),
            ctx.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let error = match provider
        .execute(prepared, credential, ctx, CancellationToken::new())
        .await
    {
        Ok(_) => panic!("expected upstream error"),
        Err(error) => error,
    };
    assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(error.retry_after, Some(std::time::Duration::ZERO));
    assert_eq!(
        error.body,
        Bytes::from_static(b"{\"error\":{\"message\":\"quota\"}}")
    );
    task.abort();
}

#[test]
fn aicode_framing_response_and_continuation_match_pinned_go() {
    use oxyproxy_api::providers::antigravity::codec;
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/native-codec.json")).unwrap();
    assert_eq!(fixture["sha"], oxyproxy_api::core::UPSTREAM_REVISION);
    for case in fixture["requests"].as_array().unwrap() {
        let (actual, headers) = codec::aicode_request(&case["input"], false).unwrap();
        assert_eq!(actual, case["request"]);
        assert!(headers.is_empty());
        let mut v1 = case["input"].clone();
        codec::v1internal_request(&mut v1, false);
        assert_eq!(v1, case["v1internal"]);
    }
    for case in fixture["responses"].as_array().unwrap() {
        assert_eq!(codec::response(case["input"].clone()), case["response"]);
    }
    let continuation = &fixture["continuation"];
    assert_eq!(
        codec::continuation_request(
            &continuation["base"],
            continuation["token"].as_str().unwrap()
        ),
        continuation["result"]
    );
}

#[tokio::test]
async fn antigravity_native_generation_and_count_match_go() {
    use oxyproxy_api::providers::antigravity::AntigravityProvider;
    let fixture: Value = serde_json::from_str(include_str!(
        "fixtures/compat/gemini/antigravity-loopback.json"
    ))
    .unwrap();
    let state = Peer {
        calls: Default::default(),
        response: fixture["upstream"].clone(),
        stream: false,
        error: false,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/{*path}", post(peer))
        .with_state(state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let provider = AntigravityProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    );
    let mut credential = CredentialSnapshot::default();
    credential.id = "native-fixture".into();
    credential.provider = "antigravity".into();
    credential.attributes.insert("base_url".into(), base);
    credential.metadata.extend([
        ("access_token".into(), json!("native-token")),
        ("project_id".into(), json!("fixture-project")),
        ("expired".into(), json!("2099-01-01T00:00:00Z")),
    ]);
    let credential = Arc::new(credential);
    for case in fixture["results"].as_array().unwrap() {
        let source = case["source"].as_str().unwrap();
        for (operation, expected) in [("generate", "response"), ("count_tokens", "count")] {
            let ctx = Arc::new(context(source, "antigravity"));
            let mut prepared = provider
                .prepare(
                    request(source, case["input"].clone(), false, operation),
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let observation = ExecutionObservation::default();
            prepared.observation = Some(observation.clone());
            let response = provider
                .execute(prepared, credential.clone(), ctx, CancellationToken::new())
                .await
                .unwrap();
            let actual = to_bytes(response.body, 1024 * 1024).await.unwrap();
            equivalent(
                serde_json::from_slice(&actual).unwrap(),
                case[expected].clone(),
                &format!("native {source} {operation}"),
            );
            assert!(observation.take().terminal);
        }
    }
    let calls = state.calls.lock().await;
    assert_eq!(calls.len(), 6);
    assert_eq!(calls[0]["path"], "/v1internal:generateContent");
    assert_eq!(calls[1]["path"], "/v1internal:countTokens");
    assert_eq!(calls[0]["body"]["project"], "fixture-project");
    server.abort();
}

#[tokio::test]
async fn aistudio_real_websocket_relay_generation_count_and_stream() {
    use futures_util::{SinkExt, StreamExt};
    use oxyproxy_api::{
        runtime::wsrelay::{Manager, Options},
        transport::{
            ConnectionPool, ProxyConfig, TransportProfile, TransportRequest, WebSocketUpgrade,
        },
    };
    use wreq::ws::message::Message as Frame;
    let (connected, mut notifications) = tokio::sync::mpsc::unbounded_channel();
    let channel = uuid::Uuid::new_v4().to_string();
    let actual_channel = channel.clone();
    let manager = Manager::new(Options {
        provider_factory: Some(Arc::new(move |_, _| Ok(actual_channel.clone()))),
        on_connected: Some(Arc::new(move |channel| {
            connected.send(channel.to_owned()).unwrap();
        })),
        ..Default::default()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("ws://{}/v1/ws", listener.local_addr().unwrap());
    let routes = manager.routes();
    let server = tokio::spawn(async move { axum::serve(listener, routes).await.unwrap() });
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let upgrade = transport
        .websocket(
            TransportRequest {
                method: Method::GET,
                uri: uri.parse().unwrap(),
                headers: HeaderMap::new(),
                ordered_headers: Vec::new(),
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
        .unwrap();
    let WebSocketUpgrade::Connected { mut socket, .. } = upgrade else {
        panic!("relay upgrade rejected")
    };
    assert_eq!(notifications.recv().await.unwrap(), channel);
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/translators.json")).unwrap();
    let upstream = fixture["pairs"][0]["upstream"].clone();
    let peer_upstream = upstream.clone();
    let browser = tokio::spawn(async move {
        for index in 0..3 {
            let message = loop {
                match socket.next().await.unwrap().unwrap() {
                    Frame::Ping(data) => socket.send(Frame::Pong(data)).await.unwrap(),
                    Frame::Pong(_) => {}
                    frame => break serde_json::from_slice::<Value>(&frame.into_data()).unwrap(),
                }
            };
            assert_eq!(message["type"], "http_request");
            let url = message["payload"]["url"].as_str().unwrap();
            assert!(url.starts_with("https://generativelanguage.googleapis.com/v1beta/models/"));
            let id = message["id"].as_str().unwrap();
            if index == 2 {
                for (kind, payload) in [
                    (
                        "stream_start",
                        json!({"status":200,"headers":{"Content-Type":["text/event-stream"]}}),
                    ),
                    (
                        "stream_chunk",
                        json!({"data":format!("data: {peer_upstream}\n\n")}),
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
                let body = if index == 1 {
                    json!({"totalTokens":15}).to_string()
                } else {
                    peer_upstream.to_string()
                };
                socket.send(Frame::text(json!({"id":id,"type":"http_response","payload":{"status":200,"body":body}}).to_string())).await.unwrap();
            }
        }
        socket
    });
    let provider = GeminiProvider::aistudio(
        transport,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        manager.clone(),
        None,
    );
    let mut credential = CredentialSnapshot::default();
    credential.id = channel.into();
    credential.provider = "aistudio".into();
    let credential = Arc::new(credential);
    for (operation, streaming) in [
        ("generate", false),
        ("count_tokens", false),
        ("generate", true),
    ] {
        let ctx = Arc::new(context("gemini", "gemini"));
        let mut prepared = provider
            .prepare(
                request(
                    "gemini",
                    json!({"contents":[{"role":"user","parts":[{"text":"hello"}]}]}),
                    streaming,
                    operation,
                ),
                credential.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let observation = ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        let response = provider
            .execute(prepared, credential.clone(), ctx, CancellationToken::new())
            .await
            .unwrap();
        let body = to_bytes(response.body, 1024 * 1024).await.unwrap();
        if operation == "count_tokens" {
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap()["totalTokens"],
                15
            );
        } else if !streaming {
            assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), upstream);
        } else {
            assert!(String::from_utf8_lossy(&body).contains("Hello."));
        }
        assert!(observation.take().terminal);
    }
    let _socket = browser.await.unwrap();
    manager.stop();
    server.abort();
}

#[tokio::test]
async fn antigravity_typed_denials_stop_retries_and_preserve_source_scopes() {
    use oxyproxy_api::providers::antigravity::AntigravityProvider;
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/policy-grounding.json")).unwrap();
    for case in fixture["policy"].as_array().unwrap() {
        if case["credential_terminal"] != true && case["request_terminal"] != true {
            continue;
        }
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let recorded = calls.clone();
        let mut raw = case["input"].clone();
        if let Some(object) = raw.as_object_mut() {
            object.insert("message".into(), json!("TPU_EXECUTE_ERROR"));
        }
        let body = bytes(&raw);
        let router = Router::new().route(
            "/{*path}",
            post(move || {
                let calls = recorded.clone();
                let body = body.clone();
                async move {
                    calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    Response::builder()
                        .status(503)
                        .body(Body::from(body))
                        .unwrap()
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let provider = AntigravityProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let mut credential = CredentialSnapshot::default();
        credential.id = "denial-fixture".into();
        credential.provider = "antigravity".into();
        credential.attributes.insert("base_url".into(), base);
        credential.metadata.extend([
            ("access_token".into(), json!("token")),
            ("project_id".into(), json!("fixture-project")),
            ("expired".into(), json!("2099-01-01T00:00:00Z")),
        ]);
        let credential = Arc::new(credential);
        let ctx = Arc::new(context("gemini", "antigravity"));
        let prepared = provider
            .prepare(
                request(
                    "gemini",
                    json!({"contents":[{"role":"user","parts":[{"text":"hello"}]}]}),
                    false,
                    "generate",
                ),
                credential.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let error = provider
            .execute(prepared, credential, ctx, CancellationToken::new())
            .await
            .err()
            .unwrap();
        assert_eq!(error.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(error.credential_scoped, case["credential_terminal"]);
        assert_eq!(error.request_scoped, case["request_terminal"]);
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        server.abort();
    }
}

#[test]
fn antigravity_native_stream_keeps_explicit_alt_separate_from_absent_context() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/translators.json")).unwrap();
    let case = fixture["pairs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["source"] == "gemini" && case["target"] == "antigravity")
        .unwrap();
    let ctx = context("gemini", "antigravity");
    let mut state = antigravity::ResponseState::new("gemini", MODEL);
    state.native_alt = Some(String::new());
    let output = antigravity::translate_response(
        "gemini",
        MODEL,
        bytes(&case["input"]),
        bytes(&case["request"]),
        bytes(&case["upstream"]),
        &mut state,
        &ctx,
        None,
    )
    .unwrap();
    assert_eq!(output.len(), 1);
    assert_eq!(
        serde_json::from_slice::<Value>(&output[0]).unwrap(),
        case["upstream"]["response"]
    );
    state.native_alt = Some("json".into());
    let output = antigravity::translate_response(
        "gemini",
        MODEL,
        bytes(&case["input"]),
        bytes(&case["request"]),
        bytes(&json!([case["upstream"]])),
        &mut state,
        &ctx,
        None,
    )
    .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&output[0]).unwrap(),
        json!([case["upstream"]["response"]])
    );
}

#[test]
fn vertex_assembler_exact_deltas_match_pinned_go() {
    use oxyproxy_api::translate::common::vertex_partial_args::{
        ArgumentCleaner, VertexPartialArgs,
    };
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/vertex-streaming.json")).unwrap();
    assert_eq!(fixture["sha"], oxyproxy_api::core::UPSTREAM_REVISION);
    for case in fixture["assemblers"].as_array().unwrap() {
        let mut assembler = VertexPartialArgs::default();
        assembler.set_cleaner(ArgumentCleaner::for_tool(
            "fn",
            &case["original"],
            &case["translated"],
        ));
        for (index, chunk) in case["chunks"].as_array().unwrap().iter().enumerate() {
            assert_eq!(
                assembler.can_continue(chunk),
                case["accepts"][index],
                "{} continuation {index}",
                case["name"]
            );
            let (delta, done) = assembler
                .push_raw(case["raw_chunks"][index].as_str().unwrap())
                .unwrap();
            assert_eq!(
                delta, case["deltas"][index],
                "{} delta {index}",
                case["name"]
            );
            assert_eq!(done, case["done"][index], "{} done {index}", case["name"]);
        }
        assert_eq!(
            assembler.full_arguments(),
            case["full"],
            "{} full",
            case["name"]
        );
    }
}

#[test]
fn vertex_interactions_pending_signature_replay_matches_pinned_go() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/vertex-streaming.json")).unwrap();
    for case in fixture["interaction_replays"].as_array().unwrap() {
        let result = antigravity::translate_request(
            "interactions",
            MODEL,
            bytes(&case["original"]),
            false,
            &context("interactions", "antigravity"),
            None,
        )
        .unwrap();
        let actual: Value = serde_json::from_slice(&result.body).unwrap();
        assert_eq!(
            actual["request"]["contents"], case["translated"]["request"]["contents"],
            "{}",
            case["name"]
        );
    }
}

#[test]
fn vertex_assembler_rejects_overwrites_and_structural_limits() {
    use oxyproxy_api::translate::common::vertex_partial_args::VertexPartialArgs;
    for path in ["$[1025]".to_owned(), format!("${}", ".a".repeat(65))] {
        let mut assembler = VertexPartialArgs::default();
        assert!(
            assembler
                .push(&json!({"partialArgs":[{"jsonPath":path,"numberValue":1}]}))
                .is_err()
        );
    }
    let mut assembler = VertexPartialArgs::default();
    let chunk = json!({"partialArgs":[{"jsonPath":"$.a","numberValue":1}],"willContinue":true});
    assembler.push(&chunk).unwrap();
    assert!(!assembler.can_continue(&chunk));
    assert!(assembler.push(&chunk).is_err());
    assert!(
        assembler.push(&json!({})).is_err(),
        "the first structural error stays sticky"
    );
    let mut assembler = VertexPartialArgs::default();
    assert!(assembler.push(&json!({"partialArgs":[{"jsonPath":"$.a","stringValue":"x".repeat(4 * 1024 * 1024)}]})).is_err());
}

fn vertex_tool_events(source: &str, events: &[(String, Value)]) -> Vec<Value> {
    events
        .iter()
        .filter_map(|(_, event)| {
            let ty = event["type"]
                .as_str()
                .or_else(|| event["event_type"].as_str())
                .unwrap_or_default();
            if source == "openai" {
                return event
                    .pointer("/choices/0/delta/tool_calls")
                    .filter(|calls| calls.is_array())
                    .cloned();
            }
            if source == "claude" && ty.starts_with("content_block_")
                || source == "interactions" && ty.starts_with("step.")
                || source == "openai-response"
                    && (ty.starts_with("response.function_call_arguments.")
                        || ty.starts_with("response.output_item."))
            {
                let mut event = event.clone();
                event.as_object_mut().unwrap().remove("sequence_number");
                if let Some(id) = event.pointer("/content_block/id").and_then(Value::as_str) {
                    if id.starts_with("fn-")
                        || id.strip_prefix("call_").is_some_and(|id| id.len() == 32)
                    {
                        event["content_block"]["id"] = json!("<generated-tool-id>");
                    }
                }
                return Some(event);
            }
            None
        })
        .collect()
}

fn vertex_replay(source: &str, original: &Value, events: &[(String, Value)]) -> Value {
    let mut replay = original.clone();
    let mut blocks = BTreeMap::<u64, Value>::new();
    let mut arguments = BTreeMap::<u64, String>::new();
    let mut items = Vec::new();
    let mut calls = BTreeMap::<u64, Value>::new();
    for (_, event) in events {
        let index = event["index"].as_u64().unwrap_or_default();
        match event["type"]
            .as_str()
            .or_else(|| event["event_type"].as_str())
            .unwrap_or_default()
        {
            "content_block_start" => {
                blocks.insert(index, event["content_block"].clone());
            }
            "step.start" => {
                blocks.insert(index, event["step"].clone());
            }
            "content_block_delta" | "step.delta" => {
                let delta = &event["delta"];
                if let Some(fragment) = delta["partial_json"]
                    .as_str()
                    .or_else(|| delta["arguments"].as_str())
                {
                    arguments.entry(index).or_default().push_str(fragment);
                }
                if let Some(signature) = delta.get("signature") {
                    blocks.get_mut(&index).unwrap()["signature"] = signature.clone();
                }
            }
            "response.output_item.done" => items.push(event["item"].clone()),
            _ => {}
        }
        for call in event
            .pointer("/choices/0/delta/tool_calls")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let call = call.as_object().unwrap();
            let index = call["index"].as_u64().unwrap();
            let entry = calls.entry(index).or_insert_with(|| json!({"id":call["id"],"type":"function","function":{"name":call["function"]["name"],"arguments":""}}));
            let mut args = entry["function"]["arguments"].as_str().unwrap().to_owned();
            args.push_str(call["function"]["arguments"].as_str().unwrap());
            entry["function"]["arguments"] = json!(args);
            if let Some(extra) = call.get("extra_content") {
                entry["extra_content"] = extra.clone();
            }
        }
    }
    if matches!(source, "claude" | "interactions") {
        for (index, block) in &mut blocks {
            let key = match block["type"].as_str() {
                Some("tool_use") => "input",
                Some("function_call") => "arguments",
                _ => continue,
            };
            block[key] = arguments
                .get(index)
                .map(|raw| serde_json::from_str(raw).unwrap())
                .unwrap_or_else(|| json!({}));
        }
    }
    match source {
        "claude" => {
            replay["messages"] = json!([{"role":"assistant","content":blocks.into_values().collect::<Vec<_>>()},{"role":"user","content":"continue"}])
        }
        "openai" => {
            replay["messages"] = json!([{"role":"assistant","tool_calls":calls.into_values().collect::<Vec<_>>()},{"role":"user","content":"continue"}])
        }
        "openai-response" => {
            items.push(json!({"type":"message","role":"user","content":"continue"}));
            replay["input"] = json!(items);
        }
        "interactions" => {
            let mut steps: Vec<_> = blocks.into_values().collect();
            steps.push(json!({"type":"user_input","content":[{"type":"text","text":"continue"}]}));
            replay["input"] = json!(steps);
        }
        _ => unreachable!(),
    }
    replay
}

#[tokio::test]
async fn vertex_native_stream_consumers_match_pinned_tool_events() {
    use oxyproxy_api::providers::antigravity::AntigravityProvider;
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/gemini/vertex-streaming.json")).unwrap();
    for case in fixture["pairs"].as_array().unwrap() {
        let source = case["source"].as_str().unwrap();
        let target = case["target"].as_str().unwrap();
        let state = Peer {
            calls: Default::default(),
            response: case["frames"].clone(),
            stream: true,
            error: false,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let router = Router::new()
            .route("/{*path}", post(peer))
            .with_state(state.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let mut credential = CredentialSnapshot {
            id: "vertex-loopback".into(),
            provider: target.into(),
            ..Default::default()
        };
        credential.attributes.insert("base_url".into(), base);
        credential.metadata.extend([
            ("access_token".into(), json!("native-token")),
            ("project_id".into(), json!("fixture-project")),
            ("expired".into(), json!("2099-01-01T00:00:00Z")),
        ]);
        let credential = Arc::new(credential);
        let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        let gemini = GeminiProvider::new(
            transport.clone(),
            Arc::new(json!({})),
            catalogs.clone(),
            None,
        );
        let antigravity =
            AntigravityProvider::new(transport, None, Arc::new(json!({})), catalogs, None);
        let ctx = Arc::new(context(source, target));
        let req = request(source, case["original"].clone(), true, "generate");
        let mut prepared = if target == "gemini" {
            gemini
                .prepare(
                    req,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
        } else {
            antigravity
                .prepare(
                    req,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
        }
        .unwrap();
        let observation = ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        let response = if target == "gemini" {
            gemini
                .execute(
                    prepared,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
        } else {
            antigravity
                .execute(
                    prepared,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
        }
        .unwrap();
        let body = to_bytes(response.body, 1024 * 1024).await.unwrap();
        let actual = events([body]);
        let expected = events(
            case["native_events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| Bytes::from(event.as_str().unwrap().to_owned())),
        );
        assert_eq!(
            vertex_tool_events(source, &actual),
            vertex_tool_events(source, &expected),
            "{target} -> {source}"
        );
        let mut replay = vertex_replay(source, &case["original"], &actual);
        // Only the native fallback tool ID is random; replay its oracle equivalent.
        if source == "claude" {
            for (index, block) in replay["messages"][0]["content"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .enumerate()
            {
                if block["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("call_") && id.len() == 37)
                {
                    block["id"] = case["replay"]["messages"][0]["content"][index]["id"].clone();
                }
            }
            if target == "antigravity" {
                let tools: Vec<_> = replay["messages"][0]["content"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|block| block["type"] == "tool_use")
                    .collect();
                assert_eq!(tools.len(), 3, "pinned AG Claude ignores partialArgs");
                assert!(tools.iter().all(|block| block["input"] == json!({})));
                assert!(
                    !actual
                        .iter()
                        .any(|(_, event)| event["delta"]["type"] == "input_json_delta")
                );
            }
        }
        assert_eq!(
            replay, case["replay"],
            "{target} -> {source} reconstructed replay"
        );
        let replay_req = request(source, replay, true, "generate");
        let replay_prepared = if target == "gemini" {
            gemini
                .prepare(
                    replay_req,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
        } else {
            antigravity
                .prepare(
                    replay_req,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
        }
        .unwrap();
        let replay_response = if target == "gemini" {
            gemini
                .execute(
                    replay_prepared,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
        } else {
            antigravity
                .execute(
                    replay_prepared,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
        }
        .unwrap();
        to_bytes(replay_response.body, 1024 * 1024).await.unwrap();
        let calls = state.calls.lock().await;
        assert_eq!(calls.len(), 2);
        let body = calls[1]["body"].get("request").unwrap_or(&calls[1]["body"]);
        let expected = case["native_calls"][1]
            .get("request")
            .unwrap_or(&case["native_calls"][1]);
        assert_eq!(
            body["contents"], expected["contents"],
            "{target} -> {source} replay"
        );
        drop(calls);
        assert!(observation.take().terminal);
        assert_eq!(state.calls.lock().await.len(), 2);
        server.abort();
    }
}
