use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    response::Response,
    routing::post,
};
use base64::Engine;
use bytes::Bytes;
use http::{HeaderMap, Method};
use oxyproxy_api::{
    core::{CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot},
    providers::antigravity::AntigravityProvider,
    registry::catalog::Catalogs,
    translate::antigravity,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
const MODEL: &str = "gemini-3.1-flash-lite";
fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "fixtures/compat/gemini/antigravity-grounding.json"
    ))
    .unwrap()
}
fn bytes(v: &Value) -> Bytes {
    Bytes::from(serde_json::to_vec(v).unwrap())
}
fn context() -> RequestContext {
    RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "grounding".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        caller_scope: "fixture".into(),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
        scope: ScopeSnapshot::default(),
        requested_model: MODEL.into(),
        route: "/v1/messages".into(),
        source_format: "claude".into(),
        target_format: "antigravity".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
    }
}
fn events(chunks: impl IntoIterator<Item = Bytes>) -> Vec<Value> {
    let mut out = Vec::new();
    for chunk in chunks {
        let text = std::str::from_utf8(&chunk).unwrap();
        for line in text.lines() {
            if let Some(data) = line.strip_prefix("data:") {
                if let Ok(value) = serde_json::from_str(data.trim()) {
                    out.push(value);
                }
            }
        }
    }
    out
}
fn normalize(v: &mut Value, ids: &mut Vec<String>) {
    match v {
        Value::String(s) if s.starts_with("srvtoolu_") => {
            let id = if let Some(index) = ids.iter().position(|id| id == s) {
                index
            } else {
                ids.push(s.clone());
                ids.len() - 1
            };
            *s = format!("srvtoolu_<time>_{id}");
        }
        Value::Array(values) => {
            for v in values {
                normalize(v, ids)
            }
        }
        Value::Object(values) => {
            for (key, v) in values {
                if key == "id" && v.as_str().is_some_and(|s| s.starts_with("msg_")) {
                    *v = json!("<generated-message-id>");
                } else {
                    normalize(v, ids);
                }
            }
        }
        _ => {}
    }
}
fn equivalent(mut actual: Value, mut expected: Value, name: &str) {
    normalize(&mut actual, &mut Vec::new());
    normalize(&mut expected, &mut Vec::new());
    assert_eq!(actual, expected, "{name}");
}
#[test]
fn guarded_projection_matches_pinned_go() {
    let fixture = fixture();
    assert_eq!(fixture["sha"], oxyproxy_api::core::UPSTREAM_REVISION);
    let ctx = context();
    for case in fixture["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let response = antigravity::translate_nonstream(
            "claude",
            MODEL,
            bytes(&case["original"]),
            bytes(&case["translated"]),
            bytes(&case["raw"]),
            &ctx,
            None,
        )
        .unwrap();
        equivalent(
            serde_json::from_slice(&response).unwrap(),
            case["response"].clone(),
            name,
        );
        let mut state = antigravity::ResponseState::new("claude", MODEL);
        let mut chunks = Vec::new();
        for frame in case["frames"].as_array().into_iter().flatten() {
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(frame.as_str().unwrap())
                .unwrap();
            chunks.extend(
                antigravity::translate_response(
                    "claude",
                    MODEL,
                    bytes(&case["original"]),
                    bytes(&case["translated"]),
                    Bytes::from(decoded),
                    &mut state,
                    &ctx,
                    None,
                )
                .unwrap(),
            );
        }
        chunks.extend(
            antigravity::translate_response(
                "claude",
                MODEL,
                bytes(&case["original"]),
                bytes(&case["translated"]),
                Bytes::from_static(b"[DONE]"),
                &mut state,
                &ctx,
                None,
            )
            .unwrap(),
        );
        equivalent(json!(events(chunks)), case["events"].clone(), name);
    }
}
#[derive(Clone)]
struct Peer {
    fixture: Value,
    calls: Arc<Mutex<Vec<Value>>>,
}
async fn peer(State(state): State<Peer>, req: http::Request<Body>) -> Response {
    let stream = req.uri().path().contains("streamGenerateContent");
    let body = to_bytes(req.into_body(), 1024 * 1024).await.unwrap();
    state
        .calls
        .lock()
        .await
        .push(serde_json::from_slice(&body).unwrap());
    if stream {
        let text = state.fixture["frames"]
            .as_array()
            .unwrap()
            .iter()
            .map(|frame| format!("data: {frame}\n\n"))
            .collect::<String>();
        let chunks = text
            .as_bytes()
            .chunks(7)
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
            .body(Body::from(bytes(&state.fixture["raw"])))
            .unwrap()
    }
}
#[tokio::test]
async fn native_claude_loopback_preserves_distinct_requests() {
    let fixture = fixture();
    let peer = Peer {
        fixture: fixture.clone(),
        calls: Default::default(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let router = Router::new()
        .route("/{*path}", post(self::peer))
        .with_state(peer.clone());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let provider = AntigravityProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    );
    let mut credential = CredentialSnapshot::default();
    credential.id = "grounding-fixture".into();
    credential.provider = "antigravity".into();
    credential.attributes.insert("base_url".into(), base);
    credential.metadata.extend([
        ("access_token".into(), json!("fixture-token")),
        ("project_id".into(), json!("fixture-project")),
        ("expired".into(), json!("2099-01-01T00:00:00Z")),
    ]);
    let credential = Arc::new(credential);
    for (stream, search) in [(false, true), (true, true), (false, false)] {
        let mut input = fixture["original"].clone();
        if !search {
            input.as_object_mut().unwrap().remove("tools");
        }
        let payload = bytes(&input);
        let request = ExecutionRequest {
            model: MODEL.into(),
            payload: payload.clone(),
            original_payload: payload,
            source_format: "claude".into(),
            response_format: "claude".into(),
            stream,
            operation: "generate".into(),
            method: Method::POST,
            path: "/v1/messages".into(),
            headers: HeaderMap::new(),
            query: Vec::new(),
            metadata: BTreeMap::new(),
            proxy_override: Some("direct".into()),
        };
        let ctx = Arc::new(context());
        let prepared = provider
            .prepare(
                request,
                credential.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(prepared.original_payload, bytes(&input));
        let translated: Value = serde_json::from_slice(&prepared.translated_payload).unwrap();
        assert_eq!(
            translated
                .pointer("/request/tools/0/googleSearch")
                .is_some(),
            search,
            "{translated}"
        );
        let response = provider
            .execute(prepared, credential.clone(), ctx, CancellationToken::new())
            .await
            .unwrap();
        let response = to_bytes(response.body, 1024 * 1024).await.unwrap();
        if stream {
            equivalent(
                json!(events([response])),
                fixture["native_events"].clone(),
                "native stream",
            )
        } else {
            let expected = if search {
                &fixture["native_response"]
            } else {
                &fixture["cases"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|case| case["name"] == "native_only")
                    .unwrap()["response"]
            };
            equivalent(
                serde_json::from_slice(&response).unwrap(),
                expected.clone(),
                "native response",
            );
        }
    }
    let calls = peer.calls.lock().await;
    assert_eq!(calls.len(), 3);
    for call in calls.iter().take(2) {
        assert_eq!(
            call["request"]["tools"],
            fixture["translated"]["request"]["tools"]
        );
        assert_eq!(call["requestType"], "web_search")
    }
    server.abort();
}

#[test]
fn buffered_stream_does_not_invent_a_terminal_event() {
    let fixture = fixture();
    let ctx = context();
    let mut state = antigravity::ResponseState::new("claude", MODEL);
    let frame = bytes(&fixture["frames"][0]);
    let chunks = antigravity::translate_response(
        "claude",
        MODEL,
        bytes(&fixture["original"]),
        bytes(&fixture["translated"]),
        frame,
        &mut state,
        &ctx,
        None,
    )
    .unwrap();
    let events = events(chunks);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["type"], "message_start");
    assert_eq!(events[0]["message"]["usage"]["output_tokens"], 0);
    assert!(!state.gemini.terminal);
}
