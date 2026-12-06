use axum::{Router, body::Body, extract::State, routing::post};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Method, StatusCode};
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionObservation, ExecutionRequest, RequestContext, ScopeSnapshot,
    },
    providers::meta::MetaProvider,
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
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
            assert!(!usage.terminal);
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
