use super::*;
use crate::{
    core::{ExecutionRequest, RequestContext, ScopeSnapshot},
    logging::{Logger, LoggingConfig, RequestInfo},
    providers::PreparedState,
    registry::catalog::Catalogs,
};
use http::{HeaderValue, Method};
use http_body_util::BodyExt;
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicUsize, Ordering},
    task::Poll,
};

async fn state() -> Arc<super::super::request::PreparedState> {
    let context = Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "test".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: "devin/swe-2".into(),
        route: "/v1/responses".into(),
        source_format: "interactions".into(),
        target_format: "interactions".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "".into(),
        client_key_hash: None,
        request_capture: None,
    });
    let mut credential = CredentialSnapshot::default();
    credential
        .attributes
        .insert("api_key".into(), "private-key".into());
    let payload = Bytes::from_static(
        br#"{"input":[{"type":"user_input","content":[{"type":"text","text":"hi"}]}]}"#,
    );
    let prepared = super::super::request::prepare(
        ExecutionRequest {
            model: "devin/swe-2".into(),
            payload: payload.clone(),
            original_payload: payload,
            source_format: "interactions".into(),
            response_format: "interactions".into(),
            stream: true,
            operation: "generate".into(),
            method: Method::POST,
            path: "/v1/responses".into(),
            headers: HeaderMap::new(),
            query: vec![],
            metadata: BTreeMap::new(),
            proxy_override: None,
        },
        Arc::new(credential),
        context,
        &json!({}),
        &Catalogs::embedded().unwrap(),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    match prepared.state.unwrap() {
        PreparedState::Devin(state) => state,
        _ => panic!("Devin state required"),
    }
}
#[tokio::test]
async fn dangling_stream_is_pull_driven_cancels_and_keeps_real_usage_without_terminal() {
    let mut text = Vec::new();
    wire::put_string(3, "hello", &mut text);
    let mut usage = Vec::new();
    for (field, count) in [(2, 100), (3, 7), (4, 5), (5, 10)] {
        wire::put_varint(field, count, &mut usage);
    }
    let mut delta = Vec::new();
    wire::put_bytes(7, &usage, &mut delta);
    let mut chunks = VecDeque::from([wire::envelope(0, &text), wire::envelope(0, &delta)]);
    let polls = Arc::new(AtomicUsize::new(0));
    let counter = polls.clone();
    let input = Body::from_stream(futures_util::stream::poll_fn(move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
        match chunks.pop_front() {
            Some(chunk) => Poll::Ready(Some(Ok::<_, std::io::Error>(chunk))),
            None => Poll::Pending,
        }
    }));
    let observation = ExecutionObservation::default();
    let cancel = CancellationToken::new();
    let reader = Reader {
        input: input.into_data_stream(),
        pending: BytesMut::new(),
        observation: Some(observation.clone()),
        capture: None,
        cancel: cancel.clone(),
    };
    let body = super::super::streaming::body(
        reader,
        state().await,
        Arc::new(CredentialSnapshot::default()),
    )
    .await
    .unwrap();
    assert_eq!(
        polls.load(Ordering::SeqCst),
        1,
        "bootstrap must not drain upstream"
    );
    let mut output = body.into_data_stream();
    let mut emitted = Vec::new();
    for _ in 0..3 {
        emitted.extend_from_slice(&output.next().await.unwrap().unwrap());
    }
    assert_eq!(
        polls.load(Ordering::SeqCst),
        1,
        "downstream queue drains before another upstream poll"
    );
    let mut next = Box::pin(output.next());
    assert!(matches!(futures_util::poll!(next.as_mut()), Poll::Pending));
    drop(next);
    assert_eq!(polls.load(Ordering::SeqCst), 3);
    drop(output);
    assert!(cancel.is_cancelled());
    let observed = observation.take();
    assert!(observed.failed && observed.accepted && !observed.terminal);
    let detail = observed.primary_detail.unwrap();
    assert_eq!(detail["input_tokens"], 115);
    assert_eq!(detail["output_tokens"], 7);
    let emitted = String::from_utf8(emitted).unwrap();
    assert!(emitted.contains("hello"));
    assert!(!emitted.contains("interaction.completed") && !emitted.contains("[DONE]"));
}
#[tokio::test]
async fn fragmented_reader_captures_raw_bytes_and_cancellation_wakes_hung_frame() {
    let directory = tempfile::tempdir().unwrap();
    let logger = Logger::new(LoggingConfig {
        request_log: true,
        commercial_mode: false,
        error_logs_max_files: 10,
        logs_max_total_size_mb: 0,
        directory: directory.path().into(),
        version: "test".into(),
    });
    let capture = logger
        .begin(RequestInfo::new(
            "/v1/responses".into(),
            "POST".into(),
            HeaderMap::new(),
            "devin-capture".into(),
        ))
        .unwrap()
        .unwrap();
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::AUTHORIZATION,
        HeaderValue::from_static("Basic private-key-private-key"),
    );
    capture.add_redaction("private-key");
    let attempt = capture
        .record_api_request(crate::logging::UpstreamRequest {
            url: "http://127.0.0.1/devin",
            method: "POST",
            headers: &headers,
            body: b"private-key",
            provider: "devin",
            auth_id: "test",
            auth_label: "",
            auth_type: "api_key",
            auth_value: "",
        })
        .unwrap()
        .unwrap();
    let mut delta = Vec::new();
    wire::put_string(3, "hello", &mut delta);
    let raw = wire::envelope(0, &delta);
    let chunks = raw
        .iter()
        .map(|byte| Ok::<_, std::io::Error>(Bytes::copy_from_slice(&[*byte])))
        .collect::<Vec<_>>();
    let input = Body::from_stream(
        futures_util::stream::iter(chunks).chain(futures_util::stream::pending()),
    );
    let cancel = CancellationToken::new();
    let mut reader = Reader {
        input: input.into_data_stream(),
        pending: BytesMut::new(),
        observation: None,
        capture: Some(attempt),
        cancel: cancel.clone(),
    };
    assert_eq!(reader.frame().await.unwrap().unwrap().payload, delta);
    let mut waiting = Box::pin(reader.frame());
    assert!(matches!(
        futures_util::poll!(waiting.as_mut()),
        Poll::Pending
    ));
    cancel.cancel();
    assert_eq!(
        waiting.await.unwrap_err().status,
        StatusCode::REQUEST_TIMEOUT
    );
    capture.response_metadata(200, &HeaderMap::new());
    let path = logger.finish(&capture).await.unwrap().unwrap();
    let log = std::fs::read(path).unwrap();
    assert!(log.windows(raw.len()).any(|part| part == raw.as_ref()));
    assert!(
        !log.windows(b"private-key".len())
            .any(|part| part == b"private-key")
    );
}
#[test]
fn patch_diagnostics_never_copy_tool_text_ids_or_errors() {
    let mut accumulator = Accumulator::default();
    let mut delta = wire::Delta::default();
    delta.tools.push(wire::Tool {
        id: "PRIVATE_ID".into(),
        name: "apply_patch".into(),
        invalid_json: "*** Begin Patch\n*** Add File: PRIVATE_PATH\n+PRIVATE_BODY".into(),
        invalid_error: "invalid character PRIVATE_ERROR".into(),
        ..Default::default()
    });
    accumulator.push(&delta, None);
    let (error, diagnostic) = accumulator.patch_failure(
        &["apply_patch".into()],
        super::super::failure(StatusCode::BAD_GATEWAY, "PRIVATE_ERROR"),
    );
    let diagnostic = diagnostic.unwrap();
    assert!(diagnostic.contains("shape=raw_patch") && diagnostic.contains("invalid_character"));
    assert!(!diagnostic.contains("PRIVATE"));
    assert!(!error.message.contains("PRIVATE"));
}
