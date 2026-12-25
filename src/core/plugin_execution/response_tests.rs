use super::*;
use crate::{
    core::{ScopeSnapshot, execution::rewrite_response_model},
    plugin::{HostDispatcher, NativePlugin, adapters::PluginAdapter, stream::StreamBridge},
};
use http::{HeaderMap, HeaderValue, Method};
use http_body_util::BodyExt;
use serde_json::json;
use std::{collections::BTreeMap, process::Command};

fn context() -> RequestContext {
    RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "response-parity".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: "test-model".into(),
        route: "/v1/chat/completions".into(),
        source_format: "openai".into(),
        target_format: "openai".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "test".into(),
        client_key_hash: None,
        request_capture: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
    }
}

fn request(stream: bool) -> ExecutionRequest {
    ExecutionRequest {
        model: "test-model".into(),
        payload: Bytes::from_static(br#"{"model":"test-model","messages":[],"final":true}"#),
        original_payload: Bytes::from_static(
            br#"{"model":"client-model","messages":[],"original":true}"#,
        ),
        source_format: "openai".into(),
        response_format: "openai".into(),
        stream,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1/chat/completions".into(),
        headers: HeaderMap::new(),
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}

fn response(body: Body) -> ExecutionResponse {
    let mut headers = HeaderMap::new();
    headers.append("x-duplicate", HeaderValue::from_static("first"));
    headers.append("x-duplicate", HeaderValue::from_static("second"));
    ExecutionResponse {
        status: StatusCode::CREATED,
        headers,
        body,
        incomplete: true,
        metadata: BTreeMap::from([("attribution".into(), json!({"provider":"fixture"}))]),
    }
}

async fn body(response: ExecutionResponse) -> Bytes {
    response.body.collect().await.unwrap().to_bytes()
}

#[tokio::test]
async fn native_nonstream_preserves_envelope_and_converts_both_directions() {
    let request = request(false);
    let chat = json!({"id":"chat-fixed","object":"chat.completion","created":123,"model":"test-model",
        "choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],
        "usage":{"prompt_tokens":7,"completion_tokens":2,"total_tokens":9}});
    let converted = translate(
        response(Body::from(chat.to_string())),
        &request,
        "openai",
        "claude",
        Arc::new(context()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(converted.status, StatusCode::CREATED);
    assert!(converted.incomplete);
    assert_eq!(
        converted
            .headers
            .get_all("x-duplicate")
            .iter()
            .map(|value| value.to_str().unwrap())
            .collect::<Vec<_>>(),
        ["first", "second"]
    );
    assert_eq!(
        converted.metadata["attribution"],
        json!({"provider":"fixture"})
    );
    let claude: Value = serde_json::from_slice(&body(converted).await).unwrap();
    assert_eq!(claude["content"][0]["text"], "hello");
    assert_eq!(claude["usage"]["input_tokens"], 7);
    let converted = translate(
        response(Body::from(claude.to_string())),
        &request,
        "claude",
        "openai-response",
        Arc::new(context()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let responses: Value = serde_json::from_slice(&body(converted).await).unwrap();
    assert_eq!(responses["output"][0]["content"][0]["text"], "hello");
    assert_eq!(
        responses["usage"]["input_tokens_details"]["cached_tokens"],
        0
    );
    assert!(responses["usage"]["output_tokens_details"]["reasoning_tokens"].is_number());
}

#[test]
fn count_precedence_validation_and_registered_routes() {
    for count in [0, i64::MAX] {
        let value =
            Bytes::from(json!({"usage":{"prompt_tokens":count},"input_tokens":13}).to_string());
        let converted: Value =
            serde_json::from_slice(&translate_count("openai", "claude", &value).unwrap()).unwrap();
        assert_eq!(converted["input_tokens"], count);
        let value = Bytes::from(json!({"response":{"usage":{"input_tokens":count}}}).to_string());
        let converted: Value =
            serde_json::from_slice(&translate_count("codex", "gemini", &value).unwrap()).unwrap();
        assert_eq!(converted["totalTokens"], count);
        assert_eq!(converted["promptTokensDetails"][0]["tokenCount"], count);
    }
    for invalid in ["-1", "1.5", "\"1\"", "9223372036854775808"] {
        let value = Bytes::from(format!("{{\"input_tokens\":{invalid}}}"));
        assert!(translate_count("claude", "gemini", &value).is_none());
    }
    for field in ["choices", "content", "candidates", "output"] {
        let value = Bytes::from(json!({"input_tokens":7, (field):[]}).to_string());
        assert!(translate_count("claude", "gemini", &value).is_none());
    }
    assert!(
        translate_count(
            "claude",
            "gemini",
            &Bytes::from_static(br#"{"input_tokens":7,"response":{"output":[]}}"#)
        )
        .is_none()
    );
    assert!(
        translate_count(
            "custom",
            "claude",
            &Bytes::from_static(br#"{"input_tokens":7}"#)
        )
        .is_none()
    );
    let value = Bytes::from_static(
        br#"{"totalTokens":2,"usageMetadata":{"promptTokenCount":3},"input_tokens":4}"#,
    );
    let converted: Value =
        serde_json::from_slice(&translate_count("gemini", "claude", &value).unwrap()).unwrap();
    assert_eq!(converted["input_tokens"], 2);
    let converted: Value = serde_json::from_slice(
        &translate_count(
            "claude",
            "gemini",
            &Bytes::from_static(br#"{"input_tokens":5}"#),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(converted["promptTokensDetails"][0]["tokenCount"], 5);
}

#[tokio::test]
async fn chat_deframes_fragmentation_drops_done_and_preserves_bare_boundaries() {
    let chunks = [
        "da",
        "ta: {\"first\":1}\r\n\r",
        "\n: keepalive\n\ndata: {\"second\":2}\n\ndata: [DONE]\n\ndata: {\"ignored\":3}\n\n",
    ];
    let stream = stream::iter(
        chunks.map(|chunk| Ok::<_, std::io::Error>(Bytes::from_static(chunk.as_bytes()))),
    );
    let converted = translate(
        response(Body::from_stream(stream)),
        &request(true),
        "openai",
        "openai",
        Arc::new(context()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let mut chunks = converted.body.into_data_stream();
    assert_eq!(chunks.next().await.unwrap().unwrap(), "{\"first\":1}");
    assert_eq!(chunks.next().await.unwrap().unwrap(), "{\"second\":2}");
    assert!(chunks.next().await.is_none());
    let bare = ["{\"first\":1}", "{\"second\":2}", "\n{\n \"third\": 3\n}"];
    let stream = stream::iter(
        bare.map(|chunk| Ok::<_, std::io::Error>(Bytes::from_static(chunk.as_bytes()))),
    );
    let converted = translate(
        response(Body::from_stream(stream)),
        &request(true),
        "openai",
        "openai",
        Arc::new(context()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let mut chunks = converted.body.into_data_stream();
    for expected in bare {
        assert_eq!(chunks.next().await.unwrap().unwrap(), expected.trim());
    }
    assert!(chunks.next().await.is_none());
}

#[tokio::test]
async fn partial_event_flushes_before_structured_error_and_cancellation_drops_body() {
    let mut error = failure(StatusCode::TOO_MANY_REQUESTS, "quota", "quota exhausted");
    error
        .headers
        .insert("retry-after", HeaderValue::from_static("17"));
    error.retry_after = Some(std::time::Duration::from_secs(17));
    let stream = stream::iter([
        Ok(Bytes::from_static(b"data: {\"partial\":true}\r")),
        Err(error.clone()),
    ]);
    let converted = translate(
        response(Body::from_stream(stream)),
        &request(true),
        "openai",
        "openai",
        Arc::new(context()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let mut chunks = converted.body.into_data_stream();
    assert_eq!(chunks.next().await.unwrap().unwrap(), "{\"partial\":true}");
    let actual = chunks.next().await.unwrap().unwrap_err();
    let actual = ExecutionError::from_body_error(&actual).unwrap();
    assert_eq!(actual.status, error.status);
    assert_eq!(actual.body, error.body);
    assert_eq!(actual.retry_after, error.retry_after);
    assert_eq!(actual.headers, error.headers);
    let cancelled = CancellationToken::new();
    let converted = translate(
        response(Body::from_stream(stream::pending::<
            Result<Bytes, std::io::Error>,
        >())),
        &request(true),
        "openai",
        "openai",
        Arc::new(context()),
        cancelled.clone(),
    )
    .await
    .unwrap();
    cancelled.cancel();
    assert!(converted.body.into_data_stream().next().await.is_none());
}

#[tokio::test]
async fn cross_format_stream_keeps_tool_state_and_eof_finishes_responses() {
    let values = [
        json!({"id":"chat-fixed","created":123,"model":"test-model","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_fixed","type":"function","function":{"name":"lookup","arguments":"{\"q\":"}}]}}]}),
        json!({"id":"chat-fixed","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"value\"}"}}]},"finish_reason":"tool_calls"}]}),
    ];
    let chunks = stream::iter(
        values
            .into_iter()
            .map(|value| Ok::<_, std::io::Error>(Bytes::from(format!("data: {value}\n\n")))),
    );
    let converted = translate(
        response(Body::from_stream(chunks)),
        &request(true),
        "openai",
        "openai-response",
        Arc::new(context()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let output = body(converted).await;
    let events: Vec<Value> = output
        .split(|byte| *byte == b'\n')
        .filter_map(|line| {
            line.strip_prefix(b"data: ")
                .and_then(|line| serde_json::from_slice(line).ok())
        })
        .collect();
    assert!(
        events
            .iter()
            .any(|event| event["type"] == "response.function_call_arguments.delta")
    );
    let tool = events
        .iter()
        .find(|event| {
            event["type"] == "response.output_item.done" && event["item"]["type"] == "function_call"
        })
        .unwrap();
    assert_eq!(tool["item"]["call_id"], "call_fixed");
    assert_eq!(tool["item"]["arguments"], "{\"q\":\"value\"}");
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "response.completed")
            .count(),
        1
    );
    let sequences: Vec<_> = events
        .iter()
        .filter_map(|event| event["sequence_number"].as_u64())
        .collect();
    assert!(sequences.windows(2).all(|pair| pair[0] < pair[1]));
}

#[test]
fn responses_usage_defaults_preserve_framing_and_compaction() {
    let raw = Bytes::from_static(b"event: response.completed\r\ndata: {\"type\":\"response.completed\",\"response\":{\"usage\":{\"input_tokens\":4,\"input_tokens_details\":{\"cached_tokens\":2}}}}\r\n\r\n");
    let updated = ensure_responses_usage(raw);
    assert!(updated.starts_with(b"event: response.completed\r\ndata: "));
    assert!(updated.ends_with(b"\r\n\r\n"));
    let value: Value = serde_json::from_slice(&codex::event_data(&updated)).unwrap();
    assert_eq!(
        value["response"]["usage"]["input_tokens_details"]["cached_tokens"],
        2
    );
    assert_eq!(
        value["response"]["usage"]["output_tokens_details"]["reasoning_tokens"],
        0
    );
    let compaction =
        Bytes::from_static(br#"{ "object": "response.compaction", "usage": {"input_tokens": 2} }"#);
    assert_eq!(ensure_responses_usage(compaction.clone()), compaction);
}

#[tokio::test]
async fn count_fallback_and_same_format_remain_native_messages() {
    let raw = Bytes::from_static(br#"{ "usage": {"prompt_tokens": 3}, "choices": [{"message":{"content":"hello"},"finish_reason":"stop"}] }"#);
    let mut request = request(false);
    request.operation = "count_tokens".into();
    let same = translate(
        response(Body::from(raw.clone())),
        &request,
        "openai",
        "openai",
        Arc::new(context()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(body(same).await, raw);
    let different = translate(
        response(Body::from(raw)),
        &request,
        "openai",
        "claude",
        Arc::new(context()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let value: Value = serde_json::from_slice(&body(different).await).unwrap();
    assert_eq!(value["content"][0]["text"], "hello");
}

struct HookFixture {
    _directory: tempfile::TempDir,
    adapter: Arc<PluginAdapter>,
    calls: tokio::sync::mpsc::UnboundedReceiver<(String, Value)>,
}
impl HookFixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let library = directory.path().join(if cfg!(target_os = "macos") {
            "response-hooks.dylib"
        } else {
            "response-hooks.so"
        });
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg("tests/fixtures/plugin/response_hooks.c")
            .arg("-o")
            .arg(&library)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (send, calls) = tokio::sync::mpsc::unbounded_channel();
        let callback: Arc<HostDispatcher> = Arc::new(move |_, method, bytes| {
            assert_eq!(method, "host.log");
            let value: Value = serde_json::from_slice(bytes).unwrap();
            send.send((
                value["method"].as_str().unwrap().to_owned(),
                value["request"].clone(),
            ))
            .unwrap();
            Ok(br#"{"ok":true,"result":{}}"#.to_vec())
        });
        let bridge = StreamBridge::new(tokio::runtime::Handle::current(), callback);
        let native = NativePlugin::load("response-hooks", &library, bridge.dispatcher()).unwrap();
        let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
            .await
            .unwrap();
        Self {
            _directory: directory,
            adapter,
            calls,
        }
    }
}

#[tokio::test]
async fn hooks_keep_pair_originals_and_native_precedence_with_same_format_bypass() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let mut fixture = HookFixture::new().await;
    let hooks = Arc::new(TranslationHooks::new(Arc::from([fixture.adapter.clone()])));
    let mut context = context();
    context.translation_hooks = Some(hooks.clone());
    let request = request(false);
    let raw = Bytes::from_static(br#"{"choices":[{"message":{"content":"before-native"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4}}"#);
    let converted = translate(
        response(Body::from(raw.clone())),
        &request,
        "openai",
        "claude",
        Arc::new(context.clone()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let value: Value = serde_json::from_slice(&body(converted).await).unwrap();
    assert_eq!(value["content"][0]["text"], "before-native");
    let before = fixture.calls.recv().await.unwrap();
    let after = fixture.calls.recv().await.unwrap();
    assert_eq!(before.0, "response.normalize_before");
    assert_eq!(after.0, "response.normalize_after");
    for (_, call) in [&before, &after] {
        assert_eq!(call["FromFormat"], "openai");
        assert_eq!(call["ToFormat"], "claude");
        assert_eq!(
            STANDARD
                .decode(call["OriginalRequest"].as_str().unwrap())
                .unwrap(),
            request.original_payload
        );
        assert_eq!(
            STANDARD
                .decode(call["TranslatedRequest"].as_str().unwrap())
                .unwrap(),
            request.payload
        );
    }
    let normalized: Value =
        serde_json::from_slice(&STANDARD.decode(after.1["Body"].as_str().unwrap()).unwrap())
            .unwrap();
    assert_eq!(normalized["content"][0]["text"], "before-native");
    assert!(fixture.calls.try_recv().is_err());
    let same = translate(
        response(Body::from(raw.clone())),
        &request,
        "openai",
        "openai",
        Arc::new(context.clone()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(body(same).await, raw);
    assert!(fixture.calls.try_recv().is_err());
    let translated = translate(
        response(Body::from("unknown")),
        &request,
        "custom-output",
        "custom-request",
        Arc::new(context.clone()),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(body(translated).await, "translated-by-plugin");
    for method in [
        "response.normalize_before",
        "response.translate",
        "response.normalize_after",
    ] {
        let (actual, pair) = fixture.calls.recv().await.unwrap();
        assert_eq!(actual, method);
        assert_eq!(pair["FromFormat"], "custom-output");
        assert_eq!(pair["ToFormat"], "custom-request");
    }
    context.translation_hooks = Some(Arc::new(hooks.except("response-hooks")));
    let nested = translate(
        response(Body::from("nested")),
        &request,
        "custom-output",
        "custom-request",
        Arc::new(context),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(body(nested).await, "nested");
    assert!(fixture.calls.try_recv().is_err());
}

#[tokio::test]
async fn same_format_claude_stream_runs_hooks_and_declined_translation_falls_back() {
    let mut fixture = HookFixture::new().await;
    let mut context = context();
    context.translation_hooks = Some(Arc::new(TranslationHooks::new(Arc::from([fixture
        .adapter
        .clone()]))));
    let chunks = stream::iter([Ok::<_, std::io::Error>(Bytes::from_static(b"decline"))]);
    let converted = translate(
        response(Body::from_stream(chunks)),
        &request(true),
        "claude",
        "claude",
        Arc::new(context),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(body(converted).await, "decline");
    for method in [
        "response.normalize_before",
        "response.translate",
        "response.normalize_after",
    ] {
        let (actual, input) = fixture.calls.recv().await.unwrap();
        assert_eq!(actual, method);
        assert_eq!(input["FromFormat"], "claude");
        assert_eq!(input["ToFormat"], "claude");
        assert_eq!(input["Stream"], true);
    }
    assert!(fixture.calls.try_recv().is_err());
}

#[test]
fn availability_uses_registered_response_routes_not_request_pairs() {
    assert!(has_native_transform("openai", "openai"));
    assert!(has_native_transform("gemini", "gemini"));
    assert!(has_native_transform("interactions", "interactions"));
    assert!(!has_native_transform("claude", "claude"));
    assert!(!has_native_transform("codex", "codex"));
    assert!(!has_native_transform("openai-response", "openai"));
    assert!(has_native_transform("openai-response", "interactions"));
}

#[tokio::test]
async fn force_mapped_model_rewrites_nonstream_and_incremental_sse_without_touching_payloads() {
    let target: Arc<str> = Arc::from("client-alias");
    let nonstream = rewrite_response_model(
        response(Body::from(json!({
            "model": "upstream-model",
            "modelVersion": "upstream-model",
            "response": {"model": "upstream-model", "modelVersion": "upstream-model", "output": [{"arguments": "upstream-model"}]},
            "message": {"model": "upstream-model"},
            "interaction": {"model": "upstream-model"},
            "usage": {"total_tokens": 3}
        }).to_string())),
        target.clone(),
        false,
    );
    let value: Value = serde_json::from_slice(&body(nonstream).await).unwrap();
    assert_eq!(value["response"]["model"], target.as_ref());
    assert_eq!(value["modelVersion"], target.as_ref());
    assert_eq!(value["response"]["modelVersion"], target.as_ref());
    assert_eq!(value["message"]["model"], target.as_ref());
    assert_eq!(value["interaction"]["model"], target.as_ref());
    assert_eq!(
        value["response"]["output"][0]["arguments"],
        "upstream-model"
    );
    assert_eq!(value["usage"]["total_tokens"], 3);
    let first = Bytes::from_static(
        b"event: response.completed\r\ndata: {\"response\":{\"model\":\"upstream",
    );
    let second =
        Bytes::from_static(b"-model\",\"output\":[{\"arguments\":\"upstream-model\"}]}}\r\n\r\n");
    let streamed = rewrite_response_model(
        response(Body::from_stream(stream::iter([
            Ok::<_, axum::Error>(first),
            Ok(second),
        ]))),
        target.clone(),
        true,
    );
    let bytes = body(streamed).await;
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.starts_with("event: response.completed\r\ndata: "));
    assert!(text.ends_with("\r\n\r\n"));
    let event: Value = serde_json::from_str(text.split_once("data: ").unwrap().1.trim()).unwrap();
    assert_eq!(event["response"]["model"], target.as_ref());
    assert_eq!(
        event["response"]["output"][0]["arguments"],
        "upstream-model"
    );
}
