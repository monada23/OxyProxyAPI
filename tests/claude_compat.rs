use bytes::Bytes;
use http::{HeaderMap, Method};
use oxyproxy_api::{
    core::{CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot},
    providers::claude::ClaudeProvider,
    registry::catalog::Catalogs,
    translate::claude::{self, ResponseState},
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

fn context(source: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("oracle"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from("claude-test"),
        route: Arc::from("/v1/messages"),
        source_format: Arc::from(source),
        target_format: Arc::from("claude"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from(""),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}
fn normalize_time(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                if matches!(
                    key.as_str(),
                    "created" | "created_at" | "createTime" | "updated"
                ) {
                    *value = json!("<time>");
                } else {
                    normalize_time(value);
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                normalize_time(value);
            }
        }
        _ => {}
    }
}
fn payload(bytes: &[u8]) -> Value {
    let raw = claude::event_data(bytes);
    serde_json::from_slice(if raw.is_empty() { bytes } else { &raw }).unwrap()
}
#[test]
fn target_claude_request_pairs_match_go() {
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/claude/requests.json")).unwrap();
    for fixture in fixtures["requests"].as_array().unwrap() {
        let source = fixture["source"].as_str().unwrap();
        let model = fixture["model"].as_str().unwrap();
        let actual = claude::translate_request(
            source,
            model,
            Bytes::from(fixture["input"].to_string()),
            true,
            &context(source),
            None,
        )
        .unwrap();
        let actual: Value = serde_json::from_slice(&actual.body).unwrap();
        assert_eq!(actual, fixture["output"], "{}", fixture["name"]);
    }
}
#[test]
fn target_claude_nonstream_pairs_match_go() {
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/claude/responses.json")).unwrap();
    for fixture in fixtures.as_array().unwrap() {
        let source = fixture["source"].as_str().unwrap();
        let actual = claude::translate_nonstream(
            source,
            "claude-test",
            Bytes::from_static(b"{}"),
            Bytes::from_static(b"{}"),
            Bytes::from(fixture["input"].to_string()),
            &context(source),
            None,
        )
        .unwrap();
        let mut actual: Value = serde_json::from_slice(&actual).unwrap();
        let mut expected = fixture["output"].clone();
        normalize_time(&mut actual);
        normalize_time(&mut expected);
        assert_eq!(actual, expected, "{source}");
    }
}
#[test]
fn target_claude_stream_pairs_match_go_event_order() {
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/claude/streams.json")).unwrap();
    for fixture in fixtures.as_array().unwrap() {
        let source = fixture["source"].as_str().unwrap();
        let context = context(source);
        let original = Bytes::from_static(b"{}");
        let mut state = ResponseState::new(
            source,
            "claude-test",
            original.clone(),
            original.clone(),
            &context,
            None,
        );
        for (index, event) in fixture["events"].as_array().unwrap().iter().enumerate() {
            let frame = Bytes::from(format!(
                "event: {}\ndata: {event}\n\n",
                event["type"].as_str().unwrap()
            ));
            let actual = claude::translate_response(
                source,
                "claude-test",
                original.clone(),
                original.clone(),
                frame,
                &mut state,
                &context,
                None,
            )
            .unwrap();
            let mut actual: Vec<Value> = actual.iter().map(|b| payload(b)).collect();
            let mut expected: Vec<Value> = fixture["outputs"][index]
                .as_array()
                .into_iter()
                .flatten()
                .map(|v| payload(v.as_str().unwrap().as_bytes()))
                .collect();
            for value in actual.iter_mut().chain(expected.iter_mut()) {
                normalize_time(value);
            }
            assert_eq!(actual, expected, "{source} event {index}");
        }
        assert!(state.terminal);
    }
}
#[test]
fn native_unknown_json_is_retained_and_count_shape_is_native() {
    let bytes=Bytes::from_static(br#"{"model":"claude-test","messages":[{"role":"user","content":"Hello","future_message":{"value":1}}],"future_root":{"raw":123456789012345678901234567890}}"#);
    let output = claude::translate_request(
        "claude",
        "claude-test",
        bytes.clone(),
        false,
        &context("claude"),
        None,
    )
    .unwrap();
    assert_eq!(output.body, bytes);
    assert_eq!(
        claude::translate_count("claude", 13, Bytes::from_static(b"{\"input_tokens\":13}")),
        Bytes::from_static(b"{\"input_tokens\":13}")
    );
    assert_eq!(
        payload(&claude::translate_count("gemini", 13, Bytes::new())),
        json!({"totalTokens":13})
    );
}
#[tokio::test]
async fn prepare_freezes_billing_model_and_tier_before_send() {
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let catalogs = Arc::new(Catalogs::embedded().unwrap());
    let directory = tempfile::tempdir().unwrap();
    let kv = Arc::new(
        oxyproxy_api::runtime::kv::BoltStore::open(&directory.path().join("kv.db")).unwrap(),
    );
    let provider = ClaudeProvider::new(
        transport,
        None,
        Arc::new(json!({})),
        catalogs,
        oxyproxy_api::providers::claude::ClaudeState::Local(kv),
    );
    let mut credential = CredentialSnapshot::default();
    credential.provider = Arc::from("claude");
    credential
        .attributes
        .insert("api_key".into(), "fixture-api-key".into());
    credential
        .attributes
        .insert("base_url".into(), "http://127.0.0.1:18499".into());
    let request=ExecutionRequest{model:Arc::from("claude-test"),original_payload:Bytes::new(),payload:Bytes::from_static(br#"{"model":"caller-alias","max_tokens":100,"speed":"fast","messages":[{"role":"user","content":"Hello"}],"future":{"present":true}}"#),source_format:Arc::from("claude"),response_format:Arc::from("claude"),stream:false,operation:Arc::from("generate"),method:Method::POST,path:Arc::from("/v1/messages"),headers:HeaderMap::new(),query:vec![],metadata:BTreeMap::new(),proxy_override:None};
    let prepared = provider
        .prepare(
            request,
            Arc::new(credential),
            context("claude"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(prepared.upstream_model.as_ref(), "claude-test");
    assert_eq!(prepared.service_tier.as_ref(), "fast");
    let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    assert_eq!(body["model"], prepared.upstream_model.as_ref());
    assert_eq!(body["future"], json!({"present":true}));
    assert_eq!(
        prepared.request.headers["authorization"],
        "Bearer fixture-api-key"
    );
    assert!(
        prepared.request.headers["anthropic-beta"]
            .to_str()
            .unwrap()
            .contains("fast-mode-2026-02-01")
    );
}

#[tokio::test]
async fn prepare_api_key_headers_match_go() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/claude/executor.json")).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let kv = Arc::new(
        oxyproxy_api::runtime::kv::BoltStore::open(&directory.path().join("kv.db")).unwrap(),
    );
    let provider = ClaudeProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        oxyproxy_api::providers::claude::ClaudeState::Local(kv),
    );
    let mut credential = CredentialSnapshot::default();
    credential.provider = Arc::from("claude");
    credential
        .attributes
        .insert("api_key".into(), "fixture-api-key".into());
    credential
        .attributes
        .insert("base_url".into(), "https://api.anthropic.com".into());
    let request = ExecutionRequest {
        model: Arc::from("claude-test"),
        original_payload: Bytes::new(),
        payload: Bytes::from_static(
            br#"{"model":"claude-test","max_tokens":10,"messages":[{"role":"user","content":"Hello"}]}"#,
        ),
        source_format: Arc::from("claude"),
        response_format: Arc::from("claude"),
        stream: false,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/messages"),
        headers: HeaderMap::new(),
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: None,
    };
    let prepared = provider
        .prepare(
            request,
            Arc::new(credential),
            context("claude"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    for (name, values) in fixture["api_key_headers"].as_object().unwrap() {
        let actual: Vec<_> = prepared
            .request
            .headers
            .get_all(name.as_str())
            .iter()
            .map(|value| value.to_str().unwrap())
            .collect();
        let expected: Vec<_> = values
            .as_array()
            .unwrap()
            .iter()
            .map(|value| value.as_str().unwrap())
            .collect();
        assert_eq!(actual, expected, "{name}");
    }
    let body = payload(&prepared.request.body);
    assert_eq!(body["model"], "claude-test");
    assert_eq!(body["messages"][0]["role"], "user");
}

#[tokio::test]
async fn native_loopback_execute_gzip_usage_and_custom_count() {
    use axum::{Router, body::Body, routing::post};
    use http_body_util::BodyExt;
    use std::io::Write;
    let seen = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let calls = seen.clone();
    let router=Router::new().route("/v1/messages",post(move |headers:HeaderMap,body:Bytes|{let calls=calls.clone();async move{assert_eq!(headers["authorization"],"Bearer fixture-key");let body:Value=serde_json::from_slice(&body).unwrap();assert_eq!(body["model"],"claude-test");calls.fetch_add(1,std::sync::atomic::Ordering::SeqCst);let value=json!({"id":"msg_local","type":"message","role":"assistant","model":"claude-test","content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn","usage":{"input_tokens":3,"output_tokens":2}});let mut gzip=flate2::write::GzEncoder::new(Vec::new(),flate2::Compression::default());gzip.write_all(value.to_string().as_bytes()).unwrap();Body::from(gzip.finish().unwrap())}}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let directory = tempfile::tempdir().unwrap();
    let kv = Arc::new(
        oxyproxy_api::runtime::kv::BoltStore::open(&directory.path().join("kv.db")).unwrap(),
    );
    let provider = ClaudeProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        oxyproxy_api::providers::claude::ClaudeState::Local(kv),
    );
    let mut credential = CredentialSnapshot::default();
    credential.id = Arc::from("loopback");
    credential
        .attributes
        .insert("api_key".into(), "fixture-key".into());
    credential
        .attributes
        .insert("base_url".into(), format!("http://{address}"));
    let credential = Arc::new(credential);
    let request=ExecutionRequest{model:Arc::from("claude-test"),original_payload:Bytes::new(),payload:Bytes::from_static(br#"{"model":"claude-test","max_tokens":10,"messages":[{"role":"user","content":"hello"}]}"#),source_format:Arc::from("claude"),response_format:Arc::from("claude"),stream:false,operation:Arc::from("generate"),method:Method::POST,path:Arc::from("/v1/messages"),headers:HeaderMap::new(),query:vec![],metadata:BTreeMap::new(),proxy_override:None};
    let observation = oxyproxy_api::core::ExecutionObservation::default();
    let mut prepared = provider
        .prepare(
            request.clone(),
            credential.clone(),
            context("claude"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    prepared.observation = Some(observation.clone());
    let response = provider
        .execute(
            prepared,
            credential.clone(),
            context("claude"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let body = response.body.collect().await.unwrap().to_bytes();
    assert_eq!(payload(&body)["content"][0]["text"], "hello");
    let usage = observation.take();
    assert!(usage.accepted && usage.terminal);
    assert_eq!(usage.primary_detail.unwrap()["input_tokens"], 3);
    let mut count_request = request.clone();
    count_request.operation = Arc::from("count_tokens");
    let prepared = provider
        .prepare(
            count_request,
            credential.clone(),
            context("claude"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let response = provider
        .execute(
            prepared,
            credential.clone(),
            context("claude"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let count = payload(&response.body.collect().await.unwrap().to_bytes());
    assert!(count["input_tokens"].as_i64().unwrap() > 0);
    assert_eq!(seen.load(std::sync::atomic::Ordering::SeqCst), 1);
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(
        provider
            .prepare(request, credential, context("claude"), cancel)
            .await
            .is_err()
    );
    server.abort();
}

#[test]
fn advanced_responses_requests_match_go() {
    let fixtures: Value = serde_json::from_str(include_str!(
        "fixtures/compat/claude/advanced_requests.json"
    ))
    .unwrap();
    for fixture in fixtures.as_array().unwrap() {
        let actual = claude::translate_request_with_options(
            "openai-response",
            "claude-test",
            Bytes::from(fixture["input"].to_string()),
            true,
            &context("openai-response"),
            None,
            false,
        )
        .unwrap();
        let actual: Value = serde_json::from_slice(&actual.body).unwrap();
        assert_eq!(actual, fixture["output"], "{}", fixture["name"]);
    }
}

#[test]
fn custom_patch_and_native_search_match_go() {
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/claude/tools.json")).unwrap();
    let ctx = context("openai-response");
    for fixture in fixtures.as_array().unwrap() {
        let original = Bytes::from(fixture["request"].to_string());
        let translated = claude::translate_request_with_options(
            "openai-response",
            "claude",
            original.clone(),
            true,
            &ctx,
            None,
            true,
        )
        .unwrap()
        .body;
        let mut request: Value = serde_json::from_slice(&translated).unwrap();
        let mut expected_request = fixture["translated"].clone();
        request["metadata"] = Value::Null;
        expected_request["metadata"] = Value::Null;
        assert_eq!(request, expected_request, "{} request", fixture["name"]);
        let nonstream = claude::translate_nonstream(
            "openai-response",
            "claude",
            original.clone(),
            translated.clone(),
            Bytes::from(fixture["message"].to_string()),
            &ctx,
            None,
        )
        .unwrap();
        let mut actual: Value = serde_json::from_slice(&nonstream).unwrap();
        let mut expected = fixture["nonstream"].clone();
        normalize_time(&mut actual);
        normalize_time(&mut expected);
        assert_eq!(actual, expected, "{} nonstream", fixture["name"]);
        let mut state = ResponseState::new(
            "openai-response",
            "claude",
            original.clone(),
            translated.clone(),
            &ctx,
            None,
        );
        for (event, expected) in fixture["events"]
            .as_array()
            .unwrap()
            .iter()
            .zip(fixture["stream"].as_array().unwrap())
        {
            let frames = claude::translate_response(
                "openai-response",
                "claude",
                original.clone(),
                translated.clone(),
                Bytes::from(format!("data: {event}\n\n")),
                &mut state,
                &ctx,
                None,
            )
            .unwrap();
            let mut actual: Vec<Value> = frames.iter().map(|f| payload(f)).collect();
            let mut expected = expected.as_array().cloned().unwrap_or_default();
            for value in actual.iter_mut().chain(expected.iter_mut()) {
                normalize_time(value);
            }
            assert_eq!(
                actual, expected,
                "{} event {}",
                fixture["name"], event["type"]
            );
        }
    }
}

#[test]
fn source_native_patch_lifecycle_and_pinned_search_match_go() {
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/claude/tool_lifecycle.json")).unwrap();
    let ctx = context("openai-response");
    for fixture in fixtures.as_array().unwrap() {
        let original = Bytes::from(fixture["request"].to_string());
        let translated = Bytes::from(fixture["translated"].to_string());
        let mut state = ResponseState::new_with_tool_search(
            "openai-response",
            "claude",
            original.clone(),
            translated.clone(),
            &ctx,
            None,
            true,
        );
        let events = fixture["events"].as_array().unwrap();
        let expected = fixture["stream"].as_array().unwrap();
        assert_eq!(events.len(), expected.len());
        for (event, expected) in events.iter().zip(expected) {
            let frames = claude::translate_response(
                "openai-response",
                "claude",
                original.clone(),
                translated.clone(),
                Bytes::from(format!("data: {event}\n\n")),
                &mut state,
                &ctx,
                None,
            )
            .unwrap();
            let mut actual: Vec<Value> = frames.iter().map(|frame| payload(frame)).collect();
            let mut expected = expected.as_array().cloned().unwrap_or_default();
            for value in actual.iter_mut().chain(expected.iter_mut()) {
                normalize_time(value);
            }
            assert_eq!(actual, expected, "{} event {event}", fixture["name"]);
        }
        assert!(
            state.finalize_tool_input().is_empty(),
            "{}",
            fixture["name"]
        );
    }
}

#[test]
fn source_compaction_capsule_and_summary_boundaries_match_go() {
    use oxyproxy_api::providers::claude::compaction;
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/claude/compaction.json")).unwrap();
    assert_eq!(
        compaction::unseal(fixture["capsule"].as_str().unwrap()).unwrap(),
        fixture["summary"]
    );
    for case in fixture["cases"].as_array().unwrap() {
        let summary = compaction::summary(&Bytes::from(case["request"].to_string())).unwrap();
        assert_eq!(payload(&summary), case["summary"]);
        let mut body = case["body"].clone();
        compaction::finalize_body(&mut body);
        assert_eq!(body, case["final"]);
    }
    let request = Bytes::from(json!({"input":[{"type":"compaction","encrypted_content":fixture["capsule"]},{"role":"user","content":"continue"}]}).to_string());
    let expanded = payload(&compaction::expand(&request).unwrap());
    assert_eq!(
        expanded["input"][0]["content"][0]["text"],
        "Context summary from previous turns:\nGo sealed summary"
    );
    let mut damaged = fixture["capsule"].as_str().unwrap().to_owned();
    damaged.push('!');
    assert!(compaction::unseal(&damaged).is_err());
}

#[test]
fn patch_eof_fails_once_without_synthesized_completion() {
    let ctx = context("openai-response");
    let original = Bytes::from_static(br#"{"tools":[{"type":"custom","name":"apply_patch"}]}"#);
    let mut state = ResponseState::new(
        "openai-response",
        "claude",
        original,
        Bytes::new(),
        &ctx,
        None,
    );
    let failure = state.finalize_tool_input();
    assert_eq!(failure.len(), 1);
    assert_eq!(
        payload(&failure[0])["response"]["error"]["code"],
        "invalid_tool_arguments"
    );
    assert!(state.finalize_tool_input().is_empty());
}

#[tokio::test]
async fn mid_system_rebuild_applies_to_generation_and_count_before_first_party_validation() {
    let directory = tempfile::tempdir().unwrap();
    let kv = Arc::new(
        oxyproxy_api::runtime::kv::BoltStore::open(&directory.path().join("kv.db")).unwrap(),
    );
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let catalogs = Arc::new(Catalogs::embedded().unwrap());
    for option in ["attribute", "config", "disabled"] {
        let config = if option == "config" {
            json!({"claude-api-key":[
                {"api-key":"fixture-key","base-url":"https://other.invalid","rebuild-mid-system-message":true},
                {"api-key":" FIXTURE-KEY ","base-url":"https://api.anthropic.com","rebuild-mid-system-message":true}
            ]})
        } else {
            json!({})
        };
        let provider = ClaudeProvider::new(
            transport.clone(),
            None,
            Arc::new(config),
            catalogs.clone(),
            oxyproxy_api::providers::claude::ClaudeState::Local(kv.clone()),
        );
        let mut credential = CredentialSnapshot {
            provider: "claude".into(),
            ..Default::default()
        };
        credential
            .attributes
            .insert("api_key".into(), "fixture-key".into());
        credential
            .attributes
            .insert("base_url".into(), "https://api.anthropic.com".into());
        credential
            .attributes
            .insert("cloak_mode".into(), "never".into());
        if option == "attribute" {
            credential
                .attributes
                .insert("rebuild_mid_system_message".into(), " TRUE ".into());
        }
        let credential = Arc::new(credential);
        for operation in ["generate", "count_tokens"] {
            let request = ExecutionRequest {
                model:"claude-3-5-sonnet-20241022".into(),
                original_payload:Bytes::new(),
                payload:Bytes::from(json!({
                    "model":"claude-3-5-sonnet-20241022", "max_tokens":10,
                    "system":["top", {"type":"text","text":"top block","future":true}, {"type":"image","source":{"type":"base64","data":"ignored"}}],
                    "messages":[
                        {"role":"user","content":"hello"},
                        {"role":"assistant","content":"hi"},
                        {"role":"system","content":["middle", {"type":"text","text":"middle block","future":true}, {"type":"image","source":{"type":"base64","data":"ignored"}}]},
                        {"role":"system","content":"   "},
                        {"role":"user","content":"continue"}
                    ]
                }).to_string()),
                source_format:"claude".into(), response_format:"claude".into(), stream:false,
                operation:operation.into(), method:Method::POST, path:"/v1/messages".into(),
                headers:HeaderMap::new(), query:vec![], metadata:BTreeMap::new(), proxy_override:None,
            };
            let prepared = provider
                .prepare(
                    request,
                    credential.clone(),
                    context("claude"),
                    CancellationToken::new(),
                )
                .await;
            if option == "disabled" {
                let error = prepared.unwrap_err();
                assert_eq!(error.status, http::StatusCode::BAD_REQUEST);
                assert!(error.message.contains("mid-conversation system"));
                continue;
            }
            let prepared = prepared.unwrap();
            let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
            let messages = body["messages"].as_array().unwrap();
            assert_eq!(messages.len(), 3, "{option}/{operation}");
            assert_eq!(messages[0]["content"], "hello");
            assert_eq!(messages[1]["content"], "hi");
            let last = &messages[2]["content"];
            assert_eq!(
                last.as_str()
                    .or_else(|| last.pointer("/0/text").and_then(Value::as_str)),
                Some("continue")
            );
            let system = body["system"].as_array().unwrap();
            let texts: Vec<_> = system
                .iter()
                .map(|part| part["text"].as_str().unwrap())
                .collect();
            assert_eq!(
                texts,
                ["top", "top block", "middle", "middle block"],
                "{option}/{operation}"
            );
            assert_eq!(system[1]["future"], true);
            assert_eq!(system[3]["future"], true);
        }
    }
}
