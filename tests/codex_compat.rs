use axum::{Router, body::Body, routing::post};
use bytes::Bytes;
use http::{HeaderMap, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    core::{CredentialSnapshot, ExecutionObservation, RequestContext, ScopeSnapshot},
    providers::codex::{CodexProvider, count_input_tokens, request_from_value},
    registry::catalog::Catalogs,
    translate::codex::{self, Pair, SseDecoder, StreamState},
    transport::{Transport, TransportConfig},
};
use serde::Deserialize;
use serde_json::{Value, json, value::RawValue};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;
#[derive(Deserialize)]
struct Case {
    name: String,
    format: String,
    model: String,
    stream: bool,
    request: Box<RawValue>,
    #[serde(default)]
    events: Vec<Box<RawValue>>,
    response: Option<Box<RawValue>>,
}
fn cases() -> Vec<Case> {
    serde_json::from_str(include_str!("fixtures/compat/codex/inputs.json")).unwrap()
}
fn context(source: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("codex-oracle"),
        key_id: None,
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from("gpt-5.4"),
        route: Arc::from("/v1/responses"),
        source_format: Arc::from(source),
        target_format: Arc::from("codex"),
        session_id: None,
        parent_session_id: None,
    })
}
fn provider() -> CodexProvider {
    CodexProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
    )
}
fn credential(base: &str) -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: Arc::from("credential-fixed"),
        provider: Arc::from("codex"),
        credential_version: 1,
        attributes: BTreeMap::from([
            ("api_key".into(), "fixture-key".into()),
            ("base_url".into(), base.into()),
        ]),
        ..Default::default()
    })
}
fn normalize_clock(value: &mut Value) {
    if let Some(value) = value.pointer_mut("/interaction/updated") {
        *value = json!("<clock>")
    }
}
fn frames(raw: &[u8]) -> Vec<Value> {
    if raw.is_empty() {
        return vec![];
    }
    if let Some(payload) = raw.strip_prefix(b"data:") {
        if let Ok(value) = serde_json::from_slice::<Value>(payload.trim_ascii()) {
            return vec![value];
        }
    }
    if !raw.starts_with(b"event:") && !raw.starts_with(b"data:") {
        return vec![serde_json::from_slice(raw).unwrap()];
    }
    let mut decoder = SseDecoder::default();
    decoder.push(raw);
    decoder.push(b"\n\n");
    let mut out = Vec::new();
    while let Some(frame) = decoder.next_frame() {
        let payload = codex::event_data(&frame);
        if payload.is_empty() {
            continue;
        }
        let mut value = if payload == b"[DONE]" {
            json!("[DONE]")
        } else {
            serde_json::from_slice(&payload).unwrap()
        };
        normalize_clock(&mut value);
        let event = std::str::from_utf8(&frame)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("event:").map(str::trim));
        out.push(if let Some(event) = event {
            json!({"event":event,"data":value})
        } else {
            value
        });
    }
    out
}
#[test]
fn five_request_pairs_match_actual_go_oracle() {
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/codex/oracle.json")).unwrap();
    for case in cases() {
        let expected = oracle["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["name"] == case.name)
            .unwrap();
        let translated = codex::translate_request(
            &case.format,
            &case.model,
            Bytes::from(case.request.get().to_owned()),
            case.stream,
            &context(&case.format),
            None,
        )
        .unwrap();
        let actual: Value = serde_json::from_slice(&translated.body).unwrap();
        assert_eq!(actual, expected["request"], "request {}", case.name);
        assert_eq!(
            translated.configuration_updates_changed,
            expected["configuration_updates_changed"].as_bool().unwrap(),
            "updates {}",
            case.name
        );
    }
}
#[test]
fn five_response_pairs_match_actual_go_oracle() {
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/codex/oracle.json")).unwrap();
    for case in cases() {
        let Some(response) = case.response.as_ref() else {
            continue;
        };
        let expected = oracle["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["name"] == case.name)
            .unwrap();
        let pair = Pair::from_format(&case.format, codex::CODEX).unwrap();
        let original = Bytes::from(case.request.get().to_owned());
        let translated = codex::translate_request(
            &case.format,
            &case.model,
            original.clone(),
            case.stream,
            &context(&case.format),
            None,
        )
        .unwrap()
        .body;
        let actual = codex::translate_nonstream(
            pair,
            &case.model,
            original,
            translated,
            Bytes::from(response.get().to_owned()),
        );
        let actual: Value = serde_json::from_slice(&actual).unwrap();
        let expected: Value = serde_json::from_str(expected["response"].as_str().unwrap()).unwrap();
        assert_eq!(actual, expected, "response {}", case.name);
    }
}
#[test]
fn five_stream_pairs_match_go_event_order_and_usage() {
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/codex/oracle.json")).unwrap();
    for case in cases() {
        let expected = oracle["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["name"] == case.name)
            .unwrap();
        let pair = Pair::from_format(&case.format, codex::CODEX).unwrap();
        let original = Bytes::from(case.request.get().to_owned());
        let translated = codex::translate_request(
            &case.format,
            &case.model,
            original.clone(),
            true,
            &context(&case.format),
            None,
        )
        .unwrap()
        .body;
        let mut state = StreamState::default();
        for (index, event) in case.events.iter().enumerate() {
            let input = Bytes::from(format!("data: {}", event.get()));
            let actual = codex::translate_response(
                pair,
                &case.model,
                original.clone(),
                translated.clone(),
                input,
                &mut state,
            );
            let actual: Vec<Value> = actual.iter().flat_map(|v| frames(v)).collect();
            let expected: Vec<Value> = expected["chunks"][index]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|v| frames(v.as_str().unwrap().as_bytes()))
                .collect();
            assert_eq!(actual, expected, "stream {} event {index}", case.name);
        }
    }
}
#[test]
fn count_formats_and_real_multilingual_tokenizers_match_go() {
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/codex/oracle.json")).unwrap();
    for case in cases() {
        let expected = oracle["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["name"] == case.name)
            .unwrap();
        let actual = codex::token_count_response(&case.format, 17).unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&actual).unwrap(),
            serde_json::from_str::<Value>(expected["count"].as_str().unwrap()).unwrap(),
            "count format {}",
            case.name
        )
    }
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/codex/tokens-oracle.json")).unwrap();
    for case in oracle["cases"].as_array().unwrap() {
        let actual = count_input_tokens(
            case["model"].as_str().unwrap(),
            case["body"].as_str().unwrap().as_bytes(),
        )
        .unwrap();
        assert_eq!(
            actual,
            case["count"].as_i64().unwrap(),
            "tokenizer {} {:?}",
            case["model"],
            case["body"]
        );
    }
}
#[tokio::test]
async fn prepare_matches_real_go_executor_outbound_body_and_headers() {
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/codex/prepare-oracle.json")).unwrap();
    let provider = provider();
    for case in cases() {
        let expected = oracle["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["name"] == case.name)
            .unwrap();
        let request = request_from_value(
            &case.model,
            Bytes::from(case.request.get().to_owned()),
            Arc::from(case.format.as_str()),
            Arc::from(case.format.as_str()),
            case.stream,
        );
        let prepared = provider
            .prepare(
                request,
                credential("http://127.0.0.1:1"),
                context(&case.format),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
            expected["body"],
            "prepare {}",
            case.name
        );
        for (name, value) in expected["headers"].as_object().unwrap() {
            assert_eq!(
                prepared
                    .request
                    .headers
                    .get(name)
                    .unwrap()
                    .to_str()
                    .unwrap(),
                value.as_str().unwrap(),
                "{} header {name}",
                case.name
            );
        }
    }
}
#[test]
fn sse_decoder_preserves_crlf_multiline_and_terminal_fragment() {
    let mut d = SseDecoder::default();
    d.push(b"event: x\r\ndata: {\r\n");
    assert!(d.next_frame().is_none());
    d.push(b"data: \"v\":1}\r\n\r\ndata: tail");
    let frame = d.next_frame().unwrap();
    assert_eq!(codex::event_data(&frame), b"{\n\"v\":1}");
    assert_eq!(codex::event_data(&d.finish().unwrap()), b"tail");
    assert!(d.finish().is_none())
}
async fn local_server(response: &'static str) -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new().route(
        "/responses",
        post(move || async move {
            (
                [(http::header::CONTENT_TYPE, "text/event-stream")],
                response,
            )
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{address}"), task)
}
#[tokio::test]
async fn native_http_terminal_usage_and_hosted_image_child_are_authoritative() {
    let response = "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"image_generation_call\",\"status\":\"completed\",\"result\":\"AA==\",\"size\":\"1024x1024\"}}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":120,\"input_tokens_details\":{\"cached_tokens\":20},\"output_tokens\":40,\"total_tokens\":160},\"tool_usage\":{\"image_gen\":{\"input_tokens\":5,\"output_tokens\":8,\"total_tokens\":13}}}}\n\n";
    let (base, task) = local_server(response).await;
    let provider = provider();
    let context = context("openai-response");
    let credential = credential(&base);
    let request = request_from_value(
        "gpt-5.4",
        Bytes::from_static(br#"{"model":"gpt-5.4","input":"draw a cat"}"#),
        Arc::from("openai-response"),
        Arc::from("openai-response"),
        true,
    );
    let mut prepared = provider
        .prepare(
            request,
            credential.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let observation = ExecutionObservation::default();
    prepared.observation = Some(observation.clone());
    let response = provider
        .execute(prepared, credential, context, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    let body = response.body.collect().await.unwrap().to_bytes();
    assert!(String::from_utf8_lossy(&body).contains("response.completed"));
    let observed = observation.take();
    assert!(observed.accepted && observed.terminal);
    assert!(observed.primary_detail.is_some());
    assert_eq!(observed.additional.len(), 1);
    assert_eq!(observed.additional[0].model.as_ref(), "gpt-image-2");
    assert_eq!(observed.additional[0].detail["image_count"], 1);
    task.abort();
}
#[tokio::test]
async fn accepted_eof_without_terminal_never_fabricates_success_or_terminal_usage() {
    let (base, task) =
        local_server("data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n")
            .await;
    let provider = provider();
    let credential = credential(&base);
    for streaming in [true, false] {
        let context = context("openai-response");
        let request = request_from_value(
            "gpt-5.4",
            Bytes::from_static(br#"{"input":"hi"}"#),
            Arc::from("openai-response"),
            Arc::from("openai-response"),
            streaming,
        );
        let mut prepared = provider
            .prepare(
                request,
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let observation = ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        let response = provider
            .execute(
                prepared,
                credential.clone(),
                context,
                CancellationToken::new(),
            )
            .await;
        if streaming {
            let body = response.unwrap().body.collect().await.unwrap().to_bytes();
            assert!(!String::from_utf8_lossy(&body).contains("response.completed"));
            assert!(!String::from_utf8_lossy(&body).contains("[DONE]"));
        } else {
            match response {
                Err(error) => assert!(error.accepted && error.stream_truncated),
                Ok(_) => panic!(
                    "accepted incomplete stream was returned as successful nonstream response"
                ),
            }
        }
        let observed = observation.take();
        assert!(observed.accepted);
        assert!(!observed.terminal);
        assert!(observed.primary_detail.is_none());
    }
    task.abort();
}
#[tokio::test]
async fn siwc_codex_client_partition_and_hosted_image_validation_are_local() {
    let provider = provider();
    let mut credential = (*credential("http://127.0.0.1:1")).clone();
    credential.attributes.remove("api_key");
    credential.metadata.insert("use_siwc".into(), json!(true));
    credential
        .metadata
        .insert("access_token".into(), json!("outer"));
    credential
        .metadata
        .insert("siwc".into(), json!({"access_token":"nested"}));
    let credential = Arc::new(credential);
    let request = request_from_value(
        "gpt-5.4",
        Bytes::from_static(br#"{"input":"hi"}"#),
        Arc::from("openai-response"),
        Arc::from("openai-response"),
        true,
    );
    let prepared = provider
        .prepare(
            request.clone(),
            credential.clone(),
            context("openai-response"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        prepared.request.headers[http::header::AUTHORIZATION],
        "Bearer nested"
    );
    let mut native = request;
    native.headers.insert(
        http::header::USER_AGENT,
        http::HeaderValue::from_static("codex_cli_rs/0.155.0"),
    );
    let prepared = provider
        .prepare(
            native,
            credential.clone(),
            context("openai-response"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        prepared.request.headers[http::header::AUTHORIZATION],
        "Bearer outer"
    );
    let mut images=request_from_value("gpt-6",Bytes::from_static(br#"{"input":"draw","tools":[{"type":"image_generation"}],"tool_choice":{"type":"image_generation"}}"#),Arc::from("openai-response"),Arc::from("openai-response"),true);
    images.headers.insert(
        http::header::USER_AGENT,
        http::HeaderValue::from_static("codex-tui/0.155.0"),
    );
    assert_eq!(
        provider
            .prepare(
                images,
                credential,
                context("openai-response"),
                CancellationToken::new()
            )
            .await
            .unwrap_err()
            .status,
        StatusCode::BAD_REQUEST
    );
}
