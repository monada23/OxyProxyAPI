use axum::{Router, routing::post};
use bytes::Bytes;
use http::StatusCode;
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
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from("gpt-5.4"),
        route: Arc::from("/v1/responses"),
        source_format: Arc::from(source),
        target_format: Arc::from("codex"),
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
fn provider() -> CodexProvider {
    CodexProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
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
        if payload.trim_ascii().is_empty() {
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
    let response = "data: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_test\",\"model\":\"  gpt-5.4-served  \"}}\n\ndata: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"image_generation_call\",\"status\":\"completed\",\"result\":\"AA==\",\"size\":\"1024x1024\"}}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":120,\"input_tokens_details\":{\"cached_tokens\":20},\"output_tokens\":40,\"total_tokens\":160},\"tool_usage\":{\"image_gen\":{\"input_tokens\":5,\"output_tokens\":8,\"total_tokens\":13}}}}\n\n";
    for stream in [false, true] {
        let (base, task) = local_server(response).await;
        let provider = provider();
        let context = context("openai-response");
        let credential = credential(&base);
        let request = request_from_value(
            "gpt-5.4",
            Bytes::from_static(br#"{"model":"gpt-5.4","input":"draw a cat"}"#),
            Arc::from("openai-response"),
            Arc::from("openai-response"),
            stream,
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
        assert!(String::from_utf8_lossy(&body).contains(if stream {
            "response.completed"
        } else {
            "resp_test"
        }));
        let observed = observation.take();
        assert!(observed.accepted && observed.terminal);
        assert!(observed.primary_detail.is_some());
        assert_eq!(
            observed.primary_detail.as_ref().unwrap()["response_model"],
            "gpt-5.4-served"
        );
        assert_eq!(observed.additional.len(), 1);
        assert_eq!(observed.additional[0].model.as_ref(), "gpt-image-2");
        assert_eq!(observed.additional[0].detail["image_count"], 1);
        task.abort();
    }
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
            let error = response.unwrap().body.collect().await.unwrap_err();
            assert!(error.to_string().contains("closed before"));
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

fn websocket_credential(base: &str) -> Arc<CredentialSnapshot> {
    let mut credential = (*credential(base)).clone();
    credential
        .attributes
        .insert("websockets".into(), "true".into());
    credential.proxy_url = Arc::from("direct");
    Arc::new(credential)
}
fn websocket_context(id: &str) -> Arc<RequestContext> {
    let mut value = (*context("openai-response")).clone();
    value.target_format = Arc::from("codex-websocket");
    value.execution_session_id = Some(Arc::from(id));
    Arc::new(value)
}
fn native_request(payload: Value, stream: bool) -> oxyproxy_api::core::ExecutionRequest {
    request_from_value(
        "gpt-5.4",
        serde_json::to_vec(&payload).unwrap().into(),
        Arc::from("openai-response"),
        Arc::from("openai-response"),
        stream,
    )
}
#[tokio::test]
async fn ws426_uses_frozen_http_fallback_and_required_ws_never_falls_back() {
    use axum::routing::get;
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let bodies = Arc::new(Mutex::new(Vec::<Value>::new()));
    let captured = bodies.clone();
    let app=Router::new().route("/responses",get(||async{StatusCode::UPGRADE_REQUIRED}).post(move|body:Bytes|{let calls=seen.clone();let bodies=captured.clone();async move{calls.fetch_add(1,Ordering::SeqCst);bodies.lock().unwrap().push(serde_json::from_slice(&body).unwrap());([(http::header::CONTENT_TYPE,"text/event-stream")],"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"fallback\",\"output\":[],\"status\":\"completed\",\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n")}}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let credential = websocket_credential(&format!("http://{}", listener.local_addr().unwrap()));
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let provider = provider();
    for required in [false, true] {
        let context = websocket_context(if required { "required" } else { "fallback" });
        let mut request = native_request(
            json!({"input":"hello","previous_response_id":"previous","x_unknown":{"keep":true}}),
            false,
        );
        request
            .metadata
            .insert("required_upstream_websocket".into(), json!(required));
        let prepared = provider
            .prepare(
                request,
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let state = match prepared.state.as_ref().unwrap() {
            oxyproxy_api::providers::PreparedState::Codex(state) => state,
            _ => panic!("wrong prepared state"),
        };
        assert!(state.websocket_request.is_some());
        let frozen: Value = serde_json::from_slice(&state.http_payload).unwrap();
        assert!(frozen.get("type").is_none());
        assert!(frozen.get("previous_response_id").is_none());
        assert_eq!(frozen["x_unknown"], json!({"keep":true}));
        let result = provider
            .execute(
                prepared,
                credential.clone(),
                context,
                CancellationToken::new(),
            )
            .await;
        if required {
            match result {
                Err(error) => {
                    assert_eq!(error.status, StatusCode::UPGRADE_REQUIRED);
                    assert!(!error.accepted)
                }
                Ok(_) => panic!("required websocket unexpectedly fell back"),
            }
        } else {
            let body = result.unwrap().body.collect().await.unwrap().to_bytes();
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap()["id"],
                "fallback"
            );
            assert_eq!(bodies.lock().unwrap()[0], frozen);
        }
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    task.abort();
}
#[tokio::test]
async fn retained_websocket_turns_share_one_connection_and_normalize_response_done() {
    use axum::{
        extract::ws::{Message, WebSocketUpgrade},
        routing::get,
    };
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    let connections = Arc::new(AtomicUsize::new(0));
    let connected = connections.clone();
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let received = requests.clone();
    let app=Router::new().route("/responses",get(move|ws:WebSocketUpgrade|{let connected=connected.clone();let requests=received.clone();async move{ws.on_upgrade(move|mut socket|async move{connected.fetch_add(1,Ordering::SeqCst);for turn in 1..=2{let message=socket.recv().await.unwrap().unwrap();let value:Value=serde_json::from_slice(&message.into_data()).unwrap();requests.lock().unwrap().push(value);for event in [json!({"type":"response.created","response":{"id":format!("turn-{turn}"),"model":"gpt-5.4"}}),json!({"type":"response.output_item.done","output_index":0,"item":{"type":"message","id":format!("item-{turn}"),"role":"assistant","content":[{"type":"output_text","text":format!("answer-{turn}")}]}}),json!({"type":"response.done","response":{"id":format!("turn-{turn}"),"status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}})]{socket.send(Message::Text(event.to_string().into())).await.unwrap();}}})}}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let credential = websocket_credential(&format!("http://{}", listener.local_addr().unwrap()));
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let provider = provider();
    let context = websocket_context("shared");
    for turn in 1..=2 {
        let mut payload = json!({"input":"hello"});
        if turn == 2 {
            payload["previous_response_id"] = json!("turn-1")
        }
        let prepared = provider
            .prepare(
                native_request(payload, false),
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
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
        let body: Value =
            serde_json::from_slice(&response.body.collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(body["id"], format!("turn-{turn}"));
        assert_eq!(body["output"][0]["id"], format!("item-{turn}"));
    }
    assert_eq!(connections.load(Ordering::SeqCst), 1);
    assert_eq!(
        requests.lock().unwrap()[1]["previous_response_id"],
        "turn-1"
    );
    provider.close_execution_session("shared");
    task.abort();
}
#[tokio::test]
async fn websocket_body_drop_cancels_upstream_and_dial_failure_is_not_accepted() {
    use axum::{
        extract::ws::{Message, WebSocketUpgrade},
        routing::get,
    };
    use std::sync::Mutex;
    let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
    let closed = Arc::new(Mutex::new(Some(closed_tx)));
    let app = Router::new().route(
        "/responses",
        get(move |ws: WebSocketUpgrade| {
            let closed = closed.clone();
            async move {
                ws.on_upgrade(move |mut socket| async move {
                    let _ = socket.recv().await;
                    let _ = socket
                        .send(Message::Text(
                            json!({"type":"response.created","response":{"id":"active"}})
                                .to_string()
                                .into(),
                        ))
                        .await;
                    while let Some(Ok(message)) = socket.recv().await {
                        if matches!(message, Message::Close(_)) {
                            break;
                        }
                    }
                    if let Some(tx) = closed.lock().unwrap().take() {
                        let _ = tx.send(());
                    }
                })
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let credential = websocket_credential(&format!("http://{address}"));
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let provider = provider();
    let context = websocket_context("drop");
    let mut prepared = provider
        .prepare(
            native_request(json!({"input":"hello"}), true),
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
    drop(response.body);
    tokio::time::timeout(std::time::Duration::from_secs(2), closed_rx)
        .await
        .unwrap()
        .unwrap();
    let observed = observation.take();
    assert!(observed.accepted);
    assert!(!observed.terminal);
    assert!(observed.primary_detail.is_none());
    task.abort();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let credential = websocket_credential(&format!("http://{}", listener.local_addr().unwrap()));
    drop(listener);
    let context = websocket_context("dial-failure");
    let prepared = provider
        .prepare(
            native_request(json!({"input":"hello"}), true),
            credential.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    match provider
        .execute(prepared, credential, context, CancellationToken::new())
        .await
    {
        Err(error) => assert!(!error.accepted),
        Ok(_) => panic!("dial failure unexpectedly succeeded"),
    }
}
#[tokio::test]
async fn local_count_does_not_require_siwc_credentials_or_upstream() {
    let provider = provider();
    let mut credential = (*credential("http://127.0.0.1:1")).clone();
    credential.attributes.remove("api_key");
    credential.metadata.insert("use_siwc".into(), json!(true));
    let credential = Arc::new(credential);
    let mut request = native_request(json!({"input":"你好 <|endoftext|>"}), false);
    request.operation = Arc::from("count_tokens");
    let context = context("openai-response");
    let prepared = provider
        .prepare(
            request,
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
    let value: Value =
        serde_json::from_slice(&response.body.collect().await.unwrap().to_bytes()).unwrap();
    assert!(value["response"]["usage"]["input_tokens"].as_i64().unwrap() > 0);
}

#[tokio::test]
async fn interrupt_control_is_delivered_during_backpressured_retained_turn() {
    use axum::{
        extract::ws::{Message, WebSocketUpgrade},
        routing::get,
    };
    use std::sync::Mutex;
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    let ready = Arc::new(Mutex::new(Some(ready_tx)));
    let app=Router::new().route("/responses",get(move|ws:WebSocketUpgrade|{let ready=ready.clone();async move{ws.on_upgrade(move|mut socket|async move{let _=socket.recv().await.unwrap().unwrap();socket.send(Message::Text(json!({"type":"response.created","response":{"id":"active","model":"gpt-5.4"}}).to_string().into())).await.unwrap();if let Some(tx)=ready.lock().unwrap().take(){let _=tx.send(());}let control=socket.recv().await.unwrap().unwrap();let control:Value=serde_json::from_slice(&control.into_data()).unwrap();assert_eq!(control["type"],"response.interrupt");assert_eq!(control["response_id"],"active");socket.send(Message::Text(json!({"type":"response.incomplete","response":{"id":"active","status":"incomplete","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}).to_string().into())).await.unwrap();})}}));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let credential = websocket_credential(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let provider = provider();
    let context = websocket_context("interrupt");
    let mut prepared = provider
        .prepare(
            native_request(json!({"input":"hello"}), true),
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
    let (created_tx, created_rx) = tokio::sync::oneshot::channel();
    let reader = tokio::spawn(async move {
        use futures_util::StreamExt;
        let mut stream = response.body.into_data_stream();
        let mut body = Vec::new();
        let mut created = Some(created_tx);
        while let Some(bytes) = stream.next().await {
            let bytes = bytes.unwrap();
            if String::from_utf8_lossy(&bytes).contains("response.created") {
                if let Some(tx) = created.take() {
                    let _ = tx.send(());
                }
            }
            body.extend_from_slice(&bytes);
        }
        body
    });
    ready_rx.await.unwrap();
    created_rx.await.unwrap();
    provider
        .send_execution_control(
            "interrupt",
            Bytes::from_static(br#"{"type":"response.interrupt","response_id":"active"}"#),
            CancellationToken::new(),
            None,
        )
        .await
        .unwrap();
    let body = reader.await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("response.incomplete"));
    let observed = observation.take();
    assert!(observed.accepted && observed.terminal);
    assert!(observed.primary_detail.is_some());
    provider.close_auth_execution_sessions("credential-fixed");
    server.abort();
}

#[test]
fn meta_signed_history_keeps_native_payload_and_resolves_deployment_aliases() {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let mut envelope = vec![0; 45 + 1024];
    envelope[..5].copy_from_slice(&[0x43, 0xe3, 0xda, 0x0e, 1]);
    let signature = format!("{}.Route1", URL_SAFE_NO_PAD.encode(envelope));
    for model in [
        "muse",
        "muse-spark-1.3",
        "muse_wonder",
        "openai-compatible/muse-spark-1.3",
        "router:meta-muse-wonder:thinking",
    ] {
        for upstream in [model, "deployment-alias"] {
            let body = json!({"model":model,"messages":[{"role":"assistant","content":[{"type":"thinking","thinking":"retained","signature":signature},{"type":"text","text":"answer"}]}]});
            let translated = codex::translate_request(
                "claude",
                upstream,
                serde_json::to_vec(&body).unwrap().into(),
                false,
                &context("claude"),
                None,
            )
            .unwrap();
            let value: Value = serde_json::from_slice(&translated.body).unwrap();
            assert_eq!(
                value["input"][0]["encrypted_content"], signature,
                "{model} via {upstream}"
            );
            assert_eq!(value["model"], upstream);
        }
    }
}
