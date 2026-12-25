use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    response::Response,
    routing::post,
};
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use oxyproxy_api::{
    core::{CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot},
    providers::{devin::DevinProvider, gemini::GeminiProvider},
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

fn context(source: &str, model: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: "google-translation-parity".into(),
        access: Default::default(),
        client_metadata: Default::default(),
        caller_scope: "caller".into(),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
        scope: ScopeSnapshot::default(),
        requested_model: model.into(),
        route: "/v1/chat/completions".into(),
        source_format: source.into(),
        target_format: "interactions".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
    })
}

fn request(source: &str, model: &str, value: Value, stream: bool) -> ExecutionRequest {
    let payload = Bytes::from(value.to_string());
    ExecutionRequest {
        model: model.into(),
        payload: payload.clone(),
        original_payload: payload,
        source_format: source.into(),
        response_format: source.into(),
        stream,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1/chat/completions".into(),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: Some("direct".into()),
    }
}

fn credential(provider: &str, base: &str) -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: "translation-parity".into(),
        provider: provider.into(),
        proxy_url: "direct".into(),
        attributes: BTreeMap::from([
            ("api_key".into(), "test-token".into()),
            ("session_token".into(), "test-token".into()),
            ("base_url".into(), base.into()),
            ("device_seed".into(), "test-device".into()),
        ]),
        ..Default::default()
    })
}

fn gemini() -> GeminiProvider {
    GeminiProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    )
}

fn devin() -> DevinProvider {
    DevinProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
    )
}

fn chat_history() -> Value {
    json!({"messages":[
        {"role":"user","content":"look up two files"},
        {"role":"assistant","tool_calls":[
            {"id":"call-first","type":"function","function":{"name":"read_file","arguments":"{\"type\":\"function_call\",\"name\":\"read_file\"}"}},
            {"id":"call-second","type":"function","function":{"name":"external_read_file","arguments":"{}"}}
        ]},
        {"role":"tool","tool_call_id":"call-first","content":"first result"},
        {"role":"tool","tool_call_id":"call-second","content":"second result"}
    ],"tools":[
        {"type":"function","function":{"name":"read_file","parameters":{"type":"object","properties":{"name":{"const":"read_file"}}}}},
        {"type":"function","function":{"name":"external_read_file","parameters":{"type":"object"}}}
    ]})
}

fn responses_history() -> Value {
    json!({"input":[
        {"type":"message","role":"user","content":"look up two files"},
        {"type":"function_call","call_id":"call-first","name":"read_file","arguments":"{\"type\":\"function_call\",\"name\":\"read_file\"}"},
        {"type":"function_call","call_id":"call-second","name":"external_read_file","arguments":"{}"},
        {"type":"function_call_output","call_id":"call-first","output":"first result"},
        {"type":"function_call_output","call_id":"call-second","output":"second result"}
    ],"tools":[
        {"type":"function","name":"read_file","parameters":{"type":"object","properties":{"name":{"const":"read_file"}}}},
        {"type":"function","name":"external_read_file","parameters":{"type":"object"}}
    ]})
}

#[tokio::test]
async fn every_google_consumer_resolves_tool_results_and_preserves_chat_continuation() {
    let provider = gemini();
    for target in ["gemini", "vertex", "aistudio", "gemini-interactions"] {
        for source in ["openai", "openai-response"] {
            let mut history = if source == "openai" {
                chat_history()
            } else {
                responses_history()
            };
            history["previous_response_id"] = json!("response-priority");
            history["previous_interaction_id"] = json!("interaction-fallback");
            history["environment_id"] = json!("environment-priority");
            history["environment"] = json!({"id":"environment-fallback"});
            history["agent_config"] =
                json!({"name":"read_file","nested":{"type":"function_call","name":"read_file"}});
            let prepared = provider
                .prepare(
                    request(source, "gemini-2.5-flash", history, false),
                    credential(target, "http://127.0.0.1:1"),
                    context(source, "gemini-2.5-flash"),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
            if target == "gemini-interactions" {
                let results: Vec<_> = body["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|step| step["type"] == "function_result")
                    .collect();
                assert_eq!(results[0]["name"], "read_file", "{target}/{source}");
                assert_eq!(results[1]["name"], "external_read_file");
                assert_eq!(body["previous_interaction_id"], "response-priority");
                assert_eq!(body["environment_id"], "environment-priority");
                assert_eq!(body["agent_config"]["nested"]["name"], "read_file");
            } else {
                let results: Vec<_> = body["contents"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .flat_map(|turn| turn["parts"].as_array().unwrap())
                    .filter_map(|part| part.get("functionResponse"))
                    .collect();
                assert_eq!(results[0]["name"], "read_file", "{target}/{source}");
                assert_eq!(results[1]["name"], "external_read_file");
                assert_eq!(results[0]["response"]["result"], "first result");
            }
        }
    }
    for source in ["openai", "openai-response"] {
        let mut value = if source == "openai" {
            chat_history()
        } else {
            responses_history()
        };
        value["previous_response_id"] = json!("");
        value["previous_interaction_id"] = json!("interaction-fallback");
        value["environment"] = json!({"id":"environment-fallback"});
        let prepared = provider
            .prepare(
                request(source, "gemini-2.5-flash", value, false),
                credential("gemini-interactions", "http://127.0.0.1:1"),
                context(source, "gemini-2.5-flash"),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert_eq!(body["previous_interaction_id"], "interaction-fallback");
        assert_eq!(body["environment_id"], "environment-fallback");
    }
}

#[derive(Clone)]
struct Peer {
    requests: Arc<Mutex<Vec<Value>>>,
    body: Bytes,
    content_type: &'static str,
}

async fn peer(State(state): State<Peer>, request: http::Request<Body>) -> Response {
    let raw = to_bytes(request.into_body(), 1024 * 1024).await.unwrap();
    if state.content_type != "application/connect+proto" {
        state
            .requests
            .lock()
            .await
            .push(serde_json::from_slice(&raw).unwrap());
    }
    let chunks = state
        .body
        .chunks(7)
        .map(Bytes::copy_from_slice)
        .map(Ok::<_, std::io::Error>)
        .collect::<Vec<_>>();
    Response::builder()
        .header("content-type", state.content_type)
        .body(Body::from_stream(futures_util::stream::iter(chunks)))
        .unwrap()
}

async fn start_peer(
    body: Bytes,
    content_type: &'static str,
) -> (String, Peer, tokio::task::JoinHandle<()>) {
    let state = Peer {
        requests: Default::default(),
        body,
        content_type,
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new()
        .route("/{*path}", post(peer))
        .with_state(state.clone());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (base, state, server)
}

fn stream_events(raw: &[u8]) -> Vec<Value> {
    std::str::from_utf8(raw)
        .unwrap()
        .lines()
        .filter_map(|line| {
            let line = line.strip_prefix("data:")?.trim();
            if line == "[DONE]" {
                None
            } else {
                Some(serde_json::from_str(line).unwrap())
            }
        })
        .collect()
}

#[tokio::test]
async fn antigravity_interactions_tool_rounds_escape_one_prefix_and_restore_both_clients() {
    let provider = gemini();
    for source in ["openai", "openai-response"] {
        for streaming in [false, true] {
            for model in ["antigravity-2.5", "gemini-2.5-flash"] {
                let upstream_names = if model.starts_with("antigravity") {
                    ["external_read_file", "external_external_read_file"]
                } else {
                    ["read_file", "external_read_file"]
                };
                let steps = json!([
                    {"type":"function_call","id":"call-first","name":upstream_names[0],"arguments":{"type":"function_call","name":"read_file"}},
                    {"type":"function_call","id":"call-second","name":upstream_names[1],"arguments":{}}
                ]);
                let interaction =
                    json!({"id":"interaction-1","model":model,"status":"completed","steps":steps});
                let raw = if streaming {
                    let mut events = vec![
                        json!({"event_type":"interaction.created","interaction":{"id":"interaction-1","model":model}}),
                    ];
                    for (index, step) in steps.as_array().unwrap().iter().enumerate() {
                        let mut start = step.clone();
                        start["arguments"] = json!({});
                        events.push(json!({"event_type":"step.start","index":index,"step":start}));
                        events.push(json!({"event_type":"step.delta","index":index,"delta":{"type":"arguments_delta","arguments":step["arguments"].to_string()}}));
                        events.push(json!({"event_type":"step.stop","index":index}));
                    }
                    events.push(
                        json!({"event_type":"interaction.completed","interaction":interaction}),
                    );
                    Bytes::from(
                        events
                            .iter()
                            .map(|event| {
                                format!(
                                    "event: {}\ndata: {event}\n\n",
                                    event["event_type"].as_str().unwrap()
                                )
                            })
                            .collect::<String>(),
                    )
                } else {
                    Bytes::from(interaction.to_string())
                };
                let (base, state, server) = start_peer(
                    raw,
                    if streaming {
                        "text/event-stream"
                    } else {
                        "application/json"
                    },
                )
                .await;
                let auth = credential("gemini-interactions", &base);
                let ctx = context(source, model);
                let history = if source == "openai" {
                    chat_history()
                } else {
                    responses_history()
                };
                let prepared = provider
                    .prepare(
                        request(source, model, history.clone(), streaming),
                        auth.clone(),
                        ctx.clone(),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                let response = provider
                    .execute(
                        prepared,
                        auth.clone(),
                        ctx.clone(),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap();
                assert_eq!(response.status, StatusCode::OK);
                let raw = to_bytes(response.body, 1024 * 1024).await.unwrap();
                let calls = if streaming {
                    let events = stream_events(&raw);
                    if source == "openai" {
                        events
                            .iter()
                            .filter_map(|event| event.pointer("/choices/0/delta/tool_calls"))
                            .flat_map(|calls| calls.as_array().unwrap())
                            .filter(|call| call["function"]["name"].is_string())
                            .map(|call| call["function"]["name"].clone())
                            .collect::<Vec<_>>()
                    } else {
                        let completed = events
                            .iter()
                            .find(|event| event["type"] == "response.completed")
                            .unwrap();
                        completed["response"]["output"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|call| call["name"].clone())
                            .collect()
                    }
                } else {
                    let output: Value = serde_json::from_slice(&raw).unwrap();
                    if source == "openai" {
                        output["choices"][0]["message"]["tool_calls"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|call| call["function"]["name"].clone())
                            .collect()
                    } else {
                        output["output"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|call| call["name"].clone())
                            .collect()
                    }
                };
                assert_eq!(
                    calls,
                    vec![json!("read_file"), json!("external_read_file")],
                    "{source}/{streaming}/{model}"
                );
                let captured = state.requests.lock().await;
                let body = &captured[0];
                assert_eq!(body["tools"][0]["name"], upstream_names[0]);
                assert_eq!(body["tools"][1]["name"], upstream_names[1]);
                assert_eq!(
                    body["tools"][0]["parameters"]["properties"]["name"]["const"],
                    "read_file"
                );
                let call_steps: Vec<_> = body["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|step| step["type"] == "function_call")
                    .collect();
                let result_steps: Vec<_> = body["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|step| step["type"] == "function_result")
                    .collect();
                for index in 0..2 {
                    assert_eq!(call_steps[index]["name"], upstream_names[index]);
                    assert_eq!(result_steps[index]["name"], upstream_names[index]);
                }
                assert_eq!(call_steps[0]["arguments"]["name"], "read_file");
                drop(captured);
                server.abort();
            }
        }
    }
}

fn varint(mut value: u64, out: &mut Vec<u8>) {
    while value >= 128 {
        out.push(value as u8 | 128);
        value >>= 7;
    }
    out.push(value as u8);
}

fn proto_bytes(field: u64, value: &[u8], out: &mut Vec<u8>) {
    varint(field << 3 | 2, out);
    varint(value.len() as u64, out);
    out.extend_from_slice(value);
}

fn connect_frame(flag: u8, bytes: &[u8], out: &mut Vec<u8>) {
    out.push(flag);
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn proto_fields(mut bytes: &[u8]) -> Vec<(u64, &[u8])> {
    fn take_varint(bytes: &mut &[u8]) -> u64 {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let byte = bytes[0];
            *bytes = &bytes[1..];
            value |= u64::from(byte & 127) << shift;
            if byte < 128 {
                return value;
            }
        }
        panic!("invalid fixture varint");
    }
    let mut fields = Vec::new();
    while !bytes.is_empty() {
        let tag = take_varint(&mut bytes);
        match tag & 7 {
            0 => {
                take_varint(&mut bytes);
            }
            1 => bytes = &bytes[8..],
            2 => {
                let length = take_varint(&mut bytes) as usize;
                fields.push((tag >> 3, &bytes[..length]));
                bytes = &bytes[length..];
            }
            5 => bytes = &bytes[4..],
            other => panic!("unexpected fixture wire type {other}"),
        }
    }
    fields
}

#[tokio::test]
async fn devin_responses_preserve_signature_only_replay_and_reject_only_empty_attachment_turns() {
    let provider = devin();
    let typed = json!([{"type":"reasoning","encrypted_content":format!("g{}==", "A".repeat(97))}])
        .to_string();
    for (signature, kind) in [("sealed.v1.opaque".to_owned(), "sealed"), (typed, "openai")] {
        let input = json!({"input":[{"type":"reasoning","encrypted_content":signature,"summary":[]}, {"type":"function_call","call_id":"call-first","name":"lookup","arguments":"{}"}, {"type":"function_call_output","call_id":"call-first","output":"ok"}]});
        let prepared = provider
            .prepare(
                request("openai-response", "devin/swe-2", input, false),
                credential("devin", "http://127.0.0.1:1"),
                context("openai-response", "devin/swe-2"),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let prompts = proto_fields(&prepared.request.body[5..]);
        let fields = prompts
            .iter()
            .filter(|(field, _)| *field == 3)
            .map(|(_, prompt)| proto_fields(prompt))
            .find(|fields| {
                fields
                    .iter()
                    .any(|(field, bytes)| *field == 12 && *bytes == signature.as_bytes())
            })
            .expect("signature-only replay reaches a native prompt");
        assert!(
            fields
                .iter()
                .any(|(field, bytes)| *field == 18 && *bytes == kind.as_bytes())
        );
    }
    for content in [
        json!([{"type":"input_audio","input_audio":{"format":"wav","data":"opaque"}}]),
        json!([{"type":"input_audio","input_audio":{"format":"wav","data":"opaque"}},{"type":"text","text":"keep this text"}]),
    ] {
        let has_text = content.as_array().unwrap().len() == 2;
        let result = provider
            .prepare(
                request(
                    "openai",
                    "devin/swe-2",
                    json!({"messages":[{"role":"user","content":content}]}),
                    false,
                ),
                credential("devin", "http://127.0.0.1:1"),
                context("openai", "devin/swe-2"),
                CancellationToken::new(),
            )
            .await;
        if has_text {
            let prepared = result.unwrap();
            assert!(
                proto_fields(&prepared.request.body[5..])
                    .iter()
                    .filter(|(field, _)| *field == 3)
                    .any(|(_, prompt)| proto_fields(prompt)
                        .iter()
                        .any(|(field, bytes)| *field == 3 && *bytes == b"keep this text"))
            );
        } else {
            assert_eq!(
                result
                    .err()
                    .expect("attachment-only turn rejected before dispatch")
                    .status,
                StatusCode::BAD_REQUEST
            );
        }
    }
}

#[tokio::test]
async fn devin_unary_and_native_stream_restore_namespaced_functions_and_custom_input_events() {
    let provider = devin();
    for stream in [false, true] {
        let mut frame = Vec::new();
        for (id, name, arguments) in [
            (
                "one",
                "workspace__lookup",
                "{\"name\":\"opaque\",\"type\":\"function_call\"}",
            ),
            ("two", "exec", "{\"input\":\"echo ok\"}"),
        ] {
            let mut tool = Vec::new();
            proto_bytes(1, id.as_bytes(), &mut tool);
            proto_bytes(2, name.as_bytes(), &mut tool);
            proto_bytes(3, arguments.as_bytes(), &mut tool);
            let mut delta = Vec::new();
            proto_bytes(6, &tool, &mut delta);
            connect_frame(0, &delta, &mut frame);
        }
        connect_frame(2, b"{}", &mut frame);
        let (base, _, server) = start_peer(Bytes::from(frame), "application/connect+proto").await;
        let input = json!({"input":"run the tools","tools":[{"type":"namespace","name":"workspace","tools":[{"type":"function","name":"lookup","parameters":{"type":"object"}}]}, {"type":"custom","name":"exec","format":{"type":"text"}}]});
        let auth = credential("devin", &base);
        let ctx = context("openai-response", "devin/swe-2");
        let prepared = provider
            .prepare(
                request("openai-response", "devin/swe-2", input, stream),
                auth.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = provider
            .execute(prepared, auth, ctx, CancellationToken::new())
            .await
            .unwrap();
        let raw = to_bytes(response.body, 1024 * 1024).await.unwrap();
        let output = if stream {
            let events = stream_events(&raw);
            let custom_done = events
                .iter()
                .find(|event| event["type"] == "response.custom_tool_call_input.done")
                .expect("custom input completion");
            assert_eq!(custom_done["input"], "echo ok");
            assert!(!events.iter().any(|event| matches!(
                event["type"].as_str(),
                Some(
                    "response.function_call_arguments.delta"
                        | "response.function_call_arguments.done"
                )
            ) && event["output_index"] == 1));
            events
                .iter()
                .find(|event| event["type"] == "response.completed")
                .unwrap()["response"]["output"]
                .clone()
        } else {
            serde_json::from_slice::<Value>(&raw).unwrap()["output"].clone()
        };
        assert_eq!(output[0]["name"], "lookup");
        assert_eq!(output[0]["namespace"], "workspace");
        assert_eq!(output[0]["type"], "function_call");
        let args: Value = serde_json::from_str(output[0]["arguments"].as_str().unwrap()).unwrap();
        assert_eq!(args, json!({"name":"opaque","type":"function_call"}));
        assert_eq!(output[1]["type"], "custom_tool_call");
        assert_eq!(output[1]["name"], "exec");
        assert_eq!(output[1]["input"], "echo ok");
        assert!(output[1].get("arguments").is_none());
        server.abort();
    }
}
