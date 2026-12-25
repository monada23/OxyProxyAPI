use axum::{Router, routing::post};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionObservation, ExecutionRequest, RequestContext,
    },
    providers::{
        claude::{ClaudeProvider, ClaudeState},
        kimi::KimiProvider,
    },
    registry::catalog::Catalogs,
    runtime::kv::BoltStore,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

#[test]
fn model_normalization_preserves_raw_thinking_suffix() {
    for (model, expected) in [
        (" KIMI-K2.8 ", "kimi-for-coding"),
        ("kimi-k2.8[1m](HiGh)", "kimi-for-coding(HiGh)"),
        (
            "k2.7-code-highspeed(8192)",
            "kimi-for-coding-highspeed(8192)",
        ),
        ("kimi-k3()", "k3()"),
        ("kimi-k3( auto )", "k3( auto )"),
        ("kimi-k3(high", "k3(high"),
    ] {
        assert_eq!(
            oxyproxy_api::providers::kimi::normalize_model(model),
            expected
        );
    }
}

fn context(source: &str, caller: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::nil(),
        trace_id: Arc::from(""),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: Default::default(),
        requested_model: Arc::from("kimi-k3"),
        route: Arc::from("/v1/messages"),
        source_format: Arc::from(source),
        target_format: Arc::from(source),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        caller_scope: Arc::from(""),
        client_key_hash: (!caller.is_empty()).then(|| Sha256::digest(caller.as_bytes()).into()),
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
        translation_hooks: None,
    })
}
fn request(source: &str, model: &str, value: &Value, stream: bool) -> ExecutionRequest {
    let payload = Bytes::from(value.to_string());
    ExecutionRequest {
        model: Arc::from(model),
        payload: payload.clone(),
        original_payload: payload,
        source_format: Arc::from(source),
        response_format: Arc::from(source),
        stream,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/chat/completions"),
        headers: HeaderMap::new(),
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: Some(Arc::from("direct")),
    }
}
fn provider(state: ClaudeState) -> KimiProvider {
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let config = Arc::new(json!({}));
    let catalogs = Arc::new(Catalogs::embedded().unwrap());
    let claude = Arc::new(ClaudeProvider::new(
        transport.clone(),
        None,
        config.clone(),
        catalogs.clone(),
        state.clone(),
    ));
    KimiProvider::new(transport, None, config, catalogs, None, claude, state)
}
fn auth(base: &str) -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: Arc::from("kimi-fixture"),
        provider: Arc::from("kimi"),
        attributes: BTreeMap::from([("base_url".into(), base.into())]),
        metadata: BTreeMap::from([
            ("access_token".into(), json!("native-token")),
            ("device_id".into(), json!("  auth-device  ")),
        ]),
        ..Default::default()
    })
}
fn events(bytes: &[u8]) -> Vec<Value> {
    let text = std::str::from_utf8(bytes).unwrap();
    if !text.lines().any(|line| {
        line.starts_with("data:") || line.starts_with("event:") || line.starts_with(':')
    }) {
        return serde_json::Deserializer::from_str(text)
            .into_iter::<Value>()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
    }
    text.lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .filter_map(|line| serde_json::from_str(line.trim()).ok())
        .collect()
}
fn stable_compaction(value: &mut Value) {
    if let Some(object) = value.as_object_mut() {
        for key in ["created_at", "completed_at"] {
            object.remove(key);
        }
        if object
            .get("id")
            .and_then(Value::as_str)
            .is_some_and(|s| s.starts_with("resp_ag_compact_") || s.starts_with("cmp_ag_compact_"))
        {
            object.insert("id".into(), json!("random-id"));
        }
        if let Some(capsule) = object.get_mut("encrypted_content") {
            let summary =
                oxyproxy_api::providers::claude::compaction::unseal(capsule.as_str().unwrap())
                    .unwrap();
            assert_eq!(summary, "summary text");
            *capsule = json!("authenticated-summary");
        }
        for child in object.values_mut() {
            stable_compaction(child);
        }
    } else if let Some(items) = value.as_array_mut() {
        for child in items {
            stable_compaction(child);
        }
    }
}

#[tokio::test]
async fn pinned_native_wire_dispatch_compaction_errors_and_usage() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/kimi/native.json")).unwrap();
    assert_eq!(fixture["revision"], oxyproxy_api::core::UPSTREAM_REVISION);
    for case in fixture["cases"].as_array().unwrap() {
        let source = case["source"].as_str().unwrap();
        let stream = case["stream"] == true;
        let captured = Arc::new(std::sync::Mutex::new(None));
        let capture = captured.clone();
        let raw = case["raw_response"].as_str().unwrap().to_owned();
        let status = case["status"].as_u64().filter(|n| *n != 0).unwrap_or(200) as u16;
        let network_stream = stream && !case["name"].as_str().unwrap().starts_with("compaction");
        let app = Router::new().route(
            "/{*path}",
            post(move |uri: http::Uri, headers: HeaderMap, bytes: Bytes| {
                *capture.lock().unwrap() = Some((uri.path().to_owned(), headers, bytes));
                let raw = raw.clone();
                async move {
                    (
                        StatusCode::from_u16(status).unwrap(),
                        [
                            (
                                "content-type",
                                if network_stream {
                                    "text/event-stream"
                                } else {
                                    "application/json"
                                },
                            ),
                            ("retry-after", "123"),
                        ],
                        raw,
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let kv = Arc::new(BoltStore::open(&directory.path().join("kv.db")).unwrap());
        let provider = provider(ClaudeState::Local(kv));
        let credential = auth(&format!("http://{address}/coding/v1"));
        let mut req = request(
            source,
            case["model"].as_str().unwrap(),
            &case["input"],
            stream,
        );
        if case["compact"] == true {
            req.path = Arc::from("/v1/responses/compact");
        }
        if case["count"] == true {
            req.operation = Arc::from("count_tokens");
        }
        let prepared = provider
            .prepare(
                req,
                credential.clone(),
                context(source, ""),
                CancellationToken::new(),
            )
            .await;
        if case["compact"] == true {
            let error = prepared.unwrap_err();
            assert_eq!(
                error.status.as_u16(),
                case["error_status"].as_u64().unwrap() as u16
            );
            assert_eq!(error.message.as_ref(), case["error"].as_str().unwrap());
            assert!(captured.lock().unwrap().is_none());
            server.abort();
            continue;
        }
        let mut prepared = prepared.unwrap();
        let frozen = prepared.request.body.clone();
        prepared.observation = Some(ExecutionObservation::default());
        let response = provider
            .execute(
                prepared,
                credential,
                context(source, ""),
                CancellationToken::new(),
            )
            .await;
        if status != 200 {
            let error = response.err().expect("expected execution error");
            assert_eq!(error.status.as_u16(), status);
            assert_eq!(
                error.body,
                Bytes::from(case["raw_response"].as_str().unwrap().to_owned())
            );
            assert!(error.retry_after.is_none());
            assert!(!error.request_scoped);
        } else {
            let bytes = response.unwrap().body.collect().await.unwrap().to_bytes();
            if stream {
                let mut actual = events(&bytes);
                let mut expected = events(case["output_stream"].as_str().unwrap().as_bytes());
                if case["name"].as_str().unwrap().starts_with("compaction") {
                    for value in actual.iter_mut().chain(expected.iter_mut()) {
                        stable_compaction(value);
                    }
                }
                assert_eq!(actual, expected, "{} output", case["name"]);
            } else {
                let mut actual: Value = serde_json::from_slice(&bytes).unwrap();
                let mut expected = case["output"].clone();
                if case["name"] == "compaction" {
                    stable_compaction(&mut actual);
                    stable_compaction(&mut expected);
                }
                assert_eq!(actual, expected, "{} output", case["name"]);
            }
        }
        let (path, headers, bytes) = captured.lock().unwrap().take().unwrap();
        assert_eq!(bytes, frozen);
        assert_eq!(path, case["wire"]["path"].as_str().unwrap());
        assert_eq!(
            serde_json::from_slice::<Value>(&bytes).unwrap(),
            case["wire"]["request"],
            "{} request",
            case["name"]
        );
        assert_eq!(
            headers["authorization"].to_str().unwrap(),
            case["wire"]["authorization"].as_str().unwrap()
        );
        assert_eq!(
            headers["accept"].to_str().unwrap(),
            case["wire"]["accept"].as_str().unwrap()
        );
        assert_eq!(
            headers
                .get("x-msh-device-id")
                .and_then(|v| v.to_str().ok())
                .unwrap_or(""),
            case["wire"]["device_id"].as_str().unwrap()
        );
        server.abort();
    }
}

#[tokio::test]
async fn replay_uses_native_keys_and_generations_across_restart() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/kimi/replay.json")).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("kv.db");
    let kv = Arc::new(BoltStore::open(&path).unwrap());
    let state = ClaudeState::Local(kv.clone());
    let p = provider(state.clone());
    for case in fixture["sessions"].as_array().unwrap() {
        let key = case["key"].as_str().unwrap();
        if !key.is_empty() {
            state
                .set(
                    key,
                    Bytes::from(
                        json!({"generation":"fixed","content":fixture["content"]}).to_string(),
                    ),
                    std::time::Duration::from_secs(3600),
                    false,
                    &CancellationToken::new(),
                )
                .await
                .unwrap();
        }
        let mut value = fixture["request"].clone();
        let source_input = &case["input"];
        for key in ["metadata", "prompt_cache_key", "client_metadata"] {
            if let Some(v) = source_input.get(key) {
                value[key] = v.clone();
            }
        }
        value["model"] = json!("kimi-k3-256k");
        value["max_tokens"] = json!(100);
        let mut req = request("claude", "kimi-k3-256k", &value, false);
        if let Some(headers) = case["headers"].as_object() {
            for (key, value) in headers {
                req.headers.insert(
                    http::HeaderName::from_bytes(key.as_bytes()).unwrap(),
                    value.as_str().unwrap().parse().unwrap(),
                );
            }
        }
        let mut ctx = (*context("claude", case["caller"].as_str().unwrap())).clone();
        if let Some(session) = case["execution"].as_str().filter(|s| !s.is_empty()) {
            ctx.execution_session_id = Some(Arc::from(session));
        }
        let prepared = p
            .prepare(
                req,
                auth("http://127.0.0.1:1/coding/v1"),
                Arc::new(ctx),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        let has_thinking = body["messages"][0]["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["type"] == "thinking");
        assert_eq!(has_thinking, !key.is_empty(), "{}", case["name"]);
    }
    drop(p);
    drop(state);
    drop(kv);
    let reopened = BoltStore::open(&path).unwrap();
    for case in fixture["sessions"].as_array().unwrap() {
        let key = case["key"].as_str().unwrap();
        if !key.is_empty() {
            assert!(reopened.get(key).unwrap().is_some());
        }
    }
}

#[tokio::test]
async fn cancelled_preparation_and_no_refresh_token_do_not_dispatch() {
    let directory = tempfile::tempdir().unwrap();
    let p = provider(ClaudeState::Local(Arc::new(
        BoltStore::open(&directory.path().join("kv.db")).unwrap(),
    )));
    let credential = auth("http://127.0.0.1:1");
    let cancel = CancellationToken::new();
    cancel.cancel();
    let result = p
        .prepare(
            request("openai", "kimi-k3", &json!({"messages":[]}), false),
            credential.clone(),
            context("openai", ""),
            cancel,
        )
        .await;
    assert_eq!(result.unwrap_err().status, StatusCode::REQUEST_TIMEOUT);
    let refreshed = p
        .refresh(credential.clone(), CancellationToken::new())
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&refreshed, &credential));
}

async fn response_server(
    raw: String,
    status: StatusCode,
) -> (Arc<CredentialSnapshot>, tokio::task::JoinHandle<()>) {
    let app = Router::new().route(
        "/{*path}",
        post(move || {
            let raw = raw.clone();
            async move { (status, [("content-type", "text/event-stream")], raw) }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (auth(&format!("http://{address}/coding/v1")), server)
}

#[tokio::test]
async fn responses_patch_roundtrip_preserves_namespace_ids_and_rejects_invalid_snapshots() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/kimi/patch.json")).unwrap();
    assert_eq!(fixture["revision"], oxyproxy_api::core::UPSTREAM_REVISION);
    for invalid in [false, true] {
        let mut raw = fixture["nonstream"].clone();
        if invalid {
            raw["output"][0]["arguments"] = json!("{\"input\":42}");
        }
        let (credential, server) = response_server(raw.to_string(), StatusCode::OK).await;
        let directory = tempfile::tempdir().unwrap();
        let p = provider(ClaudeState::Local(Arc::new(
            BoltStore::open(&directory.path().join("kv.db")).unwrap(),
        )));
        let ctx = context("openai-response", "");
        let prepared = p
            .prepare(
                request("openai-response", "kimi-k3", &fixture["request"], false),
                credential.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let wire: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert_eq!(wire["tools"][0]["tools"][0]["type"], "function");
        assert_eq!(wire["input"][0]["type"], "function_call");
        assert_eq!(wire["input"][0]["namespace"], "functions");
        assert_eq!(wire["input"][0]["call_id"], "call_history");
        assert_eq!(
            wire["input"][0]["arguments"],
            json!({"input":fixture["request"]["input"][0]["input"]}).to_string()
        );
        assert_eq!(wire["input"][1]["type"], "function_call_output");
        let result = p
            .execute(prepared, credential, ctx, CancellationToken::new())
            .await;
        if invalid {
            let error = result.err().expect("expected execution error");
            assert_eq!(error.status, StatusCode::BAD_GATEWAY);
            assert_eq!(
                error.message.as_ref(),
                "Invalid apply_patch tool arguments received from upstream."
            );
        } else {
            let bytes = result.unwrap().body.collect().await.unwrap().to_bytes();
            let mut expected = fixture["nonstream"].clone();
            expected["output"] = json!([fixture["item"]]);
            assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), expected);
        }
        server.abort();
    }
}

#[tokio::test]
async fn responses_stream_patch_ordering_and_upstream_errors_follow_native_contract() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/kimi/patch.json")).unwrap();
    for case in fixture["streams"].as_array().unwrap() {
        let raw = case["raw"].as_str().map(str::to_owned).unwrap_or_else(|| {
            let mut raw = case["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|event| {
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap()
                    )
                })
                .collect::<String>();
            if case["no_trailing_blank"] == true {
                raw.pop();
            }
            raw
        });
        let (credential, server) = response_server(raw, StatusCode::OK).await;
        let directory = tempfile::tempdir().unwrap();
        let p = provider(ClaudeState::Local(Arc::new(
            BoltStore::open(&directory.path().join("kv.db")).unwrap(),
        )));
        let ctx = context("openai-response", "");
        let input = if case["patch"] == true {
            fixture["request"].clone()
        } else {
            json!({"input":"hi"})
        };
        let mut prepared = p
            .prepare(
                request("openai-response", "kimi-k3", &input, true),
                credential.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        prepared.observation = Some(ExecutionObservation::default());
        let response = p
            .execute(prepared, credential, ctx, CancellationToken::new())
            .await
            .unwrap();
        let mut body = response.body.into_data_stream();
        let mut bytes = Vec::new();
        let mut errors = Vec::new();
        while let Some(chunk) = body.next().await {
            match chunk {
                Ok(chunk) => bytes.extend_from_slice(&chunk),
                Err(error) => errors.push(error),
            }
        }
        let actual = events(&bytes);
        let types = actual
            .iter()
            .map(|event| event["type"].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            json!(types),
            case["types"],
            "{}: {}",
            case["name"],
            String::from_utf8_lossy(&bytes)
        );
        if let Some(expected) = case["error"].as_str() {
            assert_eq!(errors.len(), 1, "{}", case["name"]);
            assert!(
                errors[0].to_string().contains(expected),
                "{}: {}",
                case["name"],
                errors[0]
            );
            let error = errors.pop().unwrap().into_inner();
            let error: &(dyn std::error::Error + 'static) = error.as_ref();
            let failure = std::iter::successors(Some(error), |error| error.source())
                .find_map(|error| {
                    error.downcast_ref::<ExecutionError>().or_else(|| {
                        error
                            .downcast_ref::<std::io::Error>()
                            .and_then(std::io::Error::get_ref)
                            .and_then(|error| error.downcast_ref::<ExecutionError>())
                    })
                })
                .expect("stream must preserve the structured execution error");
            assert_eq!(
                failure.status.as_u16(),
                case["error_status"].as_u64().unwrap_or(502) as u16
            );
            assert_eq!(failure.stream_truncated, case["truncated"] == true);
            assert!(failure.accepted);
            assert!(!actual.iter().any(|event| matches!(
                event["type"].as_str(),
                Some("response.completed" | "response.done")
            )));
        } else {
            assert!(errors.is_empty(), "{}: {errors:?}", case["name"]);
        }
        if case["check_item"] == true {
            assert_eq!(
                actual.last().unwrap()["response"]["output"][0],
                fixture["item"]
            );
        }
        if let Some(input) = case["input"].as_str() {
            let terminal = actual.last().unwrap();
            assert_eq!(terminal["response"]["output"][0]["input"], input);
            assert_eq!(terminal["response"]["output"][0]["name"], "apply_patch");
            assert_eq!(terminal["response"]["output"][0]["namespace"], "functions");
            assert_eq!(terminal["response"]["output"][0]["id"], "patch_1");
            assert_eq!(terminal["response"]["output"][0]["call_id"], "call_1");
            assert_eq!(
                actual
                    .iter()
                    .filter_map(
                        |event| (event["type"] == "response.custom_tool_call_input.delta")
                            .then(|| event["delta"].as_str().unwrap())
                    )
                    .collect::<String>(),
                input
            );
        }
        if case["upstream_failure"] == true {
            let upstream = case["events"].as_array().unwrap().last().unwrap();
            let failed = actual.last().unwrap();
            assert_eq!(failed["type"], upstream["type"]);
            assert_eq!(failed["response"], upstream["response"]);
            if case["patch"] != true {
                assert_eq!(failed, upstream);
            }
        }
        if case["passthrough"] == true {
            assert_eq!(&actual, case["events"].as_array().unwrap());
        }
        if let Some(count) = case["done_count"].as_u64() {
            let output = std::str::from_utf8(&bytes).unwrap();
            assert_eq!(
                output.matches("data: [DONE]").count(),
                count as usize,
                "{}",
                case["name"]
            );
            assert!(!output.contains("late"), "{}", case["name"]);
            if count == 1 {
                assert!(
                    output.trim_end().ends_with("data: [DONE]"),
                    "{}",
                    case["name"]
                );
            }
        }
        let sequences = actual
            .iter()
            .filter_map(|event| event["sequence_number"].as_i64())
            .collect::<Vec<_>>();
        assert!(
            sequences.windows(2).all(|pair| pair[0] < pair[1]),
            "{}: {sequences:?}",
            case["name"]
        );
        server.abort();
    }
}

#[tokio::test]
async fn replay_rejections_clear_only_applied_generation_on_400_or_422() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/kimi/replay.json")).unwrap();
    let session = &fixture["sessions"][0];
    let key = session["key"].as_str().unwrap();
    for applied in [false, true] {
        for status in [400, 422, 429, 500] {
            let (credential, server) = response_server(
                "{\"error\":{\"message\":\"rejected\"}}".into(),
                StatusCode::from_u16(status).unwrap(),
            )
            .await;
            let directory = tempfile::tempdir().unwrap();
            let state = ClaudeState::Local(Arc::new(
                BoltStore::open(&directory.path().join("kv.db")).unwrap(),
            ));
            let cancel = CancellationToken::new();
            let previous =
                Bytes::from(json!({"generation":"seed","content":fixture["content"]}).to_string());
            state
                .set(
                    key,
                    previous.clone(),
                    std::time::Duration::from_secs(3600),
                    false,
                    &cancel,
                )
                .await
                .unwrap();
            let p = provider(state.clone());
            let mut value = if applied {
                fixture["request"].clone()
            } else {
                fixture["restored"].clone()
            };
            value["max_tokens"] = json!(100);
            let mut req = request("claude", "kimi-k3", &value, false);
            for (name, value) in session["headers"].as_object().unwrap() {
                req.headers.insert(
                    http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                    value.as_str().unwrap().parse().unwrap(),
                );
            }
            let ctx = context("claude", session["caller"].as_str().unwrap());
            let prepared = p
                .prepare(req, credential.clone(), ctx.clone(), cancel.clone())
                .await
                .unwrap();
            let error = p
                .execute(prepared, credential, ctx, cancel.clone())
                .await
                .err()
                .expect("expected execution error");
            assert_eq!(error.status.as_u16(), status);
            let actual = state.get(key, &cancel).await.unwrap().unwrap();
            if applied && matches!(status, 400 | 422) {
                let value: Value = serde_json::from_slice(&actual).unwrap();
                assert_eq!(value["deleted"], true);
                assert_ne!(actual, previous);
            } else {
                assert_eq!(actual, previous, "applied={applied} status={status}");
            }
            server.abort();
        }
    }
}

#[tokio::test]
async fn cancelling_before_queued_source_terminal_does_not_deliver_completion() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/kimi/patch.json")).unwrap();
    let raw = format!(
        "event: response.completed\ndata: {}\n\n",
        json!({"type":"response.completed","sequence_number":1,"response":fixture["nonstream"]})
    );
    let (credential, server) = response_server(raw, StatusCode::OK).await;
    let directory = tempfile::tempdir().unwrap();
    let p = provider(ClaudeState::Local(Arc::new(
        BoltStore::open(&directory.path().join("kv.db")).unwrap(),
    )));
    let ctx = context("openai-response", "");
    let cancel = CancellationToken::new();
    let prepared = p
        .prepare(
            request("openai-response", "kimi-k3", &fixture["request"], true),
            credential.clone(),
            ctx.clone(),
            cancel.clone(),
        )
        .await
        .unwrap();
    let response = p
        .execute(prepared, credential, ctx, cancel.clone())
        .await
        .unwrap();
    let mut body = response.body.into_data_stream();
    let first = body.next().await.unwrap().unwrap();
    assert_eq!(events(&first)[0]["type"], "response.output_item.added");
    cancel.cancel();
    assert!(body.next().await.is_none());
    server.abort();
}

#[tokio::test]
async fn chat_eof_requires_a_primary_finish_reason_for_native_and_claude_clients() {
    for response_format in ["openai", "claude"] {
        for (primary, secondary, done, truncated) in [
            (Value::Null, false, false, true),
            (Value::Null, true, false, true),
            (json!(""), false, false, true),
            (json!(" \t"), false, false, true),
            (json!("stop"), false, false, false),
            (Value::Null, false, true, false),
        ] {
            let mut choices = vec![
                json!({"index":0,"delta":{"role":"assistant","content":"partial"},"finish_reason":primary}),
            ];
            if secondary {
                choices.push(json!({"index":1,"delta":{},"finish_reason":"stop"}));
            }
            let chunk = json!({"id":"chatcmpl-trunc","object":"chat.completion.chunk","model":"kimi-k2.5","choices":choices,"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}});
            let raw = format!(
                "data: {chunk}\n\n{}",
                if done { "data: [DONE]\n\n" } else { "" }
            );
            let (credential, server) = response_server(raw, StatusCode::OK).await;
            let directory = tempfile::tempdir().unwrap();
            let p = provider(ClaudeState::Local(Arc::new(
                BoltStore::open(&directory.path().join("kv.db")).unwrap(),
            )));
            let ctx = context("openai", "");
            let mut req = request(
                "openai",
                "kimi-k2.5",
                &json!({"messages":[{"role":"user","content":"hi"}]}),
                true,
            );
            req.response_format = Arc::from(response_format);
            let mut prepared = p
                .prepare(
                    req,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let observation = ExecutionObservation::default();
            prepared.observation = Some(observation.clone());
            let response = p
                .execute(prepared, credential, ctx, CancellationToken::new())
                .await
                .unwrap();
            let mut body = response.body.into_data_stream();
            let mut output = Vec::new();
            let mut errors = Vec::new();
            while let Some(chunk) = body.next().await {
                match chunk {
                    Ok(chunk) => output.extend_from_slice(&chunk),
                    Err(error) => errors.push(error),
                }
            }
            let output = String::from_utf8(output).unwrap();
            assert!(output.contains("partial"));
            if truncated {
                assert_eq!(errors.len(), 1, "{response_format}: {output}");
                let error = errors.pop().unwrap().into_inner();
                let error: &(dyn std::error::Error + 'static) = error.as_ref();
                let failure = std::iter::successors(Some(error), |error| error.source())
                    .find_map(|error| {
                        error.downcast_ref::<ExecutionError>().or_else(|| {
                            error
                                .downcast_ref::<std::io::Error>()
                                .and_then(std::io::Error::get_ref)
                                .and_then(|error| error.downcast_ref::<ExecutionError>())
                        })
                    })
                    .expect("truncation must preserve the structured execution error");
                assert_eq!(failure.status, StatusCode::BAD_GATEWAY);
                assert!(failure.accepted && failure.stream_truncated);
                assert_eq!(
                    failure.message.as_ref(),
                    "upstream stream closed before [DONE]"
                );
                assert!(!output.contains("[DONE]") && !output.contains("event: message_stop"));
            } else {
                assert!(errors.is_empty(), "{errors:?}");
                assert!(output.contains(if response_format == "claude" {
                    "event: message_stop"
                } else {
                    "data: [DONE]"
                }));
            }
            let observed = observation.take();
            assert_eq!(observed.primary_detail.unwrap()["input_tokens"], 10);
            assert_eq!(observed.failed, truncated);
            assert_eq!(observed.terminal, !truncated);
            server.abort();
        }
    }
}

#[tokio::test]
async fn delegated_claude_keeps_kimi_model_capabilities_until_outbound_normalization() {
    let raw = json!({"id":"msg_test","type":"message","role":"assistant","model":"k2.5","content":[{"type":"text","text":"hello"}],"stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}});
    let (credential, server) = response_server(raw.to_string(), StatusCode::OK).await;
    let directory = tempfile::tempdir().unwrap();
    let p = provider(ClaudeState::Local(Arc::new(
        BoltStore::open(&directory.path().join("kv.db")).unwrap(),
    )));
    let model = "kimi-k2.5(max)";
    let mut ctx = context("claude", "");
    Arc::make_mut(&mut ctx).requested_model = Arc::from(model);
    let prepared = p.prepare(
        request("claude", model, &json!({"model":model,"max_tokens":32,"messages":[{"role":"user","content":"hello"}]}), false),
        credential.clone(), ctx.clone(), CancellationToken::new(),
    ).await.unwrap();
    let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    assert_eq!(body["model"], "k2.5");
    assert_eq!(body["output_config"]["effort"], "high");
    assert_eq!(prepared.upstream_model.as_ref(), "k2.5");
    let response = p
        .execute(prepared, credential, ctx, CancellationToken::new())
        .await
        .unwrap();
    let body = response.body.collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["model"],
        model
    );
    server.abort();
}

#[tokio::test]
async fn upstream_token_counting_prepares_cloaking_before_freezing_the_body() {
    let (mut credential, server) =
        response_server(json!({"input_tokens":76543}).to_string(), StatusCode::OK).await;
    Arc::make_mut(&mut credential).attributes.extend([
        ("cloak_mode".into(), "always".into()),
        ("cloak_sensitive_words".into(), "secret".into()),
    ]);
    let directory = tempfile::tempdir().unwrap();
    let p = provider(ClaudeState::Local(Arc::new(
        BoltStore::open(&directory.path().join("kv.db")).unwrap(),
    )));
    let ctx = context("claude", "");
    let mut req = request(
        "claude",
        "kimi-k2.5",
        &json!({"system":"keep secret","messages":[{"role":"user","content":[{"type":"text","text":"secret question"}]}],"tools":[{"name":"lookup","description":"secret tool","input_schema":{"type":"object","properties":{}}}]}),
        false,
    );
    req.operation = Arc::from("count_tokens");
    let prepared = p
        .prepare(
            req,
            credential.clone(),
            ctx.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(
        prepared
            .request
            .url
            .path()
            .ends_with("/messages/count_tokens")
    );
    let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    assert!(body.get("system").is_none());
    assert_eq!(
        body["messages"][0]["content"][0]["text"],
        "s\u{200b}e\u{200b}c\u{200b}r\u{200b}e\u{200b}t question"
    );
    assert_eq!(
        body["messages"][1],
        json!({"role":"system","content":[{"type":"text","text":"keep s\u{200b}e\u{200b}c\u{200b}r\u{200b}e\u{200b}t"}]})
    );
    assert_eq!(
        body["tools"][0]["description"],
        "s\u{200b}e\u{200b}c\u{200b}r\u{200b}e\u{200b}t tool"
    );
    assert_eq!(prepared.translated_payload, prepared.request.body);
    let response = p
        .execute(prepared, credential, ctx, CancellationToken::new())
        .await
        .unwrap();
    let bytes = response.body.collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["input_tokens"],
        76543
    );
    server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_responses_skip_translation_hooks_but_keep_patch_and_cross_format_consumers() {
    use oxyproxy_api::plugin::{NativePlugin, TranslationHooks, adapters::PluginAdapter};
    let directory = tempfile::tempdir().unwrap();
    let library = directory.path().join(if cfg!(target_os = "macos") {
        "hooks.dylib"
    } else if cfg!(windows) {
        "hooks.dll"
    } else {
        "hooks.so"
    });
    let compiled =
        std::process::Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg("tests/fixtures/compat/openai/native_hooks.c")
            .arg("-o")
            .arg(&library)
            .output()
            .unwrap();
    assert!(
        compiled.status.success(),
        "{}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    let calls = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let observed = calls.clone();
    let native = NativePlugin::load(
        "kimi-hooks",
        &library,
        Arc::new(move |_, method, _| {
            observed.lock().unwrap().push(method.to_owned());
            Ok(b"{}".to_vec())
        }),
    )
    .unwrap();
    let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
        .await
        .unwrap();
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/kimi/patch.json")).unwrap();
    let p = provider(ClaudeState::Local(Arc::new(
        BoltStore::open(&directory.path().join("kv.db")).unwrap(),
    )));
    for stream in [false, true] {
        for (response_format, compact) in [
            ("openai-response", false),
            ("openai-response", true),
            ("claude", false),
            ("plugin-format", false),
        ] {
            calls.lock().unwrap().clear();
            let patch = response_format == "openai-response" && !compact;
            let response = if patch {
                fixture["nonstream"].clone()
            } else {
                json!({"id":"resp_text","object":"response","status":"completed","model":"k3","output":[{"id":"msg_text","type":"message","role":"assistant","content":[{"type":"output_text","text":"answer","annotations":[]}]}],"usage":{"input_tokens":2,"output_tokens":1,"total_tokens":3}})
            };
            let raw = if stream && !compact {
                format!(
                    "event: response.completed\ndata: {}\n\n",
                    json!({"type":"response.completed","response":response})
                )
            } else {
                response.to_string()
            };
            let (credential, server) = response_server(raw, StatusCode::OK).await;
            let input = if patch {
                fixture["request"].clone()
            } else if compact {
                json!({"input":[{"role":"user","content":"hi"},{"type":"compaction_trigger"}]})
            } else {
                json!({"input":"hi"})
            };
            let mut req = request("openai-response", "kimi-k3", &input, stream);
            req.response_format = Arc::from(response_format);
            let mut ctx = context("openai-response", "");
            Arc::make_mut(&mut ctx).translation_hooks = Some(Arc::new(TranslationHooks::new(
                Arc::from([adapter.clone()]),
            )));
            let prepared = p
                .prepare(
                    req,
                    credential.clone(),
                    ctx.clone(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert!(
                calls.lock().unwrap().is_empty(),
                "native requests must not enter translation hooks"
            );
            let wire: Value = serde_json::from_slice(&prepared.request.body).unwrap();
            assert_eq!(wire["model"], "k3");
            assert_eq!(prepared.translated_payload, prepared.request.body);
            if patch {
                assert_eq!(wire["tools"][0]["tools"][0]["type"], "function");
                assert_eq!(wire["input"][0]["type"], "function_call");
            }
            let response = p
                .execute(prepared, credential, ctx, CancellationToken::new())
                .await
                .unwrap();
            let bytes = response.body.collect().await.unwrap().to_bytes();
            assert!(!bytes.is_empty());
            let calls = calls.lock().unwrap();
            if response_format == "openai-response" {
                assert!(
                    calls.is_empty(),
                    "native responses must not enter translation hooks: {calls:?}"
                );
                if patch {
                    let output = if stream {
                        events(&bytes).last().unwrap()["response"].clone()
                    } else {
                        serde_json::from_slice::<Value>(&bytes).unwrap()
                    };
                    assert_eq!(output["output"][0], fixture["item"]);
                }
            } else {
                assert!(
                    calls
                        .iter()
                        .any(|method| method == "response.normalize_before")
                );
                assert!(
                    calls
                        .iter()
                        .any(|method| method == "response.normalize_after")
                );
                assert_eq!(
                    calls.iter().any(|method| method == "response.translate"),
                    response_format == "plugin-format"
                );
            }
            server.abort();
        }
    }
}
