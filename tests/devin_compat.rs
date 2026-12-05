use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    core::{CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot},
    providers::{PreparedState as ProviderState, devin::DevinProvider},
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_util::sync::CancellationToken;

fn context(model: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("devin-test"),
        key_id: None,
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from(model),
        route: Arc::from("/v1/chat/completions"),
        source_format: Arc::from("interactions"),
        target_format: Arc::from("interactions"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from(""),
        client_key_hash: None,
        request_capture: None,
    })
}
fn credential(base: &str) -> Arc<CredentialSnapshot> {
    let mut c = CredentialSnapshot::default();
    c.id = Arc::from("devin-test");
    c.provider = Arc::from("devin");
    c.proxy_url = Arc::from("direct");
    c.attributes
        .insert("session_token".into(), "test-session-token".into());
    c.attributes
        .insert("device_seed".into(), "stable-device".into());
    c.attributes.insert("base_url".into(), base.into());
    Arc::new(c)
}
fn request(response_format: &str, stream: bool) -> ExecutionRequest {
    let payload = Bytes::from_static(include_bytes!(
        "fixtures/compat/devin/request.interactions.json"
    ));
    ExecutionRequest {
        model: Arc::from("devin/swe-2"),
        payload: payload.clone(),
        original_payload: payload,
        source_format: Arc::from("interactions"),
        response_format: Arc::from(response_format),
        stream,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/chat/completions"),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}

async fn serve_once(
    status: u16,
    headers: &str,
    body: Vec<u8>,
) -> (
    String,
    Arc<std::sync::Mutex<Vec<u8>>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    let saved = captured.clone();
    let header = headers.to_owned();
    let task = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        let mut chunk = [0u8; 4096];
        let mut end = None;
        let mut content_length = 0usize;
        loop {
            let n = stream.read(&mut chunk).await.unwrap();
            if n == 0 {
                break;
            }
            bytes.extend_from_slice(&chunk[..n]);
            if end.is_none() {
                if let Some(i) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    end = Some(i + 4);
                    let text = String::from_utf8_lossy(&bytes[..i]);
                    content_length = text
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                }
            }
            if end.is_some_and(|i| bytes.len() >= i + content_length) {
                break;
            }
        }
        *saved.lock().unwrap() = bytes;
        let response = format!(
            "HTTP/1.1 {status} test\r\n{header}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        let mut offset = 0;
        for length in [1, 3, 7, 2, 11].into_iter().cycle() {
            let end = (offset + length).min(body.len());
            stream.write_all(&body[offset..end]).await.unwrap();
            offset = end;
            if offset == body.len() {
                break;
            }
        }
    });
    (format!("http://{address}"), captured, task)
}

fn response_fixture() -> Vec<u8> {
    include_str!("fixtures/compat/devin/response.connect.hex")
        .trim()
        .as_bytes()
        .chunks_exact(2)
        .map(|v| u8::from_str_radix(std::str::from_utf8(v).unwrap(), 16).unwrap())
        .collect()
}
fn provider() -> DevinProvider {
    DevinProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
    )
}

#[tokio::test]
async fn pinned_native_wire_auth_usage_and_response_fixture() {
    let (body_base, captured, task) = serve_once(
        200,
        "Content-Type: application/connect+proto\r\n",
        response_fixture(),
    )
    .await;
    let mut auth = (*credential(&body_base)).clone();
    auth.proxy_url = Arc::from("direct");
    let auth = Arc::new(auth);
    let provider = provider();
    let prepared = provider
        .prepare(
            request("interactions", false),
            auth.clone(),
            context("devin/swe-2"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(matches!(
        prepared.state.as_ref(),
        Some(ProviderState::Devin(_))
    ));
    let response = provider
        .execute(
            prepared,
            auth,
            context("devin/swe-2"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    let bytes = response.body.collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["status"], "completed");
    assert_eq!(body["steps"][0]["content"][0]["text"], "hi");
    assert_eq!(body["usage"]["total_input_tokens"], 115);
    assert_eq!(body["usage"]["total_tokens"], 135);
    task.await.unwrap();
    let captured = captured.lock().unwrap();
    let request = String::from_utf8_lossy(&captured);
    assert!(request.contains("POST /exa.api_server_pb.ApiServerService/GetChatMessage"));
    for (name, expected) in [
        (
            "authorization",
            "Basic test-session-token-test-session-token",
        ),
        ("connect-protocol-version", "1"),
    ] {
        let value = request
            .split("\r\n\r\n")
            .next()
            .unwrap()
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim());
        assert_eq!(value, Some(expected));
    }
    assert!(request.contains("application/connect+proto"));
    assert!(
        request
            .as_bytes()
            .windows(b"test-session-token".len())
            .any(|w| w == b"test-session-token")
    );
}

#[tokio::test]
async fn upstream_retry_after_zero_and_daily_quota_scope_are_preserved() {
    let (base, _, task) = serve_once(
        429,
        "Content-Type: text/plain\r\nRetry-After: 0\r\n",
        b"daily usage quota exhausted".to_vec(),
    )
    .await;
    let provider = provider();
    let mut credential = (*credential(&base)).clone();
    credential.metadata.insert(
        "quota_signals".into(),
        json!({"daily_quota_reset_at":"2099-01-01T00:00:00Z"}),
    );
    let credential = Arc::new(credential);
    let prepared = provider
        .prepare(
            request("interactions", false),
            credential.clone(),
            context("devin/swe-2"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let error = provider
        .execute(
            prepared,
            credential,
            context("devin/swe-2"),
            CancellationToken::new(),
        )
        .await
        .err()
        .expect("daily quota exhaustion must fail");
    assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(error.retry_after, Some(std::time::Duration::ZERO));
    assert!(!error.request_scoped);
    assert!(error.credential_scoped);
    task.await.unwrap();
}

#[tokio::test]
async fn count_tokens_is_local_and_credentials_are_not_required() {
    let provider = provider();
    let mut c = CredentialSnapshot::default();
    c.id = Arc::from("anonymous");
    c.provider = Arc::from("devin");
    let c = Arc::new(c);
    let mut req = request("interactions", false);
    req.operation = Arc::from("count_tokens");
    let prepared = provider
        .prepare(
            req,
            c.clone(),
            context("devin/swe-2"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let response = provider
        .execute(
            prepared,
            c,
            context("devin/swe-2"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(response.status, StatusCode::OK);
    let value: Value =
        serde_json::from_slice(&response.body.collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(
        value["input_tokens"],
        (include_bytes!("fixtures/compat/devin/request.interactions.json").len() / 4) as i64
    );
}

#[tokio::test]
async fn prepared_stream_state_preserves_native_response_events() {
    let (base, _, task) = serve_once(
        200,
        "Content-Type: application/connect+proto\r\n",
        response_fixture(),
    )
    .await;
    let provider = provider();
    let auth = credential(&base);
    let prepared = provider
        .prepare(
            request("interactions", true),
            auth.clone(),
            context("devin/swe-2"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let response = provider
        .execute(
            prepared,
            auth,
            context("devin/swe-2"),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let bytes = response.body.collect().await.unwrap().to_bytes();
    let events = std::str::from_utf8(&bytes).unwrap();
    assert!(events.contains("hi"));
    task.await.unwrap();
}

fn normalize_source(value: &mut Value) {
    match value {
        Value::Object(object) => {
            for (key, value) in object {
                if ["created", "created_at", "completed_at"].contains(&key.as_str()) {
                    *value = json!(0);
                    continue;
                }
                if let Value::String(text) = value {
                    if let Some(prefix) = [
                        "interaction_",
                        "chatcmpl-",
                        "resp_",
                        "msg_",
                        "rs_",
                        "fc_",
                        "item_",
                    ]
                    .iter()
                    .find(|prefix| text.starts_with(**prefix))
                    {
                        *text = format!("{prefix}FIXTURE");
                    }
                } else {
                    normalize_source(value);
                }
            }
        }
        Value::Array(array) => {
            for value in array {
                normalize_source(value);
            }
        }
        _ => {}
    }
}

#[tokio::test]
async fn pinned_source_semantic_frames_and_format_callers() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/devin/semantic.json")).unwrap();
    let mut differences = Vec::new();
    for case in fixture["cases"].as_array().unwrap() {
        let format = case["format"].as_str().unwrap();
        let streaming = case["stream"].as_bool().unwrap();
        let frames = case["frames_hex"]
            .as_str()
            .unwrap()
            .as_bytes()
            .chunks_exact(2)
            .map(|hex| u8::from_str_radix(std::str::from_utf8(hex).unwrap(), 16).unwrap())
            .collect();
        let (base, _, server) =
            serve_once(200, "Content-Type: application/connect+proto\r\n", frames).await;
        let auth = credential(&base);
        let provider = provider();
        let mut req = request(format, streaming);
        req.payload = Bytes::from(case["request"].to_string());
        req.original_payload = req.payload.clone();
        let prepared = provider
            .prepare(
                req,
                auth.clone(),
                context("devin/swe-2"),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = provider
            .execute(
                prepared,
                auth,
                context("devin/swe-2"),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let bytes = response.body.collect().await.unwrap().to_bytes();
        let mut actual = if streaming {
            Value::Array(
                std::str::from_utf8(&bytes)
                    .unwrap()
                    .lines()
                    .filter_map(|line| line.strip_prefix("data:"))
                    .map(str::trim)
                    .filter(|line| !line.is_empty())
                    .map(|line| {
                        if line == "[DONE]" {
                            json!(line)
                        } else {
                            serde_json::from_str(line).unwrap()
                        }
                    })
                    .collect(),
            )
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        normalize_source(&mut actual);
        server.await.unwrap();
        if actual != case[if streaming { "events" } else { "response" }] {
            differences.push(format!(
                "{} {format} stream={streaming}: actual={actual}; source={}",
                case["name"],
                case[if streaming { "events" } else { "response" }]
            ));
        }
    }
    assert!(differences.is_empty(), "{}", differences.join("\n"));
}

#[tokio::test]
async fn media_signatures_and_business_tool_results_reach_the_frozen_wire() {
    let provider = provider();
    let auth = credential("http://127.0.0.1:1");
    let payload = json!({"input":[
        {"type":"user_input","content":[{"type":"input_image","fileUri":"data:image/webp;base64,opaque-image-data"}]},
        {"type":"thought","content":[{"text":"reason"}],"signature":"claude#opaque-signature"},
        {"type":"model_output","content":[{"text":"answer"}]},
        {"type":"function_call","id":"tool-one","name":"lookup","arguments":{}},
        {"type":"function_result","call_id":"tool-one","result":{"content":"business","amount":7}}
    ]});
    let mut req = request("interactions", false);
    req.payload = Bytes::from(payload.to_string());
    req.original_payload = req.payload.clone();
    let original = req.original_payload.clone();
    let prepared = provider
        .prepare(req, auth, context("devin/swe-2"), CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(prepared.original_payload, original);
    let wire = prepared.request.body;
    for expected in [
        "opaque-image-data",
        "[Image 1: pasted_image_1.webp]",
        "opaque-signature",
        "anthropic",
        "reason",
        "answer",
        "{\"content\":\"business\",\"amount\":7}",
    ] {
        assert!(
            wire.windows(expected.len())
                .any(|bytes| bytes == expected.as_bytes()),
            "missing {expected}"
        );
    }
    assert!(
        !wire
            .windows(b"claude#".len())
            .any(|bytes| bytes == b"claude#")
    );
}

#[tokio::test]
async fn real_execution_task_settles_accepted_truncation_as_pending_not_free() {
    use oxyproxy_api::{
        core::{AdmissionRequest, SelectionRequest, execution::ExecutionTask},
        providers::ProviderExecutor,
        runtime::RuntimeTasks,
        scheduler::Scheduler,
        store::{CredentialInfo, Inventory, KeyCreate, PriceCreate, ProviderInfo, Store},
        usage::{PriceSpec, PricingMode, TokenRates},
    };
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/devin/semantic.json")).unwrap();
    let hex = fixture["cases"][0]["frames_hex"].as_str().unwrap();
    let mut frames = hex
        .as_bytes()
        .chunks_exact(2)
        .map(|h| u8::from_str_radix(std::str::from_utf8(h).unwrap(), 16).unwrap())
        .collect::<Vec<_>>();
    frames.truncate(frames.len() - 7); // The real text and usage arrive, but the EOS trailer does not.
    let (base, _, server) =
        serve_once(200, "Content-Type: application/connect+proto\r\n", frames).await;
    let directory = tempfile::tempdir().unwrap();
    let store = Store::open(directory.path().join("ledger.sqlite3")).unwrap();
    store
        .set_inventory(Inventory {
            providers: vec![ProviderInfo {
                provider_id: "devin".into(),
                display_name: "Devin".into(),
            }],
            credentials: vec![CredentialInfo {
                credential_id: "devin-test".into(),
                provider_id: "devin".into(),
                name: "test".into(),
                auth_index: "0".into(),
            }],
        })
        .await
        .unwrap();
    let now = chrono::Utc::now().timestamp();
    let key = store
        .create_key(
            KeyCreate {
                name: "finite".into(),
                quota_usd: Some("1".into()),
                ..Default::default()
            },
            now,
        )
        .await
        .unwrap()
        .resource
        .id;
    let admission = store
        .admit(AdmissionRequest {
            request_id: uuid::Uuid::new_v4(),
            key_id: key,
            now,
        })
        .await
        .unwrap();
    let mut ctx = (*context("devin/swe-2")).clone();
    ctx.request_id = admission.request_id;
    ctx.key_id = Some(key);
    ctx.scope = admission.scope.clone();
    let ctx = Arc::new(ctx);
    let mut auth = (*credential(&base)).clone();
    auth.models = Arc::from([Arc::from("devin/swe-2")]);
    auth.status = "active".into();
    let auth = Arc::new(auth);
    let provider = Arc::new(ProviderExecutor::Devin(provider()));
    let mut prepared = provider
        .prepare(
            request("interactions", true),
            auth.clone(),
            ctx.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    store
        .create_price(PriceCreate {
            provider_id: "devin".into(),
            upstream_model: prepared.upstream_model.to_string(),
            service_tier: "".into(),
            operation: "generate".into(),
            spec: PriceSpec {
                mode: PricingMode::Local,
                reported_field: None,
                token_rates: Some(TokenRates {
                    input_uncached: "1".into(),
                    input_cache_read: "0.1".into(),
                    input_cache_write: "1".into(),
                    output_non_reasoning: "2".into(),
                    output_reasoning: "2".into(),
                    unclassified: "0".into(),
                }),
                metric_rates: vec![],
            },
        })
        .await
        .unwrap();
    let scheduler = Arc::new(Scheduler::default());
    scheduler.replace(vec![auth]).unwrap();
    let lease = scheduler
        .acquire(
            &SelectionRequest {
                provider: "devin".into(),
                model: "devin/swe-2".into(),
                scope: ctx.scope.clone(),
                ..Default::default()
            },
            std::time::Instant::now(),
        )
        .unwrap();
    let tasks = RuntimeTasks::default();
    let task = ExecutionTask::start(
        scheduler,
        lease,
        ctx,
        &mut prepared,
        Some((store.clone(), admission)),
    )
    .await
    .unwrap();
    let response = task
        .execute(provider, prepared, &tasks, CancellationToken::new())
        .await
        .unwrap();
    assert!(response.body.collect().await.is_err());
    tasks.join().await.unwrap();
    server.await.unwrap();
    let summary = store.usage(key, None, None, now).await.unwrap();
    assert_eq!(summary.unresolved_attempts, 1);
    assert!(
        store
            .admit(AdmissionRequest {
                request_id: uuid::Uuid::new_v4(),
                key_id: key,
                now
            })
            .await
            .is_err(),
        "finite key must block until reconciliation"
    );
    store.shutdown().await.unwrap();
}
