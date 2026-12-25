use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionObservation, ExecutionRequest, RequestContext, ScopeSnapshot,
    },
    providers::copilot::{Catalog, CopilotProvider},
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
use uuid::Uuid;

fn context(source: &str) -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: Uuid::new_v4(),
        trace_id: Arc::from("fixture"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from("copilot/claude-opus-5"),
        route: Arc::from("/v1/chat/completions"),
        source_format: Arc::from(source),
        target_format: Arc::from(""),
        session_id: Some(Arc::from("copilot-fixture")),
        execution_session_id: None,
        parent_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from(""),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
    })
}
fn credential() -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: Arc::from("fixture"),
        provider: Arc::from("copilot"),
        metadata: BTreeMap::from([
            ("access_token".into(), json!("test-credential")),
            (
                "base_url".into(),
                json!("https://api.individual.githubcopilot.com"),
            ),
        ]),
        ..Default::default()
    })
}
fn request(source: &str, input: &Value, stream: bool) -> ExecutionRequest {
    let bytes = Bytes::from(serde_json::to_vec(input).unwrap());
    ExecutionRequest {
        model: Arc::from("copilot/claude-opus-5"),
        payload: bytes.clone(),
        original_payload: bytes,
        source_format: Arc::from(source),
        response_format: Arc::from(source),
        stream,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/chat/completions"),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: Some(Arc::from("direct")),
    }
}
fn provider(endpoint: &str) -> (CopilotProvider, Arc<CredentialSnapshot>) {
    let provider = CopilotProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    );
    let auth = credential();
    let raw = json!({"data":[{"id":"claude-opus-5","supported_endpoints":[endpoint]}]});
    provider.install_catalog(
        &auth,
        Catalog::parse(&raw, chrono::Utc::now().timestamp()).unwrap(),
    );
    (provider, auth)
}
async fn peer(
    upstream: String,
    status: StatusCode,
    extra: Vec<(&'static str, &'static str)>,
) -> (
    url::Url,
    tokio::task::JoinHandle<(String, HeaderMap, Value)>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url =
        url::Url::parse(&format!("http://{}/native", listener.local_addr().unwrap())).unwrap();
    let handle = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(socket.read_u8().await.unwrap());
            assert!(head.len() < 65536);
        }
        let head = String::from_utf8(head).unwrap();
        let mut lines = head.split("\r\n");
        let request_line = lines.next().unwrap().to_owned();
        let mut headers = HeaderMap::new();
        for line in lines {
            if let Some((key, value)) = line.split_once(':') {
                headers.append(
                    http::HeaderName::from_bytes(key.as_bytes()).unwrap(),
                    http::HeaderValue::from_str(value.trim()).unwrap(),
                );
            }
        }
        let size = headers["content-length"]
            .to_str()
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let mut bytes = vec![0; size];
        socket.read_exact(&mut bytes).await.unwrap();
        let body = serde_json::from_slice(&bytes).unwrap();
        let mut response = format!(
            "HTTP/1.1 {} OK\r\nContent-Length: {}\r\nContent-Type: text/event-stream\r\nConnection: close\r\n",
            status.as_u16(),
            upstream.len()
        );
        for (key, value) in extra {
            response.push_str(&format!("{key}: {value}\r\n"));
        }
        response.push_str("\r\n");
        socket.write_all(response.as_bytes()).await.unwrap();
        socket.write_all(upstream.as_bytes()).await.unwrap();
        (request_line, headers, body)
    });
    (url, handle)
}
fn normalize_clock(value: &mut Value) {
    match value {
        Value::Object(map) => {
            for key in ["created", "created_at"] {
                if let Some(value) = map.get_mut(key) {
                    if value.as_i64().is_some_and(|n| n > 0) {
                        *value = json!(1);
                    }
                }
            }
            for value in map.values_mut() {
                normalize_clock(value);
            }
        }
        Value::Array(items) => {
            for value in items {
                normalize_clock(value);
            }
        }
        _ => {}
    }
}
fn records(raw: &[u8]) -> Vec<Value> {
    let text = String::from_utf8_lossy(raw);
    let framed = text.contains("data:");
    let bytes = if framed {
        text.lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .filter(|data| data.trim() != "[DONE]")
            .collect::<Vec<_>>()
            .join("\n")
            .into_bytes()
    } else {
        raw.to_vec()
    };
    let mut records: Vec<Value> = serde_json::Deserializer::from_slice(&bytes)
        .into_iter::<Value>()
        .map(Result::unwrap)
        .collect();
    for record in &mut records {
        normalize_clock(record);
    }
    records
}
#[tokio::test]
async fn pinned_native_and_cross_protocol_http_wire() {
    let fixtures: Value =
        serde_json::from_slice(include_bytes!("fixtures/compat/copilot/protocols.json")).unwrap();
    assert_eq!(
        fixtures["source_sha"],
        oxyproxy_api::core::UPSTREAM_REVISION
    );
    for case in fixtures["cases"].as_array().unwrap() {
        let source = case["source"].as_str().unwrap();
        let target = case["target"].as_str().unwrap();
        let stream = case["stream"].as_bool().unwrap();
        let (provider, auth) = provider(case["endpoint"].as_str().unwrap());
        let context = context(source);
        let mut request = request(source, &case["input"], stream);
        provider
            .plan_request_route(
                &mut request,
                auth.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(provider.request_to_format(&request), target);
        assert_eq!(request.model.as_ref(), "copilot/claude-opus-5");
        let mut prepared = provider
            .prepare(
                request,
                auth.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            prepared.request.url.path(),
            case["endpoint"].as_str().unwrap()
        );
        assert_eq!(prepared.upstream_model.as_ref(), "claude-opus-5");
        assert_eq!(
            serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
            case["wire"],
            "request {source}->{target} stream={stream}"
        );
        let observation = ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        let (url, peer) = peer(
            case["upstream"].as_str().unwrap().into(),
            StatusCode::OK,
            vec![("Copilot-Session-Token", "private-token")],
        )
        .await;
        // The transport peer replaces only the trusted origin after preparation; payload and headers stay frozen.
        prepared.request.url = url;
        let response = provider
            .execute(prepared, auth, context, CancellationToken::new())
            .await
            .unwrap();
        assert!(!response.headers.contains_key("copilot-session-token"));
        let bytes = response.body.collect().await.unwrap().to_bytes();
        let (_, headers, body) = peer.await.unwrap();
        assert_eq!(body, case["wire"]);
        for (name, expected) in case["headers"].as_object().unwrap() {
            let actual = headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default();
            assert_eq!(
                actual,
                expected[0].as_str().unwrap(),
                "header {name} {source}->{target}"
            );
        }
        assert_eq!(
            records(&bytes),
            records(case["output"].as_str().unwrap().as_bytes()),
            "response {source}->{target} stream={stream}"
        );
        let observed = observation.take();
        assert!(observed.accepted);
        assert!(observed.terminal);
        assert!(observed.primary_detail.is_some());
    }
}
#[tokio::test]
async fn native_origin_fence_errors_cancel_and_counts() {
    let (provider, auth) = provider("/chat/completions");
    let context = context("openai");
    let request = request(
        "openai",
        &json!({"messages":[{"role":"user","content":"hello"}]}),
        true,
    );
    let prepared = provider
        .prepare(
            request.clone(),
            auth.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let mut outbound = prepared.request.clone();
    outbound.url = "https://api.githubcopilot.com/chat/completions"
        .parse()
        .unwrap();
    let error = match provider
        .http_request(outbound, auth.clone(), CancellationToken::new())
        .await
    {
        Ok(_) => panic!("cross-origin credential accepted"),
        Err(error) => error,
    };
    assert!(error.message.contains("different origin"));
    for (headers, body, expected) in [
        (
            vec![("Retry-After", "0")],
            json!({"error":{"code":"tpmRateLimitExceeded"}}),
            std::time::Duration::ZERO,
        ),
        (
            vec![("Retry-After", "Sun, 06 Nov 1994 08:49:37 GMT")],
            json!({"error":{"code":"tpmRateLimitExceeded"}}),
            std::time::Duration::ZERO,
        ),
        (
            vec![("Retry-After", "Sunday, 06-Nov-94 08:49:37 GMT")],
            json!({"error":{"code":"tpmRateLimitExceeded"}}),
            std::time::Duration::ZERO,
        ),
        (
            vec![("Retry-After", "Sun Nov  6 08:49:37 1994")],
            json!({"error":{"code":"tpmRateLimitExceeded"}}),
            std::time::Duration::ZERO,
        ),
        (
            vec![],
            json!({"error":{"code":"tpmRateLimitExceeded"}}),
            std::time::Duration::from_secs(60),
        ),
        (
            vec![],
            json!({"error":{"message":"Tokens per minute limit exceeded"}}),
            std::time::Duration::from_secs(60),
        ),
        (
            vec![("Retry-After", "9223372036854775807")],
            json!({"error":{"code":"rate_limit_exceeded"}}),
            std::time::Duration::from_nanos(i64::MAX as u64),
        ),
    ] {
        let mut failed = prepared.clone();
        let body = body.to_string();
        let (url, peer) = peer(body.clone(), StatusCode::TOO_MANY_REQUESTS, headers).await;
        failed.request.url = url;
        let error = match provider
            .execute(
                failed,
                auth.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
        {
            Ok(_) => panic!("expected upstream error"),
            Err(error) => error,
        };
        assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(error.retry_after, Some(expected));
        assert_eq!(error.body.as_ref(), body.as_bytes());
        peer.await.unwrap();
    }
    let cancel = CancellationToken::new();
    cancel.cancel();
    let error = match provider
        .execute(prepared, auth.clone(), context.clone(), cancel)
        .await
    {
        Ok(_) => panic!("cancellation ignored"),
        Err(error) => error,
    };
    assert_eq!(error.status, StatusCode::REQUEST_TIMEOUT);
    let mut count = request;
    count.operation = Arc::from("count_tokens");
    count.stream = false;
    let prepared = provider
        .prepare(
            count,
            auth.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let response = provider
        .execute(prepared, auth, context, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(response.headers["x-cpa-token-count"], "estimated");
    let body: Value =
        serde_json::from_slice(&response.body.collect().await.unwrap().to_bytes()).unwrap();
    assert!(body["usage"]["prompt_tokens"].as_i64().unwrap() > 0);
}
#[tokio::test]
async fn native_stream_truncation_is_not_a_success_terminal() {
    let (provider, auth) = provider("/v1/messages");
    let context = context("claude");
    let request = request(
        "claude",
        &json!({"messages":[{"role":"user","content":"hi"}],"max_tokens":32}),
        true,
    );
    let mut prepared = provider
        .prepare(
            request,
            auth.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let observation = ExecutionObservation::default();
    prepared.observation = Some(observation.clone());
    let(url,peer)=peer("data: {\"type\":\"message_start\",\"message\":{\"id\":\"m\",\"content\":[],\"usage\":{\"input_tokens\":2}}}\n\n".into(),StatusCode::OK,Vec::new()).await;
    prepared.request.url = url;
    let response = provider
        .execute(prepared, auth, context, CancellationToken::new())
        .await
        .unwrap();
    assert!(response.body.collect().await.is_err());
    assert!(!observation.take().terminal);
    peer.await.unwrap();
}
#[tokio::test]
async fn account_capabilities_route_before_interceptor_and_no_home_fallback() {
    let (provider, auth) = provider("/responses");
    let context = context("openai");
    let mut request = request(
        "openai",
        &json!({"messages":[{"role":"user","content":"hello"}]}),
        false,
    );
    provider
        .plan_request_route(
            &mut request,
            auth.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(provider.request_to_format(&request), "openai-response");
    provider.install_catalog(
        &auth,
        Catalog::parse(
            &json!({"data":[{"id":"claude-opus-5","supported_endpoints":["/v1/messages"]}]}),
            chrono::Utc::now().timestamp(),
        )
        .unwrap(),
    );
    let error = provider
        .prepare(request, auth, context, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::NOT_FOUND);
    assert!(error.message.contains("route changed"));
}

#[tokio::test]
async fn pinned_cache_boundaries_and_private_tool_continuation() {
    let fixture: Value =
        serde_json::from_slice(include_bytes!("fixtures/compat/copilot/edges.json")).unwrap();
    assert_eq!(fixture["source_sha"], oxyproxy_api::core::UPSTREAM_REVISION);
    for case in fixture["cache"].as_array().unwrap() {
        let (provider, auth) = provider("/v1/messages");
        let prepared = provider
            .prepare(
                request("claude", &case["input"], false),
                auth,
                context("claude"),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
            case["wire"]
        );
    }
    let case = &fixture["replay"];
    let (provider, mut auth) = provider("/chat/completions");
    let catalogs = Catalog::parse(
        &json!({"data":[{"id":case["model"],"supported_endpoints":["/chat/completions"]}]}),
        chrono::Utc::now().timestamp(),
    )
    .unwrap();
    Arc::make_mut(&mut auth).id = Arc::from("replay");
    provider.install_catalog(&auth, catalogs);
    let mut context = context("claude");
    Arc::make_mut(&mut context).requested_model = Arc::from(case["model"].as_str().unwrap());
    let mut initial = request("claude", &case["input"], false);
    initial.model = context.requested_model.clone();
    let mut prepared = provider
        .prepare(
            initial,
            auth.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let (url, peer) = peer(
        case["upstream"].as_str().unwrap().into(),
        StatusCode::OK,
        vec![],
    )
    .await;
    prepared.request.url = url;
    let response = provider
        .execute(
            prepared,
            auth.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let delivered = response.body.collect().await.unwrap().to_bytes();
    assert_eq!(
        records(&delivered),
        records(case["output"].as_str().unwrap().as_bytes())
    );
    assert!(!String::from_utf8_lossy(&delivered).contains("-ONLY"));
    peer.await.unwrap();
    let mut continuation = request("claude", &case["continuation"], false);
    continuation.model = context.requested_model.clone();
    let prepared = provider
        .prepare(
            continuation.clone(),
            auth.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&prepared.request.body).unwrap(),
        case["wire"]
    );
    let mut other = (*context).clone();
    other.caller_scope = "other-client".into();
    other.client_key_hash = Some([42; 32]);
    let isolated = provider
        .prepare(
            continuation,
            auth,
            Arc::new(other),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(!String::from_utf8_lossy(&isolated.request.body).contains("OPAQUE-ONLY"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_native_sse_hooks_run_once_per_event_through_native_abi() {
    use oxyproxy_api::plugin::{NativePlugin, TranslationHooks, adapters::PluginAdapter};
    let fixture: Value =
        serde_json::from_slice(include_bytes!("fixtures/compat/copilot/edges.json")).unwrap();
    for (index, case) in fixture["hooks"].as_array().unwrap().iter().enumerate() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(if cfg!(target_os = "macos") {
            "hooks.dylib"
        } else if cfg!(windows) {
            "hooks.dll"
        } else {
            "hooks.so"
        });
        let output =
            std::process::Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
                .args(if cfg!(target_os = "macos") {
                    &["-dynamiclib", "-fPIC"][..]
                } else {
                    &["-shared", "-fPIC"][..]
                })
                .arg("tests/fixtures/compat/copilot/hooks.c")
                .arg("-o")
                .arg(&path)
                .output()
                .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let native = NativePlugin::load(
            format!("copilot-hooks-{index}"),
            &path,
            Arc::new(|_, _, _| Err("unexpected callback".into())),
        )
        .unwrap();
        let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
            .await
            .unwrap();
        let hooks = Arc::new(TranslationHooks::new(Arc::from([adapter])));
        let source = case["source"].as_str().unwrap();
        let mut context = context(source);
        Arc::make_mut(&mut context).translation_hooks = Some(hooks);
        let (provider, auth) = provider(case["endpoint"].as_str().unwrap());
        let mut prepared = provider
            .prepare(
                request(source, &case["input"], true),
                auth.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let (url, peer) = peer(
            case["upstream"].as_str().unwrap().into(),
            StatusCode::OK,
            vec![],
        )
        .await;
        prepared.request.url = url;
        let response = provider
            .execute(prepared, auth, context.clone(), CancellationToken::new())
            .await
            .unwrap();
        let output = response.body.collect().await.unwrap().to_bytes();
        assert_eq!(
            records(&output),
            records(case["output"].as_str().unwrap().as_bytes())
        );
        let counts: Value = native
            .rpc(CancellationToken::new(), "fixture.counts", &json!({}))
            .await
            .unwrap();
        assert_eq!(counts["before"], case["before"]);
        assert_eq!(counts["after"], case["after"]);
        assert_eq!(counts["requests"], 1);
        peer.await.unwrap();
        if index == 0 {
            let source = "openai";
            let mut translated_context = context.clone();
            Arc::make_mut(&mut translated_context).source_format = Arc::from(source);
            let prepared = provider
                .prepare(
                    request(
                        source,
                        &json!({
                            "messages":[{"role":"user","content":"hello"}],
                            "max_tokens":128
                        }),
                        false,
                    ),
                    credential(),
                    translated_context,
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let normalized: Value = native
                .rpc(
                    CancellationToken::new(),
                    "fixture.normalized_request",
                    &json!({}),
                )
                .await
                .unwrap();
            assert_eq!(
                normalized["messages"][0]["content"][0],
                json!({"type":"text","text":"hello"})
            );
            let wire: Value = serde_json::from_slice(&prepared.request.body).unwrap();
            assert_eq!(wire["messages"][0]["content"][0]["text"], json!("hello"));
        }
        native.shutdown();
    }
}

#[tokio::test]
async fn concrete_preparation_uses_refreshed_capabilities_on_the_same_endpoint() {
    let (provider, auth) = provider("/v1/messages");
    let context = context("claude");
    let mut request = request(
        "claude",
        &json!({"messages":[{"role":"user","content":"hello"}],"max_tokens":128}),
        false,
    );
    provider
        .plan_request_route(
            &mut request,
            auth.clone(),
            context.clone(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    provider.install_catalog(
        &auth,
        Catalog::parse(
            &json!({"data":[{
                "id":"claude-opus-5","supported_endpoints":["/v1/messages"],
                "capabilities":{"limits":{"max_non_streaming_output_tokens":64}}
            }]}),
            chrono::Utc::now().timestamp(),
        )
        .unwrap(),
    );
    let error = provider
        .prepare(request, auth, context, CancellationToken::new())
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::BAD_REQUEST);
    assert!(error.message.contains("non-streaming limit of 64"));
}
