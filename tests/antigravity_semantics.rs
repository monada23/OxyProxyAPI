use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    response::Response,
    routing::post,
};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Method, StatusCode};
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionObservation, ExecutionRequest,
        ExecutionResponse, PreparedExecution, RequestContext, ScopeSnapshot,
    },
    providers::antigravity::AntigravityProvider,
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

const MODEL: &str = "gemini-3.1-flash-lite";

#[derive(Clone)]
struct Peer {
    legs: Arc<Vec<Vec<Value>>>,
    streaming: bool,
    calls: Arc<Mutex<Vec<(String, Value)>>>,
    statuses: Arc<Mutex<BTreeMap<usize, StatusCode>>>,
}

async fn peer(State(state): State<Peer>, request: http::Request<Body>) -> Response {
    let authorization = request.headers()["authorization"]
        .to_str()
        .unwrap()
        .to_owned();
    let body = to_bytes(request.into_body(), 1024 * 1024).await.unwrap();
    let frames = {
        let mut calls = state.calls.lock().await;
        let frames = state
            .legs
            .get(calls.len())
            .expect("unexpected upstream leg")
            .clone();
        calls.push((authorization, serde_json::from_slice(&body).unwrap()));
        (calls.len() - 1, frames)
    };
    let (call, frames) = frames;
    let status = state
        .statuses
        .lock()
        .await
        .get(&call)
        .copied()
        .unwrap_or(StatusCode::OK);
    if state.streaming {
        let wire = frames
            .iter()
            .map(|value| format!("data: {value}\n\n"))
            .collect::<String>();
        let chunks = wire
            .as_bytes()
            .chunks(7)
            .map(Bytes::copy_from_slice)
            .map(Ok::<_, std::io::Error>)
            .collect::<Vec<_>>();
        Response::builder()
            .status(status)
            .header("content-type", "text/event-stream")
            .body(Body::from_stream(futures_util::stream::iter(chunks)))
            .unwrap()
    } else {
        assert_eq!(frames.len(), 1);
        Response::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(Body::from(frames[0].to_string()))
            .unwrap()
    }
}

struct Harness {
    provider: AntigravityProvider,
    credential: Arc<CredentialSnapshot>,
    context: Arc<RequestContext>,
    observation: ExecutionObservation,
    cancel: CancellationToken,
    peer: Peer,
    server: tokio::task::JoinHandle<()>,
}
impl Drop for Harness {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Harness {
    async fn new(legs: Vec<Vec<Value>>, streaming: bool, config: Value) -> Self {
        let peer = Peer {
            legs: Arc::new(legs),
            streaming,
            calls: Default::default(),
            statuses: Default::default(),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let router = Router::new()
            .route("/{*path}", post(self::peer))
            .with_state(peer.clone());
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        let provider = AntigravityProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            Arc::new(config),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let credential = Arc::new(CredentialSnapshot {
            id: "antigravity-semantics".into(),
            provider: "antigravity".into(),
            attributes: BTreeMap::from([("base_url".into(), base)]),
            metadata: BTreeMap::from([
                ("access_token".into(), json!("fixture-token")),
                ("project_id".into(), json!("fixture-project")),
                ("expired".into(), json!("2099-01-01T00:00:00Z")),
            ]),
            ..Default::default()
        });
        let context = Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: "antigravity-semantics".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            caller_scope: "fixture".into(),
            client_key_hash: None,
            request_capture: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            scope: ScopeSnapshot::default(),
            requested_model: MODEL.into(),
            route: "/v1/chat/completions".into(),
            source_format: "gemini".into(),
            target_format: "antigravity".into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
        });
        Self {
            provider,
            credential,
            context,
            observation: Default::default(),
            cancel: CancellationToken::new(),
            peer,
            server,
        }
    }
    async fn prepare(&self, response_format: &str) -> PreparedExecution {
        self.prepare_contents(
            response_format,
            json!([{"role":"user","parts":[{"text":"hello"}]}]),
        )
        .await
    }
    async fn prepare_contents(&self, response_format: &str, contents: Value) -> PreparedExecution {
        self.prepare_body(
            response_format,
            json!({
                "contents": contents,
                "generationConfig":{"imageConfig":{"imageSize":"1K","aspectRatio":"1:1"}}
            }),
        )
        .await
    }
    async fn prepare_body(&self, response_format: &str, body: Value) -> PreparedExecution {
        let payload = Bytes::from(body.to_string());
        let request = ExecutionRequest {
            model: MODEL.into(),
            payload: payload.clone(),
            original_payload: payload,
            source_format: "gemini".into(),
            response_format: response_format.into(),
            stream: self.peer.streaming,
            operation: "generate".into(),
            method: Method::POST,
            path: "/v1/chat/completions".into(),
            headers: HeaderMap::new(),
            query: Vec::new(),
            metadata: BTreeMap::new(),
            proxy_override: Some("direct".into()),
        };
        let mut prepared = self
            .provider
            .prepare(
                request,
                self.credential.clone(),
                self.context.clone(),
                self.cancel.clone(),
            )
            .await
            .unwrap();
        prepared.observation = Some(self.observation.clone());
        prepared
    }
    async fn execute(&self, format: &str) -> Result<ExecutionResponse, ExecutionError> {
        self.provider
            .execute(
                self.prepare(format).await,
                self.credential.clone(),
                self.context.clone(),
                self.cancel.clone(),
            )
            .await
    }
}

async fn collect(body: Body) -> (String, Option<String>) {
    let mut stream = body.into_data_stream();
    let mut wire = Vec::new();
    let mut failure = None;
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(chunk) => wire.extend_from_slice(&chunk),
            Err(error) => {
                failure = Some(error.to_string());
                break;
            }
        }
    }
    assert!(
        stream.next().await.is_none(),
        "a failed or completed body must stay closed"
    );
    (String::from_utf8(wire).unwrap(), failure)
}

#[tokio::test]
async fn unary_and_stream_zero_output_failures_keep_usage_without_shell_success() {
    for format in ["gemini", "openai", "claude"] {
        for reason in [
            "MALFORMED_FUNCTION_CALL",
            "UNEXPECTED_TOOL_CALL",
            "MALFORMED_RESPONSE",
        ] {
            for streaming in [false, true] {
                let usage = json!({"promptTokenCount":7,"totalTokenCount":7});
                let candidate =
                    json!({"content":{"role":"model","parts":[]},"finishReason":reason});
                let frames = if streaming {
                    vec![
                        json!({"response":{"candidates":[{"content":{"role":"model","parts":[]}}]}}),
                        json!({"response":{"candidates":[candidate]}}),
                        json!({"response":{"usageMetadata":usage}}),
                    ]
                } else {
                    vec![json!({"response":{"candidates":[candidate],"usageMetadata":usage}})]
                };
                let harness = Harness::new(vec![frames], streaming, json!({})).await;
                if streaming {
                    let response = harness.execute(format).await.unwrap();
                    let (wire, error) = collect(response.body).await;
                    assert!(
                        wire.is_empty(),
                        "role-only shells must not commit success: {wire}"
                    );
                    assert!(error.unwrap().contains(reason));
                } else {
                    let error = match harness.execute(format).await {
                        Ok(_) => panic!("zero-output {reason} returned success"),
                        Err(error) => error,
                    };
                    assert_eq!(error.status, StatusCode::BAD_GATEWAY);
                    assert!(!error.request_scoped);
                    assert!(error.message.contains(reason));
                }
                let observed = harness.observation.take();
                assert_eq!(observed.primary_detail.unwrap()["input_tokens"], 7);
                assert!(!observed.terminal);
            }
        }
    }
}

#[tokio::test]
async fn shell_only_and_empty_streams_fail_at_eof_even_for_native_clients() {
    for frames in [
        vec![],
        vec![json!({"response":{"candidates":[{"content":{"role":"model","parts":[]}}]}})],
    ] {
        let harness = Harness::new(vec![frames], true, json!({})).await;
        let response = harness.execute("gemini").await.unwrap();
        let (wire, error) = collect(response.body).await;
        assert!(wire.is_empty());
        assert!(error.unwrap().contains("zero output"));
        assert!(!harness.observation.take().terminal);
    }
}

#[tokio::test]
async fn visible_output_allows_abnormal_finish_but_thought_only_emits_claude_error() {
    for part in [
        json!({"text":"answer"}),
        json!({"functionCall":{"name":"run","args":{}}}),
        json!({"inlineData":{"mimeType":"image/png","data":"AA=="}}),
    ] {
        for streaming in [false, true] {
            let response = json!({"response":{"candidates":[{"content":{"parts":[part]},"finishReason":"MALFORMED_RESPONSE"}],"usageMetadata":{"promptTokenCount":2,"totalTokenCount":2}}});
            let harness = Harness::new(vec![vec![response]], streaming, json!({})).await;
            let response = harness.execute("gemini").await.unwrap();
            let (_, error) = collect(response.body).await;
            assert!(
                error.is_none(),
                "visible output must not be retried: {error:?}"
            );
            assert!(harness.observation.take().terminal);
        }
    }
    let harness = Harness::new(vec![vec![
        json!({"response":{"candidates":[{"content":{"parts":[{"thought":true,"text":"thinking"}]}}]}}),
        json!({"response":{"candidates":[{"finishReason":"MALFORMED_FUNCTION_CALL"}]}}),
        json!({"response":{"usageMetadata":{"promptTokenCount":2,"totalTokenCount":2}}}),
    ]], true, json!({})).await;
    let response = harness.execute("claude").await.unwrap();
    let (wire, error) = collect(response.body).await;
    assert!(wire.contains("thinking"));
    assert!(wire.contains("event: error\ndata:"));
    assert!(!wire.contains("event: message_stop"));
    assert!(error.unwrap().contains("MALFORMED_FUNCTION_CALL"));
    let observed = harness.observation.take();
    assert_eq!(observed.primary_detail.unwrap()["input_tokens"], 2);
    assert!(!observed.terminal);
}

#[tokio::test]
async fn full_artifacts_and_payload_finalized_image_config_survive_trailing_usage() {
    for streaming in [false, true] {
        let first = json!({"response":{"candidates":[{"content":{"parts":[
            {"inlineData":{"mimeType":"image/png","data":"AA=="}},
            {"functionCall":{"id":"call-1","name":"run","args":{}}},
            {"executableCode":{"code":"1+1"}}
        ]},"groundingMetadata":{"webSearchQueries":["one","two"]}}]}});
        let usage = json!({"promptTokenCount":9,"candidatesTokenCount":4,"totalTokenCount":13});
        let frames = if streaming {
            vec![
                first,
                json!({"response":{"candidates":[{"content":{"parts":[
                    {"inlineData":{"mimeType":"image/png","data":"BB=="}},
                    {"functionCall":{"id":"call-1","name":"run","args":{}}}
                ]}}]}}),
                json!({"response":{"candidates":[{"finishReason":"STOP"}]}}),
                json!({"response":{"usageMetadata":usage}}),
            ]
        } else {
            let mut response = first;
            response["response"]["candidates"][0]["finishReason"] = json!("STOP");
            response["response"]["usageMetadata"] = usage;
            vec![response]
        };
        let harness = Harness::new(vec![frames], streaming, json!({"payload":{"override":[{
            "models":[{"name":"*"}],"params":{"generationConfig.imageConfig.imageSize":"2K","generationConfig.imageConfig.aspectRatio":"16:9"}
        }]}})).await;
        let response = harness.execute("gemini").await.unwrap();
        let (_, error) = collect(response.body).await;
        assert!(error.is_none(), "{error:?}");
        let observed = harness.observation.take();
        assert!(observed.terminal);
        let detail = observed.primary_detail.unwrap();
        assert_eq!(detail["input_tokens"], 9);
        assert_eq!(detail["output_tokens"], 4);
        assert_eq!(detail["image_count"], if streaming { 2 } else { 1 });
        assert_eq!(detail["image_details"], json!({"mime_type":"image/png"}));
        assert_eq!(
            detail["requested_image_details"],
            json!({"image_size":"2K","aspect_ratio":"16:9"})
        );
        assert_eq!(detail["tool_usage_details"]["tool_calls_requested"], 1);
        assert_eq!(detail["tool_usage_details"]["code_execution_calls"], 1);
        assert_eq!(detail["tool_usage_details"]["web_search_queries"], 2);
        assert_eq!(
            harness.peer.calls.lock().await[0].1["request"]["generationConfig"]["imageConfig"]["imageSize"],
            "2K"
        );
    }
}

#[tokio::test]
async fn malformed_continuation_is_explicit_502_and_keeps_failure_usage() {
    for token in [
        None,
        Some(Value::Null),
        Some(json!("")),
        Some(json!("  \t")),
        Some(json!(17)),
        Some(json!({})),
    ] {
        for format in ["gemini", "openai"] {
            for streaming in [false, true] {
                let mut candidate = json!({"content":{"role":"model","parts":[{"text":"partial"}]},"finishReason":"CONTINUATION"});
                if let Some(token) = &token {
                    candidate["continuationToken"] = token.clone();
                }
                let usage =
                    json!({"promptTokenCount":3,"candidatesTokenCount":2,"totalTokenCount":5});
                let frames = if streaming {
                    vec![
                        json!({"response":{"candidates":[candidate]}}),
                        json!({"response":{"usageMetadata":usage}}),
                    ]
                } else {
                    vec![json!({"response":{"candidates":[candidate],"usageMetadata":usage}})]
                };
                let harness = Harness::new(vec![frames], streaming, json!({})).await;
                let message =
                    "upstream returned CONTINUATION finishReason without continuationToken";
                if streaming {
                    let response = harness.execute(format).await.unwrap();
                    let (wire, error) = collect(response.body).await;
                    assert!(error.unwrap().contains(message));
                    assert!(!wire.contains("\"finish_reason\":\"stop\""), "{wire}");
                } else {
                    let error = match harness.execute(format).await {
                        Ok(_) => panic!("malformed continuation returned success"),
                        Err(error) => error,
                    };
                    assert_eq!(error.status, StatusCode::BAD_GATEWAY);
                    assert!(error.message.contains(message));
                }
                let observed = harness.observation.take();
                assert_eq!(observed.primary_detail.unwrap()["total_tokens"], 5);
                assert!(!observed.terminal);
                assert_eq!(harness.peer.calls.lock().await.len(), 1);
            }
        }
    }
}

#[tokio::test]
async fn continuation_legs_use_cumulative_snapshots_and_keep_incremental_artifacts() {
    for streaming in [false, true] {
        let first = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"first"},{"inlineData":{"mimeType":"image/png","data":"AA=="}}]},"finishReason":"CONTINUATION","continuationToken":" token-2 "}],"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":3,"thoughtsTokenCount":1,"totalTokenCount":14}}});
        let second = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"second"},{"inlineData":{"mimeType":"image/png","data":"BB=="}}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":12,"candidatesTokenCount":4,"thoughtsTokenCount":2,"totalTokenCount":18}}});
        let legs = if streaming {
            vec![
                vec![
                    json!({"response":{"usageMetadata":{"promptTokenCount":10,"candidatesTokenCount":1,"totalTokenCount":11}}}),
                    first,
                ],
                vec![
                    json!({"response":{"usageMetadata":{"promptTokenCount":12,"candidatesTokenCount":1,"totalTokenCount":13}}}),
                    second,
                ],
            ]
        } else {
            vec![vec![first], vec![second]]
        };
        let harness = Harness::new(legs, streaming, json!({})).await;
        let response = harness.execute("openai").await.unwrap();
        assert!(!response.incomplete);
        let (wire, error) = collect(response.body).await;
        assert!(error.is_none(), "{error:?}");
        assert!(wire.contains("first") && wire.contains("second"), "{wire}");
        let observed = harness.observation.take();
        assert!(observed.terminal);
        let detail = observed.primary_detail.unwrap();
        assert_eq!(detail["input_tokens"], 12);
        assert_eq!(detail["output_tokens"], 7);
        assert_eq!(detail["reasoning_tokens"], 3);
        assert_eq!(detail["total_tokens"], 22);
        assert_eq!(detail["image_count"], 2);
        let calls = harness.peer.calls.lock().await;
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "Bearer fixture-token");
        assert_eq!(calls[1].0, calls[0].0);
        assert_eq!(calls[1].1["request"]["continuationToken"], "token-2");
    }
}

#[tokio::test]
async fn native_continuation_remains_client_owned_and_drop_cancel_do_not_start_legs() {
    let boundary = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"partial"}]},"finishReason":"CONTINUATION","continuationToken":"next"}],"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":2,"totalTokenCount":6}}});
    for streaming in [false, true] {
        let harness = Harness::new(vec![vec![boundary.clone()]], streaming, json!({})).await;
        let response = harness.execute("gemini").await.unwrap();
        if !streaming {
            assert!(response.incomplete);
        }
        let (wire, error) = collect(response.body).await;
        assert!(
            error.is_none(),
            "native continuation is not a truncated stream: {error:?}"
        );
        assert!(wire.contains("continuationToken"));
        assert_eq!(harness.peer.calls.lock().await.len(), 1);
        let observed = harness.observation.take();
        assert!(!observed.terminal);
        assert_eq!(observed.primary_detail.unwrap()["total_tokens"], 6);
    }
    for cancel in [false, true] {
        let harness = Harness::new(vec![vec![boundary.clone()]], true, json!({})).await;
        let response = harness.execute("openai").await.unwrap();
        assert_eq!(harness.peer.calls.lock().await.len(), 1);
        let mut body = response.body.into_data_stream();
        body.next().await.unwrap().unwrap();
        if cancel {
            harness.cancel.cancel();
            while let Some(chunk) = body.next().await {
                chunk.unwrap();
            }
        }
        drop(body);
        assert_eq!(harness.peer.calls.lock().await.len(), 1);
        let observed = harness.observation.take();
        assert!(!observed.terminal);
        assert_eq!(observed.primary_detail.unwrap()["total_tokens"], 6);
    }
}

#[tokio::test]
async fn signature_rejections_rotate_replay_before_the_next_turn() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let mut envelope = vec![0x12, 0x16, 0x0a, 0x14, 1];
    envelope.resize(24, 0);
    let signature = STANDARD.encode(envelope);
    let seed = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"cached answer","thoughtSignature":signature}]},"finishReason":"STOP"}]}});
    let rejected = json!({"error":{"code":400,"message":"Invalid ThOuGhT_SiGnAtUrE"}});
    let continuation = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"partial"}]},"finishReason":"CONTINUATION","continuationToken":"next-leg"}]}});
    for mode in [
        "http",
        "unary",
        "preflight",
        "inband",
        "unary-continuation",
        "stream-continuation",
    ] {
        let streaming = matches!(mode, "preflight" | "inband" | "stream-continuation");
        let mut legs = vec![vec![seed.clone()]];
        match mode {
            "inband" => legs.push(vec![json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"partial"}]}}]}}), rejected.clone()]),
            "unary-continuation" | "stream-continuation" => {
                legs.push(vec![continuation.clone()]);
                legs.push(vec![rejected.clone()]);
            }
            _ => legs.push(vec![rejected.clone()]),
        }
        let harness = Harness::new(legs, streaming, json!({})).await;
        if mode == "http" {
            harness
                .peer
                .statuses
                .lock()
                .await
                .insert(1, StatusCode::BAD_REQUEST);
        }
        let response = harness.execute("openai").await.unwrap();
        let (_, error) = collect(response.body).await;
        assert!(error.is_none(), "{mode}: {error:?}");
        let history = json!([
            {"role":"user","parts":[{"text":"hello"}]},
            {"role":"model","parts":[{"text":"cached answer"}]},
            {"role":"user","parts":[{"text":"follow up"}]}
        ]);
        let prepared = harness.prepare_contents("openai", history.clone()).await;
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert_eq!(
            body["request"]["contents"][1]["parts"][0]["thoughtSignature"], signature,
            "{mode}"
        );
        match harness
            .provider
            .execute(
                prepared,
                harness.credential.clone(),
                harness.context.clone(),
                harness.cancel.clone(),
            )
            .await
        {
            Ok(response) => {
                let (_, error) = collect(response.body).await;
                assert!(
                    error.unwrap().contains("Invalid ThOuGhT_SiGnAtUrE"),
                    "{mode}"
                );
            }
            Err(error) => {
                assert_eq!(error.status, StatusCode::BAD_REQUEST, "{mode}");
                assert!(
                    error.message.contains("Invalid ThOuGhT_SiGnAtUrE"),
                    "{mode}"
                );
            }
        }
        let prepared = harness.prepare_contents("openai", history).await;
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert_eq!(
            body["request"]["contents"][1]["parts"],
            json!([{"text":"cached answer"}]),
            "{mode}"
        );
    }
}

#[tokio::test]
async fn clean_tool_call_eof_completes_translated_output_and_usage() {
    for format in ["gemini", "openai", "claude"] {
        let harness = Harness::new(vec![vec![json!({"response":{
            "candidates":[{"content":{"role":"model","parts":[{"functionCall":{"name":"lookup","args":{"key":"value"}}}]}}],
            "usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":2,"totalTokenCount":5}
        }})]], true, json!({})).await;
        let response = harness.execute(format).await.unwrap();
        let (wire, error) = collect(response.body).await;
        assert!(error.is_none(), "{error:?}");
        assert!(wire.contains("lookup"), "{wire}");
        if format == "claude" {
            assert!(wire.contains("message_stop"), "{wire}");
        }
        let observed = harness.observation.take();
        assert!(observed.accepted && observed.terminal);
        assert_eq!(observed.primary_detail.unwrap()["total_tokens"], 5);
        assert_eq!(harness.peer.calls.lock().await.len(), 1);
    }
}

#[tokio::test]
async fn native_continuation_recovers_signed_history_before_the_first_leg_eof() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let mut envelope = vec![0x12, 0x16, 0x0a, 0x14, 1];
    envelope.resize(24, 0);
    let first_signature = STANDARD.encode(&envelope);
    envelope[5] = 2;
    let last_signature = STANDARD.encode(&envelope);
    for streaming in [false, true] {
        let first = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"first","thoughtSignature":first_signature}]},"finishReason":"CONTINUATION","continuationToken":"next"}]}});
        let last = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"last","thoughtSignature":last_signature},{"functionCall":{"name":"lookup","args":{"key":"value"}},"thoughtSignature":last_signature}]},"finishReason":"STOP"}]}});
        let harness = Harness::new(vec![vec![first], vec![last]], streaming, json!({})).await;
        let response = harness.execute("gemini").await.unwrap();
        let mut first_body = response.body.into_data_stream();
        let boundary = first_body.next().await.unwrap().unwrap();
        assert!(String::from_utf8_lossy(&boundary).contains("continuationToken"));
        let prepared = harness
            .prepare_body("gemini", json!({"continuationToken":"next"}))
            .await;
        let response = harness
            .provider
            .execute(
                prepared,
                harness.credential.clone(),
                harness.context.clone(),
                harness.cancel.clone(),
            )
            .await
            .unwrap();
        let (wire, error) = collect(response.body).await;
        assert!(error.is_none(), "{error:?}");
        assert!(wire.contains("last"));
        let prepared = harness.prepare_contents("gemini", json!([
            {"role":"user","parts":[{"text":"hello"}]},
            {"role":"model","parts":[{"text":"first"},{"text":"last"},{"functionCall":{"name":"lookup","args":{"key":"value"}}}]},
            {"role":"user","parts":[{"text":"continue conversation"}]}
        ])).await;
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert_eq!(
            body["request"]["contents"][1]["parts"][0]["thoughtSignature"],
            first_signature
        );
        assert_eq!(
            body["request"]["contents"][1]["parts"][1]["thoughtSignature"],
            last_signature
        );
        assert_eq!(
            body["request"]["contents"][1]["parts"][2]["thoughtSignature"],
            last_signature
        );
        while let Some(chunk) = first_body.next().await {
            chunk.unwrap();
        }
        assert_eq!(harness.peer.calls.lock().await.len(), 2);
    }
}

#[tokio::test]
async fn stream_completion_interceptors_can_prepare_the_signed_next_turn() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use oxyproxy_api::plugin::{NativePlugin, TranslationHooks, adapters::PluginAdapter};
    let directory = tempfile::tempdir().unwrap();
    let library = directory.path().join(if cfg!(target_os = "macos") {
        "hooks.dylib"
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
    let (events, mut received) = tokio::sync::mpsc::unbounded_channel();
    let plugin = NativePlugin::load(
        "antigravity-replay-hooks",
        &library,
        Arc::new(move |_, method, body| {
            if method == "response.normalize_after" {
                let body: Value = serde_json::from_slice(body).unwrap();
                let decoded = STANDARD.decode(body["Body"].as_str().unwrap()).unwrap();
                let wire = String::from_utf8(decoded).unwrap();
                if wire.contains("\"finish_reason\":\"stop\"") || wire.contains("[DONE]") {
                    let (resume, paused) = std::sync::mpsc::channel();
                    events.send(resume).unwrap();
                    paused.recv().unwrap();
                }
            }
            Ok(b"{}".to_vec())
        }),
    )
    .unwrap();
    let mut adapter = PluginAdapter::register(plugin, CancellationToken::new(), b"{}")
        .await
        .unwrap();
    Arc::get_mut(&mut adapter)
        .unwrap()
        .registration
        .capabilities = json!({"response_after_translator":true});
    let mut envelope = vec![0x12, 0x16, 0x0a, 0x14, 1];
    envelope.resize(24, 0);
    let signature = STANDARD.encode(envelope);
    for explicit_terminal in [true, false] {
        let mut frame = json!({"response":{"candidates":[{"content":{"role":"model","parts":[{"text":"signed answer","thoughtSignature":signature}]}}]}});
        if explicit_terminal {
            frame["response"]["candidates"][0]["finishReason"] = json!("STOP");
        }
        let mut harness = Harness::new(vec![vec![frame]], true, json!({})).await;
        Arc::make_mut(&mut harness.context).translation_hooks = Some(Arc::new(
            TranslationHooks::new(Arc::from([adapter.clone()])),
        ));
        let response = harness.execute("openai").await.unwrap();
        let mut collecting = tokio::spawn(collect(response.body));
        let resume = received.recv().await.unwrap();
        let prepared = harness
            .prepare_contents(
                "openai",
                json!([
                    {"role":"user","parts":[{"text":"hello"}]},
                    {"role":"model","parts":[{"text":"signed answer"}]},
                    {"role":"user","parts":[{"text":"follow up"}]}
                ]),
            )
            .await;
        let body: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert_eq!(
            body["request"]["contents"][1]["parts"][0]["thoughtSignature"],
            signature
        );
        resume.send(()).unwrap();
        let (_, error) = loop {
            tokio::select! {
                resume = received.recv() => resume.unwrap().send(()).unwrap(),
                result = &mut collecting => break result.unwrap(),
            }
        };
        assert!(error.is_none(), "{error:?}");
    }
}
