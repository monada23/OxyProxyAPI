use axum::{Router, body::Body, routing::post};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionObservation, ExecutionRequest, ExecutionResponse,
        RequestContext,
    },
    providers::openai::OpenAiCompatProvider,
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;

// Keep the paused clock under explicit control while the real loopback transport is waiting on I/O.
struct KeepAwake(JoinHandle<()>);
impl KeepAwake {
    fn new() -> Self {
        Self(tokio::spawn(async {
            loop {
                tokio::task::yield_now().await;
            }
        }))
    }
}
impl Drop for KeepAwake {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Running {
    response: ExecutionResponse,
    observation: ExecutionObservation,
    cancel: CancellationToken,
    server: JoinHandle<()>,
}

async fn execute(
    upstream: Body,
    payload: Value,
    source: &str,
    stream: bool,
    images: bool,
    header_delay: Duration,
) -> Running {
    let upstream = Arc::new(Mutex::new(Some(upstream)));
    let app = Router::new().route(
        if images {
            "/v1/images/generations"
        } else {
            "/v1/chat/completions"
        },
        post(move || {
            let upstream = upstream.clone();
            async move {
                if !header_delay.is_zero() {
                    tokio::time::advance(header_delay).await;
                }
                (
                    StatusCode::OK,
                    [(
                        "content-type",
                        if stream {
                            "text/event-stream"
                        } else {
                            "application/json"
                        },
                    )],
                    upstream.lock().unwrap().take().unwrap(),
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let provider = OpenAiCompatProvider::new(
        Arc::from("named"),
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    );
    let credential = Arc::new(CredentialSnapshot {
        id: Arc::from("image-and-chat"),
        provider: Arc::from("named"),
        attributes: BTreeMap::from([
            ("base_url".into(), format!("http://{address}/v1")),
            ("api_key".into(), "loopback-key".into()),
        ]),
        ..Default::default()
    });
    let path = if images {
        "/v1/images/generations"
    } else if source == "claude" {
        "/v1/messages"
    } else {
        "/v1/chat/completions"
    };
    let context = Arc::new(RequestContext {
        request_id: uuid::Uuid::nil(),
        trace_id: Arc::from(""),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: Default::default(),
        requested_model: Arc::from("requested"),
        route: Arc::from(path),
        source_format: Arc::from(source),
        target_format: Arc::from("openai"),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        caller_scope: Arc::from(""),
        client_key_hash: None,
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
        request_capture: None,
        translation_hooks: None,
    });
    let payload = Bytes::from(payload.to_string());
    let request = ExecutionRequest {
        model: Arc::from("requested"),
        payload: payload.clone(),
        original_payload: payload,
        source_format: Arc::from(source),
        response_format: Arc::from(source),
        stream,
        operation: Arc::from(if images { "images" } else { "generate" }),
        method: Method::POST,
        path: Arc::from(path),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: Some(Arc::from("direct")),
    };
    let cancel = CancellationToken::new();
    let mut prepared = provider
        .prepare(request, credential.clone(), context.clone(), cancel.clone())
        .await
        .unwrap();
    let observation = ExecutionObservation::default();
    prepared.observation = Some(observation.clone());
    let response = provider
        .execute(prepared, credential, context, cancel.clone())
        .await
        .unwrap();
    Running {
        response,
        observation,
        cancel,
        server,
    }
}

fn channel_body() -> (mpsc::Sender<Result<Bytes, io::Error>>, Body) {
    let (tx, rx) = mpsc::channel(1);
    let body = Body::from_stream(stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|chunk| (chunk, rx))
    }));
    (tx, body)
}

#[tokio::test]
async fn image_stream_forwards_large_split_events_and_accumulates_completed_images() {
    let first = json!({
        "type":"image_generation.completed", "model":"served-image", "b64_json":"a".repeat((8 << 20) + 4096),
        "size":"1024x1024", "quality":"high", "output_format":"png",
        "usage":{"input_tokens":11,"output_tokens":7,"total_tokens":18,"cost":1.25}
    });
    let second = json!({"type":"image_generation.completed","size":"1536x1024","quality":"medium","background":"transparent","output_format":"webp","mime_type":"image/webp"});
    let wire = Bytes::from(format!(
        "event: image_generation.completed\ndata: {first}\n\nevent: image_generation.completed\ndata: {second}\n\ndata: {{\"service_tier\":\"priority\"}}\n\n"
    ));
    let chunks: Vec<_> = (0..wire.len())
        .step_by(4096)
        .map(|start| Ok::<_, io::Error>(wire.slice(start..(start + 4096).min(wire.len()))))
        .collect();
    let running = execute(
        Body::from_stream(stream::iter(chunks)),
        json!({"model":"requested","prompt":"draw two shapes","n":2,"size":"auto","quality":"auto","output_format":"png"}),
        "openai", true, true, Duration::ZERO,
    ).await;
    let delivered = running.response.body.collect().await.unwrap().to_bytes();
    assert_eq!(delivered, wire);
    let observed = running.observation.take();
    assert!(observed.accepted && observed.terminal && !observed.failed);
    let detail = observed.primary_detail.unwrap();
    assert_eq!(detail["image_count"], 2);
    assert_eq!(detail["input_tokens"], 11);
    assert_eq!(detail["output_tokens"], 7);
    assert_eq!(detail["cost_details"]["cost"], 1.25);
    assert_eq!(detail["response_model"], "served-image");
    assert_eq!(detail["response_service_tier"], "priority");
    assert_eq!(
        detail["image_details"],
        json!({"size":"1536x1024","quality":"medium","background":"transparent","output_format":"webp","mime_type":"image/webp"})
    );
    assert_eq!(
        detail["requested_image_details"],
        json!({"size":"auto","quality":"auto","output_format":"png"})
    );
    running.server.abort();
}

#[tokio::test]
async fn stream_metadata_and_later_token_snapshots_retain_costs_and_tiers() {
    for final_frame in [
        json!({"usage":{"cost_details":{"upstream_inference_prompt_cost":0.25}}}),
        json!({"usage":{"prompt_tokens":13,"completion_tokens":5,"total_tokens":18}}),
        json!({"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0,"cost":0,"is_byok":false}}),
    ] {
        let wire = format!(
            "data: {}\n\ndata: {}\n\ndata: {}\n\ndata: {final_frame}\n\ndata: [DONE]\n\n",
            json!({"model":" served-chat ","usage":{"prompt_tokens":9,"completion_tokens":3,"total_tokens":12,"prompt_tokens_details":{"cached_tokens":2},"cost":1.25,"is_byok":true,"cost_details":{"upstream_inference_cost":0.75}}}),
            json!({"service_tier":"priority"}),
            json!({"service_tier":"ignored-later-tier"}),
        );
        let running = execute(
            Body::from(wire),
            json!({"model":"requested","messages":[{"role":"user","content":"hi"}]}),
            "openai",
            true,
            false,
            Duration::ZERO,
        )
        .await;
        running.response.body.collect().await.unwrap();
        let detail = running.observation.take().primary_detail.unwrap();
        let tokens = final_frame
            .pointer("/usage/prompt_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(9);
        assert_eq!(detail["input_tokens"], tokens);
        assert_eq!(
            detail["output_tokens"],
            final_frame
                .pointer("/usage/completion_tokens")
                .and_then(Value::as_i64)
                .unwrap_or(3)
        );
        assert_eq!(detail["cached_tokens"], if tokens == 9 { 2 } else { 0 });
        assert_eq!(detail["response_model"], "served-chat");
        assert_eq!(detail["response_service_tier"], "priority");
        assert_eq!(detail["upstream_service_tier"], "priority");
        assert_eq!(detail["cost_details"]["upstream_inference_cost"], 0.75);
        assert_eq!(
            detail["cost_details"]["cost"],
            if tokens == 0 { json!(0) } else { json!(1.25) }
        );
        assert_eq!(detail["cost_details"]["is_byok"], tokens != 0);
        if tokens == 9 {
            assert_eq!(
                detail["cost_details"]["upstream_inference_prompt_cost"],
                0.25
            );
        }
        running.server.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn unary_observes_served_model_before_claude_translation_and_first_byte_time() {
    let _awake = KeepAwake::new();
    for model in [
        json!(" served-unary "),
        json!("x".repeat(129)),
        json!("  "),
        json!(42),
    ] {
        let upstream = json!({"id":"chat-1","object":"chat.completion","model":model,"choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}});
        let running = execute(Body::from(upstream.to_string()), json!({"model":"requested","max_tokens":32,"messages":[{"role":"user","content":"hi"}]}), "claude", false, false, Duration::from_millis(7)).await;
        let translated: Value =
            serde_json::from_slice(&running.response.body.collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(translated["type"], "message");
        let observed = running.observation.take();
        assert_eq!(observed.first_byte, Some(Duration::from_millis(7)));
        assert_eq!(observed.first_token_event, None);
        let detail = observed.primary_detail.unwrap();
        assert_eq!(detail["input_tokens"], 4);
        if model == " served-unary " {
            assert_eq!(detail["response_model"], "served-unary");
        } else {
            assert!(detail.get("response_model").is_none());
        }
        running.server.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn stream_role_frames_use_first_packet_fallback_until_substantive_content() {
    let _awake = KeepAwake::new();
    for output in [
        None,
        Some(json!({"content":"hello"})),
        Some(json!({"reasoning":"think"})),
        Some(json!({"tool_calls":[{"index":0,"function":{"name":"lookup","arguments":""}}]})),
        Some(json!({"tool_calls":[{"index":0,"custom":{"input":"payload"}}]})),
    ] {
        let (tx, upstream) = channel_body();
        let running = execute(
            upstream,
            json!({"model":"requested","messages":[{"role":"user","content":"hi"}]}),
            "openai",
            true,
            false,
            Duration::ZERO,
        )
        .await;
        let mut body = running.response.body.into_data_stream();
        tokio::time::advance(Duration::from_millis(3)).await;
        tx.send(Ok(Bytes::from_static(b"data: {\"model\":\"served-stream\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n"))).await.unwrap();
        assert!(body.next().await.unwrap().is_ok());
        tokio::time::advance(Duration::from_millis(11)).await;
        if let Some(delta) = &output {
            tx.send(Ok(Bytes::from(format!(
                "data: {}\n\n",
                json!({"choices":[{"index":0,"delta":delta}]})
            ))))
            .await
            .unwrap();
            assert!(body.next().await.unwrap().is_ok());
        }
        drop(tx);
        while let Some(chunk) = body.next().await {
            chunk.unwrap();
        }
        let observed = running.observation.take();
        assert_eq!(observed.first_byte, Some(Duration::from_millis(3)));
        assert_eq!(
            observed.first_token_event,
            output.map(|_| Duration::from_millis(14))
        );
        assert_eq!(
            observed.primary_detail.unwrap()["response_model"],
            "served-stream"
        );
        running.server.abort();
    }
}

#[tokio::test]
async fn image_delivery_is_opaque_and_does_not_wait_for_an_sse_frame_or_completion() {
    let (tx, upstream) = channel_body();
    let running = execute(
        upstream,
        json!({"model":"requested","prompt":"image"}),
        "openai",
        true,
        true,
        Duration::ZERO,
    )
    .await;
    let mut body = running.response.body.into_data_stream();
    tx.send(Ok(Bytes::from_static(b"opaque partial upstream bytes")))
        .await
        .unwrap();
    assert_eq!(
        body.next().await.unwrap().unwrap(),
        "opaque partial upstream bytes"
    );
    running.cancel.cancel();
    assert!(body.next().await.is_none());
    let observed = running.observation.take();
    assert!(observed.accepted);
    assert!(!observed.terminal);
    drop(tx);
    running.server.abort();
}

#[tokio::test]
async fn image_observation_finishes_trailing_event_without_changing_wire_bytes() {
    let wire = Bytes::from_static(
        b"data: {\"type\":\"image_edit.completed\",\"quality\":\"high\",\"output_format\":\"png\"}",
    );
    let running = execute(
        Body::from(wire.clone()),
        json!({"model":"requested","prompt":"image","n":1}),
        "openai",
        true,
        true,
        Duration::ZERO,
    )
    .await;
    assert_eq!(
        running.response.body.collect().await.unwrap().to_bytes(),
        wire
    );
    let observed = running.observation.take();
    assert!(observed.terminal);
    let detail = observed.primary_detail.unwrap();
    assert_eq!(detail["image_count"], 1);
    assert_eq!(
        detail["image_details"],
        json!({"quality":"high","output_format":"png"})
    );
    running.server.abort();
}

#[tokio::test]
async fn translated_claude_stream_records_the_validated_terminal_served_model() {
    let wire = format!(
        "data: {}\n\ndata: {}\n\ndata: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"model":"x".repeat(129),"choices":[{"index":0,"delta":{"role":"assistant"}}]}),
        json!({"model":"intermediate","choices":[{"index":0,"delta":{"content":"hello"}}]}),
        json!({"model":" served-terminal ","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":4,"completion_tokens":2,"total_tokens":6}}),
        json!({"model":"must-not-replace-terminal","choices":[]}),
    );
    let running = execute(
        Body::from(wire),
        json!({"model":"requested","max_tokens":32,"messages":[{"role":"user","content":"hi"}]}),
        "claude",
        true,
        false,
        Duration::ZERO,
    )
    .await;
    let delivered = running.response.body.collect().await.unwrap().to_bytes();
    assert!(
        std::str::from_utf8(&delivered)
            .unwrap()
            .contains("event: message_start")
    );
    let observed = running.observation.take();
    assert!(observed.terminal);
    let detail = observed.primary_detail.unwrap();
    assert_eq!(detail["response_model"], "served-terminal");
    assert_eq!(detail["input_tokens"], 4);
    assert_eq!(detail["output_tokens"], 2);
    running.server.abort();
}

#[tokio::test]
async fn image_stream_read_error_is_delivered_without_claiming_completion() {
    let (tx, upstream) = channel_body();
    let running = execute(
        upstream,
        json!({"model":"requested","prompt":"image","n":2}),
        "openai",
        true,
        true,
        Duration::ZERO,
    )
    .await;
    let mut body = running.response.body.into_data_stream();
    tx.send(Ok(Bytes::from_static(
        b"data: {\"type\":\"image_generation.completed\"}\n\n",
    )))
    .await
    .unwrap();
    assert!(body.next().await.unwrap().is_ok());
    tx.send(Err(io::Error::other("upstream read failed")))
        .await
        .unwrap();
    assert!(body.next().await.unwrap().is_err());
    assert!(body.next().await.is_none());
    let observed = running.observation.take();
    assert!(observed.accepted && observed.failed && !observed.terminal);
    assert_eq!(observed.primary_detail.unwrap()["image_count"], 1);
    running.server.abort();
}

#[tokio::test]
async fn dropping_image_delivery_flushes_observed_usage_without_consuming_more_upstream() {
    for cancel in [false, true] {
        let (tx, upstream) = channel_body();
        let running = execute(
            upstream,
            json!({"model":"requested","prompt":"image","n":2}),
            "openai",
            true,
            true,
            Duration::ZERO,
        )
        .await;
        let mut body = running.response.body.into_data_stream();
        let event = Bytes::from_static(
            b"data: {\"type\":\"image_generation.completed\",\"quality\":\"high\"}",
        );
        tx.send(Ok(event.clone())).await.unwrap();
        assert_eq!(body.next().await.unwrap().unwrap(), event);
        if cancel {
            running.cancel.cancel();
            assert!(body.next().await.is_none());
        }
        drop(body);
        let observed = running.observation.take();
        assert!(observed.accepted && !observed.terminal && !observed.failed);
        assert_eq!(observed.primary_detail.unwrap()["image_count"], 1);
        drop(tx);
        running.server.abort();
    }
}
