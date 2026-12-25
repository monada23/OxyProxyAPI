use axum::{Router, body::Body, extract::State, response::Response, routing::any};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, Method};
use oxyproxy_api::{
    core::{
        CredentialSnapshot, ExecutionObservation, ExecutionRequest, RequestContext, ScopeSnapshot,
    },
    providers::gemini::GeminiProvider,
    registry::catalog::Catalogs,
    transport::{Transport, TransportConfig},
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

#[derive(Clone)]
struct Peer {
    wire: Bytes,
    fail: bool,
    error_ready: Arc<tokio::sync::Notify>,
}
async fn peer(State(peer): State<Peer>, _request: http::Request<Body>) -> Response {
    let chunks = peer
        .wire
        .chunks(3)
        .map(Bytes::copy_from_slice)
        .map(Ok::<_, std::io::Error>)
        .collect::<Vec<_>>();
    let body = if peer.fail {
        Body::from_stream(
            futures_util::stream::iter(chunks).chain(futures_util::stream::once(async move {
                peer.error_ready.notified().await;
                Err(std::io::Error::other("fixture stream failure"))
            })),
        )
    } else {
        Body::from_stream(futures_util::stream::iter(chunks))
    };
    Response::builder()
        .header("content-type", "text/event-stream")
        .body(body)
        .unwrap()
}

struct Harness {
    provider: GeminiProvider,
    credential: Arc<CredentialSnapshot>,
    context: Arc<RequestContext>,
    observation: ExecutionObservation,
    cancel: CancellationToken,
    server: tokio::task::JoinHandle<()>,
    error_ready: Arc<tokio::sync::Notify>,
}
impl Drop for Harness {
    fn drop(&mut self) {
        self.server.abort();
    }
}
impl Harness {
    async fn new(provider_name: &str, source: &str, wire: &[u8], fail: bool) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let error_ready = Arc::new(tokio::sync::Notify::new());
        let app = Router::new().route("/{*path}", any(peer)).with_state(Peer {
            wire: Bytes::copy_from_slice(wire),
            fail,
            error_ready: error_ready.clone(),
        });
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let provider = GeminiProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let credential = Arc::new(CredentialSnapshot {
            id: "google-stream-fixture".into(),
            provider: provider_name.into(),
            attributes: BTreeMap::from([
                ("base_url".into(), base),
                ("api_key".into(), "fixture".into()),
            ]),
            ..Default::default()
        });
        let context = Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: "google-stream-parity".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            caller_scope: "fixture".into(),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
            scope: ScopeSnapshot::default(),
            requested_model: "gemini-2.5-flash".into(),
            route: "/v1/chat/completions".into(),
            source_format: source.into(),
            target_format: if provider_name == "gemini" {
                "gemini"
            } else {
                "interactions"
            }
            .into(),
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
            server,
            error_ready,
        }
    }
    async fn execute(&self) -> oxyproxy_api::core::ExecutionResponse {
        self.execute_with_response(&self.context.source_format)
            .await
    }
    async fn execute_with_response(
        &self,
        response_format: &str,
    ) -> oxyproxy_api::core::ExecutionResponse {
        let payload = if self.context.source_format.as_ref() == "gemini" {
            Bytes::from_static(br#"{"model":"gemini-2.5-flash","contents":[{"role":"user","parts":[{"text":"hello"}]}]}"#)
        } else {
            Bytes::from_static(br#"{"model":"gemini-2.5-flash","messages":[{"role":"user","content":"hello"}],"stream":true}"#)
        };
        let request = ExecutionRequest {
            model: "gemini-2.5-flash".into(),
            payload: payload.clone(),
            original_payload: payload,
            source_format: self.context.source_format.clone(),
            response_format: response_format.into(),
            stream: true,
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
        let response = self
            .provider
            .execute(
                prepared,
                self.credential.clone(),
                self.context.clone(),
                self.cancel.clone(),
            )
            .await
            .unwrap();
        self.error_ready.notify_one();
        response
    }
}

async fn drain(body: Body) -> (Bytes, Option<String>) {
    let mut stream = body.into_data_stream();
    let mut wire = Vec::new();
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(bytes) => wire.extend_from_slice(&bytes),
            Err(error) => return (Bytes::from(wire), Some(error.to_string())),
        }
    }
    (Bytes::from(wire), None)
}

const TERMINAL: &str = r#"event: interaction.completed\nid: evt-1\n: keep-alive\ndata: {\ndata: "interaction":{"id":"i1","status":"requires_action","usage":{"input_tokens":9,"output_tokens":2,"total_tokens":11}},"event_type":"interaction.completed"}\n\n"#;

#[tokio::test]
async fn fragmented_native_interactions_preserve_full_frame_and_usage_at_final_eof() {
    let wire = TERMINAL.replace("\\n", "\n");
    let wire = wire.trim_end_matches(|c| c == '\r' || c == '\n').to_owned();
    let harness = Harness::new(
        "gemini-interactions",
        "interactions",
        wire.as_bytes(),
        false,
    )
    .await;
    let response = harness.execute().await;
    let (body, error) = drain(response.body).await;
    assert_eq!(error, None);
    assert_eq!(
        body,
        Bytes::from(format!(
            "{}\n\n",
            wire.trim_end_matches(|c| c == '\r' || c == '\n')
        ))
    );
    let usage = harness.observation.take();
    assert!(usage.terminal);
    assert_eq!(usage.primary_detail.unwrap()["total_tokens"], 11);
}

#[tokio::test]
async fn fragmented_interactions_translate_joined_json_and_stream_errors_propagate() {
    let wire = TERMINAL.replace("\\n", "\n");
    let wire = wire.trim_end_matches(|c| c == '\r' || c == '\n').to_owned();
    let translated = Harness::new("gemini-interactions", "openai", wire.as_bytes(), false).await;
    let response = translated.execute().await;
    let (body, error) = drain(response.body).await;
    assert_eq!(error, None);
    assert!(!body.is_empty());
    let usage = translated.observation.take();
    assert!(usage.terminal);
    assert_eq!(usage.primary_detail.unwrap()["total_tokens"], 11);

    let failed = Harness::new(
        "gemini-interactions",
        "interactions",
        b"event: ping\n\n",
        true,
    )
    .await;
    let response = failed.execute().await;
    let (_, error) = drain(response.body).await;
    assert!(error.is_some());
}

#[tokio::test]
async fn native_gemini_stream_completes_at_clean_eof_without_finish_reason() {
    let wire = br#"data: {"candidates":[{"content":{"role":"model","parts":[{"text":"hello"}]}}]}

"#;
    let harness = Harness::new("gemini", "gemini", wire, false).await;
    let response = harness.execute().await;
    let (body, error) = drain(response.body).await;
    assert_eq!(error, None);
    assert!(!body.is_empty());
    let observed = harness.observation.take();
    assert!(observed.accepted && observed.terminal);
}

#[tokio::test]
async fn claude_and_openai_sources_reject_clean_eof_without_finish_reason() {
    let wire = br#"data: {"candidates":[{"content":{"role":"model","parts":[{"text":"hello"}]}}]}

"#;
    for source in ["claude", "openai"] {
        let harness = Harness::new("gemini", source, wire, false).await;
        let response = harness.execute().await;
        let (_, error) = drain(response.body).await;
        assert_eq!(
            error.as_deref(),
            Some("upstream stream closed before finishReason"),
            "source format {source}"
        );
        assert!(harness.observation.take().failure.unwrap().stream_truncated);
    }
}

#[tokio::test]
async fn effective_output_protocol_controls_clean_eof_completion() {
    let wire = b"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hello\"}]}}]}\n\n";
    for (source, output, complete) in [
        ("openai", "", false),
        ("gemini", "claude", false),
        ("claude", "gemini", true),
    ] {
        let harness = Harness::new("gemini", source, wire, false).await;
        let response = harness.execute_with_response(output).await;
        let (body, error) = drain(response.body).await;
        assert!(String::from_utf8_lossy(&body).contains("hello"));
        assert_eq!(error.is_none(), complete, "{source} -> {output}");
        assert_eq!(harness.observation.take().terminal, complete);
    }
}

#[tokio::test]
async fn partial_interactions_eof_preserves_partial_claude_output() {
    let harness = Harness::new("gemini-interactions", "claude", b"data: {\"event_type\":\"interaction.created\",\"interaction\":{\"id\":\"partial\",\"status\":\"in_progress\"}}\n\n", false).await;
    let response = harness.execute().await;
    let (wire, error) = drain(response.body).await;
    assert!(error.is_none());
    let wire = String::from_utf8_lossy(&wire);
    assert!(wire.contains("message_start"), "{wire}");
    assert_eq!(wire.matches("message_stop").count(), 0);
    assert!(!harness.observation.take().terminal);
}
