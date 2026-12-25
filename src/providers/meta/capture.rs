use super::*;
use crate::{
    logging::{AttemptCapture, UpstreamRequest},
    transport::TransportResponse,
};
use futures_util::{StreamExt, stream};

pub(crate) fn begin(
    context: &RequestContext,
    request: &PreparedRequest,
    credential: &CredentialSnapshot,
    websocket: bool,
    retained_payload: Option<&[u8]>,
) -> Option<AttemptCapture> {
    let capture = context.request_capture.as_ref()?;
    if let Some(value) = request
        .headers
        .get(http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        capture.add_redaction(value);
        if let Some((_, token)) = value.split_once(' ') {
            capture.add_redaction(token);
        }
    }
    let empty = HeaderMap::new();
    let (method, headers, body) = match retained_payload {
        Some(payload) => ("", &empty, payload),
        None => (
            request.method.as_str(),
            &request.headers,
            request.body.as_ref(),
        ),
    };
    let url = crate::logging::mask_query(request.url.as_str());
    let info = UpstreamRequest {
        url: &url,
        method,
        headers,
        body,
        provider: &credential.provider,
        auth_id: &credential.id,
        auth_label: &credential.label,
        auth_type: if credential.attributes.contains_key("api_key") {
            "api_key"
        } else {
            "oauth"
        },
        auth_value: "",
    };
    if websocket {
        capture.record_api_websocket_request(info).ok().flatten()
    } else {
        capture.record_api_request(info).ok().flatten()
    }
}

pub(crate) fn error(capture: Option<&AttemptCapture>, message: &str) {
    if let Some(capture) = capture {
        let _ = capture.record_error(message);
    }
}

pub(crate) fn response(
    capture: Option<AttemptCapture>,
    mut response: TransportResponse,
) -> TransportResponse {
    let Some(capture) = capture else {
        return response;
    };
    let _ = capture.response_metadata(response.status.as_u16(), &response.headers);
    if !response.status.is_success() {
        let _ = capture.record_error("upstream HTTP request failed");
    }
    response.body = Body::from_stream(stream::unfold(
        (response.body.into_data_stream(), capture),
        |(mut input, capture)| async move {
            input.next().await.map(|item| {
                match &item {
                    Ok(bytes) => {
                        let _ = capture.append_response_chunk(bytes);
                    }
                    Err(_) => {
                        let _ = capture.record_error("upstream response body read failed");
                    }
                }
                (item, (input, capture))
            })
        },
    ));
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        core::ScopeSnapshot,
        logging::{LoggingConfig, RequestCapture, RequestInfo},
        transport::TransportConfig,
    };
    use axum::{
        Router,
        extract::ws::WebSocketUpgrade,
        routing::{get, post},
    };
    use http_body_util::BodyExt;

    fn context(directory: &std::path::Path, provider: &str) -> Arc<RequestContext> {
        Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: "capture".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            caller_scope: "".into(),
            client_key_hash: None,
            scope: ScopeSnapshot::default(),
            requested_model: if provider == "meta" {
                "muse-ember-1.0"
            } else {
                "grok-4.6"
            }
            .into(),
            route: "/v1/responses".into(),
            source_format: "openai-response".into(),
            target_format: "codex".into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: Some("capture-session".into()),
            translation_hooks: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: Some(Arc::new(RequestCapture::new(
                LoggingConfig {
                    request_log: true,
                    commercial_mode: false,
                    error_logs_max_files: 10,
                    logs_max_total_size_mb: 0,
                    directory: directory.to_owned(),
                    version: "test".into(),
                },
                RequestInfo::new(
                    "/v1/responses".into(),
                    "POST".into(),
                    HeaderMap::new(),
                    uuid::Uuid::new_v4().to_string(),
                ),
            ))),
        })
    }
    fn request(context: &RequestContext, text: &str, stream: bool) -> ExecutionRequest {
        let body = Bytes::from(json!({"input":text}).to_string());
        ExecutionRequest {
            model: context.requested_model.clone(),
            payload: body.clone(),
            original_payload: body,
            source_format: "openai-response".into(),
            response_format: "openai-response".into(),
            stream,
            operation: "generate".into(),
            method: Method::POST,
            path: "/v1/responses".into(),
            headers: HeaderMap::new(),
            query: vec![],
            metadata: BTreeMap::new(),
            proxy_override: Some("direct".into()),
        }
    }
    #[tokio::test]
    async fn http_capture_records_each_send_before_conversion_and_skips_local_count() {
        let wire = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"captured\",\"output\":[],\"status\":\"completed\"}}\n\n";
        let app = Router::new().route(
            "/v1/responses",
            post(move || async move { ([("x-upstream", "original")], wire) }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        for provider_id in ["meta", "xai"] {
            let context = context(directory.path(), provider_id);
            let credential = Arc::new(CredentialSnapshot {
                id: "capture-credential".into(),
                provider: provider_id.into(),
                attributes: BTreeMap::from([
                    ("api_key".into(), "capture-secret".into()),
                    ("base_url".into(), base.clone()),
                ]),
                ..Default::default()
            });
            let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
            let catalogs = Arc::new(Catalogs::embedded().unwrap());
            let meta = MetaProvider::new(
                transport.clone(),
                None,
                Arc::new(json!({})),
                catalogs.clone(),
                None,
            );
            let xai = crate::providers::xai::XaiProvider::new(
                transport,
                Arc::new(json!({})),
                catalogs,
                None,
            );
            for operation in ["generate", "generate", "count_tokens"] {
                let mut request = request(&context, "hello", false);
                request.operation = operation.into();
                let prepared = if provider_id == "meta" {
                    meta.prepare(
                        request,
                        credential.clone(),
                        context.clone(),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap()
                } else {
                    xai.prepare(
                        request,
                        credential.clone(),
                        context.clone(),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap()
                };
                let response = if provider_id == "meta" {
                    meta.execute(
                        prepared,
                        credential.clone(),
                        context.clone(),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap()
                } else {
                    xai.execute(
                        prepared,
                        credential.clone(),
                        context.clone(),
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap()
                };
                response.body.collect().await.unwrap();
            }
            let snapshot = context.request_capture.as_ref().unwrap().take().unwrap();
            assert_eq!(snapshot.attempts.len(), 2);
            for attempt in &snapshot.attempts {
                assert_eq!(attempt.status, 200);
                assert_eq!(
                    attempt.response.bytes().unwrap(),
                    wire.as_bytes().trim_ascii()
                );
                assert!(
                    attempt
                        .headers
                        .contains(&("X-Upstream".into(), "original".into()))
                );
                let request = String::from_utf8(attempt.request.bytes().unwrap()).unwrap();
                assert!(request.contains("hello"));
                assert!(!request.contains("capture-secret"));
            }
            assert!(
                snapshot
                    .redactions
                    .iter()
                    .any(|secret| secret == b"capture-secret")
            );
        }
        task.abort();
    }
    #[tokio::test]
    async fn retained_xai_capture_stays_with_current_turn_before_id_rewriting() {
        let app = Router::new().route("/v1/responses", get(|upgrade: WebSocketUpgrade| async move {
            upgrade.on_upgrade(|mut socket| async move {
                for _ in 0..2 {
                    socket.recv().await.unwrap().unwrap();
                    let event = json!({"type":"response.completed","response":{"id":"reused","status":"completed","output":[]}});
                    socket.send(axum::extract::ws::Message::Text(event.to_string().into())).await.unwrap();
                }
            })
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let provider = crate::providers::xai::XaiProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let credential = Arc::new(CredentialSnapshot {
            id: "capture-credential".into(),
            provider: "xai".into(),
            attributes: BTreeMap::from([
                ("api_key".into(), "capture-secret".into()),
                ("base_url".into(), base),
                ("websockets".into(), "true".into()),
            ]),
            ..Default::default()
        });
        for index in 0..2 {
            let context = context(directory.path(), "xai");
            let mut request = request(&context, &format!("turn-{index}"), true);
            request
                .metadata
                .insert("downstream_websocket".into(), json!(true));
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
                .execute(
                    prepared,
                    credential.clone(),
                    context.clone(),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let output = response.body.collect().await.unwrap().to_bytes();
            assert!(String::from_utf8_lossy(&output).contains(if index == 0 {
                "reused"
            } else {
                "reused-xai-1"
            }));
            let snapshot = context.request_capture.as_ref().unwrap().take().unwrap();
            assert_eq!(snapshot.attempts.len(), 1);
            assert_eq!(
                snapshot.attempts[0].status,
                if index == 0 { 101 } else { 0 }
            );
            let timeline = String::from_utf8(snapshot.upstream_ws.bytes().unwrap()).unwrap();
            assert!(timeline.contains(&format!("turn-{index}")));
            assert!(!timeline.contains(&format!("turn-{}", 1 - index)));
            assert!(!timeline.contains("reused-xai-1"));
            assert_eq!(timeline.contains("api.websocket.handshake"), index == 0);
        }
        provider.close_execution_session("capture-session");
        task.abort();
    }
}
