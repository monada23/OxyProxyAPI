use super::*;
use crate::{
    logging::{AttemptCapture, UpstreamRequest},
    transport::TransportResponse,
};
use futures_util::{StreamExt, stream};

pub(super) fn begin(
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
        .and_then(|value| value.to_str().ok())
    {
        capture.add_redaction(value);
        if let Some((_, token)) = value.split_once(' ') {
            capture.add_redaction(token);
        }
    }
    let empty_headers = HeaderMap::new();
    // A retained turn sends a message, not another HTTP handshake.
    let (method, headers, body) = match retained_payload {
        Some(payload) => ("", &empty_headers, payload),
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

pub(super) fn error(capture: Option<&AttemptCapture>, message: &str) {
    if let Some(capture) = capture {
        let _ = capture.record_error(message);
    }
}

pub(super) fn response(
    capture: Option<AttemptCapture>,
    mut response: TransportResponse,
) -> TransportResponse {
    let Some(capture) = capture else {
        return response;
    };
    let _ = capture.response_metadata(response.status.as_u16(), &response.headers);
    if !response.status.is_success() {
        let _ = capture.record_error("Codex upstream HTTP request failed");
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
                        let _ = capture.record_error("Codex upstream response body read failed");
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
    use axum::{Router, extract::ws::WebSocketUpgrade, routing::get};
    use http_body_util::BodyExt;
    use serde_json::json;
    use std::path::Path;

    fn context(directory: &Path) -> Arc<RequestContext> {
        let capture = Arc::new(RequestCapture::new(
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
        ));
        Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: Arc::from("capture-test"),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: ScopeSnapshot::default(),
            requested_model: Arc::from("gpt-5.4"),
            route: Arc::from("/v1/responses"),
            source_format: Arc::from("openai-response"),
            target_format: Arc::from("codex-websocket"),
            session_id: None,
            parent_session_id: None,
            execution_session_id: Some(Arc::from("capture-session")),
            translation_hooks: None,
            caller_scope: Arc::from(""),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: Some(capture),
        })
    }

    fn provider_and_credential(
        base: &str,
        websocket: bool,
    ) -> (CodexProvider, Arc<CredentialSnapshot>) {
        let provider = CodexProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            None,
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let mut credential = CredentialSnapshot {
            id: Arc::from("capture-credential"),
            provider: Arc::from("codex"),
            credential_version: 1,
            proxy_url: Arc::from("direct"),
            attributes: BTreeMap::from([
                ("api_key".into(), "capture-secret-not-for-logs".into()),
                ("base_url".into(), base.into()),
            ]),
            ..Default::default()
        };
        if websocket {
            credential
                .attributes
                .insert("websockets".into(), "true".into());
        }
        (provider, Arc::new(credential))
    }

    #[tokio::test]
    async fn http_retry_captures_each_sent_body_and_unmodified_response_metadata() {
        let received = Arc::new(Mutex::new(Vec::new()));
        let seen = received.clone();
        let wire = "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"captured\",\"output\":[],\"status\":\"completed\"}}\n\n";
        let app = Router::new().route(
            "/responses",
            axum::routing::post(move |headers: HeaderMap, body: Bytes| {
                let seen = seen.clone();
                async move {
                    seen.lock().unwrap().push(body);
                    if headers.contains_key(http::header::CONTENT_ENCODING) {
                        (
                            StatusCode::UNSUPPORTED_MEDIA_TYPE,
                            [("x-upstream", "compressed")],
                            "not consumed",
                        )
                    } else {
                        (StatusCode::OK, [("x-upstream", "plain")], wire)
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (provider, credential) =
            provider_and_credential(&format!("http://{}", listener.local_addr().unwrap()), false);
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let context = context(directory.path());
        let mut prepared = provider
            .prepare(
                request_from_value(
                    "gpt-5.4",
                    Bytes::from_static(br#"{"input":"hello"}"#),
                    Arc::from("openai-response"),
                    Arc::from("openai-response"),
                    false,
                ),
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let plain = prepared.request.clone();
        let compressed = Bytes::from(zstd::stream::encode_all(plain.body.as_ref(), 0).unwrap());
        prepared.request.body = compressed.clone();
        prepared.request.headers.insert(
            http::header::CONTENT_ENCODING,
            http::HeaderValue::from_static("zstd"),
        );
        let Some(crate::providers::PreparedState::Codex(state)) = prepared.state.as_ref() else {
            panic!("wrong prepared state")
        };
        let mut state = state.as_ref().clone();
        state.http_uncompressed_request = Some(plain.clone());
        prepared.state = Some(crate::providers::PreparedState::Codex(Arc::new(state)));
        let response = provider
            .execute(
                prepared,
                credential,
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let output = response.body.collect().await.unwrap().to_bytes();
        assert_eq!(
            serde_json::from_slice::<Value>(&output).unwrap()["id"],
            "captured"
        );
        assert_eq!(
            *received.lock().unwrap(),
            vec![compressed.clone(), plain.body.clone()]
        );
        let snapshot = context.request_capture.as_ref().unwrap().take().unwrap();
        assert_eq!(snapshot.attempts.len(), 2);
        let first = &snapshot.attempts[0];
        let second = &snapshot.attempts[1];
        assert_eq!(first.status, 415);
        assert_eq!(second.status, 200);
        assert!(first.has_error);
        assert!(first.response.bytes().unwrap().is_empty());
        assert!(
            first
                .request
                .bytes()
                .unwrap()
                .windows(compressed.len())
                .any(|part| part == compressed)
        );
        let request = String::from_utf8(second.request.bytes().unwrap()).unwrap();
        assert!(request.contains(std::str::from_utf8(&plain.body).unwrap()));
        assert!(!request.contains("capture-secret-not-for-logs"));
        assert!(
            snapshot
                .redactions
                .iter()
                .any(|secret| secret == b"capture-secret-not-for-logs")
        );
        assert!(
            second
                .headers
                .contains(&("X-Upstream".into(), "plain".into()))
        );
        assert!(
            second
                .headers
                .iter()
                .any(|(key, _)| key == "Content-Length")
        );
        assert_eq!(
            second.response.bytes().unwrap(),
            wire.as_bytes().trim_ascii()
        );
        assert!(!second.has_error);
        task.abort();
    }

    #[tokio::test]
    async fn retained_websocket_capture_belongs_to_each_request_and_precedes_rewriting() {
        let app = Router::new().route("/responses", get(|upgrade: WebSocketUpgrade| async move {
            upgrade.on_upgrade(|mut socket| async move {
                for turn in 1..=2 {
                    let message = socket.recv().await.unwrap().unwrap();
                    assert!(message.into_text().unwrap().contains(&format!("input-{turn}")));
                    let event = json!({"type":"response.done","response":{"id":format!("turn-{turn}"),"status":"completed","output":[]}});
                    socket.send(axum::extract::ws::Message::Text(event.to_string().into())).await.unwrap();
                }
            })
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (provider, credential) =
            provider_and_credential(&format!("http://{}", listener.local_addr().unwrap()), true);
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let first = context(directory.path());
        let second = context(directory.path());
        for (index, context) in [&first, &second].into_iter().enumerate() {
            let request = request_from_value(
                "gpt-5.4",
                serde_json::to_vec(&json!({"input":format!("input-{}", index + 1)}))
                    .unwrap()
                    .into(),
                Arc::from("openai-response"),
                Arc::from("openai-response"),
                false,
            );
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
            assert_eq!(
                serde_json::from_slice::<Value>(&output).unwrap()["id"],
                format!("turn-{}", index + 1)
            );
        }
        for (index, context) in [&first, &second].into_iter().enumerate() {
            let snapshot = context.request_capture.as_ref().unwrap().take().unwrap();
            assert_eq!(snapshot.attempts.len(), 1);
            assert!(!snapshot.attempts[0].has_error);
            let timeline = String::from_utf8(snapshot.upstream_ws.bytes().unwrap()).unwrap();
            assert!(timeline.contains(&format!("input-{}", index + 1)));
            assert!(timeline.contains(&format!("turn-{}", index + 1)));
            assert!(!timeline.contains(&format!("turn-{}", 2 - index)));
            assert!(timeline.contains("response.done"));
            assert!(!timeline.contains("response.completed"));
            assert_eq!(timeline.contains("api.websocket.handshake"), index == 0);
            assert_eq!(
                snapshot.attempts[0].status,
                if index == 0 { 101 } else { 0 }
            );
            assert!(!timeline.contains("capture-secret-not-for-logs"));
        }
        provider.close_execution_session("capture-session");
        task.abort();
    }

    #[tokio::test]
    async fn websocket_rejection_and_http_fallback_have_separate_attempts() {
        let app = Router::new().route("/responses", get(|| async { (StatusCode::UPGRADE_REQUIRED, [("x-rejected", "original")]) }).post(|| async {
            "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"fallback\",\"output\":[],\"status\":\"completed\"}}\n\n"
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (provider, credential) =
            provider_and_credential(&format!("http://{}", listener.local_addr().unwrap()), true);
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let directory = tempfile::tempdir().unwrap();
        let context = context(directory.path());
        let prepared = provider
            .prepare(
                request_from_value(
                    "gpt-5.4",
                    Bytes::from_static(br#"{"input":"fallback"}"#),
                    Arc::from("openai-response"),
                    Arc::from("openai-response"),
                    false,
                ),
                credential.clone(),
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let response = provider
            .execute(
                prepared,
                credential,
                context.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        response.body.collect().await.unwrap();
        let snapshot = context.request_capture.as_ref().unwrap().take().unwrap();
        assert_eq!(snapshot.attempts.len(), 2);
        assert_eq!(snapshot.attempts[0].status, 426);
        assert!(
            snapshot.attempts[0]
                .headers
                .contains(&("X-Rejected".into(), "original".into()))
        );
        assert_eq!(snapshot.attempts[1].status, 200);
        assert!(
            String::from_utf8(snapshot.attempts[1].response.bytes().unwrap())
                .unwrap()
                .contains("response.completed")
        );
        task.abort();
    }
}
