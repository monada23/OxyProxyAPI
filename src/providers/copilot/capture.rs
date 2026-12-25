use super::*;
use crate::logging::{AttemptCapture, UpstreamRequest};
use futures_util::{StreamExt, stream};

pub(super) fn begin(
    context: &RequestContext,
    request: &PreparedRequest,
    credential: &CredentialSnapshot,
) -> Option<AttemptCapture> {
    context
        .request_capture
        .as_ref()?
        .record_api_request(UpstreamRequest {
            url: request.url.as_str(),
            method: request.method.as_str(),
            headers: &request.headers,
            body: &request.body,
            provider: &credential.provider,
            auth_id: &credential.id,
            auth_label: &credential.label,
            auth_type: if credential.attributes.contains_key("api_key") {
                "api-key"
            } else {
                "oauth"
            },
            auth_value: credential
                .attributes
                .get("api_key")
                .map(String::as_str)
                .or_else(|| {
                    credential
                        .metadata
                        .get("access_token")
                        .and_then(Value::as_str)
                })
                .unwrap_or(""),
        })
        .ok()
        .flatten()
}

pub(super) fn body(capture: Option<AttemptCapture>, body: Body) -> Body {
    let Some(capture) = capture else { return body };
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), capture),
        |(mut input, capture)| async move {
            input.next().await.map(|item| {
                match &item {
                    Ok(bytes) => {
                        let _ = capture.append_response_chunk(bytes);
                    }
                    Err(error) => {
                        let cause = std::error::Error::source(error).unwrap_or(error);
                        let _ = capture.record_error(&cause.to_string());
                    }
                }
                (item, (input, capture))
            })
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logging::{Logger, LoggingConfig, RequestInfo};
    use http_body_util::BodyExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use uuid::Uuid;

    #[tokio::test]
    async fn interleaved_attempts_keep_their_bodies_errors_and_backpressure() {
        let directory = tempfile::tempdir().unwrap();
        let logger = Logger::new(LoggingConfig {
            request_log: true,
            commercial_mode: false,
            error_logs_max_files: 2,
            logs_max_total_size_mb: 0,
            directory: directory.path().into(),
            version: "copilot-capture-test".into(),
        });
        let request_capture = logger
            .begin(RequestInfo::new(
                "/v1/chat/completions".into(),
                "POST".into(),
                HeaderMap::new(),
                "copilot-capture".into(),
            ))
            .unwrap()
            .unwrap();
        let mut context = RequestContext {
            request_id: Uuid::new_v4(),
            trace_id: Arc::from("fixture"),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: Default::default(),
            requested_model: Arc::from("fixture"),
            route: Arc::from("/v1/chat/completions"),
            source_format: Arc::from("openai"),
            target_format: Arc::from("openai"),
            session_id: None,
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
            caller_scope: Arc::from(""),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: Some(request_capture.clone()),
        };
        let credential = CredentialSnapshot {
            id: Arc::from("capture-credential"),
            provider: Arc::from("copilot"),
            label: Arc::from("capture-label"),
            metadata: BTreeMap::from([("access_token".into(), json!("private-oauth-secret"))]),
            ..Default::default()
        };
        let request = PreparedRequest {
            method: Method::POST,
            url: "https://upstream.invalid/chat/completions".parse().unwrap(),
            headers: HeaderMap::new(),
            body: Bytes::from_static(b"{\"model\":\"fixture\"}"),
            proxy_override: None,
        };
        let first = begin(&context, &request, &credential).unwrap();
        let second = begin(&context, &request, &credential).unwrap();
        let headers = HeaderMap::from_iter([(
            http::header::CONTENT_LENGTH,
            http::HeaderValue::from_static("123"),
        )]);
        first.response_metadata(201, &headers).unwrap();
        second.response_metadata(502, &HeaderMap::new()).unwrap();
        let polls = Arc::new(AtomicUsize::new(0));
        let observed_polls = polls.clone();
        let input = stream::iter([
            Ok(Bytes::from_static(b"data: first-attempt\n\n")),
            Err(std::io::Error::other("first-attempt-body-error")),
        ])
        .inspect(move |_| {
            observed_polls.fetch_add(1, Ordering::SeqCst);
        });
        let mut first_body = body(Some(first), Body::from_stream(input)).into_data_stream();
        assert_eq!(polls.load(Ordering::SeqCst), 0);
        let second_bytes = body(Some(second), Body::from("second-attempt"))
            .collect()
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(second_bytes, "second-attempt");
        assert_eq!(
            first_body.next().await.unwrap().unwrap(),
            "data: first-attempt\n\n"
        );
        assert_eq!(polls.load(Ordering::SeqCst), 1);
        assert!(first_body.next().await.unwrap().is_err());
        assert_eq!(polls.load(Ordering::SeqCst), 2);
        context.request_capture = None;
        assert!(begin(&context, &request, &credential).is_none());
        let path = logger.finish(&request_capture).await.unwrap().unwrap();
        let log = std::fs::read_to_string(path).unwrap();
        let first_log = log
            .split("=== API RESPONSE 1 ===")
            .nth(1)
            .unwrap()
            .split("=== API RESPONSE 2 ===")
            .next()
            .unwrap();
        let second_log = log
            .split("=== API RESPONSE 2 ===")
            .nth(1)
            .unwrap()
            .split("=== RESPONSE ===")
            .next()
            .unwrap();
        let response_log = log.split("=== RESPONSE ===").nth(1).unwrap();
        assert!(response_log.contains("first-attempt-body-error"));
        assert!(first_log.contains("Status: 201"));
        assert!(first_log.contains("Content-Length: 123"));
        assert!(first_log.contains("data: first-attempt"));
        assert!(!first_log.contains("second-attempt"));
        assert!(second_log.contains("Status: 502"));
        assert!(second_log.contains("second-attempt"));
        assert!(!second_log.contains("first-attempt"));
        assert!(log.contains(
            "provider=copilot, auth_id=capture-credential, label=capture-label, type=oauth"
        ));
        assert!(log.contains("{\"model\":\"fixture\"}"));
        assert!(!log.contains("private-oauth-secret"));
    }
}
