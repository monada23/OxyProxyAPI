use super::*;
use crate::logging::{AttemptCapture, UpstreamRequest};

pub(crate) fn begin(
    context: &RequestContext,
    request: &PreparedRequest,
    credential: &CredentialSnapshot,
) -> Option<AttemptCapture> {
    let capture = context.request_capture.as_ref()?;
    let url = crate::logging::mask_query(request.url.as_str());
    let info = UpstreamRequest {
        url: &url,
        method: request.method.as_str(),
        headers: &request.headers,
        body: &request.body,
        provider: &credential.provider,
        auth_id: &credential.id,
        auth_label: &credential.label,
        auth_type: if credential.attributes.contains_key("api_key") {
            "api_key"
        } else {
            "oauth"
        },
        auth_value: wire::token(credential),
    };
    capture.record_api_request(info).ok().flatten()
}

pub(crate) fn response(
    capture: Option<AttemptCapture>,
    status: StatusCode,
    headers: &HeaderMap,
    body: Body,
) -> Body {
    let Some(capture) = capture else { return body };
    let _ = capture.response_metadata(status.as_u16(), headers);
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), capture),
        |(mut input, capture)| async move {
            input.next().await.map(|item| {
                match &item {
                    Ok(bytes) => {
                        let _ = capture.append_response_chunk(bytes);
                    }
                    Err(error) => {
                        let _ = capture.record_error(&error.to_string());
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
    use crate::{
        core::ScopeSnapshot,
        logging::{Logger, LoggingConfig, RequestInfo},
    };
    use http_body_util::BodyExt;

    #[tokio::test]
    async fn records_upstream_response_and_redacts_credential() {
        let directory = tempfile::tempdir().unwrap();
        let secret = "claude-api-key-value";
        let logger = Logger::new(LoggingConfig {
            request_log: true,
            commercial_mode: false,
            error_logs_max_files: 10,
            logs_max_total_size_mb: 10,
            directory: directory.path().to_owned(),
            version: "test".into(),
        });
        let request_capture = logger
            .begin(RequestInfo::new(
                "/v1/messages".into(),
                "POST".into(),
                HeaderMap::new(),
                uuid::Uuid::new_v4().to_string(),
            ))
            .unwrap()
            .unwrap();
        let context = RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: Arc::from(""),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: ScopeSnapshot::default(),
            requested_model: Arc::from("claude-test"),
            route: Arc::from(""),
            source_format: Arc::from("claude"),
            target_format: Arc::from("claude"),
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
        let mut credential = CredentialSnapshot {
            id: Arc::from("credential-1"),
            provider: Arc::from("claude"),
            label: Arc::from("test credential"),
            ..CredentialSnapshot::default()
        };
        credential
            .attributes
            .insert("api_key".into(), secret.into());
        let mut headers = HeaderMap::new();
        headers.insert("x-api-key", http::HeaderValue::from_str(secret).unwrap());
        let request = PreparedRequest {
            method: Method::POST,
            url: url::Url::parse(&format!(
                "https://api.anthropic.com/v1/messages?api_key={secret}"
            ))
            .unwrap(),
            headers,
            body: Bytes::from_static(b"{\"model\":\"claude-test\"}"),
            proxy_override: None,
        };
        let attempt = begin(&context, &request, &credential);
        let mut response_headers = HeaderMap::new();
        response_headers.insert(
            "x-request-id",
            http::HeaderValue::from_static("upstream-id"),
        );
        let body = response(
            attempt,
            StatusCode::TOO_MANY_REQUESTS,
            &response_headers,
            Body::from("raw upstream response"),
        );
        let response_bytes = body.collect().await.unwrap().to_bytes();
        assert_eq!(response_bytes.as_ref(), b"raw upstream response");
        let path = logger.finish(&request_capture).await.unwrap().unwrap();
        let log = std::fs::read_to_string(path).unwrap();
        assert!(log.contains("Status: 429"));
        assert!(log.contains("X-Request-Id: upstream-id"));
        assert!(log.contains("raw upstream response"));
        assert!(!log.contains(secret));
    }
}
