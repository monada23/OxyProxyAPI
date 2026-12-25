//! Codex Alpha Search passthrough from CLIProxyAPI 1c0d1cd5 (MIT).
use super::{request::read_request, state::PublicState};
use crate::{
    core::{
        ExecutionError, ExecutionResponse,
        coordinator::{ControlAuthorization, ControlHttpRequest, ControlHttpTarget},
        execution::{ResponseTransform, ResponseTransformFuture},
    },
    http::common::json_response,
};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    response::Response,
    routing::post,
};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use serde_json::{Value, json, value::RawValue};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

const FORMAT: &str = "codex-alpha-search";

pub fn routes(state: Arc<PublicState>) -> Router {
    Router::new()
        .route("/v1/alpha/search", post(search))
        .route("/backend-api/codex/alpha/search", post(search))
        .with_state(state)
}

// Go's LimitReader truncates at the boundary rather than rejecting a larger body.
fn limited_body(body: Body, limit: usize) -> Body {
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), limit),
        |(mut input, remaining)| async move {
            if remaining == 0 {
                return None;
            }
            let chunk = input.next().await?;
            let chunk = chunk.map(|bytes| bytes.slice(..bytes.len().min(remaining)));
            let remaining = remaining - chunk.as_ref().map_or(0, Bytes::len);
            Some((chunk, (input, remaining)))
        },
    ))
}

async fn search(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    let request = request.map(|body| limited_body(body, 16 << 20));
    let public = match read_request(&state, request).await {
        Ok(public) => public,
        Err(error) if error.authentication => return error.response(FORMAT),
        Err(error) => {
            return json_response(
                error.status,
                &json!({"error":"Failed to read search request"}),
            );
        }
    };
    let routing = serde_json::from_slice::<Value>(&public.body).unwrap_or(Value::Null);
    let model = routing
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let mut selection = public.execution(
        model,
        public.body.clone(),
        FORMAT,
        FORMAT,
        false,
        "http_request",
    );
    selection.headers = public.inbound_headers().clone();
    selection.query = public.inbound_query().to_vec();
    if let Some(id) = routing
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|id| !id.is_empty())
    {
        selection
            .metadata
            .insert("alpha_search_session_id".into(), json!(id));
    }
    selection
        .metadata
        .insert("forced_provider".into(), json!("codex"));
    selection
        .metadata
        .insert("requested_model".into(), json!(model));
    selection
        .metadata
        .insert("request_path".into(), json!(public.path));
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
    headers.insert("originator", HeaderValue::from_static("codex_cli_rs"));
    for name in ["version", "user-agent", "session_id", "x-client-request-id"] {
        if let Some(value) = public
            .inbound_headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            headers.insert(
                name,
                HeaderValue::from_str(value).expect("trimmed HTTP header"),
            );
        }
    }
    let body = match serde_json::from_slice::<BTreeMap<String, Box<RawValue>>>(&public.body) {
        Ok(mut payload) => {
            let removed = payload.remove("prompt_cache_key").is_some()
                | payload.remove("prompt_cache_retention").is_some();
            if removed {
                Bytes::from(serde_json::to_vec(&payload).expect("raw JSON object"))
            } else {
                public.body.clone()
            }
        }
        Err(_) => public.body.clone(),
    };
    let control = ControlHttpRequest {
        method: Method::POST,
        target: ControlHttpTarget::CodexAlphaSearch { selection },
        headers,
        body,
        proxy_override: None,
        pinned_credential: None,
        authorization: ControlAuthorization::Credential,
        projection: Some(ResponseTransform::Function(buffer_response)),
    };
    match state
        .coordinator
        .control_http_request(
            control,
            public.context(model, public.path.clone(), FORMAT, FORMAT),
            CancellationToken::new(),
            public.authority.clone(),
        )
        .await
    {
        Ok(response) => {
            let mut out = Response::new(response.body);
            *out.status_mut() = response.status;
            if let Some(value) = response.headers.get(header::CONTENT_TYPE) {
                out.headers_mut()
                    .insert(header::CONTENT_TYPE, value.clone());
            }
            out
        }
        Err(error) => {
            let mut out = json_response(error.status, &json!({"error":error.message}));
            for value in error.headers.get_all(header::RETRY_AFTER) {
                out.headers_mut().append(header::RETRY_AFTER, value.clone());
            }
            if !out.headers().contains_key(header::RETRY_AFTER) {
                if let Some(retry) = error.retry_after {
                    out.headers_mut().insert(
                        header::RETRY_AFTER,
                        HeaderValue::from_str(&retry.as_secs().to_string()).unwrap(),
                    );
                }
            }
            out
        }
    }
}

fn buffer_response(mut response: ExecutionResponse) -> ResponseTransformFuture {
    Box::pin(async move {
        let body = std::mem::replace(&mut response.body, Body::empty());
        let bytes = to_bytes(limited_body(body, 32 << 20), usize::MAX)
            .await
            .map_err(|_| ExecutionError {
                status: StatusCode::BAD_GATEWAY,
                message: "Failed to read Codex search response".into(),
                body: Bytes::new(),
                headers: HeaderMap::new(),
                retry_after: None,
                request_scoped: true,
                credential_scoped: false,
                stream_truncated: true,
                transient_rate_limit: false,
                accepted: true,
                replay: Default::default(),
                home_request_retry: None,
                home_scheduler_rejected: false,
            })?;
        response.body = Body::from(bytes);
        Ok(response)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn search_limits_truncate_and_response_read_errors_keep_source_message() {
        let body = Body::from_stream(stream::iter([
            Ok::<_, std::io::Error>(Bytes::from_static(b"ab")),
            Ok(Bytes::from_static(b"cdef")),
        ]));
        assert_eq!(
            to_bytes(limited_body(body, 3), usize::MAX).await.unwrap(),
            "abc"
        );
        let body = Body::from_stream(stream::iter([
            Ok(Bytes::from_static(b"partial")),
            Err(std::io::Error::other("broken upstream")),
        ]));
        let result = buffer_response(ExecutionResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body,
            incomplete: false,
            metadata: BTreeMap::new(),
        })
        .await;
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("read failure must not become success"),
        };
        assert_eq!(error.status, StatusCode::BAD_GATEWAY);
        assert_eq!(
            error.message.as_ref(),
            "Failed to read Codex search response"
        );
        assert!(error.accepted && error.request_scoped && error.stream_truncated);
    }
}
