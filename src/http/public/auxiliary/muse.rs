use super::Auxiliary;
use crate::{
    core::{
        ExecutionError, ExecutionResponse,
        coordinator::{ControlAuthorization, ControlHttpRequest, ControlHttpTarget},
    },
    http::{
        common::json_response,
        public::{models::catalog_response, request::read_request},
    },
};
use axum::{
    body::{Body, to_bytes},
    extract::{Request, State},
    response::Response,
};
use bytes::Bytes;
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};
use tokio_util::sync::CancellationToken;
const LIMIT: usize = 16 << 20;
const RESPONSE_HEADERS: &[&str] = &[
    "content-type",
    "cache-control",
    "etag",
    "last-modified",
    "retry-after",
];
pub(super) async fn models(State(state): State<Auxiliary>, request: Request) -> Response {
    if request.method() != http::Method::GET {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::empty())
            .unwrap();
    }
    let public = match read_request(&state.public, request).await {
        Ok(public) => public,
        Err(error) => return error.response("openai"),
    };
    catalog_response(&state.public, &public, None, "muse-code").await
}
fn failure(status: StatusCode, message: impl Into<String>) -> ExecutionError {
    ExecutionError {
        status,
        message: message.into().into_boxed_str(),
        body: Bytes::new(),
        headers: HeaderMap::new(),
        retry_after: None,
        request_scoped: false,
        credential_scoped: false,
        stream_truncated: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
fn projection(response: ExecutionResponse) -> crate::core::execution::ResponseTransformFuture {
    Box::pin(async move {
        let body = to_bytes(response.body, LIMIT).await.map_err(|error| {
            failure(
                StatusCode::BAD_GATEWAY,
                if crate::runtime::http::body_limit::is_too_large(&error) {
                    "Meta response body exceeds 16 MiB limit"
                } else {
                    "Failed to read Meta response"
                },
            )
        })?;
        let mut headers = HeaderMap::new();
        for name in RESPONSE_HEADERS {
            for value in response.headers.get_all(*name) {
                headers.append(http::HeaderName::from_static(name), value.clone());
            }
        }
        Ok(ExecutionResponse {
            body: Body::from(body),
            headers,
            ..response
        })
    })
}
pub(super) async fn relay(State(state): State<Auxiliary>, mut request: Request) -> Response {
    let allowed = matches!(
        (request.method().as_str(), request.uri().path()),
        ("GET", "/muse-code/config")
            | ("POST", "/muse-code/search")
            | ("POST", "/muse-code/browser_open")
    );
    if !allowed {
        return Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Body::empty())
            .unwrap();
    }
    if state.public.home.is_some() {
        return json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            &json!({"error":"Muse Code endpoints are unavailable while Home mode is enabled"}),
        );
    }
    let malformed_query = request.uri().query().is_some_and(|query| {
        query.contains(';')
            || query.as_bytes().iter().enumerate().any(|(i, b)| {
                *b == b'%'
                    && (i + 2 >= query.len()
                        || !query.as_bytes()[i + 1..i + 3]
                            .iter()
                            .all(u8::is_ascii_hexdigit))
            })
    });
    let configured = request
        .extensions()
        .get::<crate::runtime::http::body_limit::RequestBodyLimit>()
        .map(|limit| limit.0)
        .unwrap_or_else(|| {
            state
                .public
                .config
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .value["max-request-body-bytes"]
                .as_u64()
                .unwrap_or(0) as usize
        });
    let own_limit = configured == 0 || configured > LIMIT;
    if own_limit {
        request
            .extensions_mut()
            .insert(crate::runtime::http::body_limit::RequestBodyLimit(LIMIT));
    }
    let public = match read_request(&state.public, request).await {
        Ok(public) => public,
        Err(error) if own_limit && error.status == StatusCode::PAYLOAD_TOO_LARGE => {
            return json_response(
                error.status,
                &json!({"error":"muse code: body exceeds 16 MiB limit"}),
            );
        }
        Err(error) => return error.response("openai"),
    };
    let direct = |status, message: &str| json_response(status, &json!({"error":message}));
    if public.body.len() > LIMIT {
        return direct(
            StatusCode::PAYLOAD_TOO_LARGE,
            "muse code: body exceeds 16 MiB limit",
        );
    }
    let mut candidates = BTreeSet::new();
    for credential in state.public.coordinator.scheduler.credentials() {
        if credential.provider.as_ref() != "meta"
            || credential.disabled
            || credential.status.as_ref() == "disabled"
            || public
                .scope
                .providers
                .as_ref()
                .is_some_and(|ids| !ids.contains(&credential.provider))
            || public
                .scope
                .credentials
                .as_ref()
                .is_some_and(|ids| !ids.contains(&credential.id))
        {
            continue;
        }
        if let Some((_, models)) = state
            .public
            .coordinator
            .registry
            .models_for_credential(&credential.id)
        {
            for model in models.iter() {
                if !model.id.trim().is_empty() {
                    candidates.insert(model.id.clone());
                }
            }
        }
    }
    if candidates.is_empty() {
        return direct(
            StatusCode::SERVICE_UNAVAILABLE,
            "no available Meta credential",
        );
    }
    let mut headers = HeaderMap::new();
    for (name, value) in &public.headers {
        if ["accept", "content-type", "traceparent", "if-none-match"].contains(&name.as_str())
            || name.as_str().starts_with("x-tbh-")
            || name.as_str().starts_with("x-meta-ai-")
        {
            headers.append(name.clone(), value.clone());
        }
    }
    let mut query = if malformed_query {
        vec![]
    } else {
        public.query.clone()
    };
    query.sort_by(|a, b| a.0.cmp(&b.0));
    let query = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(query.iter().map(|(key, value)| (key, value)))
        .finish();
    let path: Arc<str> = if query.is_empty() {
        public.path.clone()
    } else {
        format!("{}?{query}", public.path).into()
    };
    let mut last = None;
    for model in candidates {
        let mut context = (*public.context(model, public.path.clone(), "openai", "meta")).clone();
        context.scope.providers = Some(Arc::new([Arc::from("meta")].into_iter().collect()));
        let result = state
            .public
            .coordinator
            .control_http_request(
                ControlHttpRequest {
                    method: public.method.clone(),
                    target: ControlHttpTarget::MetaRelative { path: path.clone() },
                    headers: headers.clone(),
                    body: public.body.clone(),
                    proxy_override: None,
                    pinned_credential: None,
                    authorization: ControlAuthorization::Credential,
                    projection: Some(crate::core::execution::ResponseTransform::Function(
                        projection,
                    )),
                },
                Arc::new(context),
                CancellationToken::new(),
                public.authority.clone(),
            )
            .await;
        match result {
            Ok(response) => {
                return Response::builder()
                    .status(response.status)
                    .body(response.body)
                    .map(|mut output| {
                        *output.headers_mut() = response.headers;
                        output
                    })
                    .unwrap();
            }
            Err(error) => {
                let value: Value = serde_json::from_slice(&error.body).unwrap_or(Value::Null);
                let selection = matches!(
                    value.pointer("/error/code").and_then(Value::as_str),
                    Some("auth_not_found" | "auth_unavailable" | "model_cooldown")
                );
                if !selection {
                    return direct(error.status, &error.message);
                }
                if last.as_ref().is_none_or(|error: &ExecutionError| {
                    serde_json::from_slice::<Value>(&error.body)
                        .ok()
                        .and_then(|v| v.pointer("/error/code").cloned())
                        == Some(json!("auth_not_found"))
                }) {
                    last = Some(error);
                }
            }
        }
    }
    let error = last.unwrap();
    let mut response = direct(error.status, &error.message);
    if let Some(delay) = error.retry_after {
        response.headers_mut().insert(
            "retry-after",
            http::HeaderValue::from_str(&delay.as_secs().to_string()).unwrap(),
        );
    }
    response
}
