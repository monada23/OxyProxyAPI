mod execution;
mod hooks;
mod media;
mod model;
mod native_payload;
mod request;
mod response;
mod streaming;
mod wire;

use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedExecution,
        PreparedRequest, RequestContext,
    },
    registry::catalog::Catalogs,
    transport::{ConnectionPool, ProxyConfig, Transport, TransportProfile},
};
use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
pub use model::resolve_model;
pub use request::PreparedState;
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;
pub(crate) use wire::{STATUS_PATH, build_status_request, parse_status_response};

pub struct DevinProvider {
    transport: Arc<Transport>,
    config: Arc<Value>,
    catalogs: Arc<Catalogs>,
}
impl DevinProvider {
    pub fn new(transport: Arc<Transport>, config: Arc<Value>, catalogs: Arc<Catalogs>) -> Self {
        Self {
            transport,
            config,
            catalogs,
        }
    }
    pub async fn prepare(
        &self,
        request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<PreparedExecution, ExecutionError> {
        request::prepare(
            request,
            credential,
            context,
            &self.config,
            &self.catalogs,
            cancel,
        )
        .await
    }
    pub async fn execute(
        &self,
        prepared: PreparedExecution,
        credential: Arc<CredentialSnapshot>,
        _context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        execution::execute(&self.transport, prepared, credential, cancel).await
    }
    pub async fn refresh(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<CredentialSnapshot, ExecutionError> {
        if cancel.is_cancelled() {
            return Err(failure(StatusCode::REQUEST_TIMEOUT, "request cancelled"));
        }
        let (token, base, seed) = request::credentials(&credential, false)?;
        if token.is_empty() {
            return Ok((*credential).clone());
        }
        let url = url::Url::parse(&format!(
            "{}{}",
            base.trim_end_matches('/'),
            wire::STATUS_PATH
        ))
        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        let mut headers = request::headers(&credential, &token, false)?;
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/proto"),
        );
        let req = PreparedRequest {
            method: Method::POST,
            url,
            headers,
            body: Bytes::from(wire::build_status_request(&token, &seed)),
            proxy_override: None,
        };
        let transport = crate::transport::request_from_prepared(
            &req,
            TransportProfile::Standard,
            proxy(&req, &credential),
            ConnectionPool::Shared,
            vec!["Host".into(), "Connection".into(), "Content-Length".into()],
        );
        let response = tokio::select! {biased;_ = cancel.cancelled()=>return Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),r=self.transport.send(transport)=>r.map_err(|e|transport_error(e.to_string()))?};
        if !response.status.is_success() {
            let status = response.status;
            let headers = response.headers;
            let body = collect(response.body, &cancel).await?;
            return Err(status_error(status, headers, body, &credential));
        }
        let body = collect(response.body, &cancel).await?;
        let status =
            wire::parse_status_response(&body).map_err(|e| failure(StatusCode::BAD_GATEWAY, e))?;
        let mut updated = (*credential).clone();
        let mut signals = updated
            .metadata
            .get("quota_signals")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        for (name, meta) in [
            ("email", "email"),
            ("user_name", "user_name"),
            ("user_id", "user_id"),
            ("team_id", "team_id"),
            ("org_id", "org_id"),
            ("org_name", "org_name"),
            ("plan", "plan"),
        ] {
            if let Some(v) = status
                .get(name)
                .and_then(Value::as_str)
                .filter(|v| !v.is_empty())
            {
                updated
                    .metadata
                    .insert(meta.into(), Value::String(v.into()));
                updated.attributes.insert(name.into(), v.into());
                if name == "plan" {
                    signals.insert("plan".into(), Value::String(v.into()));
                }
            }
        }
        for name in [
            "daily_quota_remaining_percent",
            "weekly_quota_remaining_percent",
            "daily_quota_reset_at",
            "weekly_quota_reset_at",
            "plan_start",
            "plan_end",
        ] {
            if name.ends_with("remaining_percent") {
                signals.insert(
                    name.into(),
                    json!(format!(
                        "{}%",
                        status.get(name).and_then(Value::as_i64).unwrap_or(0)
                    )),
                );
            } else if let Some(value) = status.get(name) {
                signals.insert(name.into(), value.clone());
            }
        }
        updated
            .metadata
            .insert("quota_signals".into(), Value::Object(signals));
        updated.metadata.insert(
            "last_refreshed_at".into(),
            json!(chrono::Utc::now().to_rfc3339()),
        );
        updated.metadata.insert(
            "quota_observed_at".into(),
            json!(chrono::Utc::now().to_rfc3339()),
        );
        Ok(updated)
    }
    pub async fn http_request(
        &self,
        mut request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let (token, _, _) = request::credentials(&credential, false)?;
        if !token.is_empty() {
            request.headers.insert(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Basic {token}-{token}"))
                    .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
            );
        }
        let unary = request.url.path().contains("GetUserStatus")
            || request.url.path().contains("GetCliModelConfigs")
            || request.url.path().contains("SeatManagementService");
        if !unary && !request.headers.contains_key("sentry-trace") {
            request.headers.insert(
                "sentry-trace",
                HeaderValue::from_str(&wire::sentry_trace())
                    .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?,
            );
        }
        request
            .headers
            .insert("connect-protocol-version", HeaderValue::from_static("1"));
        request
            .headers
            .insert(http::header::ACCEPT, HeaderValue::from_static("*/*"));
        request.headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/connect+proto"),
        );
        request.headers.remove(http::header::USER_AGENT);
        for (key, value) in &credential.attributes {
            if let Some(key) = key.strip_prefix("header:") {
                if let (Ok(key), Ok(value)) = (
                    http::header::HeaderName::from_bytes(key.as_bytes()),
                    HeaderValue::from_str(value),
                ) {
                    request.headers.insert(key, value);
                }
            }
        }
        let transport = crate::transport::request_from_prepared(
            &request,
            TransportProfile::Standard,
            proxy(&request, &credential),
            ConnectionPool::Shared,
            vec![],
        );
        let response = tokio::select! {biased;_ = cancel.cancelled()=>return Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),r=self.transport.send(transport)=>r.map_err(|e|transport_error(e.to_string()))?};
        Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: cancel_body(response.body, cancel),
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }
}
fn proxy(request: &PreparedRequest, credential: &CredentialSnapshot) -> ProxyConfig {
    match request.proxy_override.as_deref() {
        Some("") | Some("direct") | Some("none") => ProxyConfig::Direct,
        Some(value) => ProxyConfig::Explicit(Arc::from(value)),
        None if credential.proxy_url.is_empty() => ProxyConfig::Inherit,
        None if credential.proxy_url.as_ref() == "direct"
            || credential.proxy_url.as_ref() == "none" =>
        {
            ProxyConfig::Direct
        }
        None => ProxyConfig::Explicit(credential.proxy_url.clone()),
    }
}
async fn collect(body: Body, cancel: &CancellationToken) -> Result<Bytes, ExecutionError> {
    use http_body_util::BodyExt;
    tokio::select! {_ = cancel.cancelled()=>Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),r=body.collect()=>r.map(|v|v.to_bytes()).map_err(|e|failure(StatusCode::BAD_GATEWAY,e.to_string()))}
}
fn cancel_body(body: Body, cancel: CancellationToken) -> Body {
    use futures_util::StreamExt;
    Body::from_stream(body.into_data_stream().take_until(cancel.cancelled_owned()))
}
fn failure(status: StatusCode, message: impl Into<String>) -> ExecutionError {
    let message = message.into();
    ExecutionError {
        status,
        body: Bytes::copy_from_slice(message.as_bytes()),
        message: message.into_boxed_str(),
        headers: HeaderMap::new(),
        retry_after: None,
        request_scoped: true,
        credential_scoped: false,
        stream_truncated: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
fn transport_error(message: String) -> ExecutionError {
    let mut e = failure(StatusCode::BAD_GATEWAY, message);
    e.request_scoped = false;
    e
}
fn status_error(
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    credential: &CredentialSnapshot,
) -> ExecutionError {
    execution::status_error(status, headers, body, credential, false)
}

pub fn count_tokens(payload: &[u8]) -> Bytes {
    let count = wire::count_tokens(payload);
    Bytes::from(format!(
        "{{\"total_tokens\":{count},\"input_tokens\":{count}}}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn credentials_and_quota_reset_are_retained() {
        let mut c = CredentialSnapshot::default();
        c.attributes
            .insert("session_token".into(), "devin-session".into());
        let (token, base, _) = request::credentials(&c, true).unwrap();
        assert_eq!(token, "devin-session");
        assert_eq!(base, wire::DEFAULT_BASE_URL);
        let mut h = HeaderMap::new();
        h.insert("retry-after", HeaderValue::from_static("0"));
        assert_eq!(request::retry_after(&h), Some(std::time::Duration::ZERO));
    }
}
