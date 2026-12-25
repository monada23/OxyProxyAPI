//! Native xAI Responses HTTP/WebSocket and media executors.
//! Ported from CLIProxyAPI (MIT), revision 1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd.
mod auth;
mod compaction;
mod dispatcher;
mod normalize;
mod prepare;
mod response;
mod tokens;
mod version;
mod websocket;
use crate::providers::meta::capture;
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
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};
pub use tokens::count_input_tokens;
use tokio_util::sync::CancellationToken;
pub const DEFAULT_API_BASE: &str = "https://api.x.ai/v1";
pub const CLI_CHAT_BASE: &str = "https://cli-chat-proxy.grok.com/v1";
pub const DEFAULT_CLIENT_VERSION: &str = "1.0.46";
pub(crate) fn control_url(
    credential: &CredentialSnapshot,
    path: &str,
) -> Result<url::Url, ExecutionError> {
    if !path.starts_with('/') || path.starts_with("//") || path.contains(['?', '#']) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Invalid credential-relative control path",
        ));
    }
    let base = prepare::chat_base(credential);
    url::Url::parse(&format!("{}{path}", base.trim_end_matches('/')))
        .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))
}

#[derive(Clone)]
pub struct PreparedState {
    pub websocket_request: Option<PreparedRequest>,
    pub response_format: Arc<str>,
    pub kind: RequestKind,
    normalization: normalize::State,
    reservation: Option<Arc<websocket::Reservation>>,
    replay_key: Option<replay::Key>,
    replay: Arc<Mutex<replay::Cache>>,
    home: Option<Arc<crate::home::HomeClient>>,
    compaction_trigger: bool,
    patch_names: Vec<String>,
    hooks: Option<Arc<crate::plugin::TranslationHooks>>,
}
impl std::fmt::Debug for PreparedState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XaiPreparedState")
            .field("kind", &self.kind)
            .field("response_format", &self.response_format)
            .field("websocket", &self.websocket_request.is_some())
            .finish_non_exhaustive()
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestKind {
    Responses,
    Compact,
    Images,
    Video,
    Speech,
    CountTokens,
}
mod replay;

pub struct XaiProvider {
    transport: Arc<Transport>,
    config: RwLock<Arc<Value>>,
    catalogs: Arc<Catalogs>,
    home: Option<Arc<crate::home::HomeClient>>,
    sessions: Mutex<HashMap<Arc<str>, Arc<websocket::Session>>>,
    replay: Arc<Mutex<replay::Cache>>,
    version: RwLock<String>,
    updater: Mutex<Option<CancellationToken>>,
    refreshes: Mutex<HashMap<Arc<str>, Arc<tokio::sync::Mutex<auth::RefreshState>>>>,
}
impl XaiProvider {
    pub fn new(
        transport: Arc<Transport>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<crate::home::HomeClient>>,
    ) -> Self {
        Self {
            transport,
            config: RwLock::new(config),
            catalogs,
            home,
            sessions: Mutex::new(HashMap::new()),
            replay: Arc::new(Mutex::new(replay::Cache::default())),
            version: RwLock::new(DEFAULT_CLIENT_VERSION.into()),
            updater: Mutex::new(None),
            refreshes: Mutex::new(HashMap::new()),
        }
    }
    pub fn update_config(&self, config: Arc<Value>) {
        *self.config.write().unwrap_or_else(|e| e.into_inner()) = config;
    }
    pub async fn execute(
        &self,
        prepared: PreparedExecution,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let state = match prepared.state.as_ref() {
            Some(crate::providers::PreparedState::Xai(state)) => state.clone(),
            _ => {
                return Err(error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "missing frozen xAI state",
                ));
            }
        };
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        if state.kind == RequestKind::CountTokens {
            return tokens::execute(prepared, &state);
        }
        if state.websocket_request.is_some() {
            return self
                .execute_websocket(prepared, state, credential, context, cancel)
                .await;
        }
        let capture = capture::begin(&context, &prepared.request, &credential, false, None);
        let request = crate::transport::request_from_prepared(
            &prepared.request,
            TransportProfile::Standard,
            proxy(&prepared.request, &credential),
            ConnectionPool::for_credential(&credential),
            vec![],
        );
        let response = tokio::select! { biased; _=cancel.cancelled()=>return Err(cancelled()), result=self.transport.send_with_dispatch(request)=>result.map_err(|dispatch| { capture::error(capture.as_ref(), &dispatch.source.to_string()); let mut err = error(StatusCode::BAD_GATEWAY, dispatch.source.to_string()); if dispatch.dispatch == crate::transport::DispatchStatus::MayHaveDispatched { err.accepted = true; if let Some(observer) = &prepared.observation { observer.mark_accepted(); observer.mark_failed(); } } err })? };
        prepared.observe_response_headers(&response.headers);
        let response = capture::response(capture, response);
        if !response.status.is_success() {
            let status = response.status;
            let headers = response.headers;
            let body = collect(response.body, &cancel).await?;
            return Err(response::status_error(
                status,
                headers,
                body,
                state.kind == RequestKind::Speech,
            ));
        }
        response::http(prepared, state, response, cancel).await
    }
    pub async fn http_request(
        &self,
        request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.control_http_request(
            request,
            credential,
            cancel,
            crate::core::coordinator::ControlAuthorization::Credential,
        )
        .await
    }
    pub(crate) async fn control_http_request(
        &self,
        mut request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
        authorization: crate::core::coordinator::ControlAuthorization,
    ) -> Result<ExecutionResponse, ExecutionError> {
        if authorization == crate::core::coordinator::ControlAuthorization::Credential {
            prepare::authorize(&mut request.headers, &credential)?;
            let version = self
                .version
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if !request.headers.contains_key(http::header::USER_AGENT) {
                request.headers.insert(
                    http::header::USER_AGENT,
                    header(&format!("xai-grok-workspace/{version}"))?,
                );
            }
            prepare::custom_headers(&mut request.headers, &credential, &HeaderMap::new())?;
        } else {
            // CDN requests must not inherit arbitrary downstream or credential headers.
            request.headers.clear();
            let _ = request.url.set_username("");
            let _ = request.url.set_password(None);
        }
        let request = crate::transport::request_from_prepared(
            &request,
            TransportProfile::Standard,
            proxy(&request, &credential),
            ConnectionPool::for_credential(&credential),
            vec![],
        );
        let response = tokio::select! {_=cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(request)=>r.map_err(|e|error(StatusCode::BAD_GATEWAY,e.to_string()))?};
        Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: response::cancel_body(response.body, cancel),
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }
}
impl Drop for XaiProvider {
    fn drop(&mut self) {
        if let Some(cancel) = self
            .updater
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            cancel.cancel();
        }
        for session in self
            .sessions
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .values()
        {
            session.cancel.cancel();
        }
    }
}
fn proxy(request: &PreparedRequest, credential: &CredentialSnapshot) -> ProxyConfig {
    match request.proxy_override.as_deref() {
        Some("" | "none" | "direct") => ProxyConfig::Direct,
        Some(value) => ProxyConfig::Explicit(Arc::from(value)),
        None if credential.proxy_url.is_empty() => ProxyConfig::Inherit,
        None if matches!(credential.proxy_url.as_ref(), "none" | "direct") => ProxyConfig::Direct,
        None => ProxyConfig::Explicit(credential.proxy_url.clone()),
    }
}
async fn collect(body: Body, cancel: &CancellationToken) -> Result<Bytes, ExecutionError> {
    use http_body_util::BodyExt;
    tokio::select! {_=cancel.cancelled()=>Err(cancelled()),r=body.collect()=>r.map(|v|v.to_bytes()).map_err(|e|error(StatusCode::BAD_GATEWAY,e.to_string()))}
}
fn header(value: &str) -> Result<HeaderValue, ExecutionError> {
    HeaderValue::from_str(value)
        .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid xAI header value"))
}
fn error(status: StatusCode, message: impl Into<String>) -> ExecutionError {
    let message = message.into();
    ExecutionError {
        status,
        body: Bytes::from(message.clone()),
        message: message.into(),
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
fn cancelled() -> ExecutionError {
    error(StatusCode::REQUEST_TIMEOUT, "request cancelled")
}
