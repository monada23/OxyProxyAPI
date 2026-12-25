//! Native Codex executor. Ported from CLIProxyAPI (MIT), revision 1c0d1cd5.
mod auth;
mod capture;
mod errors;
mod hooks;
mod images;
mod prepare;
mod quota;
pub(crate) use quota::is_quota_header;
mod realtime;
mod reasoning;
mod search;
mod session_instructions;
mod tool_schema;
pub use search::{alpha_search_allowed, prepare_alpha_search};
mod streaming;
pub(crate) use streaming::token_event;
mod tokens;
mod websocket;
use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedExecution,
        PreparedRequest, RequestContext,
    },
    registry::catalog::Catalogs,
    runtime::credentials::{Credentials, RefreshJournal},
    transport::{ConnectionPool, ProxyConfig, Transport, TransportError, TransportProfile},
};
use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
pub use tokens::count_input_tokens;
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;
const CODEX_OAUTH_TOKEN_URL: &str = "https://auth.openai.com/oauth/token";
const SIWC_OAUTH_TOKEN_URL: &str = "https://auth.openai.com/api/accounts/oauth/token";
const CODEX_CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
const CODEX_USER_AGENT: &str =
    "codex-tui/0.154.0 (Mac OS 26.5.2; arm64) iTerm.app/3.6.11 (codex-tui; 0.154.0)";
const CODEX_WS_BETA: &str = "responses_websockets=2026-02-06";
#[derive(Clone, Debug)]
pub struct PreparedState {
    pub http_request: PreparedRequest,
    pub http_uncompressed_request: Option<PreparedRequest>,
    pub websocket_request: Option<PreparedRequest>,
    pub http_payload: Bytes,
    pub(crate) context: Arc<RequestContext>,
    pub(crate) instruction_turn: session_instructions::Turn,
    pub(crate) reasoning_scope: Option<reasoning::Scope>,
    pub(crate) model_level_cooling: bool,
    pub(crate) bootstrap_buffering: bool,
    pub(crate) bootstrap_timeout: Duration,
    pub(crate) compaction: bool,
    pub(crate) compaction_stream: bool,
    pub(crate) visible_commentary: bool,
    pub(crate) session_runtime: Option<Arc<crate::core::coordinator::session_turn::SessionRuntime>>,
}
#[derive(Default)]
pub(crate) struct SessionStore {
    sessions: Mutex<HashMap<Arc<str>, Arc<websocket::Session>>>,
    instructions: Arc<session_instructions::LocalStore>,
}
pub struct CodexProvider {
    transport: Arc<Transport>,
    credentials: Option<Arc<Credentials>>,
    refresh_journal: Option<Arc<RefreshJournal>>,
    config: Arc<Value>,
    catalogs: Arc<Catalogs>,
    home: Option<Arc<crate::home::HomeClient>>,
    session_instructions: Arc<session_instructions::Store>,
    reasoning: Arc<reasoning::Store>,
    refresh_receipts: Mutex<HashMap<String, Vec<u8>>>,
    refresh_gates: Mutex<HashMap<Arc<str>, Arc<AsyncMutex<()>>>>,
    session_store: Arc<SessionStore>,
}
impl CodexProvider {
    pub fn new(
        transport: Arc<Transport>,
        credentials: Option<Arc<Credentials>>,
        refresh_journal: Option<Arc<RefreshJournal>>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<crate::home::HomeClient>>,
    ) -> Self {
        Self::new_with_session_store(
            transport,
            credentials,
            refresh_journal,
            config,
            catalogs,
            home,
            Arc::new(SessionStore::default()),
        )
    }
    pub(crate) fn new_with_session_store(
        transport: Arc<Transport>,
        credentials: Option<Arc<Credentials>>,
        refresh_journal: Option<Arc<RefreshJournal>>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<crate::home::HomeClient>>,
        session_store: Arc<SessionStore>,
    ) -> Self {
        Self {
            session_instructions: Arc::new(session_instructions::Store::new(
                home.clone(),
                session_store.instructions.clone(),
            )),
            reasoning: Arc::new(reasoning::Store::new(home.clone())),
            transport,
            credentials,
            refresh_journal,
            config,
            catalogs,
            home,
            refresh_receipts: Mutex::new(HashMap::new()),
            refresh_gates: Mutex::new(HashMap::new()),
            session_store,
        }
    }
    pub async fn execute(
        &self,
        prepared: PreparedExecution,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        if prepared.operation.as_ref() == "count_tokens" {
            return tokens::execute(prepared);
        }
        let websocket = matches!(prepared.state.as_ref(),Some(crate::providers::PreparedState::Codex(state)) if state.websocket_request.is_some());
        if websocket {
            return self
                .execute_websocket(prepared, credential, context, cancel)
                .await;
        }
        if prepared.metadata.get("required_upstream_websocket") == Some(&Value::Bool(true)) {
            return Err(request_error(
                StatusCode::CONFLICT,
                "upstream websocket replay requires full context",
            ));
        }
        self.execute_http(prepared, credential, context, cancel)
            .await
    }
    async fn execute_http(
        &self,
        prepared: PreparedExecution,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let managed = if let Some(crate::providers::PreparedState::Codex(state)) = &prepared.state {
            state.instruction_turn.check_http()?;
            state.instruction_turn.managed()
        } else {
            false
        };
        let request = crate::transport::request_from_prepared(
            &prepared.request,
            TransportProfile::Chrome133,
            proxy(&prepared.request, &credential, &self.config),
            ConnectionPool::for_credential(&credential),
            vec!["Host".into(), "Connection".into(), "Content-Length".into()],
        );
        let mut attempt = if managed {
            None
        } else {
            capture::begin(&context, &prepared.request, &credential, false, None)
        };
        let response = tokio::select! {biased;
            _ = cancel.cancelled() => {
                capture::error(attempt.as_ref(), "Codex HTTP request cancelled");
                return Err(cancelled());
            },
            response = self.transport.send(request) => response.map_err(|error| {
                capture::error(attempt.as_ref(), "Codex HTTP transport failed");
                transport_error(error)
            })?
        };
        let mut response = capture::response(attempt.clone(), response);
        if prepared
            .request
            .headers
            .get(http::header::CONTENT_ENCODING)
            .is_some_and(|v| v == "zstd")
            && matches!(
                response.status,
                StatusCode::BAD_REQUEST | StatusCode::UNSUPPORTED_MEDIA_TYPE
            )
        {
            if let Some(crate::providers::PreparedState::Codex(state)) = prepared.state.as_ref() {
                if let Some(uncompressed) = state.http_uncompressed_request.as_ref() {
                    let plain = crate::transport::request_from_prepared(
                        uncompressed,
                        TransportProfile::Chrome133,
                        proxy(uncompressed, &credential, &self.config),
                        ConnectionPool::for_credential(&credential),
                        vec!["Host".into(), "Connection".into(), "Content-Length".into()],
                    );
                    drop(response);
                    attempt = if managed {
                        None
                    } else {
                        capture::begin(&context, uncompressed, &credential, false, None)
                    };
                    let retried = tokio::select! {
                        _ = cancel.cancelled() => {
                            capture::error(attempt.as_ref(), "Codex HTTP retry cancelled");
                            return Err(cancelled());
                        },
                        response = self.transport.send(plain) => response.map_err(|error| {
                            capture::error(attempt.as_ref(), "Codex HTTP retry transport failed");
                            transport_error(error)
                        })?
                    };
                    response = capture::response(attempt.clone(), retried);
                }
            }
        }
        prepared.observe_response_headers(&response.headers);
        if !response.status.is_success() {
            let status = response.status;
            let headers = response.headers;
            let body = collect(response.body, &cancel).await.map_err(|error| {
                capture::error(attempt.as_ref(), "Codex HTTP error response read failed");
                error
            })?;
            let error = errors::upstream(
                status,
                headers,
                body,
                streaming::model_level_cooling(&prepared),
            );
            streaming::invalidate_replay(&prepared, &error, &cancel).await?;
            return Err(error);
        }
        if prepared.operation.as_ref() == "images" {
            return images::response(prepared, response, cancel, attempt, context).await;
        }
        let result = streaming::response(prepared, response, cancel, attempt.clone()).await;
        if result.is_err() {
            capture::error(attempt.as_ref(), "Codex HTTP response processing failed");
        }
        result
    }
    pub async fn http_request(
        &self,
        mut request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let alpha = request.url.scheme() == "https"
            && request.url.host_str() == Some("chatgpt.com")
            && request.url.path() == "/backend-api/codex/alpha/search";
        let siwc = auth::use_siwc_for_request(&credential, &request.headers) && !alpha;
        let token = auth::active_token(&credential, siwc);
        auth::validate_token(&credential, &request.headers, token, alpha)?;
        auth::authorize(&mut request.headers, token)?;
        auth::custom_headers(&mut request.headers, &credential, None)?;
        if request.body.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            request.headers.insert(
                http::header::CONTENT_ENCODING,
                http::HeaderValue::from_static("zstd"),
            );
        } else {
            request.headers.remove(http::header::CONTENT_ENCODING);
        }
        let transport = crate::transport::request_from_prepared(
            &request,
            TransportProfile::Chrome133,
            proxy(&request, &credential, &self.config),
            ConnectionPool::for_credential(&credential),
            vec![],
        );
        let response = tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(transport)=>r.map_err(transport_error)?};
        Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: streaming::cancel_body(response.body, cancel),
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }
}
pub(crate) fn terminal_error(
    prepared: &PreparedExecution,
    value: &Value,
) -> Option<ExecutionError> {
    errors::terminal(value, streaming::model_level_cooling(prepared))
}
fn proxy(
    request: &PreparedRequest,
    credential: &CredentialSnapshot,
    config: &Value,
) -> ProxyConfig {
    let value = request
        .proxy_override
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| {
            (!credential.proxy_url.trim().is_empty()).then_some(credential.proxy_url.as_ref())
        })
        .or_else(|| config["proxy-url"].as_str())
        .unwrap_or("")
        .trim();
    if value.is_empty() {
        ProxyConfig::Inherit
    } else if value.eq_ignore_ascii_case("direct") || value.eq_ignore_ascii_case("none") {
        ProxyConfig::Direct
    } else {
        ProxyConfig::Explicit(Arc::from(value))
    }
}
async fn collect(body: Body, cancel: &CancellationToken) -> Result<Bytes, ExecutionError> {
    use http_body_util::BodyExt;
    tokio::select! {_ = cancel.cancelled()=>Err(cancelled()),r=body.collect()=>r.map(|v|v.to_bytes()).map_err(|e|request_error(StatusCode::BAD_GATEWAY,e.to_string()))}
}
fn request_error(status: StatusCode, message: impl Into<String>) -> ExecutionError {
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
        transient_rate_limit: status == StatusCode::TOO_MANY_REQUESTS,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
fn cancelled() -> ExecutionError {
    request_error(StatusCode::REQUEST_TIMEOUT, "request cancelled")
}
fn upstream_error(
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    model_level_cooling: bool,
) -> ExecutionError {
    errors::upstream(status, headers, body, model_level_cooling)
}
fn transport_error(error: TransportError) -> ExecutionError {
    let mut error = request_error(StatusCode::BAD_GATEWAY, error.to_string());
    error.request_scoped = false;
    error
}
pub fn request_from_value(
    model: &str,
    payload: Bytes,
    source_format: Arc<str>,
    response_format: Arc<str>,
    streaming: bool,
) -> ExecutionRequest {
    ExecutionRequest {
        model: Arc::from(model),
        original_payload: payload.clone(),
        payload,
        source_format,
        response_format,
        stream: streaming,
        operation: Arc::from("generate"),
        method: Method::POST,
        path: Arc::from("/v1/responses"),
        headers: HeaderMap::new(),
        query: Vec::new(),
        metadata: BTreeMap::new(),
        proxy_override: None,
    }
}
pub fn response_to_body(response: ExecutionResponse) -> Body {
    response.body
}
pub fn set_websocket_headers(headers: &mut HeaderMap, session_id: Option<&str>) {
    headers.insert("openai-beta", http::HeaderValue::from_static(CODEX_WS_BETA));
    if let Some(id) = session_id.and_then(|v| http::HeaderValue::from_str(v).ok()) {
        headers.insert("session_id", id);
    }
}
pub fn siwc_enabled(credential: &CredentialSnapshot) -> bool {
    auth::use_siwc(credential)
}
pub fn raw_metadata(credential: &CredentialSnapshot) -> Value {
    Value::Object(credential.metadata.clone().into_iter().collect())
}
