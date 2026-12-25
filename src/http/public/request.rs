use axum::{
    body::{Body, to_bytes},
    extract::Request,
    response::Response,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode, header};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::state::PublicState;
use crate::{
    core::{
        AccessIdentity, ClientRequestMetadata, ExecutionRequest, RequestContext, ScopeSnapshot,
    },
    home::HomeClient,
    http::{
        body::{RequestBodyError, decode_auth_body, decode_body, handler_decodes_body},
        common::{TrustedProxies, authentication_candidates, json_response, resolve_client_ip},
    },
    logging::{RequestCapture, RequestInfo, RequestLogState},
    plugin::adapters::PluginAdapter,
    scheduler::caller_scope as salted_caller_scope,
};

pub struct PublicRequest {
    pub body: Bytes,
    pub original_body: Bytes,
    pub headers: HeaderMap,
    pub method: Method,
    pub path: Arc<str>,
    pub query: Vec<(String, String)>,
    pub request_id: Uuid,
    pub access: AccessIdentity,
    pub client_metadata: ClientRequestMetadata,
    pub scope: ScopeSnapshot,
    pub caller_scope: Arc<str>,
    pub client_key_hash: Option<[u8; 32]>,
    pub request_capture: Option<Arc<RequestCapture>>,
    pub http_log: Option<Arc<RequestLogState>>,
    pub(crate) home: Option<Arc<HomeClient>>,
    pub(crate) authority: crate::core::coordinator::ExecutionAuthority,
    inbound_headers: HeaderMap,
    inbound_query: Vec<(String, String)>,
    home_headers: Option<BTreeMap<String, String>>,
}

#[derive(Clone, Debug)]
pub struct PublicRequestError {
    pub status: StatusCode,
    pub message: String,
    pub authentication: bool,
}
impl PublicRequestError {
    pub fn response(&self, _format: &str) -> Response {
        let value = if self.authentication {
            json!({"error":self.message})
        } else if self.status.is_server_error() {
            json!({"error":{"message":self.message,"type":"server_error"}})
        } else {
            json!({"error":{"message":format!("Invalid request: {}",self.message),"type":"invalid_request_error"}})
        };
        let mut response = json_response(self.status, &value);
        if self.authentication {
            response
                .extensions_mut()
                .insert(crate::runtime::http::body_limit::CloseOnAbort);
        }
        response
    }
}
impl PublicRequest {
    pub fn context(
        &self,
        model: impl Into<Arc<str>>,
        route: impl Into<Arc<str>>,
        source_format: impl Into<Arc<str>>,
        target_format: impl Into<Arc<str>>,
    ) -> Arc<RequestContext> {
        Arc::new(RequestContext {
            request_id: self.request_id,
            trace_id: Arc::from(self.request_id.to_string()),
            access: self.access.clone(),
            client_metadata: self.client_metadata.clone(),
            scope: self.scope.clone(),
            requested_model: model.into(),
            route: route.into(),
            source_format: source_format.into(),
            target_format: target_format.into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: None,
            translation_hooks: None,
            caller_scope: self.caller_scope.clone(),
            client_key_hash: self.client_key_hash,
            request_capture: self.request_capture.clone(),
            http_log: self.http_log.clone(),
            plugin_nested_execution: None,
            antigravity_credits: false,
        })
    }
    pub fn execution(
        &self,
        model: impl Into<Arc<str>>,
        payload: Bytes,
        source_format: impl Into<Arc<str>>,
        response_format: impl Into<Arc<str>>,
        stream: bool,
        operation: impl Into<Arc<str>>,
    ) -> ExecutionRequest {
        let source_format = source_format.into();
        let mut metadata = BTreeMap::new();
        if let Some(home_headers) = &self.home_headers {
            let mut headers = home_headers.clone();
            let user_agent = self
                .inbound_headers
                .get_all(header::USER_AGENT)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .map(str::trim)
                .find(|value| !value.is_empty())
                .unwrap_or_default();
            if source_format.trim().eq_ignore_ascii_case("openai-image")
                && !crate::http::common::is_codex_client_user_agent(user_agent)
            {
                headers.insert("user-agent".into(), "codex_cli_rs".into());
            }
            metadata.insert("home_dispatch_headers".into(), json!(headers));
            let mut query = BTreeMap::new();
            for (name, value) in &self.inbound_query {
                query.entry(name.clone()).or_insert_with(|| value.clone());
            }
            metadata.insert("home_dispatch_query".into(), json!(query));
        }
        if let Some((_, alt)) = self
            .query
            .iter()
            .find(|(name, _)| name == "alt")
            .or_else(|| self.query.iter().find(|(name, _)| name == "$alt"))
        {
            metadata.insert(
                "alt".into(),
                Value::from(if alt == "sse" { "" } else { alt }),
            );
        }
        ExecutionRequest {
            model: model.into(),
            payload,
            original_payload: self.original_body.clone(),
            source_format,
            response_format: response_format.into(),
            stream,
            operation: operation.into(),
            method: self.method.clone(),
            path: self.path.clone(),
            headers: self.headers.clone(),
            query: self.query.clone(),
            metadata,
            proxy_override: None,
        }
    }
    pub fn inbound_headers(&self) -> &HeaderMap {
        &self.inbound_headers
    }
    pub fn inbound_query(&self) -> &[(String, String)] {
        &self.inbound_query
    }
    pub fn capture_response(&self, status: StatusCode, headers: &HeaderMap, body: &[u8]) {
        if let Some(capture) = &self.request_capture {
            capture.response_metadata(status.as_u16(), headers);
            if let Err(error) = capture.append_response_chunk(body) {
                tracing::warn!(%error,"failed to capture response");
            }
        }
    }
    pub async fn finish_capture(&self, state: &PublicState) {
        if let Some(capture) = &self.request_capture {
            if let Err(error) = state.logger.finish(capture).await {
                tracing::warn!(%error,"failed to finish request capture");
            }
        }
    }
}

#[derive(Clone)]
pub(crate) struct SkipRequestCapture;

pub async fn read_request(
    state: &Arc<PublicState>,
    mut request: Request<Body>,
) -> Result<PublicRequest, PublicRequestError> {
    let request_id = request
        .extensions()
        .get::<crate::logging::RequestId>()
        .map_or_else(Uuid::now_v7, |id| id.0);
    request
        .extensions_mut()
        .insert(crate::logging::RequestId(request_id));
    let capture = if request.extensions().get::<SkipRequestCapture>().is_some() {
        None
    } else {
        state
            .logger
            .begin(RequestInfo::new(
                request.uri().to_string(),
                request.method().to_string(),
                request.headers().clone(),
                request_id.to_string(),
            ))
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "failed to begin request capture");
                None
            })
    };
    if let Some(capture) = &capture {
        let (parts, body) = request.into_parts();
        let capture = capture.clone();
        let stream = futures_util::stream::try_unfold(
            (body.into_data_stream(), capture),
            |(mut body, capture)| async move {
                use futures_util::StreamExt;
                match body.next().await {
                    Some(Ok(bytes)) => {
                        if let Err(error) = capture.append_request_chunk(&bytes) {
                            tracing::warn!(%error, "failed to capture incoming request body");
                        }
                        Ok(Some((bytes, (body, capture))))
                    }
                    Some(Err(error)) => Err(error),
                    None => {
                        capture.request_body_complete();
                        Ok(None)
                    }
                }
            },
        );
        request = Request::from_parts(parts, Body::from_stream(stream));
    }
    let result = read_request_inner(state, request, capture.clone()).await;
    if let (Err(error), Some(capture)) = (&result, capture) {
        let response = error.response("");
        capture.response_metadata(response.status().as_u16(), response.headers());
        if let Ok(bytes) = to_bytes(response.into_body(), usize::MAX).await {
            if let Err(error) = capture.append_response_chunk(&bytes) {
                tracing::warn!(%error, "failed to capture response");
            }
        }
        if let Err(error) = state.logger.finish(&capture).await {
            tracing::warn!(%error, "failed to finish request capture");
        }
    }
    result
}

async fn read_request_inner(
    state: &Arc<PublicState>,
    mut request: Request<Body>,
    request_capture: Option<Arc<RequestCapture>>,
) -> Result<PublicRequest, PublicRequestError> {
    let home = match &state.home {
        Some(runtime) => Some(runtime.current().ok_or_else(|| PublicRequestError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: "home control center unavailable".into(),
            authentication: false,
        })?),
        None => None,
    };
    let authority = state
        .coordinator
        .execution_authority(home.as_ref())
        .map_err(|error| PublicRequestError {
            status: error.status,
            message: error.message.to_string(),
            authentication: false,
        })?;
    let max_bytes = request_body_limit(state, &request);
    let identity = if home.is_some() {
        AccessIdentity {
            principal: authentication_candidates(request.headers(), request.uri().query())
                .into_iter()
                .next()
                .and_then(|(key, _)| String::from_utf8(key).ok().map(Arc::from))
                .unwrap_or_default(),
            ..Default::default()
        }
    } else {
        authenticate(state, &mut request, max_bytes).await?
    };
    let (parts, body) = request.into_parts();
    let inbound_query: Vec<(String, String)> =
        url::form_urlencoded::parse(parts.uri.query().unwrap_or("").as_bytes())
            .into_owned()
            .collect();
    let raw = to_bytes(
        body,
        if max_bytes == 0 {
            usize::MAX
        } else {
            max_bytes
        },
    )
    .await
    .map_err(|error| {
        let too_large = crate::runtime::http::body_limit::is_too_large(&error);
        PublicRequestError {
            status: if too_large {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            },
            message: if too_large {
                "http: request body too large".into()
            } else {
                error.to_string()
            },
            authentication: false,
        }
    })?;
    let encoding = parts
        .headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim();
    let images_off = state.config.read().unwrap_or_else(|e| e.into_inner()).value["disable-image-generation"]
        == "all"
        && parts.uri.path().starts_with("/v1/images/");
    let decoded = if images_off
        || !handler_decodes_body(&parts.method, parts.uri.path(), &parts.headers)
        || encoding.is_empty()
        || encoding.eq_ignore_ascii_case("identity")
    {
        None
    } else {
        match decode_body(&raw, encoding, max_bytes) {
            Ok(value) => Some(Bytes::from(value)),
            Err(RequestBodyError::TooLarge) => {
                return Err(PublicRequestError {
                    status: StatusCode::PAYLOAD_TOO_LARGE,
                    message: "http: request body too large".into(),
                    authentication: false,
                });
            }
            Err(_) if serde_json::from_slice::<Value>(&raw).is_ok() => None,
            Err(error) => {
                return Err(PublicRequestError {
                    status: StatusCode::BAD_REQUEST,
                    message: error.to_string(),
                    authentication: false,
                });
            }
        }
    };
    let scope = ScopeSnapshot::default();
    let request_id = parts
        .extensions
        .get::<crate::logging::RequestId>()
        .map_or_else(Uuid::now_v7, |id| id.0);
    let principal = (!identity.principal.is_empty()).then_some(identity.principal.as_ref());
    let home_headers = home
        .as_ref()
        .map(|_| home_dispatch_headers(&parts.headers, &inbound_query));
    let caller_scope = if let Some(headers) = &home_headers {
        let query_credential_added = ["authorization", "x-goog-api-key", "x-api-key"]
            .into_iter()
            .all(|name| parts.headers.get(name).is_none_or(|value| value.is_empty()))
            && home_query_credential(&inbound_query).is_some();
        let mut caller_headers = headers.clone();
        for name in ["authorization", "x-goog-api-key", "x-api-key"] {
            if let Some(value) = parts
                .headers
                .get(name)
                .and_then(|value| value.to_str().ok())
            {
                caller_headers.insert(name.to_owned(), value.trim().to_owned());
            }
        }
        if query_credential_added && let Some(value) = headers.get("x-goog-api-key") {
            caller_headers.insert("x-goog-api-key".into(), value.clone());
        }
        crate::core::coordinator::home_caller_scope(&caller_headers).unwrap_or_default()
    } else {
        principal
            .map(salted_caller_scope)
            .map(Arc::from)
            .unwrap_or_default()
    };
    let client_key_hash = principal.map(|key| Sha256::digest(key.as_bytes()).into());
    let direct = parts
        .extensions
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|address| address.0.ip());
    let trusted = parts.extensions.get::<TrustedProxies>();
    let client_metadata = ClientRequestMetadata {
        endpoint: Arc::from(format!(
            "{} {}",
            parts.method,
            parts
                .extensions
                .get::<axum::extract::MatchedPath>()
                .map_or(parts.uri.path(), |path| path.as_str()),
        )),
        client_ip: direct
            .map(|address| Arc::from(address.to_string()))
            .unwrap_or_default(),
        resolved_client_ip: resolve_client_ip(
            direct,
            &parts.headers,
            trusted.map_or(&[], |proxies| proxies.0.as_ref()),
        )
        .map(|address| Arc::from(address.as_ref()))
        .unwrap_or_default(),
        x_forwarded_for: Arc::from(
            parts
                .headers
                .get_all("x-forwarded-for")
                .iter()
                .filter_map(|value| value.to_str().ok())
                .collect::<Vec<_>>()
                .join(", ")
                .trim(),
        ),
        user_agent: parts
            .headers
            .get(header::USER_AGENT)
            .and_then(|value| value.to_str().ok())
            .map(|value| Arc::from(value.trim()))
            .unwrap_or_default(),
        ..Default::default()
    };
    let body = decoded.clone().unwrap_or_else(|| raw.clone());
    let mut headers = parts.headers.clone();
    for name in [
        "authorization",
        "cookie",
        "proxy-authorization",
        "x-api-key",
        "x-goog-api-key",
    ] {
        headers.remove(name);
    }
    if decoded.is_some() {
        headers.remove(header::CONTENT_ENCODING);
        headers.remove(header::CONTENT_LENGTH);
    }
    let query = inbound_query
        .iter()
        .filter(|(name, _)| name != "key" && name != "auth_token")
        .cloned()
        .collect();
    Ok(PublicRequest {
        body: body.clone(),
        original_body: body,
        headers,
        method: parts.method,
        path: Arc::from(parts.uri.path()),
        query,
        request_id,
        access: identity,
        client_metadata,
        scope,
        caller_scope,
        client_key_hash,
        request_capture,
        http_log: parts.extensions.get::<Arc<RequestLogState>>().cloned(),
        home,
        authority,
        inbound_headers: parts.headers,
        inbound_query,
        home_headers,
    })
}

fn home_query_credential(query: &[(String, String)]) -> Option<&str> {
    ["key", "auth_token"].into_iter().find_map(|name| {
        query
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.trim())
            .filter(|value| !value.is_empty())
    })
}

fn home_dispatch_headers(
    inbound: &HeaderMap,
    query: &[(String, String)],
) -> BTreeMap<String, String> {
    let mut headers: BTreeMap<String, String> = inbound
        .keys()
        .map(|name| {
            (
                name.to_string(),
                inbound
                    .get_all(name)
                    .iter()
                    .filter_map(|value| value.to_str().ok())
                    .map(str::trim)
                    .collect::<Vec<_>>()
                    .join(", "),
            )
        })
        .collect();
    if ["authorization", "x-goog-api-key", "x-api-key"]
        .into_iter()
        .all(|name| inbound.get(name).is_none_or(|value| value.is_empty()))
    {
        if let Some(key) = home_query_credential(query) {
            headers.insert("x-goog-api-key".into(), key.to_owned());
        }
    }
    headers
}
pub(crate) async fn authenticate_websocket(
    state: &PublicState,
    request: &mut Request<Body>,
) -> Result<(), PublicRequestError> {
    let max_bytes = request_body_limit(state, request);
    authenticate(state, request, max_bytes).await.map(|_| ())
}

fn request_body_limit(state: &PublicState, request: &Request<Body>) -> usize {
    request
        .extensions()
        .get::<crate::runtime::http::body_limit::RequestBodyLimit>()
        .map(|limit| limit.0)
        .unwrap_or_else(|| {
            state.config.read().unwrap_or_else(|e| e.into_inner()).value["max-request-body-bytes"]
                .as_u64()
                .and_then(|v| usize::try_from(v).ok())
                .unwrap_or(0)
        })
}

static AUTH_DECODE_SLOTS: std::sync::LazyLock<Arc<tokio::sync::Semaphore>> =
    std::sync::LazyLock::new(|| Arc::new(tokio::sync::Semaphore::new(2)));

async fn authenticate(
    state: &PublicState,
    request: &mut Request<Body>,
    max_bytes: usize,
) -> Result<AccessIdentity, PublicRequestError> {
    let config = state
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let plugins = Arc::clone(&state.plugins.read().unwrap_or_else(|e| e.into_inner()));
    let mut providers: Vec<_> = plugins
        .iter()
        .filter(|plugin| plugin.is_active() && plugin.frontend_auth_identifier.is_some())
        .collect();
    providers.sort_by(|a, b| {
        b.priority
            .cmp(&a.priority)
            .then_with(|| a.native.id().cmp(b.native.id()))
    });
    let candidates = authentication_candidates(request.headers(), request.uri().query());
    let configured_keys = config.value["api-keys"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|key| !key.is_empty());
    let native_candidate = candidates.iter().find(|(secret, _)| {
        configured_keys
            .clone()
            .any(|key| key.as_bytes() == secret.as_slice())
    });
    let exclusive = providers.iter().position(|plugin| {
        plugin.registration.capabilities["frontend_auth_provider_exclusive"] == true
    });
    if exclusive.is_none()
        && let Some((secret, source)) = native_candidate
    {
        return Ok(AccessIdentity {
            principal: Arc::from(std::str::from_utf8(secret).expect("matched UTF-8 config key")),
            provider: Arc::from("config-inline"),
            is_native_key: true,
            metadata: BTreeMap::from([("source".into(), (*source).into())]),
        });
    }
    let headers =
        (!request.headers().is_empty()).then(|| crate::logging::header_values(request.headers()));
    let mut query_json = Map::new();
    for (name, value) in url::form_urlencoded::parse(request.uri().query().unwrap_or("").as_bytes())
    {
        query_json
            .entry(name.into_owned())
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .unwrap()
            .push(Value::from(value.as_ref()));
    }
    let mut raw = None;
    let frontend_auth = !providers.is_empty();
    for (index, plugin) in providers.into_iter().enumerate() {
        if exclusive.is_some_and(|selected| selected != index) {
            continue;
        }
        let omit_body = plugin.registration.schema_version >= 7
            && [
                "frontend_auth_provider_omit_body",
                "frontend_auth_omit_body",
            ]
            .iter()
            .any(|flag| plugin.registration.capabilities[*flag] == true);
        let mut decoded = None;
        let mut permit = None;
        if !omit_body {
            if raw.is_none() {
                let body = std::mem::replace(request.body_mut(), Body::empty());
                let bytes = to_bytes(
                    body,
                    if max_bytes == 0 {
                        usize::MAX
                    } else {
                        max_bytes
                    },
                )
                .await
                .map_err(|error| {
                    let too_large = crate::runtime::http::body_limit::is_too_large(&error);
                    PublicRequestError {
                        status: if too_large {
                            StatusCode::PAYLOAD_TOO_LARGE
                        } else {
                            StatusCode::INTERNAL_SERVER_ERROR
                        },
                        message: if too_large {
                            "http: request body too large"
                        } else {
                            "failed to read plugin auth request body"
                        }
                        .into(),
                        authentication: true,
                    }
                })?;
                *request.body_mut() = Body::from(bytes.clone());
                raw = Some(bytes);
            }
            let encoding = request
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .trim();
            let images_off = config.value["disable-image-generation"] == "all"
                && request.uri().path().starts_with("/v1/images/");
            if !encoding.is_empty()
                && !encoding.eq_ignore_ascii_case("identity")
                && encoding.split(',').count() <= 2
                && !images_off
                && handler_decodes_body(request.method(), request.uri().path(), request.headers())
            {
                permit = Some(AUTH_DECODE_SLOTS.clone().acquire_owned().await.unwrap());
                let limit = crate::http::body::auth_body_limit(max_bytes, request.uri().path());
                match decode_auth_body(raw.as_deref().unwrap(), encoding, limit) {
                    Ok(body) => decoded = Some(body),
                    Err(RequestBodyError::TooLarge) => {
                        return Err(PublicRequestError {
                            status: StatusCode::PAYLOAD_TOO_LARGE,
                            message: "http: request body too large".into(),
                            authentication: true,
                        });
                    }
                    Err(_) => {
                        permit.take();
                    }
                }
            }
        }
        let auth_request = json!({
            "Method":request.method().as_str(), "Path":request.uri().path(),
            "Headers":headers, "Query":(!query_json.is_empty()).then_some(&query_json),
            "Body":if omit_body { None } else { raw.as_ref().filter(|body| !body.is_empty()).map(|body| STANDARD.encode(body)) },
            "DecodedBody":decoded.as_ref().map(|body| STANDARD.encode(body)),
        });
        let cancel = CancellationToken::new();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let auth_cancel = cancel.clone();
        let response = if let Some(permit) = permit {
            let plugin = Arc::clone(plugin);
            // The detached task retains the decode slot until the native call actually returns.
            tokio::spawn(async move {
                let _permit = permit;
                plugin
                    .invoke(auth_cancel, "frontend_auth.authenticate", auth_request)
                    .await
            })
            .await
            .ok()
            .and_then(Result::ok)
        } else {
            plugin
                .invoke(auth_cancel, "frontend_auth.authenticate", auth_request)
                .await
                .ok()
        };
        let Some(response) = response else { continue };
        if response["Authenticated"].as_bool() == Some(true) {
            let Some(provider) = PluginAdapter::frontend_auth_identifier(
                &plugin.native,
                &plugin.registration,
                cancel,
            )
            .await
            else {
                continue;
            };
            return Ok(AccessIdentity {
                principal: response["Principal"]
                    .as_str()
                    .map(Arc::from)
                    .unwrap_or_default(),
                provider,
                is_native_key: false,
                metadata: response
                    .get("Metadata")
                    .filter(|value| !value.is_null())
                    .and_then(|value| serde_json::from_value(value.clone()).ok())
                    .unwrap_or_default(),
            });
        }
        let status = response["DenyStatusCode"]
            .as_u64()
            .and_then(|value| u16::try_from(value).ok())
            .and_then(|value| StatusCode::from_u16(value).ok());
        let message = response["DenyMessage"].as_str().unwrap_or("").trim();
        if !message.is_empty()
            || response["DenyStatusCode"]
                .as_i64()
                .is_some_and(|status| status > 0)
        {
            let status = status.unwrap_or(StatusCode::FORBIDDEN);
            return Err(PublicRequestError {
                status,
                message: if message.is_empty() {
                    status.canonical_reason().unwrap_or("Access denied")
                } else {
                    message
                }
                .into(),
                authentication: true,
            });
        }
    }
    if configured_keys.clone().next().is_some() || frontend_auth {
        return Err(PublicRequestError {
            status: StatusCode::UNAUTHORIZED,
            message: if candidates.is_empty()
                || exclusive.is_some()
                || configured_keys.clone().next().is_none()
            {
                "Missing API key"
            } else {
                "Invalid API key"
            }
            .into(),
            authentication: true,
        });
    }
    Ok(AccessIdentity::default())
}
