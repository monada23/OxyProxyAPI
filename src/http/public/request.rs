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
        body::{RequestBodyError, decode_body},
        common::{TrustedProxies, authentication_candidates, json_response, resolve_client_ip},
    },
    logging::{RequestCapture, RequestInfo},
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
    pub(crate) home: Option<Arc<HomeClient>>,
    pub(crate) authority: crate::core::coordinator::ExecutionAuthority,
    inbound_headers: HeaderMap,
    inbound_query: Vec<(String, String)>,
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
            trace_id: self
                .inbound_headers
                .get("x-cpa-trace-id")
                .and_then(|v| v.to_str().ok())
                .filter(|v| !v.is_empty())
                .map(Arc::from)
                .unwrap_or_else(|| Arc::from(self.request_id.to_string())),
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
        let mut metadata = BTreeMap::new();
        if self.home.is_some() {
            let mut headers: BTreeMap<String, String> = self
                .inbound_headers
                .keys()
                .map(|name| {
                    (
                        name.to_string(),
                        self.inbound_headers
                            .get_all(name)
                            .iter()
                            .filter_map(|value| value.to_str().ok())
                            .map(str::trim)
                            .collect::<Vec<_>>()
                            .join(", "),
                    )
                })
                .collect();
            if !["authorization", "x-api-key", "x-goog-api-key"]
                .iter()
                .any(|name| headers.contains_key(*name))
            {
                if let Some((_, key)) = self
                    .inbound_query
                    .iter()
                    .find(|(name, _)| name == "key")
                    .or_else(|| {
                        self.inbound_query
                            .iter()
                            .find(|(name, _)| name == "auth_token")
                    })
                {
                    headers.insert("authorization".into(), format!("Bearer {key}"));
                }
            }
            metadata.insert("home_dispatch_headers".into(), json!(headers));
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
            source_format: source_format.into(),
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

pub async fn read_request(
    state: &Arc<PublicState>,
    request: Request<Body>,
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
    let (parts, body) = request.into_parts();
    let inbound_query: Vec<(String, String)> =
        url::form_urlencoded::parse(parts.uri.query().unwrap_or("").as_bytes())
            .into_owned()
            .collect();
    let max_bytes = parts
        .extensions
        .get::<crate::runtime::http::body_limit::RequestBodyLimit>()
        .map(|limit| limit.0)
        .unwrap_or_else(|| {
            state.config.read().unwrap_or_else(|e| e.into_inner()).value["max-request-body-bytes"]
                .as_u64()
                .and_then(|v| usize::try_from(v).ok())
                .unwrap_or(0)
        });
    let plugins = Arc::clone(&state.plugins.read().unwrap_or_else(|e| e.into_inner()));
    let frontend_auth = plugins.iter().any(|plugin| {
        plugin.is_active()
            && plugin
                .registration
                .capabilities
                .get("frontend_auth_provider")
                .and_then(Value::as_bool)
                == Some(true)
    });
    let identity = if home.is_some() {
        Some(AccessIdentity {
            principal: authentication_candidates(&parts.headers, parts.uri.query())
                .into_iter()
                .next()
                .map(|(key, _)| Arc::from(key))
                .unwrap_or_default(),
            ..Default::default()
        })
    } else if !frontend_auth {
        Some(
            authenticate(
                state,
                &plugins,
                frontend_auth,
                &parts.method,
                parts.uri.path(),
                &parts.headers,
                &inbound_query,
                &[],
                None,
            )
            .await?,
        )
    } else {
        None
    };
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
    let raw_protocol = parts.uri.path().starts_with("/v1beta/");
    let decoded =
        if raw_protocol || encoding.is_empty() || encoding.eq_ignore_ascii_case("identity") {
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
    let identity = match identity {
        Some(identity) => identity,
        None => {
            authenticate(
                state,
                &plugins,
                frontend_auth,
                &parts.method,
                parts.uri.path(),
                &parts.headers,
                &inbound_query,
                &raw,
                decoded.as_deref(),
            )
            .await?
        }
    };
    let scope = ScopeSnapshot::default();
    let request_id = Uuid::new_v4();
    let principal = (!identity.principal.is_empty()).then_some(identity.principal.as_ref());
    let caller_scope = principal
        .map(salted_caller_scope)
        .map(Arc::from)
        .unwrap_or_default();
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
        .map(|address| Arc::from(address.to_string()))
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
    let request_capture = state
        .logger
        .begin(RequestInfo::new(
            parts.uri.to_string(),
            parts.method.to_string(),
            parts.headers.clone(),
            request_id.to_string(),
        ))
        .ok()
        .flatten();
    if let Some(capture) = &request_capture {
        if let Err(error) = capture.append_request_chunk(&body) {
            tracing::warn!(%error,"failed to capture incoming request body");
        }
        capture.request_body_complete();
    }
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
        home,
        authority,
        inbound_headers: parts.headers,
        inbound_query,
    })
}
async fn authenticate(
    state: &PublicState,
    plugins: &[Arc<PluginAdapter>],
    frontend_auth: bool,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    query: &[(String, String)],
    raw: &[u8],
    decoded: Option<&[u8]>,
) -> Result<AccessIdentity, PublicRequestError> {
    let query_string = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(query.iter().map(|(k, v)| (k, v)))
        .finish();
    let candidates = authentication_candidates(headers, Some(&query_string));
    let config = state
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let configured_keys = config.value["api-keys"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty());
    for (secret, _) in &candidates {
        if configured_keys.clone().any(|key| key == secret) {
            return Ok(AccessIdentity {
                principal: Arc::from(secret.as_str()),
                provider: Arc::from("config-inline"),
                is_native_key: true,
            });
        }
    }
    if frontend_auth
        && let Some(identity) =
            authenticate_plugins(plugins, method, path, headers, query, raw, decoded).await?
    {
        return Ok(identity);
    }
    if configured_keys.clone().next().is_some() || frontend_auth {
        return Err(PublicRequestError {
            status: StatusCode::UNAUTHORIZED,
            message: if candidates.is_empty() {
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
async fn authenticate_plugins(
    plugins: &[Arc<PluginAdapter>],
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    query: &[(String, String)],
    raw: &[u8],
    decoded: Option<&[u8]>,
) -> Result<Option<AccessIdentity>, PublicRequestError> {
    if !plugins.iter().any(|plugin| {
        plugin.is_active()
            && plugin
                .registration
                .capabilities
                .get("frontend_auth_provider")
                .and_then(Value::as_bool)
                == Some(true)
    }) {
        return Ok(None);
    }
    let headers_json: Map<String, Value> = headers
        .keys()
        .map(|name| {
            (
                name.to_string(),
                Value::Array(
                    headers
                        .get_all(name)
                        .iter()
                        .filter_map(|v| v.to_str().ok())
                        .map(Value::from)
                        .collect(),
                ),
            )
        })
        .collect();
    let mut query_json = Map::new();
    for (name, value) in query {
        query_json
            .entry(name.clone())
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .unwrap()
            .push(Value::from(value.as_str()));
    }
    let request = json!({"Method":method.as_str(),"Path":path,"Headers":headers_json,"Query":query_json,"Body":(!raw.is_empty()).then(||STANDARD.encode(raw)),"DecodedBody":decoded.map(|body|STANDARD.encode(body))});
    for plugin in plugins {
        if !plugin.is_active()
            || plugin
                .registration
                .capabilities
                .get("frontend_auth_provider")
                .and_then(Value::as_bool)
                != Some(true)
        {
            continue;
        }
        let cancel = CancellationToken::new();
        let Ok(Value::String(provider)) = plugin
            .invoke(cancel.clone(), "frontend_auth.identifier", json!({}))
            .await
        else {
            continue;
        };
        if provider.trim().is_empty() {
            continue;
        }
        let Ok(response) = plugin
            .invoke(cancel, "frontend_auth.authenticate", request.clone())
            .await
        else {
            continue;
        };
        if response["Authenticated"].as_bool() == Some(true) {
            return Ok(Some(AccessIdentity {
                principal: response["Principal"]
                    .as_str()
                    .map(Arc::from)
                    .unwrap_or_default(),
                is_native_key: provider.trim().eq_ignore_ascii_case("config-inline")
                    || provider.trim().eq_ignore_ascii_case("config-api-key"),
                provider: Arc::from(provider),
            }));
        }
        let status = response["DenyStatusCode"]
            .as_u64()
            .and_then(|v| u16::try_from(v).ok())
            .and_then(|v| StatusCode::from_u16(v).ok());
        let message = response["DenyMessage"].as_str().unwrap_or("").trim();
        if !message.is_empty() || status.is_some_and(|s| s.as_u16() >= 400) {
            return Err(PublicRequestError {
                status: status
                    .filter(|s| s.as_u16() >= 400)
                    .unwrap_or(StatusCode::UNAUTHORIZED),
                message: if message.is_empty() {
                    "Request denied"
                } else {
                    message
                }
                .into(),
                authentication: true,
            });
        }
    }
    Ok(None)
}
