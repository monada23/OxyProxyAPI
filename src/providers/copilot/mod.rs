// Native Copilot executor; ported from CLIProxyAPI, MIT, revision 1c0d1cd5.
mod auto;
mod capture;
pub mod catalog;
mod fusion;
mod prepare;
mod replay;
mod response;
mod state;
mod tokens;
mod wire;
use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedExecution,
        PreparedRequest, RequestContext,
    },
    registry::catalog::Catalogs,
    runtime::{RuntimeError, credentials::Credentials},
    transport::{ConnectionPool, ProxyConfig, Transport, TransportProfile, TransportResponse},
};
use axum::body::Body;
use bytes::Bytes;
pub use catalog::{Catalog, Route};
use catalog::{array, text};
use http::{HeaderMap, Method, StatusCode};
use serde_json::{Value, json};
pub use state::Turn;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct PreparedState {
    pub route: Route,
    pub response_format: Arc<str>,
    pub requested_model: Arc<str>,
    pub turn: Turn,
    pub input: state::Input,
    pub fusion_input: Value,
    pub responses_input: Value,
    pub original_request: ExecutionRequest,
    pub replay: replay::Capture,
    pub plan: Option<Arc<auto::Plan>>,
    pub credential: Arc<CredentialSnapshot>,
}
pub struct ContinuationState {
    turns: Arc<state::Turns>,
    auto: Arc<auto::Router>,
}
impl Default for ContinuationState {
    fn default() -> Self {
        let turns = Arc::new(state::Turns::default());
        Self {
            turns: turns.clone(),
            auto: Arc::new(auto::Router::new(turns)),
        }
    }
}
pub struct CopilotProvider {
    transport: Arc<Transport>,
    credentials: Option<Arc<Credentials>>,
    config: Arc<Value>,
    catalogs: Arc<Catalogs>,
    home: Option<Arc<crate::home::HomeClient>>,
    directories: Mutex<HashMap<Arc<str>, (String, Arc<Catalog>)>>,
    turns: Arc<state::Turns>,
    auto: Arc<auto::Router>,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    #[cfg(test)]
    http_mock: Option<
        Arc<dyn Fn(&PreparedRequest) -> Result<TransportResponse, ExecutionError> + Send + Sync>,
    >,
}
impl CopilotProvider {
    pub fn new(
        transport: Arc<Transport>,
        credentials: Option<Arc<Credentials>>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<crate::home::HomeClient>>,
    ) -> Self {
        Self::new_with_continuation_state(
            transport,
            credentials,
            config,
            catalogs,
            home,
            Arc::default(),
        )
    }
    pub fn new_with_continuation_state(
        transport: Arc<Transport>,
        credentials: Option<Arc<Credentials>>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<crate::home::HomeClient>>,
        continuation: Arc<ContinuationState>,
    ) -> Self {
        Self {
            transport,
            credentials,
            config,
            catalogs,
            home,
            directories: Mutex::new(HashMap::new()),
            turns: continuation.turns.clone(),
            auto: continuation.auto.clone(),
            clock: Arc::new(|| chrono::Utc::now().timestamp()),
            #[cfg(test)]
            http_mock: None,
        }
    }
    pub fn with_clock(mut self, clock: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        self.clock = clock;
        self
    }
    pub fn install_catalog(&self, credential: &CredentialSnapshot, catalog: Catalog) {
        self.directories
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                credential.id.clone(),
                (
                    format!(
                        "{}\0{}",
                        credential.registration_epoch,
                        attribute(credential, "base_url")
                    ),
                    Arc::new(catalog),
                ),
            );
    }
    pub async fn discover_catalog(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Arc<Catalog>, ExecutionError> {
        if self.home.is_some() {
            return self.account_catalog(&credential, "");
        }
        let base = attribute(&credential, "base_url");
        if !wire::trusted_api(base) {
            return Err(failure(
                StatusCode::UNAUTHORIZED,
                "copilot: untrusted models endpoint",
            ));
        }
        let (response, _) = self
            .json_request(
                &credential,
                Method::GET,
                &format!("{}/models", base.trim_end_matches('/')),
                None,
                HeaderMap::new(),
                &cancel,
            )
            .await?;
        let mut catalog = Catalog::parse(&response, (self.clock)())?;
        if let Ok((meta, _)) = self
            .json_request(
                &credential,
                Method::GET,
                &format!("{}/meta", base.trim_end_matches('/')),
                None,
                HeaderMap::new(),
                &cancel,
            )
            .await
        {
            let auto = &meta["auto"];
            if auto["enabled"] != false {
                for tier in array(&auto["tiers"]) {
                    if tier["enabled"] == false
                        || tier["status"]["enabled"] == false
                        || !matches!(text(&tier["status"]["state"]), "" | "enabled")
                    {
                        continue;
                    }
                    if tier["enabled"].is_boolean()
                        || tier["status"]["enabled"].is_boolean()
                        || tier["status"]["state"] == "enabled"
                    {
                        catalog.tiers.push(text(&tier["id"]).to_owned());
                    }
                }
            }
            catalog.auto_expires_at = catalog.expires_at;
            if !catalog.tiers.is_empty() && !attribute(&credential, "refresh_token").is_empty() {
                if let Ok((user, _)) = self
                    .json_request_with_bearer(
                        &credential,
                        Method::GET,
                        "https://api.github.com/copilot_internal/user",
                        None,
                        HeaderMap::new(),
                        attribute(&credential, "refresh_token"),
                        &cancel,
                    )
                    .await
                {
                    catalog.account_plan = match text(&user["copilot_plan"]) {
                        "individual" => "pro",
                        "individual_pro" => "pro_plus",
                        "individual_max" => "max",
                        other => other,
                    }
                    .to_owned();
                }
            }
        } else if let Ok(previous) = self.account_catalog(&credential, "") {
            if (self.clock)() < previous.auto_expires_at {
                catalog.tiers = previous.tiers.clone();
                catalog.account_plan = previous.account_plan.clone();
                catalog.auto_expires_at = previous.auto_expires_at;
            }
        }
        self.install_catalog(&credential, catalog.clone());
        Ok(Arc::new(catalog))
    }
    fn account_catalog(
        &self,
        credential: &CredentialSnapshot,
        model: &str,
    ) -> Result<Arc<Catalog>, ExecutionError> {
        let now = (self.clock)();
        if self.home.is_some() {
            if let Some(snapshot) = credential.metadata.get("copilot_catalog") {
                let expires = auto::expiry(&snapshot["expires_at"]).unwrap_or(0);
                if snapshot["auth_id"] != credential.id.as_ref()
                    || text(&snapshot["base_url"])
                        != attribute(credential, "base_url").trim_end_matches('/')
                    || expires <= now
                {
                    return Err(failure(
                        StatusCode::NOT_FOUND,
                        "copilot: expired model route",
                    ));
                }
                let fusion = &snapshot["fusion"];
                let aliases = fusion["aliases"]
                    .as_object()
                    .map(|aliases| {
                        aliases
                            .iter()
                            .map(|(tier, names)| {
                                (
                                    tier.clone(),
                                    array(names)
                                        .iter()
                                        .filter_map(Value::as_str)
                                        .map(str::to_owned)
                                        .collect(),
                                )
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let catalog = Catalog {
                    models: array(&snapshot["models"]).to_vec(),
                    expires_at: expires,
                    tiers: array(&fusion["tiers"])
                        .iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect(),
                    account_plan: text(&fusion["account_plan"]).into(),
                    auto_expires_at: auto::expiry(&fusion["expires_at"]).unwrap_or(0),
                    aliases,
                };
                if !model.is_empty()
                    && !catalog::tier(model).is_empty()
                    && !catalog.has_tier(catalog::tier(model), now)
                {
                    return Err(failure(
                        StatusCode::NOT_FOUND,
                        "copilot: Fusion tier is unavailable for this account",
                    ));
                }
                return Ok(Arc::new(catalog));
            }
            return Ok(Arc::new(Catalog {
                models: Vec::new(),
                expires_at: now + 7200,
                tiers: Vec::new(),
                account_plan: String::new(),
                auto_expires_at: 0,
                aliases: BTreeMap::new(),
            }));
        }
        if let Some((key, catalog)) = self
            .directories
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&credential.id)
        {
            if key
                == &format!(
                    "{}\0{}",
                    credential.registration_epoch,
                    attribute(credential, "base_url")
                )
                && catalog.active(now)
            {
                return Ok(catalog.clone());
            }
        }
        if let Some(raw) = credential.metadata.get("copilot_catalog") {
            let catalog: Catalog = serde_json::from_value(raw.clone()).map_err(|_| {
                failure(
                    StatusCode::NOT_FOUND,
                    "copilot: invalid account model directory",
                )
            })?;
            if catalog.active(now) {
                return Ok(Arc::new(catalog));
            }
        }
        Err(failure(
            StatusCode::NOT_FOUND,
            "copilot: no supported endpoint for this model and account",
        ))
    }
    pub fn request_to_format<'a>(&self, request: &'a ExecutionRequest) -> &'a str {
        request
            .metadata
            .get("copilot.route")
            .and_then(|r| r.get("format"))
            .and_then(Value::as_str)
            .unwrap_or_default()
    }
    pub async fn plan_request_route(
        &self,
        request: &mut ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<(), ExecutionError> {
        check_cancel(&cancel)?;
        let model = crate::translate::common::thinking::parse_suffix(&request.model)
            .model
            .to_owned();
        let tier = catalog::tier(&model);
        let route = if tier.is_empty() {
            self.resolve_route(&credential, &model)?
        } else {
            if request.path.ends_with("/compact") {
                return Err(failure(
                    StatusCode::BAD_REQUEST,
                    "copilot: unsupported Fusion request protocol",
                ));
            }
            self.plan_auto(request, credential.clone(), &context, tier, &cancel, false)
                .await?
        };
        request.metadata.insert(
            "copilot.route".into(),
            serde_json::to_value(route).expect("route serialization"),
        );
        request
            .metadata
            .entry("requested_model".into())
            .or_insert_with(|| json!(context.requested_model));
        Ok(())
    }
    fn resolve_route(
        &self,
        credential: &CredentialSnapshot,
        model: &str,
    ) -> Result<Route, ExecutionError> {
        let native = model.strip_prefix("copilot/").unwrap_or(model);
        let catalog = self.account_catalog(credential, model);
        if self.home.is_some() {
            if let Err(error) = &catalog {
                return Err(failure(error.status, error.message.to_string()));
            }
        }
        if let Ok(catalog) = catalog {
            if let Some(route) = catalog.route(native, &self.catalogs, self.home.is_some()) {
                return Ok(route);
            }
            if self.home.is_none() || !catalog.models.is_empty() {
                return Err(failure(
                    StatusCode::NOT_FOUND,
                    "copilot: no supported endpoint for this model and account",
                ));
            }
        } else if credential.metadata.get("copilot_catalog").is_some()
            || self
                .directories
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&credential.id)
        {
            return Err(failure(
                StatusCode::NOT_FOUND,
                "copilot: expired model route",
            ));
        }
        // The upstream PresetCatalog is only used before the first directory discovery.
        let info = self.catalogs.lookup_in(native, "copilot").ok_or_else(|| {
            failure(
                StatusCode::NOT_FOUND,
                "copilot: no supported endpoint for this model and account",
            )
        })?;
        let mut entry = json!({"id":native});
        if self.home.is_some() && native == "gpt-6-luna-decisions" {
            entry["supported_endpoints"] = json!([catalog::DECISIONS]);
        }
        catalog::resolve(&entry, (*info).clone(), true).ok_or_else(|| {
            failure(
                StatusCode::NOT_FOUND,
                "copilot: no supported endpoint for this model and account",
            )
        })
    }
    pub async fn refresh(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        if let Some(home) = &self.home {
            return home.refresh_credential(credential, &cancel).await;
        }
        if attribute(&credential, "refresh_token").is_empty() {
            return Err(failure(
                StatusCode::UNAUTHORIZED,
                "copilot: missing GitHub credential; sign in again",
            ));
        }
        if let Some(credentials) = &self.credentials {
            return credentials
                .refresh(credential, |current| async move {
                    self.refresh_value(&current, &cancel)
                        .await
                        .map_err(|e| RuntimeError::Invalid(e.to_string()))
                })
                .await
                .map_err(|e| failure(StatusCode::SERVICE_UNAVAILABLE, e.to_string()));
        }
        let update = self.refresh_value(&credential, &cancel).await?;
        let mut updated = (*credential).clone();
        for (key, value) in update.as_object().unwrap() {
            updated.metadata.insert(key.clone(), value.clone());
        }
        Ok(Arc::new(updated))
    }
    async fn refresh_value(
        &self,
        credential: &CredentialSnapshot,
        cancel: &CancellationToken,
    ) -> Result<Value, ExecutionError> {
        let (token, _) = self
            .json_request_with_bearer(
                credential,
                Method::GET,
                "https://api.github.com/copilot_internal/v2/token",
                None,
                HeaderMap::new(),
                attribute(credential, "refresh_token"),
                cancel,
            )
            .await?;
        let expiry = token["expires_at"]
            .as_i64()
            .filter(|t| *t > (self.clock)())
            .ok_or_else(|| failure(StatusCode::BAD_GATEWAY, "copilot: invalid token response"))?;
        if text(&token["token"]).is_empty() {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "copilot: invalid token response",
            ));
        }
        let base = wire::token_api(&token)?;
        if base != attribute(credential, "base_url") {
            self.directories
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&credential.id);
        }
        let expires = chrono::DateTime::from_timestamp(expiry, 0)
            .ok_or_else(|| failure(StatusCode::BAD_GATEWAY, "copilot: invalid token expiry"))?
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let mut update = json!({"access_token":token["token"],"base_url":base,"expired":expires});
        if base != attribute(credential, "base_url")
            && credential.metadata.contains_key("copilot_catalog")
        {
            update["copilot_catalog"] = Value::Null;
        }
        Ok(update)
    }
    pub async fn http_request(
        &self,
        mut request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        authorize(&mut request, &credential)?;
        let response = self.send_request(&request, &credential, &cancel).await?;
        Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: response::cancel_body(response.body, cancel),
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }
    async fn send_request(
        &self,
        request: &PreparedRequest,
        credential: &CredentialSnapshot,
        cancel: &CancellationToken,
    ) -> Result<TransportResponse, ExecutionError> {
        #[cfg(test)]
        if let Some(mock) = &self.http_mock {
            check_cancel(cancel)?;
            return mock(request);
        }
        let outbound = crate::transport::request_from_prepared(
            request,
            TransportProfile::Standard,
            proxy(request, credential),
            ConnectionPool::for_credential(credential),
            Vec::new(),
        );
        tokio::select! {biased;_=cancel.cancelled()=>Err(cancelled()),response=self.transport.send(outbound)=>response.map_err(|e|failure(StatusCode::BAD_GATEWAY,e.to_string()))}
    }
    async fn json_request(
        &self,
        credential: &CredentialSnapshot,
        method: Method,
        url: &str,
        payload: Option<Value>,
        headers: HeaderMap,
        cancel: &CancellationToken,
    ) -> Result<(Value, HeaderMap), ExecutionError> {
        self.json_request_with_bearer(
            credential,
            method,
            url,
            payload,
            headers,
            attribute(credential, "access_token"),
            cancel,
        )
        .await
    }
    async fn json_request_with_bearer(
        &self,
        credential: &CredentialSnapshot,
        method: Method,
        url: &str,
        payload: Option<Value>,
        mut headers: HeaderMap,
        bearer: &str,
        cancel: &CancellationToken,
    ) -> Result<(Value, HeaderMap), ExecutionError> {
        if !headers.contains_key("user-agent") {
            wire::set_header(&mut headers, "user-agent", wire::user_agent())?;
        }
        headers.insert("accept", http::HeaderValue::from_static("application/json"));
        if !bearer.is_empty() {
            wire::set_header(&mut headers, "authorization", &format!("Bearer {bearer}"))?;
        }
        if url.ends_with("/models") || url.ends_with("/meta") {
            headers.insert(
                "editor-version",
                http::HeaderValue::from_static(wire::EDITOR),
            );
            headers.insert(
                "copilot-integration-id",
                http::HeaderValue::from_static("copilot-sdk"),
            );
            headers.insert(
                "x-github-api-version",
                http::HeaderValue::from_static("2026-09-21"),
            );
        }
        let request = PreparedRequest {
            method,
            url: url::Url::parse(url)
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
            headers,
            body: payload
                .map(|p| Bytes::from(serde_json::to_vec(&p).unwrap()))
                .unwrap_or_default(),
            proxy_override: None,
        };
        let response = self.send_request(&request, credential, cancel).await?;
        let status = response.status;
        let headers = response.headers;
        let body = collect(response.body, 8 << 20, cancel).await?;
        if !status.is_success() {
            return Err(upstream_error(status, headers, body));
        }
        let value = serde_json::from_slice(&body)
            .map_err(|_| failure(StatusCode::BAD_GATEWAY, "copilot: invalid upstream JSON"))?;
        Ok((value, headers))
    }
}
pub(crate) fn attribute<'a>(credential: &'a CredentialSnapshot, key: &str) -> &'a str {
    credential
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .or_else(|| credential.attributes.get(key).map(String::as_str))
        .unwrap_or_default()
}
fn authorize(
    request: &mut PreparedRequest,
    credential: &CredentialSnapshot,
) -> Result<(), ExecutionError> {
    let base = attribute(credential, "base_url").trim_end_matches('/');
    let token = attribute(credential, "access_token");
    if token.is_empty() || !wire::trusted_api(base) {
        return Err(failure(
            StatusCode::UNAUTHORIZED,
            "copilot: missing usable credentials",
        ));
    }
    if request.url.origin().ascii_serialization() != base
        || !request.url.username().is_empty()
        || request.url.password().is_some()
    {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "copilot: refusing to send a credential to a different origin",
        ));
    }
    request.headers.remove("host");
    wire::set_header(
        &mut request.headers,
        "authorization",
        &format!("Bearer {token}"),
    )
}
fn proxy(request: &PreparedRequest, credential: &CredentialSnapshot) -> ProxyConfig {
    match request.proxy_override.as_deref() {
        Some("") | Some("none") | Some("direct") => ProxyConfig::Direct,
        Some(value) => ProxyConfig::Explicit(Arc::from(value)),
        None if credential.proxy_url.is_empty() => ProxyConfig::Inherit,
        None if matches!(credential.proxy_url.as_ref(), "none" | "direct") => ProxyConfig::Direct,
        None => ProxyConfig::Explicit(credential.proxy_url.clone()),
    }
}
pub(crate) async fn collect(
    body: Body,
    limit: usize,
    cancel: &CancellationToken,
) -> Result<Bytes, ExecutionError> {
    use futures_util::StreamExt;
    let mut input = body.into_data_stream();
    let mut out = bytes::BytesMut::new();
    while let Some(chunk) = tokio::select! {biased;_=cancel.cancelled()=>return Err(cancelled()),chunk=input.next()=>chunk}
    {
        let chunk = chunk.map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
        if out.len() + chunk.len() > limit {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "copilot: upstream response exceeds buffer limit",
            ));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out.freeze())
}
pub(crate) fn failure(status: StatusCode, message: impl Into<String>) -> ExecutionError {
    let message = message.into();
    ExecutionError {
        status,
        message: message.clone().into(),
        body: Bytes::from(message),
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
    failure(StatusCode::REQUEST_TIMEOUT, "request cancelled")
}
fn check_cancel(cancel: &CancellationToken) -> Result<(), ExecutionError> {
    if cancel.is_cancelled() {
        Err(cancelled())
    } else {
        Ok(())
    }
}
fn upstream_error(status: StatusCode, mut headers: HeaderMap, body: Bytes) -> ExecutionError {
    let retry_after = if status == StatusCode::TOO_MANY_REQUESTS {
        headers
            .get("retry-after")
            .and_then(|h| h.to_str().ok())
            .and_then(|raw| {
                let raw = raw.trim();
                raw.parse::<i64>()
                    .ok()
                    .filter(|seconds| *seconds >= 0)
                    .map(|seconds| {
                        Duration::from_nanos(
                            (seconds as u64)
                                .saturating_mul(1_000_000_000)
                                .min(i64::MAX as u64),
                        )
                    })
                    .or_else(|| {
                        httpdate::parse_http_date(raw).ok().map(|deadline| {
                            deadline
                                .duration_since(SystemTime::now())
                                .unwrap_or_default()
                                .min(Duration::from_nanos(i64::MAX as u64))
                        })
                    })
            })
            .or_else(|| {
                let value: Value = serde_json::from_slice(&body).ok()?;
                let code = value["error"]["code"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                let message = value["error"]["message"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                (code.contains("tpmratelimitexceeded")
                    || (message.contains("tokens per minute")
                        && message.contains("limit")
                        && message.contains("exceeded")))
                .then_some(Duration::from_secs(60))
            })
    } else {
        None
    };
    headers.remove("copilot-session-token");
    ExecutionError {
        status,
        message: format!("copilot: upstream HTTP {}", status.as_u16()).into(),
        body,
        headers,
        retry_after,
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
