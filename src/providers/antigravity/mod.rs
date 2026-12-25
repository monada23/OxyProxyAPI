mod auth;
pub mod catalog;
pub mod codec;
mod compaction;
mod credits;
pub(crate) mod credits_admission;
mod envelope;
mod execute;
mod grounding;
mod persistence;
pub(crate) mod policy;
mod probe;
mod replay;
mod replay_home;
mod replay_index;
mod retry;
mod stream;

use super::gemini::{failure, request_transport};
use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionObservation, ExecutionRequest,
        ExecutionResponse, PreparedExecution, PreparedRequest, RequestContext,
    },
    registry::catalog::Catalogs,
    translate::{
        antigravity,
        common::{
            payload::{self, PayloadInput},
            thinking,
            thinking_pipeline::{self, ThinkingInput},
        },
    },
    transport::{Transport, TransportResponse},
};
use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct PreparedState {
    pub canonical_body: Value,
    pub credential: Arc<CredentialSnapshot>,
    pub aicode: bool,
    pub native_continuation: bool,
    pub request: ExecutionRequest,
    compaction: Option<compaction::State>,
    home_replay: Option<replay_home::Snapshot>,
    local_replay: Option<replay_index::Snapshot>,
}
#[derive(Clone)]
pub struct AntigravityProvider {
    transport: Arc<Transport>,
    credentials: Option<Arc<crate::runtime::credentials::Credentials>>,
    config: Arc<Value>,
    catalogs: Arc<Catalogs>,
    home: Option<Arc<crate::home::HomeClient>>,
    local_kv: Option<crate::plugin::kv::KvService>,
    aicode_tokens: Arc<Mutex<HashMap<String, (Instant, String)>>>,
    projects: Arc<Mutex<HashMap<(Arc<str>, u64), (String, String)>>>,
    replay: Arc<replay::Replay>,
    model_catalogs: Arc<Mutex<catalog::CatalogState>>,
    grounding_urls: Arc<Mutex<HashMap<(String, String), (Instant, String)>>>,
    envelopes: Arc<envelope::Envelopes>,
    credits: Arc<credits::Credits>,
}
impl AntigravityProvider {
    pub fn new(
        transport: Arc<Transport>,
        credentials: Option<Arc<crate::runtime::credentials::Credentials>>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<crate::home::HomeClient>>,
    ) -> Self {
        Self::new_with_signature_cache(
            transport,
            credentials,
            config,
            catalogs,
            home,
            Arc::new(crate::translate::common::signature::SignatureCache::default()),
        )
    }
    pub fn new_with_signature_cache(
        transport: Arc<Transport>,
        credentials: Option<Arc<crate::runtime::credentials::Credentials>>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<crate::home::HomeClient>>,
        signatures: Arc<crate::translate::common::signature::SignatureCache>,
    ) -> Self {
        Self {
            transport,
            credentials,
            config,
            catalogs,
            home,
            local_kv: None,
            aicode_tokens: Arc::new(Mutex::new(HashMap::new())),
            projects: Arc::new(Mutex::new(HashMap::new())),
            replay: Arc::new(replay::Replay::with_signatures(signatures)),
            model_catalogs: Arc::new(Mutex::new(catalog::CatalogState::default())),
            grounding_urls: Arc::new(Mutex::new(HashMap::new())),
            envelopes: Arc::new(envelope::Envelopes::default()),
            credits: Arc::new(credits::Credits::default()),
        }
    }
    pub fn with_local_kv(mut self, store: Arc<crate::runtime::kv::BoltStore>) -> Self {
        self.local_kv = Some(crate::plugin::kv::KvService::Local(store));
        self
    }
    pub fn with_managed_kv(mut self, handle: crate::runtime::kv::KvStoreHandle) -> Self {
        self.local_kv = Some(crate::plugin::kv::KvService::Managed(handle));
        self
    }
    fn require_local_authority(&self) -> Result<(), ExecutionError> {
        if self
            .config
            .pointer("/home/enabled")
            .and_then(Value::as_bool)
            == Some(true)
        {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "Home refresh authority is unavailable",
            ));
        }
        Ok(())
    }
    pub async fn prepare(
        &self,
        mut request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<PreparedExecution, ExecutionError> {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        self.check_tos_pause(&cancel).await?;
        if request.original_payload.is_empty() {
            request.original_payload = request.payload.clone();
        }
        let compaction = compaction::prepare(&mut request)?;
        let source = request.source_format.as_ref();
        let count = request.operation.as_ref() == "count_tokens";
        let model = thinking::parse_suffix(&request.model).model.to_owned();
        let selection = self
            .select_model(
                &credential,
                &model,
                thinking::parse_suffix(&request.model).value.unwrap_or(""),
                &cancel,
            )
            .await?;
        self.check_short_cooldown(
            &credential,
            &selection.id,
            context.antigravity_credits,
            &cancel,
        )
        .await?;
        let model = selection.id.clone();
        let info = self.catalogs.lookup_in(&model, "antigravity");
        let translated = super::gemini::hooks::request(
            source,
            "antigravity",
            &model,
            request.payload.clone(),
            request.stream,
            &context,
            info.as_deref(),
            &cancel,
        )
        .await?;
        let baseline = if request.payload == request.original_payload {
            translated.body.clone()
        } else {
            super::gemini::hooks::request(
                source,
                "antigravity",
                &model,
                request.original_payload.clone(),
                request.stream,
                &context,
                info.as_deref(),
                &cancel,
            )
            .await?
            .body
        };
        let mut body: Value = serde_json::from_slice(&translated.body)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        let original: Value = serde_json::from_slice(&request.payload)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        let continuation = body
            .pointer("/request/continuationToken")
            .or_else(|| body.pointer("/request/continuation_token"))
            .or_else(|| body.get("continuationToken"))
            .and_then(Value::as_str)
            .is_some_and(|s| !s.trim().is_empty());
        if !continuation {
            let summary = super::request_summary::request_summary(
                &body,
                &original,
                if request.original_payload == request.payload {
                    &[]
                } else {
                    &request.original_payload
                },
                source,
                "antigravity",
                info.as_deref(),
            );
            thinking_pipeline::apply(
                &mut body,
                ThinkingInput {
                    model: &request.model,
                    source_format: source,
                    target_format: "antigravity",
                    provider: "antigravity",
                    model_info: info.as_deref(),
                    source: Some(&original),
                    summary,
                    configuration_updates_changed: translated.configuration_updates_changed,
                },
            )
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        }
        // Translation refusal precedes credential grants and discovery.
        let credential = self.access_credential(credential, cancel.clone()).await?;
        let observation = ExecutionObservation::default();
        observation.observe_access_token_fingerprint(&credential);
        let (_, wanted, preprod) =
            auth::aicode::target(&self.config, selection.snapshot.as_deref());
        let aicode_endpoint = auth::aicode::endpoint(&credential, preprod);
        let tier = selection
            .snapshot
            .as_ref()
            .map(|snapshot| snapshot.aicode_user_tier.as_str())
            .filter(|tier| !tier.is_empty())
            .unwrap_or_else(|| meta(&credential, "aicode_user_tier"));
        let tier = if tier.is_empty() {
            meta(&credential, "paid_tier")
        } else {
            tier
        };
        let business = aicode_endpoint.contains("businessaicode");
        let validated = body
            .pointer("/request/toolConfig/functionCallingConfig/mode")
            .and_then(Value::as_str)
            == Some("VALIDATED");
        let high = body
            .pointer("/request/generationConfig/thinkingConfig/thinkingLevel")
            .and_then(Value::as_str)
            .is_some_and(|s| matches!(s, "XHIGH" | "EXTRA_HIGH" | "MAX"));
        let aicode = wanted
            && !count
            && !continuation
            && !validated
            && !high
            && (business || !tier.is_empty() && tier != "free-tier");
        let (project, _) = if aicode {
            (meta(&credential, "project_id").to_owned(), tier.to_owned())
        } else {
            self.project(&credential, wanted, &cancel).await?
        };
        self.envelopes.apply(
            &mut body,
            &credential,
            &context,
            &model,
            &project,
            &selection.model_enum,
        )?;
        let home_replay = if let Some(home) = self.home.as_deref() {
            replay_home::prepare(
                home,
                &mut body,
                &credential,
                &context,
                &model,
                compaction.is_some(),
                &cancel,
            )
            .await
            .ok()
            .flatten()
        } else {
            None
        };
        let local_replay = if compaction.is_some() {
            self.replay
                .scrub_compaction(
                    &mut body,
                    &credential,
                    &model,
                    self.home.as_deref(),
                    &cancel,
                    &context,
                )
                .await?;
            None
        } else {
            self.replay
                .scrub(
                    &mut body,
                    &credential,
                    &model,
                    self.home.as_deref(),
                    &cancel,
                    &context,
                )
                .await?
        };
        self.apply_credits(&mut body, &request, &context)?;
        if selection.max_output_tokens > 0 {
            if !body["request"]["generationConfig"].is_object() {
                body["request"]["generationConfig"] = json!({});
            }
            let current = body["request"]["generationConfig"]["maxOutputTokens"]
                .as_i64()
                .unwrap_or_default();
            if current <= 0 || current > selection.max_output_tokens {
                body["request"]["generationConfig"]["maxOutputTokens"] =
                    json!(selection.max_output_tokens);
            }
        }
        if count {
            for field in ["model", "project", "userAgent", "requestId", "requestType"] {
                body.as_object_mut().unwrap().remove(field);
            }
            body["request"]["model"] = json!(if model.starts_with("models/") {
                model.clone()
            } else {
                format!("models/{model}")
            });
            for field in [
                "safetySettings",
                "safety_settings",
                "toolConfig",
                "tool_config",
                "labels",
                "sessionId",
                "session_id",
                "stream",
            ] {
                body["request"].as_object_mut().unwrap().remove(field);
            }
        }
        if aicode {
            if !tier.is_empty() {
                body["request"]["entitlement"] = json!({"userTier": tier});
            }
            let experience = meta(&credential, "aicode_experience");
            if !experience.is_empty() {
                body["request"]["aicode"] = json!({"experience": experience});
            }
            if business && !project.is_empty() {
                body["request"]["parent"] = json!(format!("projects/{project}"));
            }
        } else {
            codec::v1internal_request(&mut body, count);
        }
        codec::stage_credit_types(&mut body, count);
        let baseline: Value = serde_json::from_slice(&baseline)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        if compaction.is_some() {
            compaction::disable_tools(&mut body);
        }
        self.finalize(
            &mut body,
            &baseline,
            &model,
            &request,
            &credential,
            &context,
        );
        validate(&body)?;
        if compaction.is_some() {
            compaction::validate_tools(&codec::encode(&body))?;
            compaction::validate_initial_continuation(&body)?;
        }
        let canonical = body.clone();
        let upstream_model = body
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or(&model)
            .to_owned();
        let service_tier = body
            .pointer("/request/service_tier")
            .or_else(|| body.pointer("/request/speed"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let bearer = if aicode {
            auth::aicode::check_probe(&credential)?;
            self.aicode_token(&credential, &cancel).await?
        } else {
            token(&credential).to_owned()
        };
        if bearer.is_empty() {
            return Err(failure(StatusCode::UNAUTHORIZED, "missing access token"));
        }
        let (wire, extra) = if aicode {
            codec::aicode_request(&body, business)?
        } else {
            codec::v1internal_request(&mut body, count);
            (body, HeaderMap::new())
        };
        if compaction.is_some() {
            compaction::validate_tools(&codec::encode(&wire))?;
            compaction::validate_initial_continuation(&wire)?;
        }
        let base = if aicode {
            aicode_endpoint
        } else {
            base_url(&credential).into()
        };
        let action = if count {
            "countTokens"
        } else if request.stream {
            "streamGenerateContent"
        } else {
            "generateContent"
        };
        let mut url = url::Url::parse(&format!(
            "{}/{}:{action}",
            base.trim_end_matches('/'),
            if aicode { "v1alpha" } else { "v1internal" }
        ))
        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        if request.stream && !count {
            url.query_pairs_mut().append_pair("alt", "sse");
        }
        let mut headers = auth_headers(&bearer)?;
        headers.extend(extra);
        let user_agent = user_agent(&credential);
        headers.insert(
            http::header::USER_AGENT,
            HeaderValue::from_str(user_agent)
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
        for name in [
            "x-goog-api-client",
            "x-goog-request-params",
            "x-goog-user-project",
            "x-client-data",
        ] {
            if let Some(value) = request.headers.get(name) {
                headers.insert(name, value.clone());
            }
        }
        for (key, value) in &credential.attributes {
            if let Some(key) = key.strip_prefix("header:") {
                let name = http::HeaderName::from_bytes(key.as_bytes())
                    .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
                headers.insert(
                    name,
                    HeaderValue::from_str(value)
                        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                );
            }
        }
        headers.remove("x-cli-proxy-antigravity-project");
        let prepared_request = PreparedRequest {
            method: Method::POST,
            url,
            headers,
            body: codec::encode(&wire),
            proxy_override: request.proxy_override.clone(),
        };
        let state = PreparedState {
            canonical_body: canonical,
            credential,
            aicode,
            native_continuation: matches!(
                request.response_format.as_ref(),
                "gemini" | "antigravity"
            ),
            request: request.clone(),
            home_replay,
            local_replay,
            compaction: compaction.clone(),
        };
        Ok(PreparedExecution {
            translated_payload: prepared_request.body.clone(),
            request: prepared_request,
            upstream_model: upstream_model.into(),
            service_tier: service_tier.into(),
            operation: if count {
                "count_tokens".into()
            } else {
                request.operation.clone()
            },
            source_format: request.response_format,
            target_format: "antigravity".into(),
            stream: compaction
                .as_ref()
                .map_or(request.stream, |state| state.stream)
                && !count,
            original_payload: request.original_payload,
            observation: Some(observation),
            state: Some(crate::providers::PreparedState::Antigravity(Arc::new(
                state,
            ))),
            metadata: BTreeMap::new(),
        })
    }
    fn finalize(
        &self,
        body: &mut Value,
        baseline: &Value,
        model: &str,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        context: &RequestContext,
    ) {
        payload::apply(
            body,
            PayloadInput {
                config: &self.config,
                model,
                requested_model: &context.requested_model,
                source_model_ids: &[request.model.as_ref()],
                protocol: "antigravity",
                source_protocol: &request.source_format,
                target_executor: "antigravity",
                root: "request",
                original: Some(baseline),
                request_path: &request.path,
                headers: &request.headers,
                credential: Some(credential),
                catalogs: &self.catalogs,
                tracked_paths: &[],
            },
        );
    }
    async fn continuation(
        &self,
        prepared: &PreparedExecution,
        state: &PreparedState,
        context: &RequestContext,
        continuation_token: &str,
        cancel: &CancellationToken,
    ) -> Result<PreparedRequest, ExecutionError> {
        let (project, _) = self.project(&state.credential, true, cancel).await?;
        let mut body = codec::continuation_request(&state.canonical_body, continuation_token);
        body["project"] = json!(project);
        codec::v1internal_request(&mut body, false);
        self.finalize(
            &mut body,
            &state.canonical_body,
            &prepared.upstream_model,
            &state.request,
            &state.credential,
            context,
        );
        codec::v1internal_request(&mut body, false);
        validate(&body)?;
        if body
            .pointer("/request/continuationToken")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "antigravity continuation aborted: continuationToken removed by payload configuration",
            ));
        }
        let mut request = prepared.request.clone();
        request.body = codec::encode(&body);
        request.url = url::Url::parse(&format!(
            "{}/v1internal:{}",
            base_url(&state.credential),
            if prepared.stream {
                "streamGenerateContent?alt=sse"
            } else {
                "generateContent"
            }
        ))
        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        request.headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", token(&state.credential)))
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
        Ok(request)
    }
    async fn invalidate_replay(
        &self,
        state: &PreparedState,
        status: StatusCode,
        body: &[u8],
        cancel: &CancellationToken,
    ) {
        if state.compaction.is_some()
            || status != StatusCode::BAD_REQUEST
            || !body
                .windows(b"signature".len())
                .any(|part| part.eq_ignore_ascii_case(b"signature"))
        {
            return;
        }
        if let Some(snapshot) = &state.local_replay {
            self.replay.index.invalidate(snapshot, Instant::now());
        }
        if let (Some(snapshot), Some(home)) = (&state.home_replay, self.home.as_deref())
            && snapshot.invalidate(home, cancel).await.is_err()
        {
            tracing::warn!("Antigravity reasoning replay invalidation failed");
        }
    }
    async fn send(
        &self,
        request: &PreparedRequest,
        credential: &CredentialSnapshot,
        cancel: &CancellationToken,
    ) -> Result<TransportResponse, ExecutionError> {
        let mut wire = request_transport(request, credential, &self.config);
        wire.tls = Some(crate::transport::TlsConfig {
            alpn: Some(Arc::from([])),
            ..Default::default()
        });
        wire.pool = crate::transport::ConnectionPool::Disabled;
        tokio::select! {biased; _ = cancel.cancelled() => Err(cancelled()), response = self.transport.send(wire) => response.map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))}
    }
    pub async fn http_request(
        &self,
        mut request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.check_tos_pause(&cancel).await?;
        let credential = self.access_credential(credential, cancel.clone()).await?;
        request.headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", token(&credential)))
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
        let response = self.send(&request, &credential, &cancel).await?;
        Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: response.body,
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }
}
fn token(credential: &CredentialSnapshot) -> &str {
    meta(credential, "access_token")
}
fn meta<'a>(credential: &'a CredentialSnapshot, key: &str) -> &'a str {
    credential
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .or_else(|| credential.attributes.get(key).map(String::as_str))
        .unwrap_or("")
}
fn base_url(credential: &CredentialSnapshot) -> &str {
    let base = meta(credential, "base_url").trim().trim_end_matches('/');
    if base.is_empty() {
        "https://daily-cloudcode-pa.googleapis.com"
    } else {
        base
    }
}
fn user_agent(credential: &CredentialSnapshot) -> &str {
    let configured = meta(credential, "user_agent").trim();
    if configured.is_empty() {
        return "antigravity/hub/2.37.0 (aidev_client; os_type=darwin; arch=arm64; cl=1033035865)";
    }
    let suffix = b" google-api-nodejs-client/";
    if configured
        .get(..12)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("antigravity/"))
    {
        if let Some(index) = configured
            .as_bytes()
            .windows(suffix.len())
            .position(|window| window.eq_ignore_ascii_case(suffix))
        {
            return configured[..index].trim();
        }
    }
    configured
}
fn cancelled() -> ExecutionError {
    failure(StatusCode::REQUEST_TIMEOUT, "request cancelled")
}
fn auth_headers(token: &str) -> Result<HeaderMap, ExecutionError> {
    Ok(HeaderMap::from_iter([
        (
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        ),
        (
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
        ),
    ]))
}
async fn bounded(
    body: Body,
    cancel: &CancellationToken,
    limit: usize,
) -> Result<Bytes, ExecutionError> {
    tokio::select! {biased; _ = cancel.cancelled() => Err(cancelled()), bytes = axum::body::to_bytes(body, limit) => bytes.map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))}
}
fn upstream_error(status: StatusCode, headers: HeaderMap, body: Bytes) -> ExecutionError {
    let value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let retry_after = retry::delay(&headers, &value);
    let policy = policy::classify(&value);
    ExecutionError {
        status,
        message: String::from_utf8_lossy(&body).into_owned().into(),
        body,
        headers,
        retry_after,
        request_scoped: policy.request_terminal || status == StatusCode::BAD_REQUEST,
        credential_scoped: policy.credential_terminal,
        stream_truncated: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
fn rpc_error(value: &Value, headers: &HeaderMap) -> Option<ExecutionError> {
    let policy = policy::classify(value);
    let value = value
        .as_array()
        .and_then(|items| items.first())
        .unwrap_or(value);
    let value = value
        .get("response")
        .filter(|response| response.get("error").is_some())
        .unwrap_or(value);
    let error = value.get("error").filter(|v| !v.is_null())?;
    let numeric = error["code"].as_u64().unwrap_or_default();
    let code = if (400..=599).contains(&numeric) {
        numeric as u16
    } else if (1..=16).contains(&numeric) {
        [
            499, 500, 400, 504, 404, 409, 403, 429, 400, 409, 400, 501, 500, 503, 500, 401,
        ][numeric as usize - 1]
    } else {
        match error["status"].as_str().unwrap_or("") {
            "CANCELLED" => 499,
            "UNAUTHENTICATED" => 401,
            "PERMISSION_DENIED" => 403,
            "RESOURCE_EXHAUSTED" => 429,
            "INVALID_ARGUMENT" | "FAILED_PRECONDITION" | "OUT_OF_RANGE" => 400,
            "NOT_FOUND" => 404,
            "ALREADY_EXISTS" | "ABORTED" => 409,
            "UNKNOWN" | "INTERNAL" | "DATA_LOSS" => 500,
            "UNIMPLEMENTED" => 501,
            "UNAVAILABLE" => 503,
            "DEADLINE_EXCEEDED" => 504,
            _ => 502,
        }
    };
    let mut error = upstream_error(
        StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY),
        headers.clone(),
        codec::encode(value),
    );
    error.request_scoped |= policy.request_terminal;
    error.credential_scoped |= policy.credential_terminal;
    Some(error)
}
fn validate(body: &Value) -> Result<(), ExecutionError> {
    for path in ["/project", "/parent", "/request/project", "/request/parent"] {
        if body
            .pointer(path)
            .and_then(Value::as_str)
            .is_some_and(|v| v.starts_with("cpa-local-") || v.starts_with("local-antigravity"))
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "local Antigravity project placeholder cannot be sent upstream",
            ));
        }
    }
    if let Some(labels) = body.pointer("/request/labels") {
        if !labels.is_object()
            || labels
                .as_object()
                .unwrap()
                .iter()
                .any(|(key, value)| key.is_empty() || !value.is_string())
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "antigravity labels must be a string mapping",
            ));
        }
    }
    Ok(())
}
