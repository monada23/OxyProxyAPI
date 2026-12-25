//! Meta Muse native executor, ported from CLIProxyAPI (MIT), revision 1c0d1cd5.
mod auth;
mod control;
pub use control::control_url;
pub(crate) mod capture;
pub(crate) mod patch;
mod protocol;
mod streaming;
pub(crate) mod tokens;

use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedExecution,
        PreparedRequest, RequestContext,
    },
    registry::catalog::Catalogs,
    runtime::credentials::Credentials,
    translate::{
        codex,
        common::{
            payload, thinking, thinking_fields,
            thinking_pipeline::{self, ThinkingInput},
        },
    },
    transport::{ConnectionPool, ProxyConfig, Transport, TransportProfile},
};
use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct PreparedState {
    pub response_format: Arc<str>,
    pub requested_model: Arc<str>,
    pub compaction: bool,
    pub patch_names: Arc<[String]>,
    pub proxy: ProxyConfig,
    pub context: Arc<RequestContext>,
}

type MintFlight = Arc<AsyncMutex<Option<Result<Value, Arc<ExecutionError>>>>>;
pub struct MetaProvider {
    transport: Arc<Transport>,
    credentials: Option<Arc<Credentials>>,
    config: Arc<Value>,
    catalogs: Arc<Catalogs>,
    home: Option<Arc<crate::home::HomeClient>>,
    refresh_gates: Mutex<HashMap<String, MintFlight>>,
}

impl MetaProvider {
    pub fn new(
        transport: Arc<Transport>,
        credentials: Option<Arc<Credentials>>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<crate::home::HomeClient>>,
    ) -> Self {
        Self {
            transport,
            credentials,
            config,
            catalogs,
            home,
            refresh_gates: Mutex::new(HashMap::new()),
        }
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
        let count = request.operation.as_ref() == "count_tokens";
        if !count
            && (request.path.ends_with("/responses/compact")
                || request.metadata.get("alt").and_then(Value::as_str) == Some("responses/compact"))
        {
            return Err(error(
                StatusCode::NOT_IMPLEMENTED,
                "/responses/compact not supported",
            ));
        }
        let credential = self.ensure_auth(credential, cancel.clone()).await?;
        let observation = crate::core::ExecutionObservation::default();
        observation.observe_access_token_fingerprint(&credential);
        request.payload = crate::providers::claude::compaction::expand(&request.payload)?;
        if !request.original_payload.is_empty() {
            request.original_payload =
                crate::providers::claude::compaction::expand(&request.original_payload)?;
        }
        let original = if request.original_payload.is_empty() {
            request.payload.clone()
        } else {
            request.original_payload.clone()
        };
        let compaction = !count
            && (crate::providers::claude::compaction::requested("", &request.payload)
                || crate::providers::claude::compaction::requested("", &original));
        let source: Arc<str> = if compaction {
            Arc::from("openai-response")
        } else {
            request.source_format.clone()
        };
        if compaction {
            request.payload = protocol::summary_payload(
                if crate::providers::claude::compaction::requested("", &request.payload) {
                    &request.payload
                } else {
                    &original
                },
            )?;
        }
        let base = thinking::parse_suffix(&request.model).model.to_owned();
        let target = if base.starts_with("muse-") {
            base.clone()
        } else {
            format!("muse-{base}")
        };
        let original_translated = self
            .translate_request(
                &source,
                &target,
                &original,
                if compaction {
                    request.payload.clone()
                } else {
                    original.clone()
                },
                !count,
                &context,
                &cancel,
            )
            .await?;
        let mut original_body: Value = serde_json::from_slice(&original_translated)
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        if !original_body.is_object() {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "request must be a JSON object",
            ));
        }
        let translated = self
            .translate_request(
                &source,
                &target,
                &original,
                request.payload.clone(),
                !count,
                &context,
                &cancel,
            )
            .await?;
        let mut body: Value = serde_json::from_slice(&translated)
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        let source_body: Value = serde_json::from_slice(&request.payload)
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        if !body.is_object() {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "request must be a JSON object",
            ));
        }
        let original_source: Value = serde_json::from_slice(&original)
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        original_body["model"] = json!(base);
        protocol::retention(&mut original_body, &original_source);
        if source.as_ref() == "openai-response" {
            protocol::strip_include(&mut original_body);
        }
        let info = self.catalogs.lookup(&base);
        let summary = super::request_summary::request_summary(
            &body,
            &source_body,
            if original == request.payload {
                &[]
            } else {
                &original
            },
            &source,
            "codex",
            info.as_deref(),
        );
        thinking_pipeline::apply_with_plugins(
            &mut body,
            ThinkingInput {
                model: &request.model,
                source_format: &source,
                target_format: "codex",
                provider: "meta",
                model_info: info.as_deref(),
                source: Some(&source_body),
                summary,
                configuration_updates_changed: false,
            },
            context.translation_hooks.as_deref(),
            cancel.clone(),
        )
        .await
        .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        body["model"] = json!(base);
        body["stream"] = json!(!count);
        for key in [
            "generate",
            "safety_identifier",
            "stream_options",
            "client_metadata",
        ] {
            body.as_object_mut().unwrap().remove(key);
        }
        protocol::retention(&mut body, &source_body);
        if source.as_ref() == "openai-response" {
            protocol::strip_include(&mut body);
        }
        let patch_names = patch::normalize_request(&mut body, &original_source)?;
        if body.get("instructions").is_none_or(Value::is_null) {
            body["instructions"] = json!("");
        }
        let (base_url, token) = auth::creds(&credential);
        protocol::sanitize_reasoning(&mut body, &base_url);
        protocol::normalize_tools(&mut body, &request.headers);
        payload::apply(
            &mut body,
            payload::PayloadInput {
                config: &self.config,
                model: &base,
                requested_model: &context.requested_model,
                source_model_ids: &[],
                protocol: "meta",
                source_protocol: &source,
                target_executor: "meta",
                root: "",
                original: Some(&original_body),
                request_path: &request.path,
                headers: &request.headers,
                credential: Some(&credential),
                catalogs: &self.catalogs,
                tracked_paths: &[],
            },
        );
        let model: Arc<str> = Arc::from(
            body.get("model")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(&base),
        );
        let tier = Arc::from(
            body.get("service_tier")
                .and_then(Value::as_str)
                .unwrap_or(""),
        );
        let mut reasoning = thinking_fields::configuration_update(&body);
        if !thinking_fields::has_config(&reasoning) {
            reasoning = thinking_fields::extract(&body, "codex");
        }
        let effort = match reasoning.mode {
            thinking::Mode::None => "none".to_owned(),
            thinking::Mode::Auto => "auto".to_owned(),
            thinking::Mode::Level => reasoning.level.trim().to_lowercase(),
            thinking::Mode::Budget => String::new(),
        };
        request
            .metadata
            .insert("reasoning_effort".into(), json!(effort));
        let mut headers = HeaderMap::new();
        auth::api_headers(
            &mut headers,
            &credential,
            &token,
            !count,
            &model,
            Some(&request.headers),
            context.session_id.as_deref(),
        )?;
        let body: Bytes = serde_json::to_vec(&body)
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?
            .into();
        let proxy = self.proxy(request.proxy_override.as_deref(), &credential);
        let prepared_request = PreparedRequest {
            method: Method::POST,
            url: format!("{}/responses", base_url.trim_end_matches('/'))
                .parse()
                .map_err(|e: url::ParseError| error(StatusCode::BAD_REQUEST, e.to_string()))?,
            headers,
            body: body.clone(),
            proxy_override: request.proxy_override,
        };
        let state = PreparedState {
            response_format: if compaction {
                Arc::from("openai-response")
            } else if request.response_format.is_empty() {
                source.clone()
            } else {
                request.response_format
            },
            requested_model: request.model,
            compaction,
            patch_names: patch_names.into(),
            proxy,
            context,
        };
        Ok(PreparedExecution {
            request: prepared_request,
            upstream_model: model,
            service_tier: tier,
            operation: request.operation,
            source_format: source,
            target_format: Arc::from("codex"),
            stream: request.stream,
            original_payload: original,
            translated_payload: body,
            observation: Some(observation),
            state: Some(crate::providers::PreparedState::Meta(Arc::new(state))),
            metadata: request.metadata,
        })
    }

    async fn translate_request(
        &self,
        from: &str,
        model: &str,
        original_request: &Bytes,
        original: Bytes,
        stream: bool,
        context: &RequestContext,
        cancel: &CancellationToken,
    ) -> Result<Bytes, ExecutionError> {
        let input = |body: Bytes| crate::plugin::TranslationInput {
            from,
            to: "codex",
            model,
            original_request,
            request: &original,
            body,
            stream,
        };
        let native = codex::Pair::from_format(from, "codex").is_some();
        let body = if native {
            codex::translate_request(
                from,
                model,
                original.clone(),
                stream,
                context,
                self.catalogs.lookup(model).as_deref(),
            )?
            .body
        } else {
            let mut body: Value = serde_json::from_slice(&original)
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
            body["model"] = json!(model);
            Bytes::from(body.to_string())
        };
        let normalized = if let Some(hooks) = &context.translation_hooks {
            hooks.normalize_request(input(body), cancel.clone()).await
        } else {
            body
        };
        if !native {
            if let Some(hooks) = &context.translation_hooks {
                if let Some(body) = hooks
                    .translate_request(input(normalized.clone()), cancel.clone())
                    .await
                {
                    return Ok(body);
                }
            }
        }
        Ok(normalized)
    }

    pub async fn execute(
        &self,
        prepared: PreparedExecution,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let Some(crate::providers::PreparedState::Meta(state)) = prepared.state.as_ref() else {
            return Err(error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "missing prepared Meta execution",
            ));
        };
        if prepared.operation.as_ref() == "count_tokens" {
            let count = crate::providers::codex::count_input_tokens(
                "gpt-4o",
                &prepared.translated_payload,
            )?;
            return Ok(ExecutionResponse {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: Body::from(codex::token_count_response(&state.response_format, count)?),
                incomplete: false,
                metadata: BTreeMap::new(),
            });
        }
        let capture = capture::begin(&context, &prepared.request, &credential, false, None);
        let transport = crate::transport::request_from_prepared(
            &prepared.request,
            TransportProfile::Standard,
            state.proxy.clone(),
            ConnectionPool::for_credential(&credential),
            vec![],
        );
        let response = tokio::select! {biased; _=cancel.cancelled()=>return Err(cancelled()), response=self.transport.send_with_dispatch(transport)=>response.map_err(|dispatch|{capture::error(capture.as_ref(), &dispatch.source.to_string());let mut err=error(StatusCode::BAD_GATEWAY,dispatch.source.to_string());if dispatch.dispatch==crate::transport::DispatchStatus::MayHaveDispatched{err.accepted=true;if let Some(observer)=&prepared.observation{observer.mark_accepted();observer.mark_failed();}}err})?};
        prepared.observe_response_headers(&response.headers);
        let response = capture::response(capture, response);
        if !response.status.is_success() {
            let body = collect(response.body, &cancel).await?;
            return Err(upstream_error(response.status, response.headers, body));
        }
        streaming::response(prepared, response, cancel).await
    }

    pub async fn http_request(
        &self,
        mut request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let credential = self.ensure_auth(credential, cancel.clone()).await?;
        let (_, token) = auth::creds(&credential);
        auth::authorize(&mut request.headers, &token)?;
        auth::identity(&mut request.headers)?;
        auth::custom_headers(&mut request.headers, &credential, None, None)?;
        let outbound = crate::transport::request_from_prepared(
            &request,
            TransportProfile::Standard,
            self.proxy(request.proxy_override.as_deref(), &credential),
            ConnectionPool::for_credential(&credential),
            vec![],
        );
        let response = tokio::select! {biased; _=cancel.cancelled()=>return Err(cancelled()), response=self.transport.send(outbound)=>response.map_err(|e| error(StatusCode::BAD_GATEWAY,e.to_string()))?};
        Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: streaming::cancel_body(response.body, cancel),
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }

    fn proxy(&self, request: Option<&str>, credential: &CredentialSnapshot) -> ProxyConfig {
        match request
            .or_else(|| {
                (!credential.proxy_url.trim().is_empty()).then_some(credential.proxy_url.trim())
            })
            .or_else(|| self.config.get("proxy-url").and_then(Value::as_str))
        {
            Some("direct" | "none") => ProxyConfig::Direct,
            Some(value) if !value.trim().is_empty() => {
                ProxyConfig::Explicit(Arc::from(value.trim()))
            }
            _ => ProxyConfig::Inherit,
        }
    }
}

pub(crate) fn ensure_usage_details(value: &mut Value) {
    if value["object"] == "response.compaction" {
        return;
    }
    for path in ["/response/usage", "/usage"] {
        if let Some(usage) = value.pointer_mut(path).filter(|v| v.is_object()) {
            for (details, field) in [
                ("input_tokens_details", "cached_tokens"),
                ("output_tokens_details", "reasoning_tokens"),
            ] {
                if !usage[details].is_object() {
                    usage[details] = json!({});
                }
                if usage[details].get(field).is_none_or(Value::is_null) {
                    usage[details][field] = json!(0);
                }
            }
        }
    }
}

fn error(status: StatusCode, message: impl Into<String>) -> ExecutionError {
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
fn cancelled() -> ExecutionError {
    error(StatusCode::REQUEST_TIMEOUT, "request cancelled")
}
async fn collect(body: Body, cancel: &CancellationToken) -> Result<Bytes, ExecutionError> {
    tokio::select! {biased; _=cancel.cancelled()=>Err(cancelled()), result=axum::body::to_bytes(body, usize::MAX)=>result.map_err(|e| error(StatusCode::BAD_GATEWAY,e.to_string()))}
}
fn upstream_error(status: StatusCode, headers: HeaderMap, body: Bytes) -> ExecutionError {
    let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let mut err = error(status, String::from_utf8_lossy(&body).into_owned());
    if matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS | StatusCode::NOT_FOUND
    ) {
        err.retry_after = value
            .pointer("/error/resets_at")
            .and_then(|value| value.as_i64().or_else(|| value.as_str()?.parse().ok()))
            .and_then(|reset| chrono::DateTime::from_timestamp(reset, 0))
            .and_then(|reset| {
                reset
                    .signed_duration_since(chrono::Utc::now())
                    .to_std()
                    .ok()
            })
            .filter(|duration| !duration.is_zero());
        if status == StatusCode::NOT_FOUND && err.retry_after.is_none() {
            err.retry_after = Some(Duration::from_secs(300));
        }
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        let message = value
            .pointer("/error/message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_lowercase();
        let code = value
            .pointer("/error/code")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_lowercase();
        err.credential_scoped = message.contains("subscription quota")
            || message.contains("quota exhausted")
            || ((code == "rate_limit_exceeded" || code.contains("quota"))
                && value.pointer("/error/resets_at").is_some());
    }
    err.headers = headers;
    err.body = body;
    err
}
