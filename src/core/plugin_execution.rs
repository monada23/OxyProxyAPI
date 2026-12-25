mod preparation;
mod response;

use std::sync::{Arc, RwLock};

use axum::body::Body;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{StreamExt, stream};
use http::StatusCode;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::coordinator::failure;
use super::{
    CredentialSnapshot, ExecutionError, ExecutionObservation, ExecutionRequest, ExecutionResponse,
    PreparedExecution, PreparedRequest, RequestContext,
};
use crate::{
    plugin::{PluginError, adapters::PluginAdapter, stream::StreamBridge},
    providers::ProviderExecutor,
};

#[derive(Clone)]
pub(crate) enum Executor {
    Native(Arc<ProviderExecutor>),
    Plugin {
        adapter: Arc<PluginAdapter>,
        bridge: Arc<StreamBridge>,
        input_formats: Arc<[Arc<str>]>,
        output_formats: Arc<[Arc<str>]>,
        provider: Arc<str>,
        config: Arc<RwLock<Arc<crate::config::Config>>>,
        catalogs: Arc<crate::registry::catalog::Catalogs>,
        registry: Arc<crate::registry::ModelRegistry>,
        models: Arc<[Arc<crate::registry::ModelInfo>]>,
        local: Option<Arc<super::coordinator::home_local_executor::Authorization>>,
        authless: bool,
        primary_binding: bool,
    },
}

pub(crate) struct PreparedCall {
    pub prepared: PreparedExecution,
    pub plugin_request: Option<ExecutionRequest>,
    pub plugin_formats: Option<PluginFormats>,
}

pub(crate) struct PluginFormats {
    output: Arc<str>,
    requested: Arc<str>,
}

pub(crate) fn declared_formats(capabilities: &Value, key: &str) -> Arc<[Arc<str>]> {
    let formats = capabilities
        .get(key)
        .and_then(Value::as_array)
        .map(|formats| {
            formats
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    crate::translate::normalize_executor_formats(&formats).into()
}

impl Executor {
    pub(crate) fn supports_formats(
        &self,
        request: &ExecutionRequest,
        context: &RequestContext,
    ) -> bool {
        let Self::Plugin {
            input_formats,
            output_formats,
            ..
        } = self
        else {
            return false;
        };
        let source = preparation::input_format(request);
        let Some(input) = preparation::select_input(input_formats, &source) else {
            return false;
        };
        let requested = if request.response_format.is_empty() {
            source
        } else {
            crate::translate::normalize_executor_format(&request.response_format)
                .unwrap_or_default()
        };
        preparation::select_output(output_formats, &requested, &input, context).is_some()
    }

    pub async fn plan(
        &self,
        request: &mut ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<(), ExecutionError> {
        if let Self::Native(provider) = self {
            if let ProviderExecutor::Copilot(provider) = provider.as_ref() {
                provider
                    .plan_request_route(request, credential, context, cancel)
                    .await?;
            }
        }
        Ok(())
    }

    pub fn to_format(
        &self,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
    ) -> Arc<str> {
        let format = match self {
            Self::Plugin { input_formats, .. } => {
                let source = preparation::input_format(request);
                return preparation::select_input(input_formats, &source)
                    .unwrap_or_else(|| Arc::from(""));
            }
            Self::Native(provider) => match provider.as_ref() {
                ProviderExecutor::Claude(_) => "claude",
                ProviderExecutor::Codex(_) => "codex",
                ProviderExecutor::Antigravity(_) => "antigravity",
                ProviderExecutor::Gemini(_) => {
                    if credential.provider.as_ref() == "gemini-interactions"
                        || credential.provider.as_ref() == "vertex"
                            && request.source_format.as_ref() == "interactions"
                    {
                        "interactions"
                    } else {
                        "gemini"
                    }
                }
                ProviderExecutor::OpenAi(provider) => provider.request_to_format(request),
                ProviderExecutor::Kimi(provider) => provider.request_to_format(request),
                ProviderExecutor::Copilot(provider) => provider.request_to_format(request),
                ProviderExecutor::Devin(_) => "interactions",
                ProviderExecutor::Meta(_) => "codex",
                ProviderExecutor::Xai(_) => {
                    if matches!(request.operation.as_ref(), "images" | "video" | "audio") {
                        "openai"
                    } else {
                        "codex"
                    }
                }
            },
        };
        Arc::from(format)
    }

    pub fn continuation(
        &self,
        request: &ExecutionRequest,
        context: &RequestContext,
    ) -> Option<Arc<str>> {
        if let Self::Native(provider) = self {
            if let ProviderExecutor::Copilot(provider) = provider.as_ref() {
                let id = provider.continuation_auth(request, context);
                return (!id.is_empty()).then_some(id);
            }
        }
        None
    }

    pub async fn prepare(
        &self,
        request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<PreparedCall, ExecutionError> {
        match self {
            Self::Native(provider) => Ok(PreparedCall {
                prepared: provider
                    .prepare(request, credential, context, cancel)
                    .await?,
                plugin_request: None,
                plugin_formats: None,
            }),
            Self::Plugin {
                adapter,
                input_formats,
                ..
            } => {
                if !adapter.native.is_closed() && !adapter.is_available() {
                    return Err(failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "executor_unavailable",
                        "Plugin executor is unavailable",
                    ));
                }
                let source = preparation::input_format(&request);
                let input = preparation::select_input(input_formats, &source).ok_or_else(|| {
                    failure(
                        StatusCode::BAD_REQUEST,
                        "unsupported_executor_format",
                        "Plugin executor has no supported input format",
                    )
                })?;
                let (request, formats) = preparation::prepare(
                    self,
                    request,
                    &source,
                    &input,
                    &credential,
                    &context,
                    &cancel,
                )
                .await?;
                let body = serde_json::from_slice::<Value>(&request.payload).ok();
                let observation = ExecutionObservation::default();
                let effort = body.as_ref().map(|body| {
                    crate::translate::common::thinking_fields::extract_for_usage(body, &input)
                });
                let effort = effort
                    .filter(crate::translate::common::thinking_fields::has_config)
                    .map(|effort| {
                        use crate::translate::common::thinking::{Mode, budget_to_level};
                        match effort.mode {
                            Mode::None => "none".into(),
                            Mode::Auto => "auto".into(),
                            Mode::Level => Arc::from(effort.level.trim().to_ascii_lowercase()),
                            Mode::Budget => Arc::from(budget_to_level(effort.budget).unwrap_or("")),
                        }
                    })
                    .unwrap_or_default();
                observation.observe_reasoning_effort(effort);
                let prepared = PreparedExecution {
                    request: PreparedRequest {
                        method: request.method.clone(),
                        // A plugin invocation has no HTTP endpoint; this URI never enters transport.
                        url: url::Url::parse("cliproxy-plugin:executor")
                            .expect("static plugin URI"),
                        headers: request.headers.clone(),
                        body: request.payload.clone(),
                        proxy_override: request.proxy_override.clone(),
                    },
                    upstream_model: request.model.clone(),
                    service_tier: Arc::from(
                        body.as_ref()
                            .and_then(|body| {
                                [
                                    "/service_tier",
                                    "/request/service_tier",
                                    "/interaction/service_tier",
                                ]
                                .iter()
                                .filter_map(|path| body.pointer(path).and_then(Value::as_str))
                                .map(str::trim)
                                .find(|tier| !tier.is_empty())
                            })
                            .unwrap_or(""),
                    ),
                    operation: request.operation.clone(),
                    source_format: Arc::from(source),
                    target_format: input,
                    stream: request.stream,
                    original_payload: request.original_payload.clone(),
                    translated_payload: request.payload.clone(),
                    observation: Some(observation),
                    state: None,
                    metadata: request.metadata.clone(),
                };
                Ok(PreparedCall {
                    prepared,
                    plugin_request: Some(request),
                    plugin_formats: Some(formats),
                })
            }
        }
    }

    pub async fn execute(
        &self,
        call: PreparedCall,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        match self {
            Self::Native(provider) => {
                provider
                    .execute(call.prepared, credential, context, cancel)
                    .await
            }
            Self::Plugin {
                adapter,
                bridge,
                local,
                authless,
                ..
            } => {
                if !adapter.native.is_closed() && !adapter.is_available() {
                    return Err(failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "executor_unavailable",
                        "Plugin executor is unavailable",
                    ));
                }
                let formats = call.plugin_formats.ok_or_else(|| {
                    failure(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "invalid_prepared_request",
                        "Missing plugin formats",
                    )
                })?;
                let format = &formats.output;
                let request = call.plugin_request.ok_or_else(|| {
                    failure(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "invalid_prepared_request",
                        "Missing prepared plugin request",
                    )
                })?;
                if let Some(local) = local {
                    local.validate(&request)?;
                }
                let local_credential = CredentialSnapshot::default();
                let execution_credential = if *authless {
                    &local_credential
                } else {
                    &credential
                };
                let storage = if *authless {
                    Vec::new()
                } else {
                    serde_json::to_vec(&credential.metadata).map_err(|_| {
                        failure(
                            StatusCode::BAD_GATEWAY,
                            "invalid_auth",
                            "Invalid plugin credential",
                        )
                    })?
                };
                let observation = call.prepared.observation.unwrap_or_default();
                let streaming = request.stream && request.operation.as_ref() != "count_tokens";
                let mut response = if streaming {
                    adapter
                        .execute_request_stream_inner(
                            bridge,
                            &request,
                            execution_credential,
                            &storage,
                            format,
                            cancel.clone(),
                            Some(context.clone()),
                        )
                        .await
                } else {
                    adapter
                        .execute_request_inner(
                            &request,
                            execution_credential,
                            &storage,
                            format,
                            cancel.clone(),
                            Some(context.clone()),
                        )
                        .await
                }
                .map_err(|error| {
                    if local.is_some() {
                        match &error {
                            PluginError::Rpc(detail)
                                if detail.code == "authentication_required" =>
                            {
                                return failure(
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    "authentication_required",
                                    &error.to_string(),
                                );
                            }
                            PluginError::Rpc(detail) if detail.code == "plugin_quiesced" => {
                                return home_plugin_unavailable();
                            }
                            PluginError::Closed => return home_plugin_unavailable(),
                            _ => {}
                        }
                    }
                    crate::plugin::executor::execution_error(error)
                })?;
                if let Some(value) = response
                    .metadata
                    .get("plugin_attribution")
                    .filter(|value| !value.is_null())
                {
                    let attribution = serde::Deserialize::deserialize(value).map_err(|error| {
                        failure(
                            StatusCode::BAD_GATEWAY,
                            "invalid_plugin_attribution",
                            &format!("Invalid plugin usage attribution: {error}"),
                        )
                    })?;
                    observation.observe_plugin_attribution(attribution);
                }
                observation.mark_accepted();
                let parser = PluginUsageParser::new(format.clone());
                let body = response.body.into_data_stream();
                let home_local = local.is_some();
                response.body = Body::from_stream(stream::unfold(
                    (body, observation, parser, false),
                    move |(mut body, observation, mut parser, mut failed)| async move {
                        match body.next().await {
                            Some(mut chunk) => {
                                match &chunk {
                                    Ok(bytes) => {
                                        observation.observe_first_byte();
                                        parser.push(&observation, bytes);
                                    }
                                    Err(error) => {
                                        failed = true;
                                        observation.mark_failed();
                                        if home_local {
                                            let mut source: &(dyn std::error::Error + 'static) =
                                                error;
                                            loop {
                                                if let Some(detail) = source
                                                    .downcast_ref::<crate::plugin::stream::StreamError>()
                                                {
                                                    let mapped = match detail.code.as_str() {
                                                        "authentication_required" => Some(failure(
                                                            StatusCode::SERVICE_UNAVAILABLE,
                                                            "authentication_required",
                                                            &detail.message,
                                                        )),
                                                        "plugin_quiesced" => {
                                                            Some(home_plugin_unavailable())
                                                        }
                                                        _ => None,
                                                    };
                                                    if let Some(mapped) = mapped {
                                                        chunk = Err(axum::Error::new(mapped));
                                                    }
                                                    break;
                                                }
                                                let Some(next) = source.source() else {
                                                    break;
                                                };
                                                source = next;
                                            }
                                        }
                                    }
                                }
                                Some((chunk, (body, observation, parser, failed)))
                            }
                            None => {
                                if !failed {
                                    observation.mark_terminal();
                                }
                                None
                            }
                        }
                    },
                ));
                response::translate(
                    response,
                    &request,
                    &formats.output,
                    &formats.requested,
                    context,
                    cancel,
                )
                .await
            }
        }
    }

    pub async fn refresh(
        &self,
        credential: Arc<CredentialSnapshot>,
        host: impl FnOnce() -> crate::runtime::command_line::HostConfigSummary,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        match self {
            Self::Native(provider) => provider.refresh(credential, cancel).await,
            Self::Plugin { adapter, .. } => {
                if !adapter.native.is_closed() && !adapter.is_available() {
                    return Err(failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "executor_unavailable",
                        "Plugin executor is unavailable",
                    ));
                }
                refresh_plugin(adapter, credential, host, context, cancel).await
            }
        }
    }

    pub async fn http_request_control(
        &self,
        request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        authorization: super::coordinator::ControlAuthorization,
    ) -> Result<ExecutionResponse, ExecutionError> {
        if authorization == super::coordinator::ControlAuthorization::None {
            if let Self::Native(provider) = self {
                if let ProviderExecutor::Xai(provider) = provider.as_ref() {
                    return provider
                        .control_http_request(request, credential, cancel, authorization)
                        .await;
                }
            }
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "Unauthenticated control HTTP requires an xAI executor",
            ));
        }
        match self {
            Self::Native(provider) => provider.http_request(request, credential, cancel).await,
            Self::Plugin { adapter, .. } => {
                if !adapter.native.is_closed() && !adapter.is_available() {
                    return Err(failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "executor_unavailable",
                        "Plugin executor is unavailable",
                    ));
                }
                let storage = serde_json::to_vec(&credential.metadata).map_err(|_| {
                    failure(
                        StatusCode::BAD_GATEWAY,
                        "invalid_auth",
                        "Invalid plugin credential",
                    )
                })?;
                adapter
                    .http_request_with_context(&request, &credential, &storage, cancel, context)
                    .await
            }
        }
    }
}

pub(crate) async fn refresh_plugin(
    adapter: &PluginAdapter,
    credential: Arc<CredentialSnapshot>,
    host: impl FnOnce() -> crate::runtime::command_line::HostConfigSummary,
    context: Arc<RequestContext>,
    cancel: CancellationToken,
) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
    let storage = serde_json::to_vec(&credential.metadata).map_err(|_| {
        failure(
            StatusCode::BAD_GATEWAY,
            "invalid_auth",
            "Invalid plugin credential",
        )
    })?;
    let request = json!({
        "AuthID":credential.id, "AuthProvider":credential.provider,
        "StorageJSON":STANDARD.encode(storage), "Metadata":credential.metadata,
        "Attributes":credential.attributes, "Host":host(),
    });
    let value = adapter
        .invoke_inner(
            cancel,
            "auth.refresh",
            request,
            Some(context),
            Some(&credential.proxy_url),
        )
        .await
        .map_err(plugin_error)?;
    let invalid_auth = |_| {
        failure(
            StatusCode::BAD_GATEWAY,
            "invalid_auth",
            "Invalid plugin refresh auth data",
        )
    };
    let auth = value.get("Auth").filter(|auth| !auth.is_null());
    let data: crate::runtime::command_line::AuthData = auth
        .map(|auth| serde_json::from_value(auth.clone()))
        .transpose()
        .map_err(invalid_auth)?
        .unwrap_or_default();
    let mut next = (*credential).clone();
    if data.disabled {
        next.disabled = true;
        next.status = Arc::from("disabled");
    }
    if !data.storage_json.iter().all(u8::is_ascii_whitespace) {
        next.metadata = serde_json::from_slice::<Option<_>>(&data.storage_json)
            .map_err(invalid_auth)?
            .unwrap_or_default();
    }
    if let Some(metadata) = data.metadata {
        next.metadata.extend(metadata);
    }
    if let Some(attributes) = data.attributes {
        next.attributes.extend(attributes);
    }
    if !data.id.trim().is_empty() {
        next.id = Arc::from(data.id.trim());
    }
    if !data.provider.trim().is_empty() {
        next.provider = Arc::from(data.provider.trim().to_lowercase());
    }
    for (field, value) in [
        (&mut next.file_name, data.file_name),
        (&mut next.label, data.label),
        (&mut next.prefix, data.prefix),
        (&mut next.proxy_url, data.proxy_url),
    ] {
        if !value.trim().is_empty() {
            *field = Arc::from(value.trim());
        }
    }
    if let Some(time) = value.get("NextRefreshAfter").filter(|time| !time.is_null()) {
        let time: chrono::DateTime<chrono::FixedOffset> =
            serde_json::from_value(time.clone()).map_err(invalid_auth)?;
        if time.timestamp() != -62_135_596_800 || time.timestamp_subsec_nanos() != 0 {
            next.attributes
                .insert("next_refresh_after".into(), time.to_rfc3339());
        }
    }
    Ok(Arc::new(next))
}

// Bound retained JSON, not forwarded bytes; oversized/incomplete usage stays unknown.
const MAX_USAGE_JSON: usize = 16 << 20;

struct PluginUsageParser {
    format: Arc<str>,
    pending: Vec<u8>,
    depth: usize,
    quoted: bool,
    escaped: bool,
    oversized: bool,
    claude_usage: serde_json::Map<String, Value>,
}

impl PluginUsageParser {
    fn new(format: Arc<str>) -> Self {
        Self {
            format,
            pending: Vec::new(),
            depth: 0,
            quoted: false,
            escaped: false,
            oversized: false,
            claude_usage: serde_json::Map::new(),
        }
    }

    // Scan complete JSON values across arbitrary body chunks, including pretty JSON.
    fn push(&mut self, observation: &ExecutionObservation, bytes: &[u8]) {
        for &byte in bytes {
            if self.depth == 0 {
                if !matches!(byte, b'{' | b'[') {
                    continue;
                }
                self.oversized = false;
            }
            if !self.oversized {
                if self.pending.len() == MAX_USAGE_JSON {
                    self.pending.clear();
                    self.oversized = true;
                } else {
                    self.pending.push(byte);
                }
            }
            if self.quoted {
                if self.escaped {
                    self.escaped = false;
                } else if byte == b'\\' {
                    self.escaped = true;
                } else if byte == b'"' {
                    self.quoted = false;
                }
            } else {
                match byte {
                    b'"' => self.quoted = true,
                    b'{' | b'[' => self.depth += 1,
                    b'}' | b']' => self.depth -= 1,
                    _ => {}
                }
                if self.depth == 0 {
                    if let Ok(value) = serde_json::from_slice::<Value>(&self.pending) {
                        self.observe(observation, value);
                    } else if self.pending == b"[DONE]"
                        && !matches!(
                            self.format.as_ref(),
                            "claude"
                                | "gemini"
                                | "antigravity"
                                | "interactions"
                                | "interactions-response"
                                | "codex"
                                | "openai-response"
                        )
                    {
                        observation.observe_token_event();
                    }
                    self.pending.clear();
                }
            }
        }
    }

    fn observe(&mut self, observation: &ExecutionObservation, mut value: Value) {
        let format = match self.format.as_ref() {
            "openai-response" => "codex",
            "interactions-response" => "interactions",
            format => format,
        };
        let nonempty = |node: &Value, key: &str| {
            node.pointer(key)
                .and_then(Value::as_str)
                .is_some_and(|text| !text.is_empty())
        };
        let token_event = match format {
            "codex" => crate::providers::codex::token_event(&value),
            "claude" => match value["type"].as_str().unwrap_or("") {
                "content_block_delta" => [
                    "/delta/text",
                    "/delta/thinking",
                    "/delta/partial_json",
                    "/delta/signature",
                ]
                .iter()
                .any(|key| nonempty(&value, key)),
                "content_block_start" => {
                    nonempty(&value, "/content_block/text")
                        || nonempty(&value, "/content_block/thinking")
                }
                "message_delta" => nonempty(&value, "/delta/stop_reason"),
                "message_stop" | "error" => true,
                "message_start" | "ping" | "content_block_stop" => false,
                _ => value["content"].as_array().is_some_and(|blocks| {
                    blocks.iter().any(|block| {
                        nonempty(block, "/text")
                            || nonempty(block, "/thinking")
                            || block["type"] == "tool_use" && nonempty(block, "/name")
                    })
                }),
            },
            "gemini" | "antigravity" | "interactions" => {
                value.get("error").is_some()
                    || value.pointer("/response/error").is_some()
                    || value
                        .get("candidates")
                        .or_else(|| value.pointer("/response/candidates"))
                        .and_then(Value::as_array)
                        .is_some_and(|candidates| {
                            candidates.iter().any(|candidate| {
                                nonempty(candidate, "/finishReason")
                                    || candidate
                                        .pointer("/content/parts")
                                        .and_then(Value::as_array)
                                        .is_some_and(|parts| {
                                            parts.iter().any(|part| {
                                                [
                                                    "/text",
                                                    "/thoughtText",
                                                    "/thought",
                                                    "/functionCall/name",
                                                    "/inlineData/data",
                                                ]
                                                .iter()
                                                .any(|key| nonempty(part, key))
                                            })
                                        })
                            })
                        })
            }
            _ => crate::providers::openai::streaming::chat_token_event(&value),
        };
        if token_event {
            observation.observe_token_event();
        }
        if format == "claude" {
            if let Some(usage) = value
                .get("usage")
                .or_else(|| value.pointer("/message/usage"))
                .and_then(Value::as_object)
            {
                // Claude deltas omit unchanged counters; snapshots overwrite present fields.
                for key in [
                    "input_tokens",
                    "output_tokens",
                    "cache_read_input_tokens",
                    "cache_creation_input_tokens",
                ] {
                    if let Some(count) = usage.get(key) {
                        self.claude_usage.insert(key.into(), count.clone());
                    }
                }
                let mut merged = usage.clone();
                for (key, count) in &self.claude_usage {
                    merged.entry(key.clone()).or_insert_with(|| count.clone());
                }
                value["usage"] = Value::Object(merged);
            }
        }
        if let Some(detail) = crate::usage::parse_provider(format, &value) {
            observation.replace_primary_detail(detail);
        }
    }
}

fn home_plugin_unavailable() -> ExecutionError {
    failure(
        StatusCode::SERVICE_UNAVAILABLE,
        "home_executor_plugin_unavailable",
        "Local plugin executor is unavailable",
    )
}

fn plugin_error(error: PluginError) -> ExecutionError {
    let mut result = failure(StatusCode::BAD_GATEWAY, "plugin_error", &error.to_string());
    if let PluginError::Rpc(detail) = error {
        result.status = StatusCode::from_u16(detail.http_status).unwrap_or(StatusCode::BAD_GATEWAY);
        result.request_scoped = matches!(
            detail.code.as_str(),
            "request_scoped" | "stream_truncated" | "connection_lifecycle"
        );
        result.credential_scoped = detail.credential_scoped || detail.code == "credential_scoped";
        result.stream_truncated = detail.code == "stream_truncated";
        result.accepted = result.stream_truncated;
        result.transient_rate_limit = detail.code == "transient_rate_limit";
        result.retry_after = detail
            .retry_after_seconds
            .map(std::time::Duration::from_secs);
    }
    result
}

#[cfg(test)]
mod usage_timing_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn plugin_stream_usage_times_substantive_output_after_metadata() {
        for (format, metadata, token) in [
            (
                "openai",
                json!({"choices":[{"delta":{"role":"assistant"}}]}),
                json!({"choices":[{"delta":{"content":"Hi"}}]}),
            ),
            (
                "openai-response",
                json!({"type":"response.created"}),
                json!({"type":"response.output_text.delta","delta":"Hi"}),
            ),
            (
                "claude",
                json!({"type":"message_start"}),
                json!({"type":"content_block_delta","delta":{"text":"Hi"}}),
            ),
            (
                "gemini",
                json!({"usageMetadata":{"promptTokenCount":3}}),
                json!({"candidates":[{"content":{"parts":[{"text":"Hi"}]}}]}),
            ),
            (
                "antigravity",
                json!({"response":{"usageMetadata":{"promptTokenCount":3}}}),
                json!({"response":{"candidates":[{"content":{"parts":[{"functionCall":{"name":"tool"}}]}}]}}),
            ),
            (
                "interactions-response",
                json!({"type":"interaction.start"}),
                json!({"error":{"message":"failed"}}),
            ),
        ] {
            let observation = ExecutionObservation::default();
            let mut parser = PluginUsageParser::new(format.into());
            parser.push(&observation, metadata.to_string().as_bytes());
            observation.observe_first_byte();
            let bytes = token.to_string();
            for chunk in bytes.as_bytes().chunks(3) {
                parser.push(&observation, chunk);
            }
            let usage = observation.take();
            assert!(
                usage.first_token_event.unwrap() > usage.first_byte.unwrap(),
                "{format}"
            );
        }
        let observation = ExecutionObservation::default();
        PluginUsageParser::new("openai".into()).push(&observation, b"data: [DONE]\n\n");
        assert!(observation.take().first_token_event.is_some());
    }
}
