use std::sync::Arc;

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
        format: Arc<str>,
    },
}

pub(crate) struct PreparedCall {
    pub prepared: PreparedExecution,
    pub plugin_request: Option<ExecutionRequest>,
}

impl Executor {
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
            Self::Plugin { format, .. } => return format.clone(),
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
            }),
            Self::Plugin {
                adapter, format, ..
            } => {
                if !adapter.is_active() {
                    return Err(failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "executor_unavailable",
                        "Plugin executor is unavailable",
                    ));
                }
                let body = serde_json::from_slice::<Value>(&request.payload).ok();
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
                            .and_then(|body| body.get("service_tier"))
                            .and_then(Value::as_str)
                            .unwrap_or(""),
                    ),
                    operation: request.operation.clone(),
                    source_format: request.source_format.clone(),
                    target_format: format.clone(),
                    stream: request.stream,
                    original_payload: request.original_payload.clone(),
                    translated_payload: request.payload.clone(),
                    observation: Some(ExecutionObservation::default()),
                    state: None,
                    metadata: request.metadata.clone(),
                };
                Ok(PreparedCall {
                    prepared,
                    plugin_request: Some(request),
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
                format,
            } => {
                let request = call.plugin_request.ok_or_else(|| {
                    failure(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "invalid_prepared_request",
                        "Missing prepared plugin request",
                    )
                })?;
                let storage = serde_json::to_vec(&credential.metadata).map_err(|_| {
                    failure(
                        StatusCode::BAD_GATEWAY,
                        "invalid_auth",
                        "Invalid plugin credential",
                    )
                })?;
                let observation = call.prepared.observation.unwrap_or_default();
                let streaming = request.stream && request.operation.as_ref() != "count_tokens";
                let mut response = if streaming {
                    adapter
                        .execute_request_stream_with_context(
                            bridge,
                            &request,
                            &credential,
                            &storage,
                            format,
                            cancel,
                            context,
                        )
                        .await?
                } else {
                    adapter
                        .execute_request_with_context(
                            &request,
                            &credential,
                            &storage,
                            format,
                            cancel,
                            context,
                        )
                        .await?
                };
                observation.mark_accepted();
                let parser = PluginUsageParser::new(
                    format.clone(),
                    serde_json::from_slice(&request.payload).unwrap_or(Value::Null),
                );
                let body = response.body.into_data_stream();
                response.body = Body::from_stream(stream::unfold(
                    (body, observation, parser, false),
                    |(mut body, observation, mut parser, mut failed)| async move {
                        match body.next().await {
                            Some(chunk) => {
                                match &chunk {
                                    Ok(bytes) => {
                                        observation.observe_first_byte();
                                        parser.push(&observation, bytes);
                                    }
                                    Err(_) => {
                                        failed = true;
                                        observation.mark_failed();
                                    }
                                }
                                Some((chunk, (body, observation, parser, failed)))
                            }
                            None => {
                                if !failed {
                                    parser.finish(&observation);
                                    observation.mark_terminal();
                                }
                                None
                            }
                        }
                    },
                ));
                Ok(response)
            }
        }
    }

    pub async fn refresh(
        &self,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        match self {
            Self::Native(provider) => provider.refresh(credential, cancel).await,
            Self::Plugin { adapter, .. } => {
                refresh_plugin(adapter, credential, context, cancel).await
            }
        }
    }

    pub async fn http_request(
        &self,
        request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.http_request_control(request, credential, context, cancel, super::coordinator::ControlAuthorization::Credential).await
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
                    return provider.control_http_request(request, credential, cancel, authorization).await;
                }
            }
            return Err(failure(StatusCode::BAD_REQUEST, "invalid_request", "Unauthenticated control HTTP requires an xAI executor"));
        }
        match self {
            Self::Native(provider) => provider.http_request(request, credential, cancel).await,
            Self::Plugin { adapter, .. } => {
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
    let value = adapter.invoke_with_context(cancel, "auth.refresh", json!({"AuthID":credential.id,"AuthProvider":credential.provider,"StorageJSON":STANDARD.encode(storage),"Metadata":credential.metadata,"Attributes":credential.attributes}), context).await.map_err(plugin_error)?;
    let encoded = value
        .get("Auth")
        .and_then(|auth| auth.get("StorageJSON"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            failure(
                StatusCode::BAD_GATEWAY,
                "invalid_auth",
                "Plugin refresh omitted StorageJSON",
            )
        })?;
    let bytes = STANDARD.decode(encoded).map_err(|_| {
        failure(
            StatusCode::BAD_GATEWAY,
            "invalid_auth",
            "Invalid plugin refresh storage",
        )
    })?;
    let mut next = (*credential).clone();
    next.metadata = serde_json::from_slice(&bytes).map_err(|_| {
        failure(
            StatusCode::BAD_GATEWAY,
            "invalid_auth",
            "Invalid plugin refresh storage",
        )
    })?;
    if let Some(auth) = value.get("Auth") {
        if let Some(attributes) = auth.get("Attributes").filter(|value| !value.is_null()) {
            let attributes: std::collections::BTreeMap<String, String> =
                serde_json::from_value(attributes.clone()).map_err(|_| {
                    failure(
                        StatusCode::BAD_GATEWAY,
                        "invalid_auth",
                        "Invalid plugin refresh attributes",
                    )
                })?;
            next.attributes.extend(attributes);
        }
        if let Some(id) = auth
            .get("ID")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        {
            next.id = Arc::from(id);
        }
        if let Some(provider) = auth
            .get("Provider")
            .and_then(Value::as_str)
            .filter(|provider| !provider.is_empty())
        {
            next.provider = Arc::from(provider);
        }
    }
    Ok(Arc::new(next))
}

// Bound retained JSON, not forwarded bytes; oversized/incomplete usage stays unknown.
const MAX_USAGE_JSON: usize = 16 << 20;

struct PluginUsageParser {
    format: Arc<str>,
    request: Value,
    pending: Vec<u8>,
    depth: usize,
    quoted: bool,
    escaped: bool,
    oversized: bool,
    claude_usage: serde_json::Map<String, Value>,
    image: Option<Value>,
}

impl PluginUsageParser {
    fn new(format: Arc<str>, request: Value) -> Self {
        Self {
            format,
            request,
            pending: Vec::new(),
            depth: 0,
            quoted: false,
            escaped: false,
            oversized: false,
            claude_usage: serde_json::Map::new(),
            image: None,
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
        if matches!(format, "codex" | "openai") {
            if let Some(detail) =
                crate::usage::parse_codex_image_with_context(&value, &[], &self.request)
            {
                self.image = Some(detail);
            }
        }
    }

    fn finish(self, observation: &ExecutionObservation) {
        if let Some(detail) = self.image {
            let model = self
                .request
                .get("tools")
                .and_then(Value::as_array)
                .and_then(|tools| tools.iter().find(|tool| tool["type"] == "image_generation"))
                .and_then(|tool| tool["model"].as_str())
                .filter(|model| !model.is_empty())
                .unwrap_or("gpt-image-2");
            observation.publish_additional(model.into(), "".into(), "images".into(), detail);
        }
    }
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
