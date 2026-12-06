// Claude Messages executor; upstream CLIProxyAPI source is MIT licensed.
mod aliases;
pub mod compaction;
mod continuity;
mod detection;
mod signing;
mod state;
mod tokens;
pub(crate) mod tool_search;
mod wire;
pub use state::{ClaudeState, PreparedState};
pub use tokens::count as count_input_tokens;
mod capture;
mod diagnostics;

use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedExecution,
        PreparedRequest, RequestContext,
    },
    registry::catalog::Catalogs,
    runtime::{RuntimeError, credentials::Credentials},
    translate::{
        claude::{self, ResponseState, SseDecoder},
        common::{
            payload::{self, PayloadInput},
            signature::SignatureCache,
            stream_decode::sniff_gzip,
            summary, thinking,
            thinking_pipeline::{self, ThinkingInput},
        },
    },
    transport::{ConnectionPool, ProxyConfig, Transport, TransportProfile, TransportRequest},
};
use axum::body::Body;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

const TOKEN_URL: &str = "https://platform.claude.com/v1/oauth/token";
const PROFILE_URL: &str = "https://api.anthropic.com/api/oauth/profile";
const CLIENT_ID: &str = "9d1c250a-e61b-44d9-88ed-5944d1962f5e";
const SCOPE: &str =
    "user:profile user:inference user:sessions:claude_code user:mcp_servers user:file_upload";

pub struct ClaudeProvider {
    transport: Arc<Transport>,
    credentials: Option<Arc<Credentials>>,
    config: Arc<Value>,
    catalogs: Arc<Catalogs>,
    signatures: Arc<SignatureCache>,
    state: ClaudeState,
    refresh_blocks: Mutex<BTreeMap<Arc<str>, Instant>>,
}
impl ClaudeProvider {
    pub fn new(
        transport: Arc<Transport>,
        credentials: Option<Arc<Credentials>>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        state: ClaudeState,
    ) -> Self {
        Self {
            transport,
            credentials,
            config,
            catalogs,
            signatures: Arc::new(SignatureCache::default()),
            state,
            refresh_blocks: Mutex::new(BTreeMap::new()),
        }
    }
    pub fn with_signature_cache(mut self, signatures: Arc<SignatureCache>) -> Self {
        self.signatures = signatures;
        self
    }
    pub async fn prepare(
        &self,
        mut request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<PreparedExecution, ExecutionError> {
        cancelled(&cancel)?;
        let credential = self.prepare_auth(credential, cancel.clone()).await?;
        let base_model = thinking::parse_suffix(&request.model).model.to_owned();
        let info = self.catalogs.lookup_in(&base_model, "claude");
        let search = self
            .config
            .pointer("/upstream/claude/tool-search")
            .and_then(Value::as_bool)
            .unwrap_or_else(claude::client_tool_search_enabled);
        if request.source_format.as_ref() == "openai-response"
            && search
            && !tool_search::supported(&credential, &base_model)
        {
            request.payload = tool_search::strip(&request.payload)?;
            request.original_payload = tool_search::strip(&request.original_payload)?;
        }
        if request.source_format.as_ref() == "openai-response" {
            request.payload = compaction::expand(&request.payload)?;
            if !request.original_payload.is_empty() {
                request.original_payload = compaction::expand(&request.original_payload)?;
            }
        }
        let compact = request.source_format.as_ref() == "openai-response"
            && (compaction::requested(&request.path, &request.payload)
                || compaction::requested("", &request.original_payload));
        if compact {
            if !compaction::requested("", &request.payload)
                && compaction::requested("", &request.original_payload)
            {
                request.payload = request.original_payload.clone();
            }
            request.payload = compaction::summary(&request.payload)?;
            request.original_payload = request.payload.clone();
        }
        let source = request.source_format.as_ref();
        let count = request.operation.as_ref() == "count_tokens";
        let upstream_stream =
            !compact && !count && (request.stream || request.response_format.as_ref() != "claude");
        let translated = claude::hooks::request(
            &request,
            &base_model,
            upstream_stream,
            &context,
            info.as_deref(),
            search,
            &cancel,
        )
        .await?;
        let mut body: Value = serde_json::from_slice(&translated.body)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        if !body.is_object() {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "Claude request must be a JSON object",
            ));
        }
        body["model"] = json!(base_model);
        let original_payload = if request.original_payload.is_empty() {
            request.payload.clone()
        } else {
            request.original_payload.clone()
        };
        let original: Value = serde_json::from_slice(&original_payload)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        thinking_pipeline::apply(
            &mut body,
            ThinkingInput {
                model: &request.model,
                source_format: source,
                target_format: "claude",
                provider: "claude",
                model_info: info.as_deref(),
                source: Some(&original),
                summary: summary::extract(&original, source, false),
                configuration_updates_changed: translated.configuration_updates_changed,
            },
        )
        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        if let Some(messages) = body["messages"].as_array_mut() {
            for message in messages {
                if let Some(parts) = message["content"].as_array_mut() {
                    for part in parts {
                        if part["type"] == "thinking"
                            && part["signature"].as_str().is_none_or(str::is_empty)
                        {
                            if let Some(text) = part["thinking"].as_str() {
                                let signature = if let ClaudeState::Home(_) = &self.state {
                                    let key = format!(
                                        "cpa:signature:{}:{}:{}",
                                        state::hash(&credential.id),
                                        crate::translate::common::signature::model_group(
                                            &base_model
                                        ),
                                        state::hash(text)
                                    );
                                    match self.state.get(&key, &cancel).await? {
                                        Some(raw) => {
                                            self.state
                                                .cas(
                                                    &key,
                                                    Some(raw.clone()),
                                                    raw.clone(),
                                                    Duration::from_secs(604800),
                                                    &cancel,
                                                )
                                                .await?;
                                            Some(Arc::<str>::from(
                                                std::str::from_utf8(&raw).map_err(|e| {
                                                    failure(StatusCode::BAD_GATEWAY, e.to_string())
                                                })?,
                                            ))
                                        }
                                        None => None,
                                    }
                                } else {
                                    self.signatures.get(
                                        &credential.id,
                                        &base_model,
                                        text,
                                        Instant::now(),
                                    )
                                };
                                if let Some(signature) = signature {
                                    part["signature"] = json!(signature);
                                }
                            }
                        }
                    }
                }
            }
        }
        let policy = wire::policy(
            &credential,
            &self.config,
            &request.headers,
            &original,
            count,
        );
        let endpoint = endpoint(&credential, count)?;
        let direct = wire::first_party(&endpoint);
        let local_count = count && (!direct || wire::token(&credential).trim().is_empty());
        let mut prepared_state = PreparedState {
            owner: credential.id.to_string(),
            local_count,
            tool_search: search,
            ..Default::default()
        };
        if !count && policy.cloak && !detection::probe(&original) && !detection::helper(&original) {
            if let Some(session) = &context.session_id {
                prepared_state.diagnostics = self
                    .state
                    .begin_continuity(&credential.id, session, &body, true, &cancel)
                    .await?;
            }
        }
        if source == "claude"
            && !wire::oauth(&credential)
            && credential
                .attributes
                .get("api_key")
                .is_some_and(|v| !v.is_empty())
            && request.metadata.get("api_key_model_compat") == Some(&Value::Bool(true))
        {
            if let Some(session) = &context.session_id {
                let family = format!(
                    "claude:{}:{}",
                    &state::hash(&credential.id)[..16],
                    base_model
                );
                let snapshot = self
                    .state
                    .replay_snapshot(&family, session, &cancel)
                    .await?;
                prepared_state.replay_applied = ClaudeState::restore_replay(&mut body, &snapshot);
                prepared_state.replay = Some(snapshot);
            }
        }
        prepared_state.advisor_unknown_ids = self
            .state
            .strip_advisors(&mut body, &prepared_state.owner, &cancel)
            .await?;
        let date = self.session_date(&context, &cancel).await?;
        if !local_count {
            wire::cloak(&mut body, &credential, &policy, &context, count, &date)?;
        }
        if let Some(diagnostics) = &prepared_state.diagnostics {
            let helper = detection::probe(&original) || detection::helper(&original);
            diagnostics::billing(
                &mut body,
                if helper {
                    ""
                } else {
                    &diagnostics.previous_request
                },
                if helper { "" } else { &diagnostics.prompt_id },
            );
            if direct
                && policy.cli
                && !helper
                && self.config["claude-header-defaults"]["inject-diagnostics"] != false
            {
                body["diagnostics"] = json!({"previous_message_id":if diagnostics.previous_message.is_empty() { Value::Null } else { json!(diagnostics.previous_message) }});
            }
        }
        if !count {
            if body
                .get("max_tokens")
                .is_none_or(|v| v.is_null() || v.as_i64() == Some(0))
            {
                let max = info
                    .as_ref()
                    .and_then(|m| {
                        m.metadata
                            .get("max_completion_tokens")
                            .and_then(Value::as_i64)
                    })
                    .unwrap_or(1024);
                body["max_tokens"] = json!(max);
            }
            body["stream"] = json!(upstream_stream);
        }
        let explicit = original.get("prompt_cache_options").is_some();
        wire::cache(&mut body, !count && !policy.native, policy.cli, explicit);
        wire::sanitize(&mut body, &base_model);
        wire::normalize(&mut body, policy.native, count, direct, policy.cli)?;
        if compact {
            compaction::finalize_body(&mut body);
        }
        prepared_state.compact = compact;
        let translated_payload = Bytes::from(
            serde_json::to_vec(&body)
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
        if policy.cli && policy.cloak {
            prepared_state.aliases = aliases::remap(
                &mut body,
                if context.caller_scope.is_empty() {
                    "cpa-claude-mcp-default-caller"
                } else {
                    &context.caller_scope
                },
            );
        }
        let mut original_translated: Value = serde_json::from_slice(&translated.body)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        let explicit_max = match source {
            "openai" => {
                original.get("max_tokens").is_some()
                    || original.get("max_completion_tokens").is_some()
            }
            "openai-response" => original.get("max_output_tokens").is_some(),
            "gemini" => {
                original
                    .pointer("/generationConfig/maxOutputTokens")
                    .is_some()
                    || original
                        .pointer("/generation_config/max_output_tokens")
                        .is_some()
            }
            _ => original.get("max_tokens").is_some(),
        };
        if !explicit_max {
            original_translated
                .as_object_mut()
                .unwrap()
                .remove("max_tokens");
        }
        let payload_changes = payload::apply(
            &mut body,
            PayloadInput {
                config: &self.config,
                model: &base_model,
                requested_model: &context.requested_model,
                source_model_ids: &[],
                protocol: "claude",
                source_protocol: source,
                target_executor: "claude",
                root: "",
                original: Some(&original_translated),
                request_path: &request.path,
                headers: &request.headers,
                credential: Some(&credential),
                catalogs: &self.catalogs,
                tracked_paths: &["diagnostics", "betas"],
            },
        );
        let extra: Vec<String> = body
            .get("betas")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        body.as_object_mut().unwrap().remove("betas");
        wire::validate(&body, count, direct)?;
        let model: Arc<str> =
            Arc::from(body["model"].as_str().ok_or_else(|| {
                failure(StatusCode::BAD_REQUEST, "Claude model must be a string")
            })?);
        let tier: Arc<str> = Arc::from(
            body.get("service_tier")
                .or_else(|| body.get("speed"))
                .and_then(Value::as_str)
                .unwrap_or(""),
        );
        let mut headers = wire::headers(
            &request.headers,
            &credential,
            &endpoint,
            &body,
            &policy,
            &self.config,
            upstream_stream,
            count,
            &extra,
            &context,
        )?;
        let betas = headers
            .get("anthropic-beta")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let scope = state::hash(&format!(
            "claude\0{}://{}{}\0{}\0{}",
            endpoint.scheme(),
            endpoint.host_str().unwrap_or(""),
            endpoint.path(),
            credential.id,
            if context.caller_scope.is_empty() {
                "cpa-claude-thread-default-caller"
            } else {
                &context.caller_scope
            }
        ));
        let policy_hash = state::hash(&format!(
            "{}\0{}\0{}",
            self.config["claude-header-defaults"], policy.uncloak, policy.cli
        ));
        prepared_state.thread = self
            .state
            .bind_thread(
                &scope,
                &body,
                betas,
                &policy_hash,
                payload_changes.touched.contains("betas"),
                &extra.join(","),
                &cancel,
            )
            .await?;
        if let Some(thread) = &prepared_state.thread {
            if thread.betas.is_empty() {
                headers.remove("anthropic-beta");
            } else {
                headers.insert(
                    "anthropic-beta",
                    HeaderValue::from_str(&thread.betas)
                        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                );
            }
        }
        let mut body = Bytes::from(
            serde_json::to_vec(&body)
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
        if !count && (wire::oauth(&credential) || (policy.cli && direct)) {
            body = signing::sign(body)?;
        }
        Ok(PreparedExecution {
            request: PreparedRequest {
                method: Method::POST,
                url: endpoint,
                headers,
                body,
                proxy_override: request.proxy_override,
            },
            upstream_model: model,
            service_tier: tier,
            operation: request.operation,
            source_format: request.response_format,
            target_format: Arc::from("claude"),
            stream: request.stream,
            original_payload,
            translated_payload,
            observation: None,
            state: Some(crate::providers::PreparedState::Claude(Arc::new(
                prepared_state,
            ))),
            metadata: BTreeMap::new(),
        })
    }
    pub async fn execute(
        &self,
        mut prepared: PreparedExecution,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        cancelled(&cancel)?;
        let execution_state = match &prepared.state {
            Some(crate::providers::PreparedState::Claude(state)) => state.clone(),
            _ => {
                return Err(failure(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Claude prepared state missing",
                ));
            }
        };
        if execution_state.local_count {
            let count = tokens::count(&prepared.request.body)?;
            let bytes = Bytes::from(json!({"input_tokens":count}).to_string());
            if let Some(observation) = &prepared.observation {
                observation.mark_terminal();
                observation.replace_primary_detail(
                    json!({"input_tokens":0,"output_tokens":0,"total_tokens":0}),
                );
            }
            return Ok(ExecutionResponse {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: Body::from(claude::translate_count(
                    &prepared.source_format,
                    count,
                    bytes,
                )),
                incomplete: false,
                metadata: BTreeMap::new(),
            });
        }
        let request = crate::transport::request_from_prepared(
            &prepared.request,
            TransportProfile::ClaudeInference,
            proxy(&prepared.request, &credential),
            pool(&credential),
            wire::ordered_headers(&prepared.request.headers),
        );
        let capture = capture::begin(&context, &prepared.request, &credential);
        let response = tokio::select! {_ = cancel.cancelled()=>return Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),response=self.transport.send(request)=>response.map_err(|e| { if let Some(capture) = &capture { let _ = capture.record_error(&e.to_string()); } failure(StatusCode::BAD_GATEWAY,e.to_string()) })?};
        let status = response.status;
        let mut headers = response.headers;
        prepared.metadata.insert(
            "claude_upstream_request_id".into(),
            json!(
                headers
                    .get("request-id")
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or("")
            ),
        );
        let body = capture::response(capture, status, &headers, response.body);
        let body = sniff_gzip(body, cancel.clone())
            .await
            .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
        if !status.is_success() {
            let body = collect(body, cancel.clone()).await?;
            if execution_state.replay_applied
                && matches!(status.as_u16(), 400 | 422)
                && let Some(snapshot) = &execution_state.replay
                && String::from_utf8_lossy(&body)
                    .to_ascii_lowercase()
                    .contains("signature")
            {
                self.state.replay_clear(snapshot, &cancel).await?;
            }
            return Err(upstream_error(status, headers, body));
        }
        if let Some(observation) = &prepared.observation {
            observation.mark_accepted();
        }
        headers.remove(http::header::CONTENT_LENGTH);
        headers.remove(http::header::CONTENT_ENCODING);
        let restore = execution_state.aliases.clone();
        for id in &execution_state.advisor_unknown_ids {
            self.state
                .remember_advisor(id, &execution_state.owner, &cancel)
                .await?;
        }
        let state_store = self.state.clone();
        let body = if let Some(profile) = &execution_state.thread {
            let is_sse = headers
                .get(http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| v.contains("text/event-stream"));
            if (prepared.stream && !execution_state.compact) || is_sse {
                continuity::withhold_thread(
                    body,
                    state_store.clone(),
                    profile.clone(),
                    cancel.clone(),
                )
            } else {
                body
            }
        } else {
            body
        };
        if prepared.stream && !execution_state.compact {
            headers.insert(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            let input = body.into_data_stream();
            let state = ResponseState::new_with_tool_search(
                &prepared.source_format,
                &prepared.upstream_model,
                prepared.original_payload.clone(),
                prepared.translated_payload.clone(),
                &context,
                None,
                execution_state.tool_search,
            );
            let output = stream::unfold(
                (
                    input,
                    SseDecoder::default(),
                    state,
                    VecDeque::<Bytes>::new(),
                    false,
                    prepared,
                    context,
                    cancel,
                    restore,
                    self.signatures.clone(),
                    credential,
                    state_store,
                    execution_state,
                ),
                |(
                    mut input,
                    mut decoder,
                    mut translator,
                    mut queue,
                    mut ended,
                    prepared,
                    context,
                    cancel,
                    restore,
                    signatures,
                    credential,
                    state_store,
                    execution_state,
                )| async move {
                    loop {
                        if let Some(bytes) = queue.pop_front() {
                            return Some((
                                Ok::<Bytes, std::io::Error>(bytes),
                                (
                                    input,
                                    decoder,
                                    translator,
                                    queue,
                                    ended,
                                    prepared,
                                    context,
                                    cancel,
                                    restore,
                                    signatures,
                                    credential,
                                    state_store,
                                    execution_state,
                                ),
                            ));
                        }
                        if ended {
                            return None;
                        }
                        if let Some(frame) = decoder.next_frame() {
                            let frame = restore_frame(
                                frame,
                                &restore,
                                execution_state.response_model.as_deref(),
                            );
                            match claude::hooks::frame(frame, &mut translator, &context, &cancel)
                                .await
                            {
                                Ok(frames) => queue.extend(frames),
                                Err(error) => {
                                    ended = true;
                                    return Some((
                                        Err(std::io::Error::other(error.to_string())),
                                        (
                                            input,
                                            decoder,
                                            translator,
                                            queue,
                                            ended,
                                            prepared,
                                            context,
                                            cancel,
                                            restore,
                                            signatures,
                                            credential,
                                            state_store,
                                            execution_state,
                                        ),
                                    ));
                                }
                            }
                            if let Some(observation) = &prepared.observation {
                                if translator.terminal {
                                    if let Some(detail) =
                                        crate::usage::parse_claude(&translator.collected_message())
                                    {
                                        observation.replace_primary_detail(detail);
                                    }
                                    observation.mark_terminal();
                                }
                            }
                            if translator.terminal && !translator.failed {
                                let message = translator.collected_message();
                                remember_signatures(
                                    &signatures,
                                    &credential,
                                    &prepared.upstream_model,
                                    &message,
                                    &state_store,
                                )
                                .await;
                                if let Err(error) = commit_state(
                                    &state_store,
                                    &execution_state,
                                    &message,
                                    prepared.metadata["claude_upstream_request_id"]
                                        .as_str()
                                        .unwrap_or(""),
                                    &cancel,
                                )
                                .await
                                {
                                    ended = true;
                                    return Some((
                                        Err(std::io::Error::other(error.to_string())),
                                        (
                                            input,
                                            decoder,
                                            translator,
                                            queue,
                                            ended,
                                            prepared,
                                            context,
                                            cancel,
                                            restore,
                                            signatures,
                                            credential,
                                            state_store,
                                            execution_state,
                                        ),
                                    ));
                                }
                            }
                            continue;
                        }
                        let next = tokio::select! {_ = cancel.cancelled()=>{ended=true;None},next=input.next()=>next};
                        match next {
                            Some(Ok(chunk)) => decoder.push(&chunk),
                            Some(Err(error)) => {
                                ended = true;
                                return Some((
                                    Err(std::io::Error::other(error.to_string())),
                                    (
                                        input,
                                        decoder,
                                        translator,
                                        queue,
                                        ended,
                                        prepared,
                                        context,
                                        cancel,
                                        restore,
                                        signatures,
                                        credential,
                                        state_store,
                                        execution_state,
                                    ),
                                ));
                            }
                            None => {
                                ended = true;
                                if let Some(frame) = decoder.finish() {
                                    let frame = restore_frame(
                                        frame,
                                        &restore,
                                        execution_state.response_model.as_deref(),
                                    );
                                    if let Ok(frames) = claude::hooks::frame(
                                        frame,
                                        &mut translator,
                                        &context,
                                        &cancel,
                                    )
                                    .await
                                    {
                                        queue.extend(frames);
                                    }
                                    if translator.terminal && !translator.failed {
                                        let message = translator.collected_message();
                                        remember_signatures(
                                            &signatures,
                                            &credential,
                                            &prepared.upstream_model,
                                            &message,
                                            &state_store,
                                        )
                                        .await;
                                        if let Err(error) = commit_state(
                                            &state_store,
                                            &execution_state,
                                            &message,
                                            prepared.metadata["claude_upstream_request_id"]
                                                .as_str()
                                                .unwrap_or(""),
                                            &cancel,
                                        )
                                        .await
                                        {
                                            return Some((
                                                Err(std::io::Error::other(error.to_string())),
                                                (
                                                    input,
                                                    decoder,
                                                    translator,
                                                    queue,
                                                    ended,
                                                    prepared,
                                                    context,
                                                    cancel,
                                                    restore,
                                                    signatures,
                                                    credential,
                                                    state_store,
                                                    execution_state,
                                                ),
                                            ));
                                        }
                                    }
                                }
                                queue.extend(translator.finalize_tool_input());
                                if let Some(observation) = &prepared.observation {
                                    if translator.terminal {
                                        if let Some(detail) = crate::usage::parse_claude(
                                            &translator.collected_message(),
                                        ) {
                                            observation.replace_primary_detail(detail);
                                        }
                                        observation.mark_terminal();
                                    }
                                }
                                if !translator.terminal
                                    && !cancel.is_cancelled()
                                    && queue.is_empty()
                                {
                                    return Some((
                                        Err(std::io::Error::new(
                                            std::io::ErrorKind::UnexpectedEof,
                                            "upstream stream closed before message_stop",
                                        )),
                                        (
                                            input,
                                            decoder,
                                            translator,
                                            queue,
                                            ended,
                                            prepared,
                                            context,
                                            cancel,
                                            restore,
                                            signatures,
                                            credential,
                                            state_store,
                                            execution_state,
                                        ),
                                    ));
                                }
                            }
                        }
                    }
                },
            );
            return Ok(ExecutionResponse {
                status,
                headers,
                body: Body::from_stream(output),
                incomplete: false,
                metadata: BTreeMap::new(),
            });
        }
        let bytes = collect(body, cancel.clone()).await?;
        if prepared.operation.as_ref() == "count_tokens" {
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
            if let Some(observation) = &prepared.observation {
                observation.mark_terminal();
                if let Some(detail) = crate::usage::parse_claude(&json!({"usage":value})) {
                    observation.replace_primary_detail(detail);
                }
            }
            let count = value["input_tokens"].as_i64().unwrap_or(0);
            return Ok(ExecutionResponse {
                status,
                headers,
                body: Body::from(claude::translate_count(
                    &prepared.source_format,
                    count,
                    bytes,
                )),
                incomplete: false,
                metadata: BTreeMap::new(),
            });
        }
        let mut parsed = serde_json::from_slice::<Value>(&bytes).ok();
        if let Some(message) = &parsed {
            if let Some(message) = continuity::policy_refusal(message) {
                return Err(continuity::refusal_error(message));
            }
            remember_signatures(
                &self.signatures,
                &credential,
                &prepared.upstream_model,
                message,
                &self.state,
            )
            .await;
        }
        let bytes = if let Some(value) = parsed.as_mut() {
            aliases::restore(value, &restore);
            restore_model(value, execution_state.response_model.as_deref());
            Bytes::from(
                serde_json::to_vec(value)
                    .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?,
            )
        } else {
            restore_sse(bytes, &restore, execution_state.response_model.as_deref())
        };
        let message = if let Some(message) = &parsed {
            message.clone()
        } else {
            let mut state = ResponseState::new(
                "claude",
                &prepared.upstream_model,
                prepared.original_payload.clone(),
                prepared.translated_payload.clone(),
                &context,
                None,
            );
            let mut decoder = SseDecoder::default();
            decoder.push(&bytes);
            while let Some(frame) = decoder.next_frame().or_else(|| decoder.finish()) {
                let event: Value =
                    serde_json::from_slice(&claude::event_data(&frame)).unwrap_or(Value::Null);
                if let Some(message) = continuity::policy_refusal(&event) {
                    return Err(continuity::refusal_error(message));
                }
                if event["type"] == "error" {
                    return Err(failure(StatusCode::BAD_GATEWAY, event["error"].to_string()));
                }
                claude::translate_response(
                    "claude",
                    &prepared.upstream_model,
                    prepared.original_payload.clone(),
                    prepared.translated_payload.clone(),
                    frame,
                    &mut state,
                    &context,
                    None,
                )?;
            }
            if !state.terminal {
                let mut error = failure(
                    StatusCode::BAD_GATEWAY,
                    "upstream stream closed before message_stop",
                );
                error.accepted = true;
                error.stream_truncated = true;
                return Err(error);
            }
            let message = state.collected_message();
            remember_signatures(
                &self.signatures,
                &credential,
                &prepared.upstream_model,
                &message,
                &self.state,
            )
            .await;
            message
        };
        if let Some(observation) = &prepared.observation {
            if let Some(detail) = crate::usage::parse_claude(&message) {
                observation.replace_primary_detail(detail);
            }
            observation.mark_terminal();
        }
        if execution_state.compact {
            let message = &message;
            let body = compaction::response(&prepared.upstream_model, message, prepared.stream)?;
            commit_state(
                &state_store,
                &execution_state,
                message,
                prepared.metadata["claude_upstream_request_id"]
                    .as_str()
                    .unwrap_or(""),
                &cancel,
            )
            .await?;
            if prepared.stream {
                headers.insert(
                    http::header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream"),
                );
            }
            return Ok(ExecutionResponse {
                status,
                headers,
                body: Body::from(body),
                incomplete: false,
                metadata: BTreeMap::new(),
            });
        }
        let incomplete = parsed.as_ref().is_some_and(|v| {
            matches!(
                v["stop_reason"].as_str(),
                Some("max_tokens" | "model_context_window_exceeded")
            )
        });
        let mut translator = ResponseState::new_with_tool_search(
            &prepared.source_format,
            &prepared.upstream_model,
            prepared.original_payload.clone(),
            prepared.translated_payload.clone(),
            &context,
            None,
            execution_state.tool_search,
        );
        let converted = claude::hooks::nonstream(bytes, &mut translator, &context, &cancel).await?;
        commit_state(
            &state_store,
            &execution_state,
            &message,
            prepared.metadata["claude_upstream_request_id"]
                .as_str()
                .unwrap_or(""),
            &cancel,
        )
        .await?;
        Ok(ExecutionResponse {
            status,
            headers,
            body: Body::from(converted),
            incomplete,
            metadata: BTreeMap::new(),
        })
    }
    pub async fn http_request(
        &self,
        mut request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        wire::authenticate(&mut request.headers, &request.url, &credential)?;
        wire::custom_headers(&mut request.headers, &credential)?;
        let outbound = crate::transport::request_from_prepared(
            &request,
            TransportProfile::ClaudeInference,
            proxy(&request, &credential),
            pool(&credential),
            wire::ordered_headers(&request.headers),
        );
        let response = tokio::select! {_ = cancel.cancelled()=>return Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),response=self.transport.send(outbound)=>response.map_err(|e|failure(StatusCode::BAD_GATEWAY,e.to_string()))?};
        Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: response.body,
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }
    pub async fn refresh(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        if let ClaudeState::Home(client) = &self.state {
            return client.refresh_credential(credential, &cancel).await;
        }
        if wire::attr(&credential, "refresh_token").is_empty()
            && wire::attr(&credential, "refreshToken").is_empty()
        {
            return Ok(credential);
        }
        let credentials = self.credentials.as_ref().ok_or_else(|| {
            failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "Claude credential persistence is unavailable",
            )
        })?;
        credentials
            .refresh(credential, |current| async move {
                self.refresh_value(current, cancel)
                    .await
                    .map_err(|e| RuntimeError::Invalid(e.to_string()))
            })
            .await
            .map_err(|e| failure(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))
    }
    async fn refresh_value(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Value, ExecutionError> {
        if self
            .refresh_blocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&credential.id)
            .is_some_and(|until| *until > Instant::now())
        {
            return Err(failure(
                StatusCode::TOO_MANY_REQUESTS,
                "Claude token refresh temporarily blocked",
            ));
        }
        let refresh = wire::attr(&credential, "refresh_token");
        let refresh = if refresh.is_empty() {
            wire::attr(&credential, "refreshToken")
        } else {
            refresh
        };
        let payload = json!({"client_id":CLIENT_ID,"grant_type":"refresh_token","refresh_token":refresh,"scope":SCOPE});
        let mut response = None;
        for attempt in 0..3 {
            cancelled(&cancel)?;
            match self
                .oauth_json(
                    TOKEN_URL,
                    Method::POST,
                    Some(payload.clone()),
                    None,
                    &credential,
                    cancel.clone(),
                )
                .await
            {
                Ok(value) => {
                    response = Some(value);
                    break;
                }
                Err(error) => {
                    if error.status == StatusCode::TOO_MANY_REQUESTS {
                        let delay = error
                            .retry_after
                            .unwrap_or(Duration::from_secs(5))
                            .clamp(Duration::from_secs(5), Duration::from_secs(300));
                        self.refresh_blocks
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .insert(credential.id.clone(), Instant::now() + delay);
                        return Err(error);
                    }
                    if attempt == 2 || !error.status.is_server_error() {
                        return Err(error);
                    }
                    tokio::select! {_ = cancel.cancelled()=>return Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),_ = tokio::time::sleep(Duration::from_secs(1<<attempt))=>{}}
                }
            }
        }
        let response = response.ok_or_else(|| {
            failure(
                StatusCode::BAD_GATEWAY,
                "Claude OAuth refresh did not return a token",
            )
        })?;
        let access = response["access_token"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                failure(
                    StatusCode::BAD_GATEWAY,
                    "Claude token response omitted access_token",
                )
            })?;
        let refresh = response["refresh_token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(refresh);
        let expires = response["expires_in"].as_i64().ok_or_else(|| {
            failure(
                StatusCode::BAD_GATEWAY,
                "Claude token response omitted expires_in",
            )
        })?;
        let now = chrono::Utc::now();
        let expiry = now
            .checked_add_signed(chrono::Duration::seconds(expires))
            .ok_or_else(|| failure(StatusCode::BAD_GATEWAY, "Claude token expiry overflow"))?;
        let mut update = json!({"access_token":access,"refresh_token":refresh,"expired":expiry.to_rfc3339(),"last_refresh":now.to_rfc3339(),"type":"claude"});
        merge_profile(&mut update, &response, false);
        if let Ok(profile) = self
            .oauth_json(
                PROFILE_URL,
                Method::GET,
                None,
                Some(access),
                &credential,
                cancel,
            )
            .await
        {
            merge_profile(&mut update, &profile, true);
        }
        Ok(update)
    }
    async fn prepare_auth(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        if let ClaudeState::Home(client) = &self.state {
            return client.refresh_credential(credential, &cancel).await;
        }
        if !wire::oauth(&credential) {
            return Ok(credential);
        }
        let device = credential
            .metadata
            .get("claude_device_ids")
            .and_then(Value::as_array)
            .filter(|v| v.len() == 1)
            .and_then(|v| v[0].as_str())
            .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()));
        let account = credential
            .metadata
            .get("account_uuid")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty());
        if device && account {
            return Ok(credential);
        }
        let credentials = self.credentials.as_ref().ok_or_else(|| {
            failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "Claude OAuth identity needs durable credential storage",
            )
        })?;
        credentials
            .refresh(credential, |current| async move {
                let mut update = json!({});
                if !device {
                    let mut bytes = [0u8; 32];
                    getrandom::fill(&mut bytes)
                        .map_err(|e| RuntimeError::Invalid(e.to_string()))?;
                    let id = bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
                    update["claude_device_ids"] = json!([id]);
                }
                if !account {
                    let setup = ["skip_account_profile", "is_setup_token", "setup_token"]
                        .iter()
                        .any(|key| current.metadata.get(*key) == Some(&Value::Bool(true)))
                        || matches!(
                            wire::attr(&current, "auth_kind"),
                            "setup_token" | "setup-token"
                        );
                    if !setup {
                        match self
                            .oauth_json(
                                PROFILE_URL,
                                Method::GET,
                                None,
                                Some(wire::token(&current)),
                                &current,
                                cancel,
                            )
                            .await
                        {
                            Ok(profile) => merge_profile(&mut update, &profile, true),
                            Err(error) if error.status == StatusCode::FORBIDDEN => {}
                            Err(error) => return Err(RuntimeError::Invalid(error.to_string())),
                        }
                    }
                    if update.get("account_uuid").is_none() {
                        update["account_uuid"] =
                            json!(wire::stable_account(&format!("auth-id|{}", current.id)));
                    }
                    update["claude_account_profile_checked_at"] =
                        json!(chrono::Utc::now().to_rfc3339());
                }
                Ok(update)
            })
            .await
            .map_err(|e| failure(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))
    }
    async fn oauth_json(
        &self,
        endpoint: &str,
        method: Method,
        payload: Option<Value>,
        bearer: Option<&str>,
        credential: &CredentialSnapshot,
        cancel: CancellationToken,
    ) -> Result<Value, ExecutionError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static("application/json, text/plain, */*"),
        );
        headers.insert(
            http::header::USER_AGENT,
            HeaderValue::from_static("axios/1.13.6"),
        );
        if let Some(token) = bearer {
            headers.insert(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {token}"))
                    .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
            );
        }
        let request = TransportRequest {
            method,
            uri: endpoint.parse().map_err(|e: http::uri::InvalidUri| {
                failure(StatusCode::BAD_REQUEST, e.to_string())
            })?,
            headers,
            ordered_headers: vec![
                "Accept".into(),
                "Content-Type".into(),
                "User-Agent".into(),
                "Content-Length".into(),
                "Accept-Encoding".into(),
                "Host".into(),
                "Connection".into(),
            ],
            body: payload
                .map(|v| Bytes::from(v.to_string()))
                .unwrap_or_default(),
            profile: TransportProfile::ClaudeOAuth,
            proxy: if credential.proxy_url.is_empty() {
                ProxyConfig::Direct
            } else {
                ProxyConfig::Explicit(credential.proxy_url.clone())
            },
            tls: None,
            pool: ConnectionPool::Credential(credential.id.clone()),
            timeout: Some(Duration::from_secs(30)),
        };
        let response = tokio::select! {_ = cancel.cancelled()=>return Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),response=self.transport.send(request)=>response.map_err(|e|failure(StatusCode::BAD_GATEWAY,e.to_string()))?};
        let status = response.status;
        let headers = response.headers;
        let body = sniff_gzip(response.body, cancel.clone())
            .await
            .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
        let body = collect(body, cancel).await?;
        if !status.is_success() {
            return Err(upstream_error(status, headers, body));
        }
        serde_json::from_slice(&body).map_err(|e| {
            failure(
                StatusCode::BAD_GATEWAY,
                format!("invalid Claude OAuth response: {e}"),
            )
        })
    }
    async fn session_date(
        &self,
        context: &RequestContext,
        cancel: &CancellationToken,
    ) -> Result<String, ExecutionError> {
        let date = chrono::Local::now().format("%Y-%m-%d").to_string();
        if let Some(session) = &context.session_id {
            self.state.pin_date(session, &date, cancel).await
        } else {
            Ok(date)
        }
    }
}
fn endpoint(credential: &CredentialSnapshot, count: bool) -> Result<url::Url, ExecutionError> {
    let base = wire::attr(credential, "base_url");
    let base = if base.trim().is_empty() {
        "https://api.anthropic.com"
    } else {
        base.trim_end_matches('/')
    };
    url::Url::parse(&format!(
        "{base}/v1/messages{}?beta=true",
        if count { "/count_tokens" } else { "" }
    ))
    .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))
}
fn pool(credential: &CredentialSnapshot) -> ConnectionPool {
    if credential
        .attributes
        .get("connection_pool")
        .is_some_and(|s| s.contains("true"))
    {
        ConnectionPool::Credential(credential.id.clone())
    } else {
        ConnectionPool::Disabled
    }
}
fn proxy(request: &PreparedRequest, credential: &CredentialSnapshot) -> ProxyConfig {
    request.proxy_override.as_deref().map_or_else(
        || {
            if credential.proxy_url.is_empty() {
                ProxyConfig::Direct
            } else {
                ProxyConfig::Explicit(credential.proxy_url.clone())
            }
        },
        |value| {
            if matches!(value, "" | "none" | "direct") {
                ProxyConfig::Direct
            } else {
                ProxyConfig::Explicit(Arc::from(value))
            }
        },
    )
}
fn cancelled(cancel: &CancellationToken) -> Result<(), ExecutionError> {
    if cancel.is_cancelled() {
        Err(failure(StatusCode::REQUEST_TIMEOUT, "request cancelled"))
    } else {
        Ok(())
    }
}
async fn collect(body: Body, cancel: CancellationToken) -> Result<Bytes, ExecutionError> {
    tokio::select! {_ = cancel.cancelled()=>Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),bytes=body.collect()=>bytes.map(|v|v.to_bytes()).map_err(|e|failure(StatusCode::BAD_GATEWAY,e.to_string()))}
}
pub(crate) fn failure(status: StatusCode, message: impl Into<String>) -> ExecutionError {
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
    }
}
fn upstream_error(status: StatusCode, headers: HeaderMap, body: Bytes) -> ExecutionError {
    let message = String::from_utf8_lossy(&body).into_owned();
    let lower = message.to_lowercase();
    let request_scoped = status == StatusCode::TOO_MANY_REQUESTS
        && lower.contains("fast mode")
        && lower.contains("credits");
    let retry_after = headers
        .get(http::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .map(Duration::from_secs);
    ExecutionError {
        status,
        message: message.into(),
        body,
        headers,
        retry_after,
        request_scoped,
        credential_scoped: false,
        stream_truncated: false,
        transient_rate_limit: status == StatusCode::TOO_MANY_REQUESTS && !request_scoped,
        accepted: false,
        replay: Default::default(),
    }
}
fn merge_profile(update: &mut Value, profile: &Value, authoritative: bool) {
    for (path, key) in [
        ("/account/uuid", "account_uuid"),
        ("/account/email", "email"),
        ("/account/email_address", "email"),
        ("/organization/uuid", "organization_uuid"),
        ("/organization/name", "organization_name"),
        ("/organization/organization_type", "organization_type"),
        ("/organization/rate_limit_tier", "rate_limit_tier"),
    ] {
        if let Some(value) = profile
            .pointer(path)
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            update[key] = json!(value);
        } else if authoritative && matches!(key, "organization_type" | "rate_limit_tier") {
            update[key] = json!("");
        }
    }
}
fn restore_model(value: &mut Value, model: Option<&str>) -> bool {
    let Some(model) = model else { return false };
    let mut changed = false;
    for path in ["/model", "/message/model"] {
        if let Some(value) = value.pointer_mut(path) {
            if value.as_str() != Some(model) {
                *value = json!(model);
                changed = true;
            }
        }
    }
    changed
}
fn restore_frame(frame: Bytes, names: &BTreeMap<String, String>, model: Option<&str>) -> Bytes {
    if names.is_empty() && model.is_none() {
        return frame;
    }
    let payload = claude::event_data(&frame);
    let Ok(mut value) = serde_json::from_slice::<Value>(&payload) else {
        return frame;
    };
    if !restore_model(&mut value, model) && names.is_empty() {
        return frame;
    }
    aliases::restore(&mut value, names);
    let event = value["type"].as_str().unwrap_or("message");
    Bytes::from(format!("event: {event}\ndata: {value}\n\n"))
}
fn restore_sse(body: Bytes, names: &BTreeMap<String, String>, model: Option<&str>) -> Bytes {
    if names.is_empty() && model.is_none() {
        return body;
    }
    let mut decoder = SseDecoder::default();
    decoder.push(&body);
    let mut out = Vec::with_capacity(body.len());
    while let Some(frame) = decoder.next_frame().or_else(|| decoder.finish()) {
        out.extend_from_slice(&restore_frame(frame, names, model));
    }
    Bytes::from(out)
}
async fn remember_signatures(
    cache: &SignatureCache,
    credential: &CredentialSnapshot,
    model: &str,
    message: &Value,
    state: &ClaudeState,
) {
    if let Some(parts) = message["content"].as_array() {
        for part in parts {
            if part["type"] == "thinking" {
                if let (Some(text), Some(signature)) =
                    (part["thinking"].as_str(), part["signature"].as_str())
                {
                    if let ClaudeState::Home(_) = state {
                        if !text.is_empty() && signature.len() >= 50 {
                            let key = format!(
                                "cpa:signature:{}:{}:{}",
                                state::hash(&credential.id),
                                crate::translate::common::signature::model_group(model),
                                state::hash(text)
                            );
                            if let Err(error) = state
                                .set(
                                    &key,
                                    Bytes::copy_from_slice(signature.as_bytes()),
                                    Duration::from_secs(604800),
                                    false,
                                    &CancellationToken::new(),
                                )
                                .await
                            {
                                tracing::warn!(%error,"Claude signature persistence failed");
                            }
                        }
                        continue;
                    }
                    cache.put(
                        credential.id.clone(),
                        model,
                        text,
                        Arc::from(signature),
                        Instant::now(),
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn executor_transforms_match_pinned_go() {
        let fixtures: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/claude/executor.json"
        ))
        .unwrap();
        for fixture in fixtures["transforms"].as_array().unwrap() {
            let mut input = fixture["input"].clone();
            match fixture["name"].as_str().unwrap() {
                "cache_ttl" | "cache_limit" => wire::cache(&mut input, false, false, false),
                "forced_thinking" => {
                    wire::normalize(&mut input, false, false, false, false).unwrap()
                }
                "cch" => {
                    let signed = signing::sign(Bytes::from(input.to_string())).unwrap();
                    input = serde_json::from_slice(&signed).unwrap();
                }
                name => panic!("unknown oracle transform {name}"),
            }
            assert_eq!(input, fixture["output"], "{}", fixture["name"]);
        }
    }
    #[test]
    fn aliases_are_request_local_and_restore_declared_names() {
        let mut body = json!({"tools":[{"name":"weather.now","input_schema":{"type":"object"}},{"name":"mcp__caller__lookup","input_schema":{"type":"object"}}],"messages":[{"role":"assistant","content":[{"type":"tool_use","name":"weather.now","id":"call_1","input":{}}]}]});
        let original = body.clone();
        let reverse = aliases::remap(&mut body, "caller-a");
        assert_ne!(body["tools"][0]["name"], original["tools"][0]["name"]);
        assert_eq!(body["tools"][1]["name"], original["tools"][1]["name"]);
        aliases::restore(&mut body, &reverse);
        assert_eq!(body, original);
    }
    #[test]
    fn fast_credit_refusal_is_request_scoped_and_zero_retry_after_survives() {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::RETRY_AFTER, HeaderValue::from_static("0"));
        let error = upstream_error(
            StatusCode::TOO_MANY_REQUESTS,
            headers,
            Bytes::from_static(b"Usage credits are required for fast mode"),
        );
        assert!(error.request_scoped);
        assert!(!error.transient_rate_limit);
        assert_eq!(error.retry_after, Some(Duration::ZERO));
    }
}

async fn commit_state(
    store: &ClaudeState,
    state: &PreparedState,
    message: &Value,
    request_id: &str,
    cancel: &CancellationToken,
) -> Result<(), ExecutionError> {
    if let Some(diagnostics) = &state.diagnostics {
        store
            .commit_continuity(
                diagnostics,
                message["id"].as_str().unwrap_or(""),
                request_id,
                cancel,
            )
            .await?;
    }
    if let Some(profile) = &state.thread {
        store
            .commit_thread(profile, message["id"].as_str().unwrap_or(""), cancel)
            .await?;
    }
    if let Some(parts) = message["content"].as_array() {
        for part in parts {
            if let Some(id) = state::advisor_id(part) {
                store.remember_advisor(id, &state.owner, cancel).await?;
            }
        }
    }
    if let Some(snapshot) = &state.replay {
        store
            .replay_commit(snapshot, message["content"].clone(), cancel)
            .await?;
    }
    Ok(())
}
