// Native named OpenAI-compatible executor, ported from CLIProxyAPI (MIT).
pub mod compaction;
mod hooks;
pub(crate) mod reasoning;
pub use hooks::translate_request_with_hooks;
pub(crate) mod media;
pub(crate) mod streaming;
pub mod tokens;
use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedExecution,
        PreparedRequest, RequestContext,
    },
    home::HomeClient,
    registry::catalog::Catalogs,
    runtime::credentials::Credentials,
    translate::{
        common::{
            payload::{self, PayloadInput},
            thinking,
            thinking_pipeline::{self, ThinkingInput},
        },
        openai,
    },
    transport::{
        ConnectionPool, DispatchStatus, ProxyConfig, Transport, TransportProfile,
        request_from_prepared,
    },
};
use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::{
    borrow::Cow,
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct ReplaySnapshot {
    pub key: String,
    pub previous: Option<Bytes>,
    pub applied: bool,
}
#[derive(Clone, Debug)]
pub struct PreparedState {
    pub native_format: Arc<str>,
    pub response_format: Arc<str>,
    pub model: Arc<str>,
    pub context: Arc<RequestContext>,
    pub media: bool,
    pub local_count: bool,
    pub compaction: bool,
    pub kimi_replay: Option<ReplaySnapshot>,
    pub delegated_claude: Option<Arc<crate::providers::claude::PreparedState>>,
}
pub struct OpenAiCompatProvider {
    provider: Arc<str>,
    transport: Arc<Transport>,
    _credentials: Option<Arc<Credentials>>,
    config: Arc<Value>,
    catalogs: Arc<Catalogs>,
    home: Option<Arc<HomeClient>>,
}
impl OpenAiCompatProvider {
    pub fn new(
        provider: Arc<str>,
        transport: Arc<Transport>,
        credentials: Option<Arc<Credentials>>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<HomeClient>>,
    ) -> Self {
        Self {
            provider,
            transport,
            _credentials: credentials,
            config,
            catalogs,
            home,
        }
    }
    pub fn provider_id(&self) -> &str {
        &self.provider
    }
    pub fn request_to_format(&self, request: &ExecutionRequest) -> &'static str {
        if (request.path.ends_with("/responses/compact")
            || request.metadata.get("alt").and_then(Value::as_str) == Some("responses/compact"))
            && !request.stream
            && request.operation.as_ref() != "count_tokens"
        {
            "openai-response"
        } else {
            "openai"
        }
    }
    pub async fn prepare(
        &self,
        request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<PreparedExecution, ExecutionError> {
        self.prepare_with_credentials(request, credential, context, cancel, None)
            .await
    }
    pub(crate) async fn prepare_with_credentials(
        &self,
        mut request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        resolved: Option<(&str, &str)>,
    ) -> Result<PreparedExecution, ExecutionError> {
        cancelled(&cancel)?;
        let count = request.operation.as_ref() == "count_tokens";
        let compact_endpoint = request.path.ends_with("/responses/compact")
            || request.metadata.get("alt").and_then(Value::as_str) == Some("responses/compact");
        let client_stream = request.stream;
        let mut compaction = false;
        if request.source_format.as_ref() == "openai-response" {
            let preserve_foreign = compact_endpoint && !request.stream && !count;
            if !compact_endpoint || preserve_foreign {
                request.payload = compaction::expand(&request.payload, preserve_foreign)?;
                if !request.original_payload.is_empty() {
                    request.original_payload =
                        compaction::expand(&request.original_payload, preserve_foreign)?;
                }
            }
            compaction = !count
                && !compact_endpoint
                && (compaction::triggered(&request.payload)
                    || compaction::triggered(&request.original_payload));
            if compaction {
                let source = if (!compaction::triggered(&request.payload)
                    && compaction::triggered(&request.original_payload))
                    || request.payload.is_empty()
                {
                    &request.original_payload
                } else {
                    &request.payload
                };
                request.payload = compaction::summary(source)?;
                request.original_payload = Bytes::new();
                request.stream = false;
                request.response_format = Arc::from("openai-response");
            }
        }
        let base = credential
            .attributes
            .get("base_url")
            .map(|s| s.trim())
            .unwrap_or("");
        if base.is_empty() && !count && resolved.is_none() {
            return Err(failure(
                StatusCode::UNAUTHORIZED,
                "missing provider baseURL",
            ));
        }
        let bearer = resolved.map(|(_, bearer)| bearer).unwrap_or_else(|| {
            credential
                .attributes
                .get("api_key")
                .map(|s| s.trim())
                .unwrap_or("")
        });
        let native = self.request_to_format(&request);
        let is_media = matches!(request.operation.as_ref(), "images" | "audio" | "video");
        let suffix = if is_media {
            media_path(&request)
        } else if native == "openai-response" {
            "/responses/compact".into()
        } else {
            "/chat/completions".into()
        };
        let endpoint = if let Some((endpoint, _)) = resolved {
            endpoint.to_owned()
        } else if base.is_empty() {
            "http://localhost/chat/completions".into()
        } else {
            format!("{}{suffix}", base.trim_end_matches('/'))
        };
        let source = request.source_format.clone();
        let model = request.model.clone();
        let base_model = thinking::parse_suffix(&model).model;
        let path = request.path.clone();
        let headers = request.headers.clone();
        let original = if request.original_payload.is_empty() {
            request.payload.clone()
        } else {
            request.original_payload.clone()
        };
        let source_changed = request.payload != original;
        let wire_stream = request.stream;
        let compat = resolve_compat(&self.provider, &credential, &self.config, &request);
        let models = compat
            .as_ref()
            .and_then(|c| c.get("models"))
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let selected = model_options(models, base_model, &context.requested_model);
        let is_compat = selected.is_some_and(|m| m["is-compat"] == true || m["is_compat"] == true);
        let supports_cache_key = compat.as_ref().is_some_and(|c| {
            c["support-prompt-cache-key"] == true || c["support_prompt_cache_key"] == true
        });
        let parse_once = !is_media
            && source.as_ref() == "openai"
            && native == "openai"
            && request.payload == original
            && context
                .translation_hooks
                .as_ref()
                .is_none_or(|hooks| !hooks.has_request_normalizer());
        let working_source = if !is_media
            && !parse_once
            && (source.as_ref() == "openai-response" || supports_cache_key)
        {
            serde_json::from_slice::<Value>(&request.payload).ok()
        } else {
            None
        };
        let summary_source = if !is_media
            && !parse_once
            && working_source.is_none()
            && (source.as_ref() != native || source_changed)
        {
            serde_json::from_slice::<Value>(&request.payload).ok()
        } else {
            None
        };
        let (baseline, parsed) = if parse_once {
            let mut body: Value = serde_json::from_slice(&request.payload)
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
            if body.is_object() && body["model"].as_str() != Some(base_model) {
                body["model"] = json!(base_model);
            }
            let baseline = self.config.get("payload").map(|_| body.clone());
            (Bytes::new(), Some((body, baseline)))
        } else if is_media {
            (original.clone(), None)
        } else {
            let original_result = translate_request_with_hooks(
                &source,
                native,
                base_model,
                original.clone(),
                wire_stream,
                is_compat,
                &context,
                cancel.clone(),
            )
            .await;
            let baseline = if request.payload == original {
                original_result?
            } else {
                original_result.unwrap_or_else(|_| original.clone())
            };
            (baseline, None)
        };
        if !is_media {
            if !parse_once {
                request.payload = if request.payload == original {
                    baseline.clone()
                } else {
                    translate_request_with_hooks(
                        &source,
                        native,
                        base_model,
                        request.payload.clone(),
                        wire_stream,
                        is_compat,
                        &context,
                        cancel.clone(),
                    )
                    .await?
                };
            }
            request.source_format = Arc::from(native);
            request.original_payload = original.clone();
        }
        let mut prepared = if is_media {
            media::prepare(
                request,
                credential.clone(),
                context.clone(),
                &endpoint,
                bearer,
                &cancel,
            )
            .await?
        } else if native == "openai-response" {
            prepare_compatible_request(
                request,
                credential.clone(),
                context.clone(),
                &endpoint,
                bearer,
            )?
        } else {
            let body = request.payload.clone();
            prepare_native_request(
                request,
                credential.clone(),
                context.clone(),
                &endpoint,
                bearer,
                native,
                body,
            )?
        };
        if !is_media {
            let (mut body, baseline) = if let Some(parsed) = parsed {
                parsed
            } else {
                let body: Value = serde_json::from_slice(&prepared.request.body)
                    .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
                let baseline = if prepared.request.body == baseline {
                    body.clone()
                } else {
                    serde_json::from_slice(&baseline).unwrap_or(Value::Null)
                };
                (body, Some(baseline))
            };
            let info = self.catalogs.lookup_in(base_model, &self.provider);
            let summary = super::request_summary::request_summary(
                &body,
                working_source
                    .as_ref()
                    .or(summary_source.as_ref())
                    .unwrap_or(&body),
                if source_changed { &original } else { &[] },
                &source,
                native,
                info.as_deref(),
            );
            let explicit_cache_key = if supports_cache_key && native == "openai" && !count {
                working_source
                    .as_ref()
                    .or_else(|| parse_once.then_some(&body))
                    .and_then(|source| source.get("prompt_cache_key"))
                    .and_then(Value::as_str)
                    .filter(|key| !key.trim().is_empty())
                    .map(|key| key.trim().to_owned())
                    .or_else(|| {
                        serde_json::from_slice::<Value>(&original)
                            .ok()?
                            .get("prompt_cache_key")?
                            .as_str()
                            .filter(|key| !key.trim().is_empty())
                            .map(|key| key.trim().to_owned())
                    })
                    .or_else(|| {
                        body["prompt_cache_key"]
                            .as_str()
                            .filter(|key| !key.trim().is_empty())
                            .map(|key| key.trim().to_owned())
                    })
            } else {
                None
            };
            // Hooks may change the model; native preparation still uses the selected model.
            if native == "openai" && body.is_object() && body["model"].as_str() != Some(base_model)
            {
                body["model"] = json!(base_model);
            }
            thinking_pipeline::apply_with_plugins(
                &mut body,
                ThinkingInput {
                    model: &model,
                    source_format: &source,
                    target_format: native,
                    provider: &self.provider,
                    model_info: info.as_deref(),
                    source: working_source.as_ref(),
                    summary,
                    configuration_updates_changed: false,
                },
                context.translation_hooks.as_deref(),
                cancel.clone(),
            )
            .await
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
            if native == "openai" && !count {
                normalize_max_tokens(
                    &mut body,
                    selected.is_some_and(|m| {
                        m["use-max-completion-tokens"] == true
                            || m["use_max_completion_tokens"] == true
                    }),
                );
                if selected.is_some_and(|m| {
                    m.get("input-modalities")
                        .or_else(|| m.get("input_modalities"))
                        .and_then(Value::as_array)
                        .is_some_and(|a| {
                            a.iter()
                                .any(|v| v.as_str().is_some_and(|s| s.eq_ignore_ascii_case("text")))
                                && !a.iter().any(|v| {
                                    v.as_str().is_some_and(|s| s.eq_ignore_ascii_case("image"))
                                })
                        })
                }) {
                    text_only_tool_results(&mut body);
                }
                if supports_cache_key {
                    if let Some(key) = explicit_cache_key {
                        body["prompt_cache_key"] = json!(key);
                    } else if body["prompt_cache_key"]
                        .as_str()
                        .is_none_or(|s| s.trim().is_empty())
                        && let Some(session) = &context.session_id
                    {
                        let identity = format!(
                            "cli-proxy-api:openai-compat:prompt-cache\0{}\0{}\0{}\0{session}",
                            self.provider.trim().to_lowercase(),
                            base_model.to_lowercase(),
                            source.trim().to_lowercase()
                        );
                        body["prompt_cache_key"] = json!(
                            uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_OID, identity.as_bytes())
                                .to_string()
                        );
                    }
                }
                if wire_stream {
                    if !body["stream_options"].is_object() {
                        body["stream_options"] = json!({});
                    }
                    body["stream_options"]["include_usage"] = json!(true);
                }
            } else if native == "openai-response" {
                body.as_object_mut()
                    .ok_or_else(|| failure(StatusCode::BAD_REQUEST, "request must be an object"))?
                    .remove("stream");
                if compact_endpoint {
                    reasoning::sanitize(&mut body, base_model, &context.requested_model, base);
                }
                let original: Value =
                    serde_json::from_slice(&prepared.original_payload).unwrap_or(Value::Null);
                crate::providers::meta::patch::normalize_request(&mut body, &original)?;
            }
            payload::apply(
                &mut body,
                PayloadInput {
                    config: &self.config,
                    model: base_model,
                    requested_model: &context.requested_model,
                    source_model_ids: &[],
                    protocol: native,
                    source_protocol: &source,
                    target_executor: &self.provider,
                    root: "",
                    original: baseline.as_ref(),
                    request_path: &path,
                    headers: &headers,
                    credential: Some(&credential),
                    catalogs: &self.catalogs,
                    tracked_paths: &[],
                },
            );
            freeze_json(&mut prepared, body)?;
        } else {
            media::apply_payload(
                &mut prepared,
                &self.config,
                &self.catalogs,
                &credential,
                &context,
                &source,
                &path,
                &headers,
                &cancel,
            )
            .await?;
        }
        if compaction {
            prepared.stream = client_stream;
            if let Some(crate::providers::PreparedState::OpenAi(state)) = &mut prepared.state {
                Arc::make_mut(state).compaction = true;
            }
        }
        Ok(prepared)
    }
    pub async fn execute(
        &self,
        prepared: PreparedExecution,
        credential: Arc<CredentialSnapshot>,
        _context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        execute_compatible_request(&self.transport, prepared, credential, cancel).await
    }
    pub async fn http_request(
        &self,
        mut request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        if let Some(key) = credential
            .attributes
            .get("api_key")
            .filter(|s| !s.trim().is_empty())
        {
            insert_header(
                &mut request.headers,
                header::AUTHORIZATION,
                &format!("Bearer {}", key.trim()),
            )?;
        }
        if !request.headers.contains_key(header::USER_AGENT) {
            request.headers.insert(
                header::USER_AGENT,
                HeaderValue::from_static("cli-proxy-openai-compat"),
            );
        }
        custom_headers(&mut request.headers, &credential, &HeaderMap::new(), None)?;
        send_raw(&self.transport, request, credential, cancel).await
    }
    pub async fn refresh(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        if let Some(home) = &self.home {
            return home.refresh_credential(credential, &cancel).await;
        }
        if self.config.pointer("/home/enabled") == Some(&Value::Bool(true)) {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home control center unavailable",
            ));
        }
        if ["refresh_token", "refreshToken"].iter().any(|key| {
            credential
                .metadata
                .get(*key)
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty())
        }) {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                format!(
                    "openai compat executor cannot refresh oauth credentials for provider {}",
                    self.provider
                ),
            ));
        }
        Ok(credential)
    }
}

pub fn prepare_compatible_request(
    request: ExecutionRequest,
    credential: Arc<CredentialSnapshot>,
    context: Arc<RequestContext>,
    endpoint: &str,
    bearer: &str,
) -> Result<PreparedExecution, ExecutionError> {
    let model = thinking::parse_suffix(&request.model).model;
    let compact = endpoint
        .trim_end_matches('/')
        .ends_with("/responses/compact");
    let native = if compact { "openai-response" } else { "openai" };
    let body = if compact {
        let mut v: Value = serde_json::from_slice(&request.payload)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        v["model"] = json!(model);
        v.as_object_mut()
            .ok_or_else(|| failure(StatusCode::BAD_REQUEST, "request must be an object"))?
            .remove("stream");
        Bytes::from(v.to_string())
    } else {
        openai::translate_request(
            &request.source_format,
            &model,
            request.payload.clone(),
            request.stream,
            &context,
            None,
        )?
        .body
    };
    let mut prepared =
        prepare_native_request(request, credential, context, endpoint, bearer, native, body)?;
    prepared.service_tier = serde_json::from_slice::<Value>(&prepared.request.body)
        .ok()
        .and_then(|v| v["service_tier"].as_str().map(Arc::from))
        .unwrap_or_else(|| Arc::from(""));
    Ok(prepared)
}

fn prepare_native_request(
    request: ExecutionRequest,
    credential: Arc<CredentialSnapshot>,
    context: Arc<RequestContext>,
    endpoint: &str,
    bearer: &str,
    native: &str,
    body: Bytes,
) -> Result<PreparedExecution, ExecutionError> {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    if !bearer.is_empty() {
        insert_header(
            &mut headers,
            header::AUTHORIZATION,
            &format!("Bearer {bearer}"),
        )?;
    }
    let ua = request
        .headers
        .get(header::USER_AGENT)
        .cloned()
        .unwrap_or(HeaderValue::from_static("cli-proxy-openai-compat"));
    headers.insert(header::USER_AGENT, ua);
    if request.stream {
        headers.insert(
            header::ACCEPT,
            HeaderValue::from_static("text/event-stream"),
        );
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    }
    custom_headers(
        &mut headers,
        &credential,
        &request.headers,
        context.session_id.as_deref(),
    )?;
    let state = PreparedState {
        native_format: Arc::from(native),
        response_format: request.response_format.clone(),
        model: request.model.clone(),
        context,
        media: false,
        local_count: request.operation.as_ref() == "count_tokens",
        kimi_replay: None,
        compaction: false,
        delegated_claude: None,
    };
    let mut url =
        url::Url::parse(endpoint).map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
    if !request.query.is_empty() {
        url.query_pairs_mut().extend_pairs(&request.query);
    }
    Ok(PreparedExecution {
        request: PreparedRequest {
            method: Method::POST,
            url,
            headers,
            body: body.clone(),
            proxy_override: request.proxy_override,
        },
        upstream_model: Arc::from(thinking::parse_suffix(&request.model).model),
        service_tier: Arc::from(""),
        operation: request.operation,
        source_format: request.response_format,
        target_format: Arc::from(native),
        stream: request.stream,
        original_payload: if request.original_payload.is_empty() {
            request.payload
        } else {
            request.original_payload
        },
        translated_payload: body,
        observation: None,
        metadata: request.metadata,
        state: Some(crate::providers::PreparedState::OpenAi(Arc::new(state))),
    })
}
pub async fn execute_compatible_request(
    transport: &Transport,
    prepared: PreparedExecution,
    credential: Arc<CredentialSnapshot>,
    cancel: CancellationToken,
) -> Result<ExecutionResponse, ExecutionError> {
    execute_request(transport, prepared, credential, cancel, false).await
}
pub(crate) async fn execute_request(
    transport: &Transport,
    prepared: PreparedExecution,
    credential: Arc<CredentialSnapshot>,
    cancel: CancellationToken,
    kimi: bool,
) -> Result<ExecutionResponse, ExecutionError> {
    cancelled(&cancel)?;
    let state = match &prepared.state {
        Some(crate::providers::PreparedState::OpenAi(state)) => state.clone(),
        _ => {
            return Err(failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "OpenAI prepared state missing",
            ));
        }
    };
    if state.local_count {
        let count = tokens::count_chat_tokens(&prepared.upstream_model, &prepared.request.body)?;
        let raw = Bytes::from(
            json!({"usage":{"prompt_tokens":count,"completion_tokens":0,"total_tokens":count}})
                .to_string(),
        );
        if let Some(observation) = &prepared.observation {
            observation.mark_terminal();
            observation.replace_primary_detail(
                json!({"input_tokens":0,"output_tokens":0,"total_tokens":0}),
            );
        }
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        return Ok(ExecutionResponse {
            status: StatusCode::OK,
            headers,
            body: Body::from(openai::translate_count(&state.response_format, count, raw)),
            incomplete: false,
            metadata: BTreeMap::new(),
        });
    }
    let image_request = if state.media && prepared.operation.as_ref() == "images" {
        Some(media::image_observation_request(&prepared.request, &cancel).await?)
    } else {
        None
    };
    let attempt = state.context.request_capture.as_ref().and_then(|capture| {
        capture
            .record_api_request(crate::logging::UpstreamRequest {
                url: prepared.request.url.as_str(),
                method: prepared.request.method.as_str(),
                headers: &prepared.request.headers,
                body: &prepared.request.body,
                provider: &credential.provider,
                auth_id: &credential.id,
                auth_label: &credential.label,
                auth_type: "apikey",
                auth_value: credential
                    .attributes
                    .get("api_key")
                    .map(String::as_str)
                    .unwrap_or(""),
            })
            .unwrap_or_else(|error| {
                tracing::warn!(%error,"upstream request capture failed");
                None
            })
    });
    let outbound = request_from_prepared(
        &prepared.request,
        TransportProfile::Standard,
        proxy(&prepared.request, &credential),
        ConnectionPool::for_credential(&credential),
        Vec::new(),
    );
    let mut response = tokio::select! {biased;_ = cancel.cancelled()=>return Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),response=transport.send_with_dispatch(outbound)=>match response{Ok(r)=>r,Err(e)=>{let mut err=failure(StatusCode::BAD_GATEWAY,e.to_string());err.accepted=e.dispatch==DispatchStatus::MayHaveDispatched;if err.accepted&&let Some(observation)=&prepared.observation{observation.mark_accepted();}return Err(err);}}};
    prepared.observe_response_headers(&response.headers);
    if !prepared.stream || state.compaction {
        if let Some(observation) = &prepared.observation {
            observation.observe_first_byte();
        }
    }
    if let Some(attempt) = &attempt {
        let _ = attempt.response_metadata(response.status.as_u16(), &response.headers);
    }
    if !response.status.is_success() {
        let status = response.status;
        let headers = response.headers;
        let body = collect_body(response.body, &cancel).await?;
        if let Some(attempt) = &attempt {
            let _ = attempt.append_response_chunk(&body);
        }
        return Err(upstream_error(status, headers, body, SystemTime::now()));
    }
    if let Some(observation) = &prepared.observation {
        observation.mark_accepted();
    }
    if prepared.stream && !state.compaction {
        return streaming::response_with_policy(
            prepared,
            state,
            response,
            cancel,
            attempt,
            kimi,
            image_request,
        );
    }
    if state.media
        && matches!(prepared.operation.as_ref(), "audio" | "video")
        && !response
            .headers
            .get(header::CONTENT_TYPE)
            .and_then(|h| h.to_str().ok())
            .is_some_and(|s| s.contains("json"))
    {
        return Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: streaming::cancel_body(response.body, cancel, prepared.observation),
            incomplete: false,
            metadata: BTreeMap::new(),
        });
    }
    let raw = collect_body(response.body, &cancel).await?;
    if let Some(attempt) = &attempt {
        let _ = attempt.append_response_chunk(&raw);
    }
    if let Ok(value) = serde_json::from_slice::<Value>(&raw) {
        if let Some(observation) = &prepared.observation {
            streaming::observe_response_model(observation, &value);
            let detail = if prepared.operation.as_ref() == "images" {
                crate::usage::parse_openai_image(
                    &value,
                    image_request.as_ref().unwrap_or(&Value::Null),
                )
            } else if state.native_format.as_ref() == "openai-response" {
                crate::usage::parse_codex(&value)
            } else {
                crate::usage::parse_openai(&value)
            };
            if let Some(detail) = detail {
                observation.replace_primary_detail(detail);
            }
            observation.mark_terminal();
        }
    }
    let passthrough = kimi
        && state.native_format.as_ref() == "openai-response"
        && state.native_format == state.response_format;
    let raw = if state.media || passthrough {
        raw
    } else {
        hooks::response_before(&state, &prepared, raw, cancel.clone()).await
    };
    let raw = if !state.media && state.native_format.as_ref() == "openai-response" {
        let mut original: Value =
            serde_json::from_slice(&prepared.original_payload).unwrap_or(Value::Null);
        let names = crate::providers::meta::patch::normalize_request(
            &mut original,
            &serde_json::from_slice(&prepared.original_payload).unwrap_or(Value::Null),
        )?;
        if names.is_empty() {
            raw
        } else {
            let mut bridge = crate::providers::meta::patch::Bridge::for_request(
                &names,
                &prepared.original_payload,
            );
            let value: Value = serde_json::from_slice(&raw)
                .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
            let events = bridge.transform(json!({"type":"response.completed","response":value}))?;
            bridge.finish()?;
            Bytes::from(
                events
                    .last()
                    .and_then(|e| e.get("response"))
                    .unwrap_or(&Value::Null)
                    .to_string(),
            )
        }
    } else {
        raw
    };
    let native_response = if state.native_format.as_ref() == "openai-response" {
        state.native_format != state.response_format
            && crate::translate::codex::Pair::from_format(&state.response_format, "codex").is_some()
    } else {
        openai::Pair::from_format(&state.response_format, "openai").is_some()
    };
    let body = if state.media {
        raw
    } else if state.native_format.as_ref() == "openai-response"
        && state.response_format.as_ref() == "interactions"
    {
        crate::translate::codex::openai_responses::translate_interactions_nonstream(
            &state.model,
            raw,
        )
    } else if state.native_format.as_ref() == "openai-response" {
        if state.native_format == state.response_format {
            raw
        } else if let Some(pair) =
            crate::translate::codex::Pair::from_format(&state.response_format, "codex")
        {
            crate::translate::codex::translate_nonstream(
                pair,
                &state.model,
                prepared.original_payload.clone(),
                prepared.translated_payload.clone(),
                raw,
            )
        } else {
            raw
        }
    } else {
        openai::translate_nonstream(
            &state.response_format,
            &state.model,
            prepared.original_payload.clone(),
            prepared.translated_payload.clone(),
            raw,
            &state.context,
            None,
        )?
    };
    let body = if state.media || passthrough {
        body
    } else {
        hooks::response_after(&state, &prepared, body, native_response, cancel).await
    };
    let body = if state.compaction {
        compaction::response(
            thinking::parse_suffix(&state.model).model,
            &body,
            prepared.stream,
        )?
    } else {
        body
    };
    if state.compaction && prepared.stream {
        response.headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
    }
    Ok(ExecutionResponse {
        status: response.status,
        headers: response.headers,
        body: Body::from(body),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}
pub(crate) async fn send_raw(
    transport: &Transport,
    request: PreparedRequest,
    credential: Arc<CredentialSnapshot>,
    cancel: CancellationToken,
) -> Result<ExecutionResponse, ExecutionError> {
    let outbound = request_from_prepared(
        &request,
        TransportProfile::Standard,
        proxy(&request, &credential),
        ConnectionPool::for_credential(&credential),
        Vec::new(),
    );
    let response = tokio::select! {_ = cancel.cancelled()=>return Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),r=transport.send(outbound)=>r.map_err(|e|failure(StatusCode::BAD_GATEWAY,e.to_string()))?};
    Ok(ExecutionResponse {
        status: response.status,
        headers: response.headers,
        body: streaming::cancel_body(response.body, cancel, None),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}
pub(crate) async fn collect_body(
    body: Body,
    cancel: &CancellationToken,
) -> Result<Bytes, ExecutionError> {
    tokio::select! {_ = cancel.cancelled()=>Err(failure(StatusCode::REQUEST_TIMEOUT,"request cancelled")),body=body.collect()=>body.map(|b|b.to_bytes()).map_err(|e|{let mut e=failure(StatusCode::BAD_GATEWAY,e.to_string());e.accepted=true;e})}
}
pub(crate) fn freeze_json(
    prepared: &mut PreparedExecution,
    body: Value,
) -> Result<(), ExecutionError> {
    prepared.upstream_model = body["model"]
        .as_str()
        .map(Arc::from)
        .unwrap_or_else(|| prepared.upstream_model.clone());
    prepared.service_tier = body["service_tier"]
        .as_str()
        .map(Arc::from)
        .unwrap_or_else(|| Arc::from(""));
    prepared.request.body = Bytes::from(
        serde_json::to_vec(&body).map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
    );
    prepared.translated_payload = prepared.request.body.clone();
    Ok(())
}
pub(crate) fn cancelled(cancel: &CancellationToken) -> Result<(), ExecutionError> {
    if cancel.is_cancelled() {
        Err(failure(StatusCode::REQUEST_TIMEOUT, "request cancelled"))
    } else {
        Ok(())
    }
}
pub(crate) fn insert_header(
    headers: &mut HeaderMap,
    name: impl http::header::IntoHeaderName,
    value: &str,
) -> Result<(), ExecutionError> {
    headers.insert(
        name,
        HeaderValue::from_str(value)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
    );
    Ok(())
}
pub(crate) fn custom_headers(
    target: &mut HeaderMap,
    credential: &CredentialSnapshot,
    incoming: &HeaderMap,
    session: Option<&str>,
) -> Result<(), ExecutionError> {
    for (key, value) in &credential.attributes {
        let Some(name) = key
            .strip_prefix("header:")
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let mut value = value.trim().to_owned();
        if value.is_empty() {
            continue;
        }
        if value.to_ascii_uppercase().contains("$CPA-SESSION-ID") {
            let Some(session) = session.filter(|s| !s.is_empty()) else {
                continue;
            };
            let mut offset = 0;
            while let Some(pos) = value[offset..].to_ascii_uppercase().find("$CPA-SESSION-ID") {
                let pos = offset + pos;
                value.replace_range(pos..pos + 15, session);
                offset = pos + session.len();
            }
        } else if let Some(variable) = value.strip_prefix('$') {
            let Some(v) = incoming
                .get(variable.trim())
                .and_then(|v| v.to_str().ok())
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            value = v.into();
        }
        let name = http::HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        insert_header(target, name, &value)?;
    }
    Ok(())
}
pub(crate) fn proxy(request: &PreparedRequest, credential: &CredentialSnapshot) -> ProxyConfig {
    match request
        .proxy_override
        .as_deref()
        .or_else(|| (!credential.proxy_url.is_empty()).then_some(credential.proxy_url.as_ref()))
    {
        Some("none" | "direct") => ProxyConfig::Direct,
        Some("") | None => ProxyConfig::Inherit,
        Some(v) => ProxyConfig::Explicit(Arc::from(v)),
    }
}
pub(crate) fn failure(status: StatusCode, message: impl Into<String>) -> ExecutionError {
    let message = message.into();
    ExecutionError {
        status,
        body: Bytes::from(message.clone()),
        message: message.into(),
        headers: HeaderMap::new(),
        retry_after: None,
        request_scoped: false,
        stream_truncated: false,
        credential_scoped: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
pub fn upstream_error(
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    now: SystemTime,
) -> ExecutionError {
    let retry_after = if status == StatusCode::TOO_MANY_REQUESTS {
        headers
            .get(header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| {
                let raw = v.trim();
                if let Ok(seconds) = raw.parse::<u64>() {
                    return Some(Duration::from_nanos(
                        seconds.saturating_mul(1_000_000_000).min(i64::MAX as u64),
                    ));
                }
                chrono::DateTime::parse_from_rfc2822(raw).ok().map(|date| {
                    SystemTime::from(date.with_timezone(&chrono::Utc))
                        .duration_since(now)
                        .unwrap_or_default()
                })
            })
            .or_else(|| {
                let v: Value = serde_json::from_slice(&body).ok()?;
                let code = v["error"]["code"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .to_lowercase();
                let message = v["error"]["message"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .to_lowercase();
                (code.contains("tpmratelimitexceeded")
                    || message.contains("tokens per minute")
                        && message.contains("limit")
                        && message.contains("exceeded"))
                .then_some(Duration::from_secs(60))
            })
    } else {
        None
    };
    ExecutionError {
        status,
        message: String::from_utf8_lossy(&body).into_owned().into(),
        body,
        headers,
        retry_after,
        request_scoped: false,
        stream_truncated: false,
        credential_scoped: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
fn resolve_compat<'a>(
    provider: &str,
    credential: &CredentialSnapshot,
    config: &'a Value,
    request: &ExecutionRequest,
) -> Option<Cow<'a, Value>> {
    if config.pointer("/home/enabled") == Some(&Value::Bool(true)) {
        let mut options = credential
            .metadata
            .get("credential_options")
            .cloned()
            .unwrap_or(Value::Null);
        if let Some(raw) = credential
            .attributes
            .get("support_prompt_cache_key")
            .and_then(|s| s.parse::<bool>().ok())
        {
            if !options.is_object() {
                options = json!({});
            }
            options["support-prompt-cache-key"] = json!(raw);
        }
        if let Some(model) = request.metadata.get("home_model_options") {
            if !options.is_object() {
                options = json!({});
            }
            options["models"] = json!([model]);
        }
        if options.is_object() {
            return Some(Cow::Owned(options));
        }
    }
    let entries = config
        .get("openai-compatibility")
        .or_else(|| config.get("openai_compatibility"))
        .and_then(Value::as_array)?;
    if let Some(index) = credential
        .attributes
        .get("config_index")
        .and_then(|s| s.trim().parse::<usize>().ok())
        .filter(|_| {
            credential
                .attributes
                .get("source")
                .is_some_and(|s| s == "config" || s.starts_with("config:"))
                || credential
                    .attributes
                    .get("auth_source")
                    .is_some_and(|s| s == "config")
        })
    {
        if let Some(entry) = entries.get(index).filter(|e| e["disabled"] != true) {
            return Some(Cow::Borrowed(entry));
        }
    }
    entries
        .iter()
        .find(|e| {
            e["disabled"] != true
                && [
                    credential.attributes.get("compat_name").map(String::as_str),
                    credential
                        .attributes
                        .get("provider_key")
                        .map(String::as_str),
                    Some(credential.provider.as_ref()),
                    Some(provider),
                ]
                .into_iter()
                .flatten()
                .any(|name| {
                    e["name"]
                        .as_str()
                        .is_some_and(|n| n.eq_ignore_ascii_case(name.trim()))
                })
        })
        .map(Cow::Borrowed)
}
fn model_options<'a>(models: &'a [Value], model: &str, requested: &str) -> Option<&'a Value> {
    for candidate in [model, requested] {
        let candidate = thinking::parse_suffix(candidate.trim()).model;
        for key in ["name", "alias"] {
            if let Some(m) = models.iter().find(|m| {
                m[key].as_str().is_some_and(|name| {
                    thinking::parse_suffix(name.trim())
                        .model
                        .eq_ignore_ascii_case(candidate)
                })
            }) {
                return Some(m);
            }
        }
    }
    None
}
fn normalize_max_tokens(body: &mut Value, completion: bool) {
    let Some(object) = body.as_object_mut() else {
        return;
    };
    let (from, to) = if completion {
        ("max_tokens", "max_completion_tokens")
    } else {
        ("max_completion_tokens", "max_tokens")
    };
    if let Some(value) = object.remove(from) {
        object.entry(to).or_insert(value);
    }
}
fn text_only_tool_results(body: &mut Value) {
    const OMIT: &str = "[image omitted: unsupported by upstream]";
    let Some(messages) = body["messages"].as_array_mut() else {
        return;
    };
    let mut i = 0;
    while i < messages.len() {
        if messages[i]["role"] == "tool" {
            let content = &messages[i]["content"];
            if content.as_str()
                == Some(
                    "[Tool returned image content; the images follow in the next user message.]",
                )
            {
                messages[i]["content"] = json!(OMIT);
            } else if !content.is_string() {
                let flatten = |p: &Value| {
                    if matches!(
                        p["type"].as_str(),
                        Some("image" | "image_url" | "input_image")
                    ) {
                        OMIT.into()
                    } else {
                        p.as_str()
                            .or_else(|| p["text"].as_str())
                            .map_or_else(|| p.to_string(), str::to_owned)
                    }
                };
                let s = content.as_array().map_or_else(
                    || flatten(content),
                    |a| a.iter().map(flatten).collect::<Vec<_>>().join("\n\n"),
                );
                messages[i]["content"] = json!(s);
            }
        } else if messages[i]["role"] == "user"
            && messages[i]["content"].as_array().is_some_and(|a| {
                a.iter()
                    .any(|p| p["text"] == "Images returned by the preceding tool call(s):")
                    && a.iter().any(|p| p["type"] == "image_url")
            })
        {
            let parts = messages[i]["content"].as_array_mut().unwrap();
            parts.retain(|p| {
                p["type"] != "image_url"
                    && p["text"] != "Images returned by the preceding tool call(s):"
            });
            if parts.is_empty() {
                messages.remove(i);
                continue;
            }
        }
        i += 1;
    }
}
fn media_path(request: &ExecutionRequest) -> String {
    let path = request.path.as_ref();
    if let Some(s) = path
        .strip_prefix("/openai/v1")
        .or_else(|| path.strip_prefix("/v1"))
    {
        return s.to_owned();
    }
    if !path.is_empty() {
        return path.into();
    }
    match request.operation.as_ref() {
        "images" => "/images/generations".into(),
        "audio" => "/audio/speech".into(),
        _ => "/videos".into(),
    }
}
