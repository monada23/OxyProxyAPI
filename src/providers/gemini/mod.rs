pub(crate) mod capture;
pub(crate) mod continuation;
pub(crate) mod hooks;
mod images;
mod normalize;
mod retry;
pub(crate) mod semantics;
pub(crate) mod streaming;
pub(crate) mod usage;
pub mod vertex;
// Gemini, native Interactions, Vertex and AI Studio executors.
use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedExecution,
        PreparedRequest, RequestContext,
    },
    registry::catalog::Catalogs,
    runtime::wsrelay::{self, Manager},
    translate::{
        common::{
            payload::{self, PayloadInput},
            thinking,
            thinking_pipeline::{self, ThinkingInput},
        },
        gemini, interactions,
    },
    transport::{ConnectionPool, ProxyConfig, Transport, TransportProfile, TransportRequest},
};
use axum::body::Body;
use base64::Engine;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio_util::sync::CancellationToken;

const GEMINI_BASE: &str = "https://generativelanguage.googleapis.com";
const CLOUD_PLATFORM_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";
const GOOGLE_TOKEN_URL: &str = "https://oauth2.googleapis.com/token";

pub struct GeminiProvider {
    transport: Arc<Transport>,
    config: Arc<Value>,
    catalogs: Arc<Catalogs>,
    relay: Option<Arc<Manager>>,
    home: Option<Arc<crate::home::HomeClient>>,
    service_tokens: Mutex<HashMap<Arc<str>, (u64, Instant, String)>>,
}
impl GeminiProvider {
    pub fn new(
        transport: Arc<Transport>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<crate::home::HomeClient>>,
    ) -> Self {
        Self {
            transport,
            config,
            catalogs,
            relay: None,
            home,
            service_tokens: Mutex::new(HashMap::new()),
        }
    }
    pub fn aistudio(
        transport: Arc<Transport>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        relay: Arc<Manager>,
        home: Option<Arc<crate::home::HomeClient>>,
    ) -> Self {
        Self {
            transport,
            config,
            catalogs,
            relay: Some(relay),
            home,
            service_tokens: Mutex::new(HashMap::new()),
        }
    }
    pub async fn prepare(
        &self,
        mut request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<PreparedExecution, ExecutionError> {
        if request.original_payload.is_empty() {
            request.original_payload = request.payload.clone();
        }
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        if request.operation.as_ref() != "count_tokens"
            && (request.metadata.get("alt").and_then(Value::as_str) == Some("responses/compact")
                || request.path.ends_with("/responses/compact"))
        {
            return Err(failure(
                StatusCode::NOT_IMPLEMENTED,
                "/responses/compact not supported",
            ));
        }
        if credential.provider.as_ref() == "vertex"
            && vertex::openapi_enabled(
                &self.config,
                &credential,
                &request.model,
                &context.requested_model,
            )
        {
            return self
                .prepare_openapi(request, credential, context, cancel)
                .await;
        }
        let source = request.source_format.as_ref();
        let provider = credential.provider.as_ref();
        let count = request.operation.as_ref() == "count_tokens";
        let streaming = request.stream && !count;
        let model = thinking::parse_suffix(&request.model).model.to_owned();
        let native_interactions = !count
            && (provider == "gemini-interactions"
                || source == "interactions"
                    && provider == "vertex"
                    && native_interactions_enabled(&credential));
        let target = if native_interactions {
            "interactions"
        } else {
            "gemini"
        };
        let catalog_channel = if provider == "aistudio" {
            "aistudio"
        } else if provider == "vertex" {
            "vertex"
        } else {
            "gemini"
        };
        let info = self.catalogs.lookup_in(&model, catalog_channel);
        let translated = hooks::request(
            source,
            target,
            &model,
            request.payload.clone(),
            streaming,
            &context,
            info.as_deref(),
            &cancel,
        )
        .await?;
        let baseline = if request.original_payload == request.payload {
            translated.body.clone()
        } else {
            hooks::request(
                source,
                target,
                &model,
                request.original_payload.clone(),
                streaming,
                &context,
                info.as_deref(),
                &cancel,
            )
            .await?
            .body
        };
        let mut body: Value = serde_json::from_slice(&translated.body)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        if !body.is_object() {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "Gemini request must be an object",
            ));
        }
        let current_source: Value = serde_json::from_slice(&request.payload)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        let summary = super::request_summary::request_summary(
            &body,
            &current_source,
            if request.original_payload == request.payload {
                &[]
            } else {
                &request.original_payload
            },
            source,
            target,
            info.as_deref(),
        );
        thinking_pipeline::apply_with_plugins(
            &mut body,
            ThinkingInput {
                model: &request.model,
                source_format: source,
                target_format: target,
                provider,
                model_info: info.as_deref(),
                source: Some(&current_source),
                summary,
                configuration_updates_changed: translated.configuration_updates_changed,
            },
            context.translation_hooks.as_deref(),
            cancel.clone(),
        )
        .await
        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        if !(target == "interactions" && body.get("model").is_none()) {
            body["model"] = json!(model);
        }
        if target == "interactions" {
            let allow_vertex_signatures = credential
                .attributes
                .get("allow_vertex_signatures")
                .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))
                || credential.metadata.get("allow_vertex_signatures") == Some(&Value::Bool(true));
            interactions::sanitize_input(
                &mut body,
                provider == "vertex" || allow_vertex_signatures,
            );
        } else {
            if provider == "vertex"
                && matches!(
                    source,
                    "openai" | "openai-response" | "openai-responses" | "codex"
                )
            {
                strip_openai_tool_ids(&mut body);
            }
            normalize::request(&mut body, &credential, info.as_deref(), count);
            images::aspect_ratio(&model, &mut body)?;
        }
        let continuation = (target == "interactions")
            .then(|| continuation::prepare(&mut body, &model, &credential, &context))
            .flatten();
        if count {
            for key in [
                "tools",
                "generationConfig",
                "generation_config",
                "safetySettings",
                "safety_settings",
            ] {
                if let Some(object) = body.as_object_mut() {
                    object.remove(key);
                }
            }
        }
        let mut baseline_value: Value = serde_json::from_slice(&baseline)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        if provider == "vertex" && model.to_lowercase().contains("imagen") && !count {
            body = images::imagen_request(&body)?;
            baseline_value = images::imagen_request(&baseline_value)?;
        }
        payload::apply(
            &mut body,
            PayloadInput {
                config: &self.config,
                model: &model,
                requested_model: &context.requested_model,
                source_model_ids: &[request.model.as_ref()],
                protocol: target,
                source_protocol: source,
                target_executor: provider,
                root: "",
                original: Some(&baseline_value),
                request_path: &request.path,
                headers: &request.headers,
                credential: Some(&credential),
                catalogs: &self.catalogs,
                tracked_paths: &[],
            },
        );
        let tier = body
            .get("service_tier")
            .or_else(|| body.get("speed"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let upstream_model = body
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or(&model)
            .to_owned();
        let action = if count {
            "countTokens"
        } else if provider == "vertex" && upstream_model.to_lowercase().contains("imagen") {
            "predict"
        } else if streaming && target == "gemini" {
            "streamGenerateContent"
        } else {
            "generateContent"
        };
        let body_bytes = Bytes::from(
            serde_json::to_vec(&body)
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
        let explicit_alt = request
            .metadata
            .get("alt")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());
        let url = if provider == "vertex" {
            self.vertex_url(
                &credential,
                &upstream_model,
                action,
                native_interactions,
                streaming,
                explicit_alt,
            )?
        } else if target == "interactions" {
            let base = base_url(&credential, GEMINI_BASE);
            url::Url::parse(&format!("{base}/v1beta/interactions"))
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?
        } else {
            let base = base_url(&credential, GEMINI_BASE);
            let mut url = url::Url::parse(&format!(
                "{base}/v1beta/models/{}:{action}",
                path_model(&upstream_model)
            ))
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
            if let Some(alt) = explicit_alt {
                url.query_pairs_mut().append_pair("$alt", alt);
            } else if streaming {
                url.query_pairs_mut().append_pair("alt", "sse");
            }
            url
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static(if streaming {
                "text/event-stream"
            } else {
                "application/json"
            }),
        );
        if target == "interactions" {
            headers.insert(
                "api-revision",
                request
                    .headers
                    .get("api-revision")
                    .cloned()
                    .unwrap_or(HeaderValue::from_static("2026-05-20")),
            );
        }
        apply_custom_headers(&mut headers, &credential, &request.headers)?;
        if provider != "aistudio" {
            if provider == "vertex" && vertex_api_key(&credential).is_empty() {
                let token = self
                    .vertex_access_token(&credential, cancel.clone())
                    .await?;
                headers.insert(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&format!("Bearer {token}"))
                        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                );
                headers.remove("x-goog-api-key");
            } else if provider == "vertex" {
                headers.insert(
                    "x-goog-api-key",
                    HeaderValue::from_str(vertex_api_key(&credential))
                        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                );
                headers.remove(http::header::AUTHORIZATION);
            } else if let Some(key) = credential
                .attributes
                .get("api_key")
                .filter(|s| !s.is_empty())
            {
                headers.insert(
                    "x-goog-api-key",
                    HeaderValue::from_str(key)
                        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                );
            }
        }
        let response_format = if request.response_format.is_empty() {
            request.source_format
        } else {
            request.response_format
        };
        let original_payload = request.original_payload;
        let operation = request_operation(&request.operation, action);
        let proxy_override = request.proxy_override;
        let prepared_request = PreparedRequest {
            method: Method::POST,
            url,
            headers,
            body: body_bytes,
            proxy_override,
        };
        let metadata = BTreeMap::new();
        Ok(PreparedExecution {
            translated_payload: prepared_request.body.clone(),
            request: prepared_request,
            upstream_model: Arc::from(upstream_model),
            service_tier: Arc::from(tier),
            operation,
            source_format: response_format,
            target_format: Arc::from(target),
            stream: streaming,
            original_payload,
            observation: None,
            state: continuation
                .map(|tracker| crate::providers::PreparedState::Gemini(Arc::new(tracker))),
            metadata,
        })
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
        if prepared.target_format.as_ref() == "openai" {
            return crate::providers::openai::execute_compatible_request(
                &self.transport,
                prepared,
                credential,
                cancel,
            )
            .await;
        }
        let capture = capture::begin(
            &context,
            &prepared.request,
            &credential,
            credential.provider.as_ref() == "aistudio",
        );
        let (status, mut headers, body) = if credential.provider.as_ref() == "aistudio" {
            self.execute_relay(&prepared, &credential, cancel.clone())
                .await?
        } else {
            let response = tokio::select! {biased;_ = cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(request_transport(&prepared.request,&credential,&self.config))=>r.map_err(|error| { if let Some(capture) = &capture { let _ = capture.record_error(&error.to_string()); } transport_error(error) })?};
            (response.status, response.headers, response.body)
        };
        prepared.observe_response_headers(&headers);
        let body = capture::response(capture, status, &headers, body);
        if !status.is_success() {
            return Err(upstream_error(
                status,
                headers,
                collect(body, cancel.clone()).await?,
            ));
        }
        if let Some(obs) = &prepared.observation {
            obs.mark_accepted();
        }
        if prepared.stream {
            headers.remove(http::header::CONTENT_LENGTH);
            headers.insert(
                http::header::CONTENT_TYPE,
                HeaderValue::from_static("text/event-stream"),
            );
            let body =
                streaming::body(body, prepared, context, credential.provider.clone(), cancel);
            return Ok(ExecutionResponse {
                status,
                headers,
                body,
                incomplete: false,
                metadata: BTreeMap::new(),
            });
        }
        let mut bytes = collect(body, cancel.clone()).await?;
        if credential.provider.as_ref() == "vertex" && prepared.operation.as_ref() == "images" {
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
            bytes = Bytes::from(
                serde_json::to_vec(&images::imagen_response(&value, &prepared.upstream_model))
                    .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?,
            );
        }
        if prepared.operation.as_ref() == "count_tokens" {
            let value: Value = serde_json::from_slice(&bytes)
                .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
            let count = value
                .get("totalTokens")
                .or_else(|| value.get("total_tokens"))
                .and_then(Value::as_i64)
                .ok_or_else(|| {
                    failure(
                        StatusCode::BAD_GATEWAY,
                        "upstream response omitted totalTokens",
                    )
                })?;
            if credential.provider.as_ref() == "aistudio" && count <= 0 {
                return Err(failure(
                    StatusCode::BAD_GATEWAY,
                    "wsrelay: totalTokens missing in response",
                ));
            }
            if let Some(obs) = &prepared.observation {
                obs.mark_terminal();
            }
            let out = gemini::translate_count(&prepared.source_format, count, bytes);
            headers.remove(http::header::CONTENT_LENGTH);
            return Ok(ExecutionResponse {
                status,
                headers,
                body: Body::from(out),
                incomplete: false,
                metadata: BTreeMap::new(),
            });
        }
        let value: Value = serde_json::from_slice(&bytes)
            .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
        if let Some(observation) = &prepared.observation
            && let Some(detail) = usage::nonstream_usage(
                if prepared.target_format.as_ref() == "interactions" {
                    "interactions"
                } else {
                    &credential.provider
                },
                &value,
                &prepared.translated_payload,
            )
        {
            observation.replace_primary_detail(detail);
        }
        if prepared.target_format.as_ref() != "interactions" {
            if let Some(message) =
                semantics::check_nonstream(&value, &prepared.source_format, false)
            {
                return Err(semantics::error(message));
            }
            if let Some(message) = semantics::prompt_block(&value) {
                return Err(semantics::error(message));
            }
        }
        let bytes = hooks::before(&prepared, &context, bytes, &cancel).await;
        let native = if prepared.target_format.as_ref() == "interactions" {
            interactions::Pair::from_format(&prepared.source_format, "interactions").is_some()
        } else {
            gemini::Pair::from_format(&prepared.source_format, "gemini").is_some()
        };
        let out = if !native {
            hooks::fallback(&prepared, &context, bytes.clone(), &cancel)
                .await
                .unwrap_or(bytes)
        } else if prepared.target_format.as_ref() == "interactions" {
            interactions::translate_nonstream(
                &prepared.source_format,
                &prepared.upstream_model,
                prepared.original_payload.clone(),
                prepared.translated_payload.clone(),
                bytes,
                &context,
                None,
            )?
        } else {
            gemini::translate_nonstream(
                &prepared.source_format,
                &prepared.upstream_model,
                prepared.original_payload.clone(),
                prepared.translated_payload.clone(),
                bytes,
                &context,
                None,
            )?
        };
        let out = hooks::after(&prepared, &context, out, &cancel).await;
        if let Some(obs) = &prepared.observation {
            if streaming::terminal(&value, &prepared.target_format) {
                obs.mark_terminal();
            }
        }
        if let Some(mut tracker) = continuation::Tracker::from_prepared(prepared.state.as_ref()) {
            tracker.observe(&value);
        }
        headers.remove(http::header::CONTENT_LENGTH);
        Ok(ExecutionResponse {
            status,
            headers,
            body: Body::from(out),
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }
    async fn execute_relay(
        &self,
        prepared: &PreparedExecution,
        credential: &CredentialSnapshot,
        cancel: CancellationToken,
    ) -> Result<(StatusCode, HeaderMap, Body), ExecutionError> {
        let relay = self.relay.as_ref().ok_or_else(|| {
            failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "AI Studio websocket relay is unavailable",
            )
        })?;
        let request = wsrelay::HTTPRequest {
            method: prepared.request.method.to_string(),
            url: prepared.request.url.to_string(),
            headers: prepared.request.headers.clone(),
            body: prepared.request.body.clone(),
        };
        if prepared.stream {
            let mut events = relay
                .stream(&credential.id, request, cancel.clone())
                .await
                .map_err(relay_error)?;
            let first = tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),item=events.recv()=>item};
            let Some(first) = first else {
                return Err(failure(
                    StatusCode::BAD_GATEWAY,
                    "AI Studio relay stream closed before response",
                ));
            };
            if first.kind == "error" {
                return Err(first.error.map(relay_error).unwrap_or_else(|| {
                    failure(StatusCode::BAD_GATEWAY, "AI Studio relay failed")
                }));
            }
            let status = first.status;
            let headers = first.headers.clone();
            let bytes = first.payload.clone();
            let body_stream = stream::unfold(
                (events, Some(bytes), cancel),
                |(mut events, first, cancel)| async move {
                    if let Some(bytes) = first {
                        return Some((Ok::<Bytes, std::io::Error>(bytes), (events, None, cancel)));
                    }
                    tokio::select! {_ = cancel.cancelled()=>None,item=events.recv()=>item.map(|event|{if let Some(error)=event.error{return(Err(std::io::Error::other(error)),(events,None,cancel));}(Ok(event.payload),(events,None,cancel))})}
                },
            );
            return Ok((status, headers, Body::from_stream(body_stream)));
        }
        let response = relay
            .non_stream(&credential.id, request, cancel)
            .await
            .map_err(|err| {
                if let Some(response) = err.response {
                    upstream_error(response.status, response.headers, response.body)
                } else {
                    relay_error(err.error)
                }
            })?;
        let body = if response.body.is_empty() {
            response.stream_body
        } else {
            response.body
        };
        Ok((response.status, response.headers, Body::from(body)))
    }
    pub async fn http_request(
        &self,
        mut request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        if credential.provider.as_ref() == "vertex" && vertex_api_key(&credential).is_empty() {
            let token = self
                .vertex_access_token(&credential, cancel.clone())
                .await?;
            request.headers.insert(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&format!("Bearer {token}"))
                    .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
            );
        } else {
            let key = if credential.provider.as_ref() == "vertex" {
                Some(vertex_api_key(&credential))
            } else {
                credential.attributes.get("api_key").map(String::as_str)
            };
            if let Some(key) = key.filter(|key| !key.is_empty()) {
                request.headers.insert(
                    "x-goog-api-key",
                    HeaderValue::from_str(key)
                        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                );
            }
        }
        apply_custom_headers(&mut request.headers, &credential, &HeaderMap::new())?;
        if credential.provider.as_ref() == "aistudio" {
            let relay = self.relay.as_ref().ok_or_else(|| {
                failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "AI Studio websocket relay is unavailable",
                )
            })?;
            let result = relay
                .non_stream(
                    &credential.id,
                    wsrelay::HTTPRequest {
                        method: request.method.to_string(),
                        url: request.url.to_string(),
                        headers: request.headers,
                        body: request.body,
                    },
                    cancel,
                )
                .await
                .map_err(|e| {
                    e.response
                        .map(|r| upstream_error(r.status, r.headers, r.body))
                        .unwrap_or_else(|| relay_error(e.error))
                })?;
            return Ok(ExecutionResponse {
                status: result.status,
                headers: result.headers,
                body: Body::from(if result.body.is_empty() {
                    result.stream_body
                } else {
                    result.body
                }),
                incomplete: false,
                metadata: BTreeMap::new(),
            });
        }
        let outbound = request_transport(&request, &credential, &self.config);
        let response = tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(outbound)=>r.map_err(transport_error)?};
        Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: cancel_body(response.body, cancel),
            incomplete: false,
            metadata: BTreeMap::new(),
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
        Ok(credential)
    }
    fn vertex_url(
        &self,
        credential: &CredentialSnapshot,
        model: &str,
        action: &str,
        interactions: bool,
        streaming: bool,
        explicit_alt: Option<&str>,
    ) -> Result<url::Url, ExecutionError> {
        let api_base = credential
            .attributes
            .get("base_url")
            .map(String::as_str)
            .unwrap_or("")
            .trim_end_matches('/');
        let api_key = vertex_api_key(credential);
        let mut url = if interactions {
            let base = if api_base.is_empty() {
                "https://aiplatform.googleapis.com"
            } else {
                api_base
            };
            let project = metadata_text(credential, "project_id")
                .or_else(|| metadata_text(credential, "project"))
                .unwrap_or("");
            let suffix = if project.is_empty() {
                "/v1beta1/interactions".to_owned()
            } else {
                format!("/v1beta1/projects/{project}/locations/global/interactions")
            };
            url::Url::parse(&format!("{base}{suffix}"))
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?
        } else if !api_key.is_empty() {
            let base = if api_base.is_empty() {
                "https://aiplatform.googleapis.com"
            } else {
                api_base
            };
            let mut prefix = base.to_owned();
            if prefix.contains("/publishers/") {
                prefix = format!("{prefix}/{model}:{action}");
            } else {
                if !prefix
                    .rsplit('/')
                    .next()
                    .is_some_and(|part| api_version_suffix(part))
                {
                    prefix.push_str("/v1");
                }
                prefix = format!("{prefix}/publishers/google/models/{model}:{action}");
            }
            url::Url::parse(&prefix).map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?
        } else {
            let project = metadata_text(credential, "project_id")
                .or_else(|| metadata_text(credential, "project"))
                .ok_or_else(|| {
                    failure(
                        StatusCode::UNAUTHORIZED,
                        "vertex executor: missing project_id in credentials",
                    )
                })?;
            let location = metadata_text(credential, "location").unwrap_or("global");
            let base = if api_base.is_empty() {
                vertex_base_url(location)
            } else {
                api_base.to_owned()
            };
            let suffix = if interactions {
                format!("/v1/projects/{project}/locations/{location}/interactions")
            } else {
                format!(
                    "/v1/projects/{project}/locations/{location}/publishers/google/models/{model}:{action}"
                )
            };
            url::Url::parse(&format!("{}{suffix}", base.trim_end_matches('/')))
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?
        };
        if let Some(alt) = explicit_alt {
            url.query_pairs_mut().append_pair("$alt", alt);
        } else if streaming {
            url.query_pairs_mut().append_pair("alt", "sse");
        }
        Ok(url)
    }
    async fn vertex_access_token(
        &self,
        credential: &CredentialSnapshot,
        cancel: CancellationToken,
    ) -> Result<String, ExecutionError> {
        if let Some(token) = credential
            .metadata
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            return Ok(token.to_owned());
        }
        let now = Instant::now();
        if let Some((version, until, token)) = self
            .service_tokens
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&credential.id)
            .cloned()
        {
            if version == credential.credential_version && until > now + Duration::from_secs(60) {
                return Ok(token);
            }
        }
        let service = credential
            .metadata
            .get("service_account")
            .and_then(Value::as_object)
            .ok_or_else(|| {
                failure(
                    StatusCode::UNAUTHORIZED,
                    "vertex executor: missing service_account in credentials",
                )
            })?;
        let email = service
            .get("client_email")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                failure(
                    StatusCode::UNAUTHORIZED,
                    "vertex executor: service account omitted client_email",
                )
            })?;
        let private_key = service
            .get("private_key")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                failure(
                    StatusCode::UNAUTHORIZED,
                    "vertex executor: service account omitted private_key",
                )
            })?
            .replace("\\n", "\n");
        let now_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| failure(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
            .as_secs();
        let token_uri = service
            .get("token_uri")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(GOOGLE_TOKEN_URL);
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"alg":"RS256","typ":"JWT"}"#);
        let claims=serde_json::to_vec(&json!({"iss":email,"scope":CLOUD_PLATFORM_SCOPE,"aud":token_uri,"iat":now_epoch,"exp":now_epoch+3600})).map_err(|e|failure(StatusCode::INTERNAL_SERVER_ERROR,e.to_string()))?;
        let claims = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(claims);
        let signing_input = format!("{header}.{claims}");
        let key =
            btls::pkey::PKey::private_key_from_pem(private_key.trim().as_bytes()).map_err(|e| {
                failure(
                    StatusCode::UNAUTHORIZED,
                    format!("vertex executor: invalid service-account private key: {e}"),
                )
            })?;
        let mut signer = btls::sign::Signer::new(btls::hash::MessageDigest::sha256(), &key)
            .map_err(|e| failure(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        signer
            .update(signing_input.as_bytes())
            .map_err(|e| failure(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let signature = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            signer
                .sign_to_vec()
                .map_err(|e| failure(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?,
        );
        let assertion = format!("{signing_input}.{signature}");
        let body = {
            let mut form = url::form_urlencoded::Serializer::new(String::new());
            form.append_pair("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
                .append_pair("assertion", &assertion);
            Bytes::from(form.finish())
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        let url = url::Url::parse(token_uri)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        let request = TransportRequest {
            method: Method::POST,
            uri: url.as_str().parse().map_err(|e: http::uri::InvalidUri| {
                failure(StatusCode::BAD_REQUEST, e.to_string())
            })?,
            headers,
            ordered_headers: vec![],
            body,
            profile: TransportProfile::Standard,
            proxy: proxy_config(None, credential, &self.config),
            tls: None,
            pool: ConnectionPool::for_credential(credential),
            timeout: Some(Duration::from_secs(30)),
        };
        let response = tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),r=self.transport.send(request)=>r.map_err(transport_error)?};
        let status = response.status;
        let headers = response.headers;
        let body = collect(response.body, cancel).await?;
        if !status.is_success() {
            return Err(upstream_error(status, headers, body));
        }
        let value: Value = serde_json::from_slice(&body).map_err(|e| {
            failure(
                StatusCode::BAD_GATEWAY,
                format!("invalid Vertex token response: {e}"),
            )
        })?;
        let token = value["access_token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                failure(
                    StatusCode::BAD_GATEWAY,
                    "Vertex OAuth response omitted access_token",
                )
            })?;
        let expires = value["expires_in"].as_u64().unwrap_or(3600);
        self.service_tokens
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(
                credential.id.clone(),
                (
                    credential.credential_version,
                    Instant::now() + Duration::from_secs(expires),
                    token.to_owned(),
                ),
            );
        Ok(token.to_owned())
    }
}
fn request_operation(operation: &str, action: &str) -> Arc<str> {
    Arc::from(if operation == "count_tokens" {
        "count_tokens"
    } else if action == "predict" {
        "images"
    } else {
        operation
    })
}
pub(crate) fn request_transport(
    request: &PreparedRequest,
    credential: &CredentialSnapshot,
    config: &Value,
) -> TransportRequest {
    TransportRequest {
        method: request.method.clone(),
        uri: request.url.as_str().parse().expect("prepared URL is valid"),
        headers: request.headers.clone(),
        ordered_headers: Vec::new(),
        body: request.body.clone(),
        profile: TransportProfile::Standard,
        proxy: proxy_config(request.proxy_override.as_deref(), credential, config),
        tls: None,
        pool: ConnectionPool::for_credential(credential),
        timeout: None,
    }
}
fn base_url<'a>(credential: &'a CredentialSnapshot, default: &'a str) -> &'a str {
    credential
        .attributes
        .get("base_url")
        .map(String::as_str)
        .or_else(|| credential.metadata.get("base_url").and_then(Value::as_str))
        .map(str::trim)
        .map(|s| s.trim_end_matches('/'))
        .filter(|s| !s.is_empty())
        .unwrap_or(default)
}
fn proxy_config(
    override_proxy: Option<&str>,
    credential: &CredentialSnapshot,
    config: &Value,
) -> ProxyConfig {
    if let Some(value) = override_proxy {
        return if matches!(value, "" | "none" | "direct") {
            ProxyConfig::Direct
        } else {
            ProxyConfig::Explicit(Arc::from(value))
        };
    }
    if !credential.proxy_url.is_empty() {
        return if matches!(credential.proxy_url.as_ref(), "none" | "direct") {
            ProxyConfig::Direct
        } else {
            ProxyConfig::Explicit(credential.proxy_url.clone())
        };
    }
    if let Some(value) = config
        .get("proxy-url")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return if matches!(value, "none" | "direct") {
            ProxyConfig::Direct
        } else {
            ProxyConfig::Explicit(Arc::from(value))
        };
    }
    ProxyConfig::Inherit
}
fn vertex_base_url(location: &str) -> String {
    let loc = if location.is_empty() {
        "global"
    } else {
        location
    };
    match loc.to_ascii_lowercase().as_str() {
        "global" => "https://aiplatform.googleapis.com".into(),
        "us" | "eu" => format!(
            "https://aiplatform.{}.rep.googleapis.com",
            loc.to_ascii_lowercase()
        ),
        _ => format!("https://{loc}-aiplatform.googleapis.com"),
    }
}
fn native_interactions_enabled(credential: &CredentialSnapshot) -> bool {
    credential
        .attributes
        .get("interactions")
        .is_some_and(|v| v.trim() == "1" || v.trim().eq_ignore_ascii_case("true"))
        || credential.metadata.get("interactions") == Some(&Value::Bool(true))
        || credential.metadata.get("native_interactions") == Some(&Value::Bool(true))
}
fn strip_openai_tool_ids(body: &mut Value) {
    for content in body
        .get_mut("contents")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        for part in content
            .get_mut("parts")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if let Some(call) = part.get_mut("functionCall").and_then(Value::as_object_mut) {
                call.remove("id");
            }
            if let Some(response) = part
                .get_mut("functionResponse")
                .and_then(Value::as_object_mut)
            {
                response.remove("id");
            }
        }
    }
}
fn path_model(model: &str) -> String {
    model.strip_prefix("gemini/").unwrap_or(model).to_owned()
}
fn vertex_api_key(credential: &CredentialSnapshot) -> &str {
    credential
        .attributes
        .get("api_key")
        .map(String::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            credential
                .metadata
                .get("access_token")
                .and_then(Value::as_str)
        })
        .unwrap_or("")
}
fn metadata_text<'a>(credential: &'a CredentialSnapshot, key: &str) -> Option<&'a str> {
    credential
        .metadata
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
}
fn apply_custom_headers(
    headers: &mut HeaderMap,
    credential: &CredentialSnapshot,
    incoming: &HeaderMap,
) -> Result<(), ExecutionError> {
    for (key, value) in &credential.attributes {
        let Some(name) = key
            .strip_prefix("header:")
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let value = if let Some(name) = value.strip_prefix('$') {
            incoming.get(name).cloned()
        } else {
            Some(
                HeaderValue::from_str(value)
                    .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
            )
        };
        if let Some(value) = value {
            headers.insert(
                HeaderName::try_from(name)
                    .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                value,
            );
        }
    }
    Ok(())
}
fn collect(
    body: Body,
    cancel: CancellationToken,
) -> impl std::future::Future<Output = Result<Bytes, ExecutionError>> {
    async move {
        tokio::select! {_ = cancel.cancelled()=>Err(cancelled()),bytes=body.collect()=>bytes.map(|v|v.to_bytes()).map_err(|e|failure(StatusCode::BAD_GATEWAY,e.to_string()))}
    }
}
fn cancelled() -> ExecutionError {
    failure(StatusCode::REQUEST_TIMEOUT, "request cancelled")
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
        transient_rate_limit: status == StatusCode::TOO_MANY_REQUESTS,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
fn transport_error(error: crate::transport::TransportError) -> ExecutionError {
    let mut error = failure(StatusCode::BAD_GATEWAY, error.to_string());
    error.request_scoped = false;
    error
}
fn upstream_error(status: StatusCode, headers: HeaderMap, body: Bytes) -> ExecutionError {
    let message = String::from_utf8_lossy(&body).into_owned();
    let retry_after = retry::google_retry_after(status, &headers, &body, SystemTime::now());
    ExecutionError {
        status,
        message: message.into(),
        body,
        headers,
        retry_after,
        request_scoped: false,
        credential_scoped: false,
        stream_truncated: false,
        transient_rate_limit: status == StatusCode::TOO_MANY_REQUESTS,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
fn relay_error(error: wsrelay::RelayError) -> ExecutionError {
    let mut error = failure(StatusCode::BAD_GATEWAY, error.to_string());
    error.request_scoped = false;
    error
}
fn cancel_body(body: Body, cancel: CancellationToken) -> Body {
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), cancel),
        |(mut input, cancel)| async move {
            tokio::select! {_ = cancel.cancelled()=>None,next=input.next()=>next.map(|item|(item,(input,cancel)))}
        },
    ))
}

fn api_version_suffix(part: &str) -> bool {
    let Some(version) = part.strip_prefix('v') else {
        return false;
    };
    let digits = version.bytes().take_while(u8::is_ascii_digit).count();
    digits > 0
        && (digits == version.len()
            || version[digits..]
                .strip_prefix("beta")
                .or_else(|| version[digits..].strip_prefix("alpha"))
                .is_some_and(|suffix| {
                    !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit())
                }))
}
