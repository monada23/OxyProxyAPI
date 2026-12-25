// Kimi native chat/Responses/Claude dispatch, CLIProxyAPI MIT revision 1c0d1cd5.
mod normalize;
mod replay;
mod schema;
mod streaming;
use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedExecution,
        PreparedRequest, RequestContext,
    },
    home::HomeClient,
    providers::{
        claude::{ClaudeProvider, ClaudeState},
        openai::{self, PreparedState, ReplaySnapshot},
    },
    registry::catalog::Catalogs,
    runtime::{RuntimeError, credentials::Credentials},
    translate::common::{
        payload::{self, PayloadInput},
        thinking,
        thinking_pipeline::{self, ThinkingInput},
    },
    transport::Transport,
};
use axum::body::Body;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, Method, StatusCode, header};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::PathBuf, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
pub struct KimiProvider {
    transport: Arc<Transport>,
    credentials: Option<Arc<Credentials>>,
    config: Arc<Value>,
    catalogs: Arc<Catalogs>,
    home: Option<Arc<HomeClient>>,
    claude: Arc<ClaudeProvider>,
    state: ClaudeState,
}
impl KimiProvider {
    pub fn new(
        transport: Arc<Transport>,
        credentials: Option<Arc<Credentials>>,
        config: Arc<Value>,
        catalogs: Arc<Catalogs>,
        home: Option<Arc<HomeClient>>,
        claude: Arc<ClaudeProvider>,
        state: ClaudeState,
    ) -> Self {
        Self {
            transport,
            credentials,
            config,
            catalogs,
            home,
            claude,
            state,
        }
    }
    pub fn provider_id(&self) -> &'static str {
        "kimi"
    }
    pub fn request_to_format(&self, request: &ExecutionRequest) -> &'static str {
        match request.source_format.as_ref() {
            "claude" => "claude",
            "openai-response" => "openai-response",
            _ => "openai",
        }
    }
    pub async fn prepare(
        &self,
        mut request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<PreparedExecution, ExecutionError> {
        openai::cancelled(&cancel)?;
        let native = self.request_to_format(&request);
        let count = request.operation.as_ref() == "count_tokens";
        let original_model = request.model.clone();
        let model = normalize_model(&request.model);
        let base_model = thinking::parse_suffix(&model).model.to_owned();
        let base = base_url(&credential);
        let source = request.source_format.clone();
        if native == "openai-response" {
            if request.path.ends_with("/responses/compact") && !count {
                return Err(openai::failure(
                    if request.stream {
                        StatusCode::BAD_REQUEST
                    } else {
                        StatusCode::NOT_IMPLEMENTED
                    },
                    if request.stream {
                        "streaming not supported for /responses/compact"
                    } else {
                        "/responses/compact not supported"
                    },
                ));
            }
            request.payload = openai::compaction::expand(&request.payload, false)?;
            if !request.original_payload.is_empty() {
                request.original_payload =
                    openai::compaction::expand(&request.original_payload, false)?;
            }
            if count {
                let mut body: Value = serde_json::from_slice(&request.payload)
                    .map_err(|e| openai::failure(StatusCode::BAD_REQUEST, e.to_string()))?;
                crate::providers::meta::patch::normalize_request(&mut body, &Value::Null)?;
                request.payload = Bytes::from(body.to_string());
            }
        }
        if native == "claude" || count {
            let mut auth = (*credential).clone();
            auth.attributes.insert(
                "base_url".into(),
                base.strip_suffix("/v1").unwrap_or(&base).into(),
            );
            auth.attributes
                .insert("api_key".into(), token(&credential).into());
            // Kimi owns a complete-content generation, not Claude's replay history.
            request.metadata.remove("api_key_model_compat");
            let replay = if native == "claude" && !count {
                replay::restore(&self.state, &mut request, &context, &cancel).await
            } else {
                None
            };
            let mut prepared = self
                .claude
                .prepare_kimi(request, Arc::new(auth), context.clone(), cancel)
                .await?;
            let delegated = match &prepared.state {
                Some(crate::providers::PreparedState::Claude(state)) => {
                    let mut state = (**state).clone();
                    state.replay = None;
                    state.replay_applied = false;
                    state.response_model = Some(original_model.clone());
                    Some(Arc::new(state))
                }
                _ => None,
            };
            prepared.state = Some(crate::providers::PreparedState::OpenAi(Arc::new(
                PreparedState {
                    native_format: Arc::from("claude"),
                    response_format: prepared.source_format.clone(),
                    model: original_model,
                    context,
                    media: false,
                    local_count: false,
                    compaction: false,
                    kimi_replay: replay,
                    delegated_claude: delegated,
                },
            )));
            return Ok(prepared);
        }
        let compact = native == "openai-response"
            && (openai::compaction::triggered(&request.payload)
                || openai::compaction::triggered(&request.original_payload));
        if compact {
            if !openai::compaction::triggered(&request.payload) {
                request.payload = request.original_payload.clone();
            }
            request.payload = openai::compaction::summary(&request.payload)?;
            request.original_payload = request.payload.clone();
        }
        let network_stream = request.stream && !compact;
        let original = if request.original_payload.is_empty() {
            request.payload.clone()
        } else {
            request.original_payload.clone()
        };
        let baseline = if native == "openai-response" {
            original.clone()
        } else {
            openai::translate_request_with_hooks(
                &source,
                native,
                &base_model,
                original.clone(),
                network_stream,
                false,
                &context,
                cancel.clone(),
            )
            .await?
        };
        let translated = if native == "openai-response" {
            request.payload.clone()
        } else {
            openai::translate_request_with_hooks(
                &source,
                native,
                &base_model,
                request.payload.clone(),
                network_stream,
                false,
                &context,
                cancel.clone(),
            )
            .await?
        };
        let baseline: Value = serde_json::from_slice(&baseline)
            .map_err(|e| openai::failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        let mut body: Value = serde_json::from_slice(&translated)
            .map_err(|e| openai::failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        if !body.is_object() {
            return Err(openai::failure(
                StatusCode::BAD_REQUEST,
                "Kimi request must be a JSON object",
            ));
        }
        body["model"] = json!(base_model);
        if native == "openai-response" {
            body["stream"] = json!(network_stream);
        }
        let info = self
            .catalogs
            .lookup_in(thinking::parse_suffix(&original_model).model, "kimi");
        let summary = if native == "openai-response" {
            let source_body: Value = serde_json::from_slice(&request.payload)
                .map_err(|e| openai::failure(StatusCode::BAD_REQUEST, e.to_string()))?;
            super::request_summary::request_summary(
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
            )
        } else {
            Default::default()
        };
        thinking_pipeline::apply(
            &mut body,
            ThinkingInput {
                model: &original_model,
                source_format: &source,
                target_format: if native == "openai-response" {
                    "codex"
                } else {
                    "kimi"
                },
                provider: "kimi",
                model_info: info.as_deref(),
                source: Some(&baseline),
                summary,
                configuration_updates_changed: false,
            },
        )
        .map_err(|e| openai::failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        if native == "openai" && network_stream {
            if !body["stream_options"].is_object() {
                body["stream_options"] = json!({});
            }
            body["stream_options"]["include_usage"] = json!(true);
        }
        if native == "openai-response" {
            crate::providers::meta::patch::normalize_request(&mut body, &Value::Null)?;
            normalize::responses_input(&mut body);
        } else {
            normalize::tool_links(&mut body);
        }
        normalize::tools(&mut body);
        normalize::temperature(&mut body);
        payload::apply(
            &mut body,
            PayloadInput {
                config: &self.config,
                model: thinking::parse_suffix(&original_model).model,
                requested_model: &context.requested_model,
                source_model_ids: &[],
                protocol: native,
                source_protocol: &source,
                target_executor: "kimi",
                root: "",
                original: Some(&baseline),
                request_path: &request.path,
                headers: &request.headers,
                credential: Some(&credential),
                catalogs: &self.catalogs,
                tracked_paths: &[],
            },
        );
        let endpoint = format!(
            "{}{}/{}",
            base,
            if base.ends_with("/v1") { "" } else { "/v1" },
            if native == "openai-response" {
                "responses"
            } else {
                "chat/completions"
            }
        );
        let mut headers = HeaderMap::new();
        apply_headers(&mut headers, &credential, network_stream).await?;
        openai::custom_headers(
            &mut headers,
            &credential,
            &request.headers,
            context.session_id.as_deref(),
        )?;
        let body = Bytes::from(body.to_string());
        let mut prepared = PreparedExecution {
            request: PreparedRequest {
                method: Method::POST,
                url: url::Url::parse(&endpoint)
                    .map_err(|e| openai::failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                headers,
                body: body.clone(),
                proxy_override: request.proxy_override,
            },
            upstream_model: Arc::from(base_model),
            service_tier: Arc::from(""),
            operation: request.operation,
            source_format: request.response_format.clone(),
            target_format: Arc::from(native),
            stream: request.stream,
            original_payload: original,
            translated_payload: body.clone(),
            observation: None,
            metadata: BTreeMap::new(),
            state: Some(crate::providers::PreparedState::OpenAi(Arc::new(
                PreparedState {
                    native_format: Arc::from(native),
                    response_format: request.response_format,
                    model: original_model,
                    context,
                    media: false,
                    local_count: false,
                    compaction: compact,
                    kimi_replay: None,
                    delegated_claude: None,
                },
            ))),
        };
        // Payload overrides determine the final billing model and tier.
        openai::freeze_json(
            &mut prepared,
            serde_json::from_slice(&body)
                .map_err(|e| openai::failure(StatusCode::BAD_REQUEST, e.to_string()))?,
        )?;
        openai::cancelled(&cancel)?;
        Ok(prepared)
    }
    pub async fn execute(
        &self,
        mut prepared: PreparedExecution,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let state = match &prepared.state {
            Some(crate::providers::PreparedState::OpenAi(s)) => s.clone(),
            _ => {
                return Err(openai::failure(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Kimi prepared state missing",
                ));
            }
        };
        if let Some(delegated) = &state.delegated_claude {
            prepared.state = Some(crate::providers::PreparedState::Claude(delegated.clone()));
            let stream = prepared.stream;
            let result = self
                .claude
                .execute(prepared, credential, context, cancel.clone())
                .await;
            match result {
                Err(e) => {
                    if matches!(e.status.as_u16(), 400 | 422)
                        && state.kimi_replay.as_ref().is_some_and(|r| r.applied)
                    {
                        if let Some(replay) = &state.kimi_replay {
                            replay::cache(&self.state, replay, json!([]), &cancel).await;
                        }
                    }
                    Err(e)
                }
                Ok(mut response) => {
                    if let Some(replay) = state.kimi_replay.clone() {
                        if stream {
                            response.body =
                                replay::body(response.body, self.state.clone(), replay, cancel);
                        } else {
                            let bytes = openai::collect_body(response.body, &cancel).await?;
                            if let Ok(v) = serde_json::from_slice::<Value>(&bytes) {
                                if v["content"].is_array() {
                                    replay::cache(
                                        &self.state,
                                        &replay,
                                        v["content"].clone(),
                                        &cancel,
                                    )
                                    .await;
                                }
                            }
                            response.body = Body::from(bytes);
                        }
                    }
                    Ok(response)
                }
            }
        } else if state.native_format.as_ref() == "openai-response"
            && prepared.stream
            && !state.compaction
        {
            streaming::execute(&self.transport, prepared, state, credential, cancel).await
        } else {
            openai::execute_request(&self.transport, prepared, credential, cancel, true)
                .await
                .map_err(|mut error| {
                    error.retry_after = None;
                    error.transient_rate_limit = false;
                    error
                })
        }
    }
    pub async fn http_request(
        &self,
        mut request: PreparedRequest,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        if !token(&credential).trim().is_empty() {
            openai::insert_header(
                &mut request.headers,
                header::AUTHORIZATION,
                &format!("Bearer {}", token(&credential)),
            )?;
        }
        openai::custom_headers(&mut request.headers, &credential, &HeaderMap::new(), None)?;
        openai::send_raw(&self.transport, request, credential, cancel).await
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
            return Err(openai::failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home control center unavailable",
            ));
        }
        if credential
            .metadata
            .get("refresh_token")
            .and_then(Value::as_str)
            .is_none_or(|s| s.trim().is_empty())
        {
            return Ok(credential);
        }
        let credentials = self.credentials.as_ref().ok_or_else(|| {
            openai::failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "Kimi credential persistence is unavailable",
            )
        })?;
        credentials
            .refresh(credential, |current| async move {
                self.refresh_value(current, cancel)
                    .await
                    .map_err(|e| RuntimeError::Invalid(e.to_string()))
            })
            .await
            .map_err(|e| openai::failure(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))
    }
    async fn refresh_value(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Value, ExecutionError> {
        let host = if domain(&credential) == "kimi.ai" {
            "https://auth.kimi.ai"
        } else {
            "https://auth.kimi.com"
        };
        let body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("client_id", "17e5f671-d194-4dfb-9706-5516cb48c098")
            .append_pair("grant_type", "refresh_token")
            .append_pair(
                "refresh_token",
                credential
                    .metadata
                    .get("refresh_token")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim(),
            )
            .finish();
        let mut headers = HeaderMap::new();
        apply_headers(&mut headers, &credential, false).await?;
        let refresh_device = credential
            .metadata
            .get("device_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        openai::insert_header(
            &mut headers,
            http::HeaderName::from_static("x-msh-device-id"),
            &refresh_device,
        )?;
        let os = if cfg!(target_os = "macos") {
            "macOS"
        } else if cfg!(windows) {
            "Windows"
        } else if cfg!(target_os = "linux") {
            "Linux"
        } else {
            std::env::consts::OS
        };
        let arch = if cfg!(target_arch = "aarch64") {
            "arm64"
        } else if cfg!(target_arch = "x86_64") {
            "amd64"
        } else if cfg!(target_arch = "x86") {
            "386"
        } else {
            std::env::consts::ARCH
        };
        openai::insert_header(
            &mut headers,
            http::HeaderName::from_static("x-msh-device-model"),
            &format!("{os} {arch}"),
        )?;
        headers.remove(header::USER_AGENT);
        headers.remove(header::AUTHORIZATION);
        openai::insert_header(
            &mut headers,
            header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )?;
        let request = PreparedRequest {
            method: Method::POST,
            url: url::Url::parse(&format!("{host}/api/oauth/token"))
                .map_err(|e| openai::failure(StatusCode::BAD_REQUEST, e.to_string()))?,
            headers,
            body: Bytes::from(body),
            proxy_override: None,
        };
        let response = tokio::time::timeout(
            Duration::from_secs(30),
            openai::send_raw(&self.transport, request, credential.clone(), cancel.clone()),
        )
        .await
        .map_err(|_| openai::failure(StatusCode::GATEWAY_TIMEOUT, "Kimi refresh timed out"))??;
        let status = response.status;
        let bytes = openai::collect_body(response.body, &cancel).await?;
        if status != StatusCode::OK {
            return Err(openai::failure(
                StatusCode::BAD_GATEWAY,
                if matches!(status.as_u16(), 401 | 403) {
                    format!("kimi: refresh token rejected (status {})", status.as_u16())
                } else {
                    format!(
                        "kimi: refresh failed with status {}: {}",
                        status.as_u16(),
                        String::from_utf8_lossy(&bytes)
                    )
                },
            ));
        }
        let result: Value = serde_json::from_slice(&bytes)
            .map_err(|e| openai::failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
        let access = result["access_token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                openai::failure(
                    StatusCode::BAD_GATEWAY,
                    "kimi: empty access token in refresh response",
                )
            })?;
        let mut update = serde_json::to_value(&credential.metadata)
            .map_err(|e| openai::failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
        update["access_token"] = json!(access);
        if result["refresh_token"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
        {
            update["refresh_token"] = result["refresh_token"].clone();
        }
        if let Some(seconds) = result["expires_in"].as_f64().filter(|s| *s > 0.0) {
            let exp = chrono::Utc::now() + chrono::Duration::seconds(seconds as i64);
            update["expired"] = json!(exp.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        }
        if update["type"].as_str().is_none_or(str::is_empty) {
            update["type"] = json!(if domain(&credential) == "kimi.ai" {
                "kimi-ai"
            } else {
                "kimi"
            });
        }
        if update.get("domain").is_none() {
            update["domain"] = json!(domain(&credential));
        }
        if update.get("base_url").is_none() {
            update["base_url"] = json!(base_url(&credential));
        }
        update["last_refresh"] =
            json!(chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        Ok(update)
    }
}
fn token(auth: &CredentialSnapshot) -> &str {
    auth.metadata
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            auth.attributes
                .get("access_token")
                .filter(|s| !s.is_empty())
                .map(String::as_str)
        })
        .or_else(|| {
            auth.attributes
                .get("api_key")
                .filter(|s| !s.is_empty())
                .map(String::as_str)
        })
        .unwrap_or("")
}
async fn apply_headers(
    headers: &mut HeaderMap,
    auth: &CredentialSnapshot,
    stream: bool,
) -> Result<(), ExecutionError> {
    let version = env!("CARGO_PKG_VERSION");
    let hostname = hostname();
    for (name, value) in [
        ("content-type", "application/json".to_owned()),
        ("authorization", format!("Bearer {}", token(auth))),
        ("user-agent", format!("CLIProxyAPI/{version}")),
        ("x-msh-platform", "CLIProxyAPI".into()),
        ("x-msh-version", version.into()),
        ("x-msh-device-name", hostname),
        (
            "x-msh-device-model",
            format!(
                "{} {}",
                if cfg!(target_os = "macos") {
                    "darwin"
                } else {
                    std::env::consts::OS
                },
                if cfg!(target_arch = "aarch64") {
                    "arm64"
                } else if cfg!(target_arch = "x86_64") {
                    "amd64"
                } else if cfg!(target_arch = "x86") {
                    "386"
                } else {
                    std::env::consts::ARCH
                }
            ),
        ),
        (
            "x-msh-device-id",
            match auth
                .metadata
                .get("device_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(value) => value.to_owned(),
                None => device_id().await,
            },
        ),
        (
            "accept",
            if stream {
                "text/event-stream"
            } else {
                "application/json"
            }
            .into(),
        ),
    ] {
        let name = http::HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| openai::failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        openai::insert_header(headers, name, &value)?;
    }
    Ok(())
}
async fn device_id() -> String {
    let Some(home) =
        std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" }).map(PathBuf::from)
    else {
        return "cli-proxy-api-device".into();
    };
    let path = if cfg!(target_os = "macos") {
        home.join("Library/Application Support/kimi/device_id")
    } else if cfg!(windows) {
        std::env::var_os("APPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join("AppData/Roaming"))
            .join("kimi/device_id")
    } else {
        home.join(".local/share/kimi/device_id")
    };
    tokio::fs::read_to_string(path)
        .await
        .map(|s| s.trim().to_owned())
        .unwrap_or_else(|_| "cli-proxy-api-device".into())
}
#[cfg(unix)]
fn hostname() -> String {
    unsafe extern "C" {
        fn gethostname(name: *mut std::ffi::c_char, len: usize) -> std::ffi::c_int;
    }
    let mut buffer = [0u8; 256];
    // The platform call writes at most the supplied buffer length.
    if unsafe { gethostname(buffer.as_mut_ptr().cast(), buffer.len()) } != 0 {
        return "unknown".into();
    }
    let end = buffer.iter().position(|b| *b == 0).unwrap_or(buffer.len());
    String::from_utf8_lossy(&buffer[..end]).into_owned()
}
#[cfg(windows)]
fn hostname() -> String {
    #[link(name = "Kernel32")]
    unsafe extern "system" {
        fn GetComputerNameW(buffer: *mut u16, size: *mut u32) -> i32;
    }
    let mut buffer = [0u16; 256];
    let mut length = buffer.len() as u32;
    // The API receives both buffer capacity and the writable result length.
    if unsafe { GetComputerNameW(buffer.as_mut_ptr(), &mut length) } == 0 {
        return "unknown".into();
    }
    String::from_utf16_lossy(&buffer[..length as usize])
}
pub fn provider_alias(provider: &str) -> Option<&'static str> {
    matches!(
        provider.trim().to_ascii_lowercase().as_str(),
        "kimi" | "kimi-ai" | "kimi.ai" | "kimi.com"
    )
    .then_some("kimi")
}
pub fn normalize_model(model: &str) -> String {
    let parsed = thinking::parse_suffix(model.trim());
    let base = parsed.model.trim().to_ascii_lowercase();
    let base = base.strip_suffix("[1m]").unwrap_or(&base);
    let normalized = match base {
        "kimi-k2.8" | "k2.8" | "kimi-k2.8-code" | "k2.8-code" | "kimi-k2.8-preview"
        | "k2.8-preview" | "kimi-k2.7-code" | "k2.7-code" | "kimi-for-coding" | "for-coding" => {
            "kimi-for-coding"
        }
        "kimi-k2.7-code-highspeed"
        | "k2.7-code-highspeed"
        | "kimi-for-coding-highspeed"
        | "for-coding-highspeed" => "kimi-for-coding-highspeed",
        _ => base.strip_prefix("kimi-").unwrap_or(base),
    };
    parsed.value.map_or_else(
        || normalized.to_owned(),
        |suffix| format!("{normalized}({suffix})"),
    )
}
fn domain_value(raw: &str) -> Option<&'static str> {
    let raw = raw.trim().to_lowercase();
    if matches!(raw.as_str(), "ai" | "kimi-ai" | "kimi.ai") || raw.ends_with(".kimi.ai") {
        Some("kimi.ai")
    } else if matches!(raw.as_str(), "com" | "kimi" | "kimi.com") || raw.ends_with(".kimi.com") {
        Some("kimi.com")
    } else {
        None
    }
}
pub fn domain(auth: &CredentialSnapshot) -> &'static str {
    for raw in [
        auth.attributes.get("domain").map(String::as_str),
        auth.attributes.get("base_url").map(String::as_str),
        auth.metadata.get("domain").and_then(Value::as_str),
        auth.metadata.get("base_url").and_then(Value::as_str),
        auth.metadata.get("type").and_then(Value::as_str),
    ]
    .into_iter()
    .flatten()
    {
        if let Some(domain) = domain_value(raw).or_else(|| {
            url::Url::parse(raw)
                .ok()
                .and_then(|u| u.host_str().and_then(domain_value))
        }) {
            return domain;
        }
    }
    if auth.file_name.to_lowercase().starts_with("kimi-ai") {
        "kimi.ai"
    } else {
        "kimi.com"
    }
}
pub fn base_url(auth: &CredentialSnapshot) -> String {
    auth.attributes
        .get("base_url")
        .map(String::as_str)
        .or_else(|| auth.metadata.get("base_url").and_then(Value::as_str))
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.trim().trim_end_matches('/').to_owned())
        .unwrap_or_else(|| format!("https://api.{}/coding", domain(auth)))
}
