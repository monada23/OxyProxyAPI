use super::*;
use crate::translate::{
    codex,
    common::{
        payload::{self, PayloadInput},
        summary, thinking,
        thinking_pipeline::{self, ThinkingInput},
    },
};
use http::{HeaderName, HeaderValue};
use serde_json::json;
impl CodexProvider {
    pub(crate) fn prepare_websocket_control(
        &self,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        context: &RequestContext,
        parent: &PreparedExecution,
    ) -> Result<Bytes, ExecutionError> {
        let mut body: Value = serde_json::from_slice(&request.payload)
            .map_err(|error| request_error(StatusCode::BAD_REQUEST, error.to_string()))?;
        if !body.is_object() {
            return Err(request_error(
                StatusCode::BAD_REQUEST,
                "request must be a JSON object",
            ));
        }
        let original = body.clone();
        if auth::use_siwc_for_request(credential, &request.headers) {
            crate::translate::common::thinking_fields::collapse_updates(&mut body, true);
        }
        payload::apply(
            &mut body,
            PayloadInput {
                config: &self.config,
                model: &parent.upstream_model,
                requested_model: &context.requested_model,
                source_model_ids: &[&request.model],
                protocol: codex::CODEX,
                source_protocol: &request.source_format,
                target_executor: "codex-websockets",
                root: "",
                original: Some(&original),
                request_path: &request.path,
                headers: &request.headers,
                credential: Some(credential),
                catalogs: &self.catalogs,
                tracked_paths: &[],
            },
        );
        body["type"] = json!("response.steer");
        serde_json::to_vec(&body)
            .map(Bytes::from)
            .map_err(|error| request_error(StatusCode::BAD_REQUEST, error.to_string()))
    }
    pub async fn prepare(
        &self,
        request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<PreparedExecution, ExecutionError> {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        if request.source_format.as_ref() == "openai-image"
            && (request.path.ends_with("/images/generations") || request.path.ends_with("/images/edits")) {
            return images::prepare(self, request, credential, context, cancel).await;
        }
        let mut prepared = self.prepare_request(request.clone(), &credential, &context, true)?;
        let state = match prepared.state.as_ref() {
            Some(crate::providers::PreparedState::Codex(state)) => state.clone(),
            _ => {
                return Err(request_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "missing Codex prepared state",
                ));
            }
        };
        if state.websocket_request.is_some() {
            let fallback = self.prepare_request(request, &credential, &context, false)?;
            if fallback.upstream_model != prepared.upstream_model
                || fallback.service_tier != prepared.service_tier
                || fallback.operation != prepared.operation
            {
                return Err(request_error(
                    StatusCode::BAD_REQUEST,
                    "websocket fallback changes the prepared billing identity",
                ));
            }
            let fallback_state = match fallback.state {
                Some(crate::providers::PreparedState::Codex(state)) => state,
                _ => {
                    return Err(request_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "missing Codex HTTP fallback",
                    ));
                }
            };
            prepared.state = Some(crate::providers::PreparedState::Codex(Arc::new(
                PreparedState {
                    http_request: fallback.request,
                    http_uncompressed_request: fallback_state.http_uncompressed_request.clone(),
                    websocket_request: state.websocket_request.clone(),
                    http_payload: fallback.translated_payload,
                    session_runtime: None,
                },
            )));
        }
        Ok(prepared)
    }
    fn prepare_request(
        &self,
        request: ExecutionRequest,
        credential: &CredentialSnapshot,
        context: &RequestContext,
        allow_websocket: bool,
    ) -> Result<PreparedExecution, ExecutionError> {
        let suffix = thinking::parse_suffix(&request.model);
        let base = suffix.model.trim();
        let source = request.source_format.as_ref();
        let original = if request.original_payload.is_empty() {
            request.payload.clone()
        } else {
            request.original_payload.clone()
        };
        let source_value: Value = serde_json::from_slice(&request.payload).map_err(|e| {
            request_error(
                StatusCode::BAD_REQUEST,
                format!("invalid JSON request: {e}"),
            )
        })?;
        if !source_value.is_object() {
            return Err(request_error(
                StatusCode::BAD_REQUEST,
                "request must be a JSON object",
            ));
        }
        let translated = if source == codex::CODEX {
            crate::translate::TranslatedRequest {
                body: request.payload.clone(),
                configuration_updates_changed: false,
            }
        } else {
            codex::translate_request(
                source,
                base,
                request.payload.clone(),
                request.stream,
                &context,
                self.catalogs.lookup(base).as_deref(),
            )?
        };
        let mut body: Value = serde_json::from_slice(&translated.body)
            .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
        let original_translated = if original == request.payload {
            translated.body.clone()
        } else if source == codex::CODEX {
            original.clone()
        } else {
            codex::translate_request(
                source,
                base,
                original.clone(),
                request.stream,
                &context,
                self.catalogs.lookup(base).as_deref(),
            )?
            .body
        };
        let original_value: Value = serde_json::from_slice(&original_translated)
            .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
        let count = request.operation.as_ref() == "count_tokens";
        let compact = request.path.ends_with("/responses/compact")
            || request.metadata.get("alt").and_then(Value::as_str) == Some("responses/compact");
        if compact && request.stream {
            return Err(request_error(
                StatusCode::BAD_REQUEST,
                "streaming not supported for /responses/compact",
            ));
        }
        let siwc = !count && auth::use_siwc_for_request(credential, &request.headers);
        let token = auth::active_token(credential, siwc);
        if !count {
            auth::validate_token(credential, &request.headers, token, false)?;
        }
        let base_url = auth::base_url(&credential, siwc);
        if (siwc || auth::is_api_key(&credential))
            && !is_chatgpt(base_url)
            && source == codex::OPENAI_RESPONSE
        {
            preserve_full_include(&mut body, &source_value);
        }
        if !count {
            if body
                .get("max_output_tokens")
                .and_then(Value::as_i64)
                .is_some_and(|v| v > 0 && v < 16)
            {
                body["max_output_tokens"] = json!(16)
            }
        }
        body["model"] = json!(base);
        let model_info = self.catalogs.lookup(base);
        thinking_pipeline::apply(
            &mut body,
            ThinkingInput {
                model: &request.model,
                source_format: source,
                target_format: codex::CODEX,
                provider: "codex",
                model_info: model_info.as_deref(),
                source: Some(&source_value),
                summary: summary::extract(&source_value, source, false),
                configuration_updates_changed: translated.configuration_updates_changed,
            },
        )
        .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
        let websocket = allow_websocket
            && (context.target_format.as_ref() == "codex-websocket"
                || request.metadata.get("downstream_websocket") == Some(&Value::Bool(true)))
            && auth::websockets_enabled(credential)
            && !compact
            && !count;
        if !websocket || count {
            body.as_object_mut().unwrap().remove("previous_response_id");
        }
        for key in [
            "generate",
            "prompt_cache_retention",
            "safety_identifier",
            "stream_options",
        ] {
            body.as_object_mut().unwrap().remove(key);
        }
        if compact {
            for key in ["stream", "store"] {
                body.as_object_mut().unwrap().remove(key);
            }
        } else {
            body["stream"] = json!(!count);
        }
        let native = source == codex::CODEX
            || (source == codex::OPENAI_RESPONSE && auth::is_codex_client(&request.headers));
        if !native && body.get("instructions").is_none_or(Value::is_null) {
            body["instructions"] = json!("")
        }
        if siwc {
            crate::translate::common::thinking_fields::collapse_updates(
                &mut body,
                suffix.value.is_some(),
            );
            for key in [
                "prompt_cache_retention",
                "prompt_cache_options",
                "max_completion_tokens",
                "temperature",
            ] {
                body.as_object_mut().unwrap().remove(key);
            }
            if source_value
                .get("instructions")
                .and_then(Value::as_str)
                .is_none_or(|s| s.trim().is_empty())
                && body
                    .get("instructions")
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.trim().is_empty())
            {
                body.as_object_mut().unwrap().remove("instructions");
            }
            if !compact {
                body["store"] = json!(false)
            }
        }
        let mut headers = HeaderMap::new();
        for name in [
            "version",
            "x-codex-turn-metadata",
            "x-codex-turn-state",
            "x-client-request-id",
            "x-codex-window-id",
            "thread-id",
            "session-id",
            "x-openai-internal-codex-responses-lite",
            "x-codex-beta-features",
            "originator",
            "openai-beta",
        ] {
            if let Some(value) = request.headers.get(name) {
                headers.insert(
                    HeaderName::from_bytes(name.as_bytes()).expect("static header name"),
                    value.clone(),
                );
            }
        }
        let cache = source_value
            .get("prompt_cache_key")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| context.session_id.as_ref().map(ToString::to_string));
        if let Some(cache) = cache {
            body["prompt_cache_key"] = json!(cache);
            headers.insert(
                if websocket || siwc {
                    "session_id"
                } else {
                    "session-id"
                },
                HeaderValue::from_str(&cache)
                    .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
            );
            if websocket {
                headers.insert(
                    "conversation_id",
                    HeaderValue::from_str(&cache)
                        .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
                );
            }
        }
        auth::custom_headers(&mut headers, &credential, Some(&request.headers))?;
        if !count && !compact {
            normalize_web_search_history(&mut body);
            if !siwc
                && self
                    .config
                    .get("disable-image-generation")
                    .is_none_or(|v| v == false || v == "off")
            {
                ensure_image_tool(&mut body, &credential, &headers, &self.catalogs, base);
            }
            if !siwc && !auth::is_api_key(&credential) {
                strip_image_complexity(&mut body);
            }
            normalize_parallel(&mut body, &headers);
            normalize_tool_schemas(&mut body);
        }
        payload::apply(
            &mut body,
            PayloadInput {
                config: &self.config,
                model: base,
                requested_model: &context.requested_model,
                source_model_ids: &[&request.model],
                protocol: codex::CODEX,
                source_protocol: source,
                target_executor: "codex",
                root: "",
                original: Some(&original_value),
                request_path: &request.path,
                headers: &request.headers,
                credential: Some(&credential),
                catalogs: &self.catalogs,
                tracked_paths: &[],
            },
        );
        sanitize_input_ids(&mut body);
        let upstream_model = body
            .get("model")
            .and_then(Value::as_str)
            .filter(|v| !v.trim().is_empty())
            .unwrap_or(base)
            .to_owned();
        let service_tier = body
            .get("service_tier")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        headers.insert(
            http::header::ACCEPT,
            HeaderValue::from_static(if compact || count {
                "application/json"
            } else {
                "text/event-stream"
            }),
        );
        headers.insert(
            http::header::ACCEPT_ENCODING,
            HeaderValue::from_static("gzip, deflate, br, zstd"),
        );
        headers.insert(
            http::header::CONNECTION,
            HeaderValue::from_static("Keep-Alive"),
        );
        auth::authorize(&mut headers, token)?;
        if siwc {
            let identifier = self
                .config
                .pointer("/codex/sign-in-with-chatgpt-identifier")
                .and_then(Value::as_str)
                .filter(|v| !v.trim().is_empty())
                .unwrap_or("CLIProxyAPI");
            headers.insert(
                http::header::USER_AGENT,
                HeaderValue::from_str(&format!(
                    "{identifier} ({}; {})",
                    std::env::consts::OS,
                    if cfg!(target_arch = "aarch64") {
                        "arm64"
                    } else {
                        std::env::consts::ARCH
                    }
                ))
                .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
            );
            if let Some(id) = headers.get("session_id").cloned() {
                headers.insert("x-client-request-id", id);
            }
        } else {
            let disabled = credential
                .attributes
                .get("codex_disable_cloaking")
                .and_then(|v| auth::boolean(v))
                .unwrap_or_else(|| {
                    self.config.pointer("/codex/disable-codex-cloaking") == Some(&Value::Bool(true))
                });
            let user_agent = request
                .headers
                .get(http::header::USER_AGENT)
                .cloned()
                .unwrap_or(HeaderValue::from_static(CODEX_USER_AGENT));
            headers.insert(
                http::header::USER_AGENT,
                if disabled {
                    user_agent
                } else {
                    HeaderValue::from_static(CODEX_USER_AGENT)
                },
            );
            if !auth::is_api_key(&credential) {
                headers
                    .entry("originator")
                    .or_insert(HeaderValue::from_static("codex-tui"));
                if let Some(account) = credential
                    .metadata
                    .get("account_id")
                    .and_then(Value::as_str)
                {
                    headers.insert(
                        "chatgpt-account-id",
                        HeaderValue::from_str(account)
                            .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
                    );
                }
                let hint = if service_tier.trim().is_empty() {
                    format!("model={upstream_model}")
                } else {
                    format!("model={upstream_model};tier={service_tier}")
                };
                headers.insert(
                    "x-codex-routing-hint",
                    HeaderValue::from_str(&hint)
                        .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
                );
            }
            if !disabled {
                headers.insert("originator", HeaderValue::from_static("codex-tui"));
            }
        }
        auth::custom_headers(&mut headers, &credential, Some(&request.headers))?;
        if let Some(model) = self.catalogs.lookup(&upstream_model) {
            if let Some(overrides) = model
                .metadata
                .get("override_header")
                .and_then(Value::as_object)
            {
                for (name, value) in overrides {
                    if let Some(value) = value.as_str() {
                        headers.insert(
                            HeaderName::try_from(name.as_str()).map_err(|e| {
                                request_error(StatusCode::BAD_REQUEST, e.to_string())
                            })?,
                            HeaderValue::from_str(value).map_err(|e| {
                                request_error(StatusCode::BAD_REQUEST, e.to_string())
                            })?,
                        );
                    }
                }
            }
        }
        validate_images(
            &body,
            &headers,
            &self.config,
            &self.catalogs,
            !siwc && !auth::is_api_key(&credential),
        )?;
        let http_payload = Bytes::from(
            serde_json::to_vec(&body)
                .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
        let http_headers = headers.clone();
        if websocket {
            set_websocket_headers(&mut headers, None);
            body.as_object_mut().unwrap().remove("stream");
            body.as_object_mut().unwrap().remove("background");
            body["type"] = json!("response.create");
        }
        let payload = Bytes::from(
            serde_json::to_vec(&body)
                .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
        let mut wire = payload.clone();
        if !websocket
            && !count
            && self.config.pointer("/codex/upstream-request-compression")
                == Some(&Value::Bool(true))
            && !siwc
            && !auth::is_api_key(&credential)
            && is_chatgpt(base_url)
            && payload.len()
                >= self
                    .config
                    .pointer("/codex/request-compression-min-bytes")
                    .and_then(Value::as_u64)
                    .unwrap_or(1024) as usize
        {
            let compressed = zstd::bulk::compress(&payload, 0)
                .map_err(|e| request_error(StatusCode::BAD_GATEWAY, e.to_string()))?;
            if compressed.len() < payload.len() {
                wire = Bytes::from(compressed);
                headers.insert(
                    http::header::CONTENT_ENCODING,
                    HeaderValue::from_static("zstd"),
                );
            }
        }
        let url = url::Url::parse(&format!(
            "{}/{}",
            base_url.trim_end_matches('/'),
            if compact {
                "responses/compact"
            } else {
                "responses"
            }
        ))
        .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
        let mut metadata = request.metadata;
        if websocket {
            metadata.insert("downstream_websocket".into(), json!(true));
        }
        metadata.insert(
            "codex.response_format".into(),
            json!(request.response_format),
        );
        let http_request = PreparedRequest {
            method: Method::POST,
            url: url.clone(),
            headers: if websocket {
                http_headers
            } else {
                headers.clone()
            },
            body: if websocket {
                http_payload.clone()
            } else {
                wire.clone()
            },
            proxy_override: request.proxy_override.clone(),
        };
        let http_uncompressed_request = if wire != payload {
            let mut plain = http_request.clone();
            plain.headers.remove(http::header::CONTENT_ENCODING);
            plain.body = payload.clone();
            Some(plain)
        } else {
            None
        };
        let websocket_request = if websocket {
            let mut handshake = PreparedRequest {
                method: Method::GET,
                url: url.clone(),
                headers: headers.clone(),
                body: Bytes::new(),
                proxy_override: request.proxy_override.clone(),
            };
            let scheme = match handshake.url.scheme() {
                "http" => "ws",
                "https" => "wss",
                _ => {
                    return Err(request_error(
                        StatusCode::BAD_REQUEST,
                        "unsupported Codex websocket URL scheme",
                    ));
                }
            };
            handshake.url.set_scheme(scheme).map_err(|_| {
                request_error(StatusCode::BAD_REQUEST, "invalid Codex websocket URL")
            })?;
            for name in [
                http::header::CONTENT_TYPE,
                http::header::CONTENT_LENGTH,
                http::header::CONTENT_ENCODING,
            ] {
                handshake.headers.remove(name);
            }
            Some(handshake)
        } else {
            None
        };
        let state = Some(crate::providers::PreparedState::Codex(Arc::new(
            PreparedState {
                http_request,
                http_uncompressed_request,
                websocket_request,
                http_payload,
                session_runtime: None,
            },
        )));
        Ok(PreparedExecution {
            request: PreparedRequest {
                method: Method::POST,
                url,
                headers,
                body: wire,
                proxy_override: request.proxy_override,
            },
            upstream_model: Arc::from(upstream_model),
            service_tier: Arc::from(service_tier),
            operation: request.operation,
            source_format: request.source_format,
            target_format: Arc::from(codex::CODEX),
            stream: request.stream,
            original_payload: original,
            translated_payload: payload,
            observation: None,
            state,
            metadata,
        })
    }
}
fn is_chatgpt(base: &str) -> bool {
    url::Url::parse(base).ok().is_some_and(|url| {
        url.host_str() == Some("chatgpt.com") && url.path().starts_with("/backend-api/codex")
    })
}
fn preserve_full_include(body: &mut Value, source: &Value) {
    const ALLOWED: &[&str] = &[
        "web_search_call.action.sources",
        "web_search_call.results",
        "file_search_call.results",
        "message.input_image.image_url",
        "computer_call_output.output.image_url",
        "code_interpreter_call.outputs",
        "message.output_text.logprobs",
        "output.encrypted_content",
    ];
    let Some(requested) = source.get("include").and_then(Value::as_array) else {
        return;
    };
    if !ALLOWED[2..7]
        .iter()
        .any(|allowed| requested.iter().any(|value| value == allowed))
    {
        return;
    }
    let mut include = vec![json!("reasoning.encrypted_content")];
    include.extend(
        ALLOWED
            .iter()
            .filter(|allowed| requested.iter().any(|value| value == *allowed))
            .map(|value| json!(value)),
    );
    body["include"] = json!(include);
}
fn lite(body: &Value, headers: &HeaderMap) -> bool {
    headers
        .get("x-openai-internal-codex-responses-lite")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
        || body
            .pointer("/client_metadata/ws_request_header_x_openai_internal_codex_responses_lite")
            .is_some_and(|v| {
                v == true
                    || v.as_str()
                        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
            })
}
fn normalize_parallel(body: &mut Value, headers: &HeaderMap) {
    if lite(body, headers) {
        body["parallel_tool_calls"] = json!(false)
    } else if body
        .get("tools")
        .and_then(Value::as_array)
        .is_none_or(Vec::is_empty)
    {
        body.as_object_mut().unwrap().remove("parallel_tool_calls");
    }
}
fn ensure_image_tool(
    body: &mut Value,
    credential: &CredentialSnapshot,
    headers: &HeaderMap,
    catalogs: &Catalogs,
    model: &str,
) {
    let plan = credential
        .attributes
        .get("plan_type")
        .map(String::as_str)
        .or_else(|| credential.metadata.get("plan_type").and_then(Value::as_str))
        .unwrap_or("");
    if plan.eq_ignore_ascii_case("free")
        || model.to_ascii_lowercase().ends_with("spark")
        || lite(body, headers)
    {
        return;
    }
    let model = model.rsplit('/').next().unwrap_or(model);
    let reasoning = body
        .pointer("/reasoning/effort")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    if (model.starts_with("gpt-6") || catalogs.uses_responses_lite(model)) && reasoning {
        return;
    }
    if body
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| {
            tools.iter().any(|tool| {
                tool.get("type").and_then(Value::as_str) == Some("image_generation")
                    || tool.get("name").and_then(Value::as_str) == Some("image_gen.imagegen")
            })
        })
    {
        return;
    }
    if body.get("tools").is_none_or(|v| !v.is_array()) {
        body["tools"] = json!([])
    }
    body["tools"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"image_generation","output_format":"png"}));
}
fn strip_image_complexity(body: &mut Value) {
    fn strip(tools: &mut Value) {
        if let Some(tools) = tools.as_array_mut() {
            for tool in tools {
                if tool.get("type").and_then(Value::as_str) == Some("image_generation") {
                    tool.as_object_mut().unwrap().remove("complexity");
                }
            }
        }
    }
    if let Some(tools) = body.get_mut("tools") {
        strip(tools)
    }
    if let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) {
        for item in input {
            if item.get("type").and_then(Value::as_str) == Some("additional_tools") {
                if let Some(tools) = item.get_mut("tools") {
                    strip(tools)
                }
            }
        }
    }
}
fn normalize_tool_schemas(body: &mut Value) {
    if let Some(tools) = body.get_mut("tools").and_then(Value::as_array_mut) {
        for tool in tools {
            if tool.get("type").and_then(Value::as_str) == Some("function") {
                if tool.get("parameters").is_none_or(Value::is_null) {
                    tool["parameters"] = json!({"type":"object","properties":{}})
                }
                if let Some(p) = tool.get_mut("parameters").filter(|p| p.is_object()) {
                    if p.get("type").is_none() {
                        p["type"] = json!("object")
                    }
                    if p.get("properties").is_none() {
                        p["properties"] = json!({})
                    }
                }
            }
        }
    }
}
fn normalize_web_search_history(body: &mut Value) {
    let has = body
        .get("input")
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items
                .iter()
                .any(|i| i.get("type").and_then(Value::as_str) == Some("web_search_call"))
        });
    let declared = body
        .get("tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| {
            tools.iter().any(|i| {
                i.get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.starts_with("web_search"))
            })
        });
    if has && !declared {
        if !body.get("tools").is_some_and(Value::is_array) {
            body["tools"] = json!([])
        }
        body["tools"]
            .as_array_mut()
            .unwrap()
            .push(json!({"type":"web_search"}));
    }
}
fn sanitize_input_ids(body: &mut Value) {
    if let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) {
        for item in input {
            if item.get("type").and_then(Value::as_str) != Some("item_reference") {
                if let Some(map) = item.as_object_mut() {
                    map.remove("id");
                }
            }
        }
    }
}
fn validate_images(
    body: &Value,
    headers: &HeaderMap,
    config: &Value,
    catalogs: &Catalogs,
    native: bool,
) -> Result<(), ExecutionError> {
    if !native
        || config
            .get("disable-image-generation")
            .and_then(Value::as_str)
            == Some("passthrough")
    {
        return Ok(());
    }
    let model = body.get("model").and_then(Value::as_str).unwrap_or("");
    if !model.starts_with("gpt-6") && !catalogs.uses_responses_lite(model) && !lite(body, headers) {
        return Ok(());
    }
    let mut tools: Vec<&Value> = body
        .get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .collect();
    for item in body
        .get("input")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if item.get("type").and_then(Value::as_str) == Some("additional_tools") {
            tools.extend(
                item.get("tools")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten(),
            )
        }
    }
    let image = |t: &&Value| t.get("type").and_then(Value::as_str) == Some("image_generation");
    if !tools.iter().any(image) {
        return Ok(());
    }
    let choice = body.get("tool_choice").unwrap_or(&Value::Null);
    let forced = choice
        .as_str()
        .is_some_and(|v| v.eq_ignore_ascii_case("required"))
        && tools.iter().all(image)
        || choice.get("type").and_then(Value::as_str) == Some("image_generation")
        || choice.get("type").and_then(Value::as_str) == Some("allowed_tools")
            && choice
                .get("mode")
                .and_then(Value::as_str)
                .is_some_and(|v| v.eq_ignore_ascii_case("required"))
            && choice
                .get("tools")
                .and_then(Value::as_array)
                .is_some_and(|tools| {
                    !tools.is_empty()
                        && tools.iter().all(|t| {
                            t.get("type").and_then(Value::as_str) == Some("image_generation")
                        })
                });
    if forced {
        return Err(request_error(
            StatusCode::BAD_REQUEST,
            "Hosted image_generation cannot be forced on this Codex Responses-Lite route. Use /v1/images/generations or /v1/images/edits instead.",
        ));
    }
    Ok(())
}
