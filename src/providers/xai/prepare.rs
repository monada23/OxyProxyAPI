use super::*;
use crate::translate::{
    codex,
    common::{
        payload::{self, PayloadInput},
        thinking, thinking_fields,
        thinking_pipeline::{self, ThinkingInput},
    },
};
use serde_json::json;

impl XaiProvider {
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
        let config = self
            .config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if request.proxy_override.is_none() && credential.proxy_url.is_empty() {
            request.proxy_override = config
                .get("proxy-url")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .map(Arc::from);
        }
        let mut source: Value = serde_json::from_slice(&request.payload)
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        if !source.is_object() {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "request must be a JSON object",
            ));
        }
        let media = matches!(
            request.source_format.as_ref(),
            "openai-image" | "openai-video" | "openai-speech"
        ) || matches!(request.operation.as_ref(), "images" | "video" | "audio");
        let model = if media {
            source
                .get("model")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&request.model)
                .trim()
                .to_owned()
        } else {
            thinking::parse_suffix(&request.model)
                .model
                .trim()
                .to_owned()
        };
        let explicit_compact = request.path.ends_with("/responses/compact")
            || request.metadata.get("alt").and_then(Value::as_str) == Some("responses/compact");
        let compaction_trigger =
            request.stream && !explicit_compact && compaction::triggered(&source);
        let original = if request.original_payload.is_empty() {
            request.payload.clone()
        } else {
            request.original_payload.clone()
        };
        let kind = if request.operation.as_ref() == "count_tokens" {
            RequestKind::CountTokens
        } else if compaction_trigger {
            RequestKind::Compact
        } else if explicit_compact {
            RequestKind::Compact
        } else if request.source_format.as_ref() == "openai-image"
            || request.operation.as_ref() == "images"
        {
            RequestKind::Images
        } else if request.source_format.as_ref() == "openai-video"
            || request.operation.as_ref() == "video"
        {
            RequestKind::Video
        } else if request.source_format.as_ref() == "openai-speech"
            || request.operation.as_ref() == "audio"
        {
            RequestKind::Speech
        } else {
            RequestKind::Responses
        };
        if kind == RequestKind::Compact && request.stream && !compaction_trigger {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "streaming not supported for /responses/compact",
            ));
        }
        if kind == RequestKind::Speech && request.stream {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "streaming not supported for /audio/speech",
            ));
        }
        let is_responses = matches!(
            kind,
            RequestKind::Responses | RequestKind::Compact | RequestKind::CountTokens
        );
        let translation_target = if is_responses {
            if kind == RequestKind::Compact {
                "openai-response"
            } else {
                "codex"
            }
        } else {
            "openai"
        };
        let hooks = context.translation_hooks.clone();
        let native_translation = !is_responses
            || matches!(request.source_format.as_ref(), "codex" | "openai-response")
            || codex::Pair::from_format(&request.source_format, "codex").is_some();
        let info = self.catalogs.lookup_in(&model, "xai");
        let mut original_value = {
            let mut raw: Value = serde_json::from_slice(&original)
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
            if !native_translation {
                raw["model"] = json!(model);
                let mut normalized = Bytes::from(raw.to_string());
                if let Some(hooks) = hooks.as_ref() {
                    normalized = hooks
                        .normalize_request(
                            crate::plugin::TranslationInput {
                                from: &request.source_format,
                                to: translation_target,
                                model: &model,
                                original_request: &original,
                                request: &original,
                                body: normalized,
                                stream: kind == RequestKind::Responses,
                            },
                            cancel.clone(),
                        )
                        .await;
                    normalized = hooks
                        .translate_request(
                            crate::plugin::TranslationInput {
                                from: &request.source_format,
                                to: translation_target,
                                model: &model,
                                original_request: &original,
                                request: &original,
                                body: normalized.clone(),
                                stream: kind == RequestKind::Responses,
                            },
                            cancel.clone(),
                        )
                        .await
                        .unwrap_or(normalized);
                }
                serde_json::from_slice(&normalized)
                    .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?
            } else if is_responses
                && request.source_format.as_ref() != "codex"
                && !(request.source_format.as_ref() == "openai-response"
                    && kind == RequestKind::Compact)
            {
                let translated = codex::translate_request(
                    &request.source_format,
                    &model,
                    original.clone(),
                    kind == RequestKind::Responses,
                    &context,
                    info.as_deref(),
                )?;
                serde_json::from_slice(&translated.body)
                    .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?
            } else {
                raw
            }
        };
        if native_translation {
            if let Some(hooks) = hooks.as_ref() {
                let normalized = hooks
                    .normalize_request(
                        crate::plugin::TranslationInput {
                            from: &request.source_format,
                            to: translation_target,
                            model: &model,
                            original_request: &original,
                            request: &original,
                            body: Bytes::from(original_value.to_string()),
                            stream: kind == RequestKind::Responses,
                        },
                        cancel.clone(),
                    )
                    .await;
                original_value = serde_json::from_slice(&normalized)
                    .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
            }
        }
        if !original_value.is_object() {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "request must be a JSON object",
            ));
        }
        if is_responses {
            original_value["model"] = json!(model);
            preserve_controls(
                &mut original_value,
                &serde_json::from_slice(&original).unwrap_or(Value::Null),
                &request.source_format,
            );
        }
        if !native_translation {
            source["model"] = json!(model);
            request.payload = Bytes::from(source.to_string());
        }
        if let Some(hooks) = hooks.as_ref().filter(|_| !native_translation) {
            request.payload = hooks
                .normalize_request(
                    crate::plugin::TranslationInput {
                        from: &request.source_format,
                        to: translation_target,
                        model: &model,
                        original_request: &original,
                        request: &request.payload,
                        body: request.payload.clone(),
                        stream: kind == RequestKind::Responses,
                    },
                    cancel.clone(),
                )
                .await;
            source = serde_json::from_slice(&request.payload)
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
            if !source.is_object() {
                return Err(error(
                    StatusCode::BAD_REQUEST,
                    "request must be a JSON object",
                ));
            }
        }
        let override_body = if let Some(hooks) = hooks.as_ref().filter(|_| !native_translation) {
            hooks
                .translate_request(
                    crate::plugin::TranslationInput {
                        from: &request.source_format,
                        to: translation_target,
                        model: &model,
                        original_request: &original,
                        request: &request.payload,
                        body: request.payload.clone(),
                        stream: kind == RequestKind::Responses,
                    },
                    cancel.clone(),
                )
                .await
        } else {
            None
        };
        let mut updates_changed = false;
        let mut body = if let Some(body) = override_body {
            serde_json::from_slice(&body)
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?
        } else if !native_translation {
            source.clone()
        } else if is_responses
            && !matches!(request.source_format.as_ref(), "codex" | "openai-response")
        {
            let translated = codex::translate_request(
                &request.source_format,
                &model,
                request.payload.clone(),
                kind != RequestKind::CountTokens,
                &context,
                info.as_deref(),
            )?;
            updates_changed = translated.configuration_updates_changed;
            serde_json::from_slice(&translated.body)
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?
        } else if is_responses
            && request.source_format.as_ref() == "openai-response"
            && kind != RequestKind::Compact
        {
            let translated = codex::translate_request(
                &request.source_format,
                &model,
                request.payload.clone(),
                true,
                &context,
                info.as_deref(),
            )?;
            updates_changed = translated.configuration_updates_changed;
            serde_json::from_slice(&translated.body)
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?
        } else {
            source.clone()
        };
        if native_translation {
            if let Some(hooks) = hooks.as_ref() {
                let normalized = hooks
                    .normalize_request(
                        crate::plugin::TranslationInput {
                            from: &request.source_format,
                            to: translation_target,
                            model: &model,
                            original_request: &original,
                            request: &request.payload,
                            body: Bytes::from(body.to_string()),
                            stream: kind == RequestKind::Responses,
                        },
                        cancel.clone(),
                    )
                    .await;
                let normalized_value: Value = serde_json::from_slice(&normalized)
                    .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
                let updates = |body: &Value| {
                    body.get("input")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter(|item| {
                            item.get("type").and_then(Value::as_str) == Some("configuration_update")
                        })
                        .cloned()
                        .collect::<Vec<_>>()
                };
                updates_changed |= updates(&body) != updates(&normalized_value);
                body = normalized_value;
            }
        }
        if !body.is_object() {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "request must be a JSON object",
            ));
        }
        if is_responses {
            body["model"] = json!(model);
        }
        if is_responses {
            preserve_controls(&mut body, &source, &request.source_format);
            if request.source_format.as_ref() == "openai-response" && kind != RequestKind::Compact {
                if let Some(include) = body.get_mut("include").and_then(Value::as_array_mut) {
                    include.retain(|v| {
                        v != "output.encrypted_content" && v != "web_search_call.results"
                    });
                }
            }
        }
        let mut normalization = normalize::State::default();
        let patch_names = if is_responses {
            crate::providers::meta::patch::normalize_request(
                &mut body,
                &serde_json::from_slice::<Value>(&original)
                    .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?,
            )?
        } else {
            Vec::new()
        };
        let websocket = request.stream
            && kind == RequestKind::Responses
            && websocket_enabled(&credential)
            && (request.metadata.get("downstream_websocket") == Some(&Value::Bool(true))
                || matches!(
                    context.target_format.as_ref(),
                    "xai-websocket" | "xai-websockets"
                ));
        if !websocket
            && !compaction_trigger
            && request.metadata.get("required_upstream_websocket") == Some(&Value::Bool(true))
        {
            return Err(error(
                StatusCode::CONFLICT,
                "upstream websocket replay requires full context",
            ));
        }
        let session = if is_responses {
            replay::conversation_session(&request, &context, &source, &model)
        } else {
            String::new()
        };
        let mut replay_key = None;
        if is_responses {
            let summary = crate::providers::request_summary::request_summary(
                &body,
                &source,
                if original == request.payload {
                    &[]
                } else {
                    &original
                },
                &request.source_format,
                "xai",
                info.as_deref(),
            );
            thinking_pipeline::apply(
                &mut body,
                ThinkingInput {
                    model: &request.model,
                    source_format: &request.source_format,
                    target_format: "xai",
                    provider: "xai",
                    model_info: info.as_deref(),
                    source: Some(&source),
                    summary,
                    configuration_updates_changed: updates_changed,
                },
            )
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
            let map = body.as_object_mut().unwrap();
            for field in [
                "previous_response_id",
                "prompt_cache_retention",
                "safety_identifier",
                "stream_options",
                "stop",
            ] {
                map.remove(field);
            }
            map.insert("stream".into(), json!(kind == RequestKind::Responses));
            normalization = normalize::request(
                &mut body,
                config
                    .pointer("/xai/inject-x-search")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
            );
            replay_key = replay::Key::from_request(&request, &context, &body);
            if let Some(key) = replay_key.as_ref() {
                replay::restore(&self.replay, self.home.as_deref(), key, &mut body, &cancel).await;
            }
            normalize::input(&mut body, &normalization);
            if body.get("instructions").is_none_or(Value::is_null) {
                body["instructions"] = json!("");
            }
            if !session.is_empty() {
                body["prompt_cache_key"] = json!(session);
            }
        }
        if kind != RequestKind::Speech {
            normalize::image_refs(&mut body);
        }
        let base = if matches!(kind, RequestKind::Compact | RequestKind::Speech) || websocket {
            compact_base(&credential)
        } else {
            chat_base(&credential)
        };
        normalize::encrypted_input(&mut body, base);
        let mut endpoint = match kind {
            RequestKind::Compact => "/responses/compact",
            RequestKind::Images if request.path.ends_with("/images/edits") => "/images/edits",
            RequestKind::Images => "/images/generations",
            RequestKind::Video if request.path.ends_with("/videos/edits") => "/videos/edits",
            RequestKind::Video if request.path.ends_with("/videos/extensions") => {
                "/videos/extensions"
            }
            RequestKind::Video => "/videos/generations",
            RequestKind::Speech => "/tts",
            _ => "/responses",
        }
        .to_owned();
        let mut method = Method::POST;
        if kind == RequestKind::Video
            && !["/videos/generations", "/videos/edits", "/videos/extensions"]
                .iter()
                .any(|path| request.path.ends_with(path))
        {
            if let Some(id) = source
                .get("request_id")
                .and_then(Value::as_str)
                .filter(|id| !id.trim().is_empty())
            {
                let mut url = url::Url::parse("http://local/videos").unwrap();
                url.path_segments_mut().unwrap().push(id.trim());
                endpoint = url.path().to_owned();
                method = Method::GET;
            }
        }
        if kind == RequestKind::Compact {
            for field in [
                "stream",
                "tools",
                "tool_choice",
                "parallel_tool_calls",
                "max_output_tokens",
                "temperature",
                "top_p",
                "top_k",
                "stop",
            ] {
                body.as_object_mut().unwrap().remove(field);
            }
            if let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) {
                input.retain(|item| {
                    item.get("type").and_then(Value::as_str) != Some("compaction_trigger")
                });
            }
            if let Some(previous) = source
                .get("previous_response_id")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            {
                body["previous_response_id"] = json!(previous.trim());
            }
        }
        let version = self
            .version
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut headers = headers(
            &credential,
            &request.headers,
            &version,
            kind == RequestKind::Responses,
            &session,
            kind == RequestKind::Responses && !websocket,
        )?;
        if kind == RequestKind::Speech {
            headers.insert(http::header::ACCEPT, HeaderValue::from_static("*/*"));
        }
        if kind == RequestKind::Video && method == Method::POST {
            if let Some(key) = request
                .metadata
                .get("idempotency_key")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .or_else(|| {
                    request
                        .headers
                        .get("x-idempotency-key")
                        .and_then(|h| h.to_str().ok())
                })
            {
                headers.insert("x-idempotency-key", header(key.trim())?);
            }
        }
        let mut reservation = None;
        if compaction_trigger
            && request.metadata.get("downstream_websocket") == Some(&Value::Bool(true))
            && websocket_enabled(&credential)
        {
            if request.metadata.get("required_upstream_websocket") == Some(&Value::Bool(true)) {
                return Err(error(
                    StatusCode::CONFLICT,
                    "upstream websocket replay requires full context",
                ));
            }
            let mut ws_url = url::Url::parse(&format!(
                "{}/responses",
                compact_base(&credential).trim_end_matches('/')
            ))
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
            let scheme = if ws_url.scheme() == "https" {
                "wss"
            } else {
                "ws"
            };
            ws_url
                .set_scheme(scheme)
                .map_err(|()| error(StatusCode::BAD_REQUEST, "invalid websocket URL"))?;
            let handshake = PreparedRequest {
                method: Method::GET,
                url: ws_url,
                headers: headers.clone(),
                body: Bytes::new(),
                proxy_override: request.proxy_override.clone(),
            };
            let turn = self
                .reserve_websocket(&handshake, &credential, &context, &request, &cancel)
                .await?;
            turn.prepare_compaction(&mut body, &source)?;
            reservation = Some(Arc::new(turn));
        }
        let mut ws_request = None;
        let mut url = url::Url::parse(&format!("{}{endpoint}", base.trim_end_matches('/')))
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        if websocket {
            let scheme = match url.scheme() {
                "https" => "wss",
                "http" => "ws",
                _ => {
                    return Err(error(
                        StatusCode::BAD_REQUEST,
                        "unsupported xAI websocket URL scheme",
                    ));
                }
            };
            url.set_scheme(scheme)
                .map_err(|()| error(StatusCode::BAD_REQUEST, "invalid websocket URL"))?;
            headers.remove(http::header::ACCEPT);
            headers.remove(http::header::CONNECTION);
            let map = body.as_object_mut().unwrap();
            for field in ["stream", "stream_options", "background"] {
                map.remove(field);
            }
            map.insert("store".into(), json!(true));
            let handshake = PreparedRequest {
                method: Method::GET,
                url: url.clone(),
                headers: headers.clone(),
                body: Bytes::new(),
                proxy_override: request.proxy_override.clone(),
            };
            let turn = self
                .reserve_websocket(&handshake, &credential, &context, &request, &cancel)
                .await?;
            turn.prepare(&mut body, &source)?;
            reservation = Some(Arc::new(turn));
            ws_request = Some(handshake);
        }
        payload::apply(
            &mut body,
            PayloadInput {
                config: &config,
                model: &model,
                requested_model: &context.requested_model,
                source_model_ids: &[],
                protocol: if is_responses {
                    if kind == RequestKind::Compact {
                        "openai-response"
                    } else {
                        "codex"
                    }
                } else {
                    "openai"
                },
                source_protocol: &request.source_format,
                target_executor: "xai",
                root: "",
                original: Some(&original_value),
                request_path: &request.path,
                headers: &request.headers,
                credential: Some(&credential),
                catalogs: &self.catalogs,
                tracked_paths: &[],
            },
        );
        if websocket {
            body["type"] = json!("response.create");
        }
        let effort = thinking_fields::extract_for_usage(&body, "xai");
        let effort = if thinking_fields::has_config(&effort) {
            match effort.mode {
                thinking::Mode::None => "none".to_owned(),
                thinking::Mode::Auto => "auto".to_owned(),
                thinking::Mode::Level => effort.level.trim().to_ascii_lowercase(),
                thinking::Mode::Budget => thinking::budget_to_level(effort.budget)
                    .unwrap_or("")
                    .to_owned(),
            }
        } else {
            String::new()
        };
        request
            .metadata
            .insert("reasoning_effort".into(), json!(effort));
        let upstream_model: Arc<str> =
            Arc::from(body.get("model").and_then(Value::as_str).unwrap_or(&model));
        let service_tier: Arc<str> = Arc::from(
            body.get("service_tier")
                .and_then(Value::as_str)
                .unwrap_or(""),
        );
        let translated_payload: Bytes = serde_json::to_vec(&body)
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?
            .into();
        let response_format = if request.response_format.is_empty() {
            request.source_format.clone()
        } else {
            request.response_format.clone()
        };
        let state = PreparedState {
            websocket_request: ws_request,
            response_format,
            kind,
            normalization,
            reservation,
            replay_key,
            replay: self.replay.clone(),
            home: self.home.clone(),
            compaction_trigger,
            patch_names,
            hooks,
        };
        let body = if method == Method::GET {
            Bytes::new()
        } else {
            translated_payload.clone()
        };
        let operation = match kind {
            RequestKind::Images => "images",
            RequestKind::Video => "video",
            RequestKind::Speech => "audio",
            RequestKind::CountTokens => "count_tokens",
            _ => "generate",
        };
        Ok(PreparedExecution {
            request: PreparedRequest {
                method,
                url,
                headers,
                body,
                proxy_override: request.proxy_override,
            },
            upstream_model,
            service_tier,
            operation: Arc::from(operation),
            source_format: request.source_format,
            target_format: Arc::from(if is_responses { "codex" } else { "openai" }),
            stream: request.stream,
            original_payload: original,
            translated_payload,
            observation: None,
            state: Some(crate::providers::PreparedState::Xai(Arc::new(state))),
            metadata: request.metadata,
        })
    }
}
pub(super) fn value<'a>(credential: &'a CredentialSnapshot, key: &str) -> &'a str {
    credential
        .attributes
        .get(key)
        .map(String::as_str)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| credential.metadata.get(key).and_then(Value::as_str))
        .unwrap_or("")
        .trim()
}
pub(super) fn using_api(credential: &CredentialSnapshot) -> bool {
    if let Some(raw) = credential
        .attributes
        .get("using_api")
        .and_then(|v| parse_bool(v))
    {
        return raw;
    }
    if let Some(raw) = credential.metadata.get("using_api") {
        if let Some(v) = raw.as_bool().or_else(|| raw.as_str().and_then(parse_bool)) {
            return v;
        }
    }
    !value(credential, "auth_kind").eq_ignore_ascii_case("oauth")
}
fn parse_bool(value: &str) -> Option<bool> {
    match value.trim() {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}
pub(super) fn chat_base(credential: &CredentialSnapshot) -> &str {
    let base = value(credential, "base_url").trim_end_matches('/');
    if using_api(credential) {
        if base.is_empty() {
            DEFAULT_API_BASE
        } else {
            base
        }
    } else if base.is_empty() || base == DEFAULT_API_BASE {
        CLI_CHAT_BASE
    } else {
        base
    }
}
pub(super) fn compact_base(credential: &CredentialSnapshot) -> &str {
    let base = value(credential, "base_url").trim_end_matches('/');
    if base.is_empty() || base == CLI_CHAT_BASE {
        DEFAULT_API_BASE
    } else {
        base
    }
}
fn websocket_enabled(credential: &CredentialSnapshot) -> bool {
    credential
        .attributes
        .get("websockets")
        .and_then(|v| parse_bool(v))
        .or_else(|| {
            credential.metadata.get("websockets").and_then(|value| {
                value
                    .as_bool()
                    .or_else(|| value.as_str().and_then(parse_bool))
            })
        })
        .unwrap_or(false)
}
pub(super) fn authorize(
    headers: &mut HeaderMap,
    credential: &CredentialSnapshot,
) -> Result<(), ExecutionError> {
    let token = value(credential, "api_key");
    let token = if token.is_empty() {
        value(credential, "access_token")
    } else {
        token
    };
    headers.remove(http::header::AUTHORIZATION);
    if !token.is_empty() {
        headers.insert(
            http::header::AUTHORIZATION,
            header(&format!("Bearer {token}"))?,
        );
    }
    Ok(())
}
pub(super) fn custom_headers(
    headers: &mut HeaderMap,
    credential: &CredentialSnapshot,
    client: &HeaderMap,
) -> Result<(), ExecutionError> {
    for (name, value) in &credential.attributes {
        if let Some(name) = name.strip_prefix("header:") {
            let name = http::header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid custom xAI header"))?;
            if value == "*" {
                if let Some(value) = client.get(&name) {
                    headers.insert(name, value.clone());
                }
            } else {
                headers.insert(name, header(value)?);
            }
        }
    }
    Ok(())
}
fn headers(
    credential: &CredentialSnapshot,
    client: &HeaderMap,
    version: &str,
    stream: bool,
    session: &str,
    chat: bool,
) -> Result<HeaderMap, ExecutionError> {
    let mut headers = HeaderMap::new();
    authorize(&mut headers, credential)?;
    headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(
        http::header::ACCEPT,
        HeaderValue::from_static(if stream {
            "text/event-stream"
        } else {
            "application/json"
        }),
    );
    headers.insert(
        http::header::CONNECTION,
        HeaderValue::from_static("Keep-Alive"),
    );
    if !session.is_empty() {
        headers.insert("x-grok-conv-id", header(session)?);
    }
    if chat && !using_api(credential) && chat_base(credential) == CLI_CHAT_BASE {
        for (key, value) in [
            ("x-xai-token-auth", "xai-grok-cli"),
            ("x-grok-client-version", version),
            ("x-grok-client-identifier", "grok-shell"),
            ("x-authenticateresponse", "authenticate-response"),
        ] {
            headers.insert(http::header::HeaderName::from_static(key), header(value)?);
        }
        headers.insert(
            http::header::USER_AGENT,
            header(&format!("xai-grok-workspace/{version}"))?,
        );
    } else {
        headers.insert(
            http::header::USER_AGENT,
            client
                .get(http::header::USER_AGENT)
                .cloned()
                .unwrap_or(header(&format!("xai-grok-workspace/{version}"))?),
        );
    }
    custom_headers(&mut headers, credential, client)?;
    Ok(headers)
}
fn preserve_controls(body: &mut Value, source: &Value, from: &str) {
    let max = match from {
        "openai" => source
            .get("max_completion_tokens")
            .filter(|v| !v.is_null())
            .or_else(|| source.get("max_tokens")),
        "openai-response" => source.get("max_output_tokens"),
        _ => None,
    };
    if let Some(max) = max.filter(|v| !v.is_null()) {
        body["max_output_tokens"] = max.clone();
    }
    if matches!(from, "openai" | "openai-response") {
        for field in ["temperature", "top_p", "top_k"] {
            if let Some(value) = source.get(field).filter(|v| !v.is_null()) {
                body[field] = value.clone();
            }
        }
    }
}
