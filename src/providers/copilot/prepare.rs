use super::*;
use crate::translate::{
    claude, codex,
    common::{
        payload::{self, PayloadInput},
        summary::{SummaryConfig, SummaryMode},
        thinking,
        thinking_pipeline::{self, ThinkingInput},
    },
    openai,
};

impl CopilotProvider {
    pub async fn prepare(
        &self,
        mut request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<PreparedExecution, ExecutionError> {
        check_cancel(&cancel)?;
        let credential = if let Some(home) = &self.home {
            home.refresh_credential(credential, &cancel).await?
        } else {
            credential
        };
        if !request.metadata.contains_key("copilot.route") {
            self.plan_request_route(
                &mut request,
                credential.clone(),
                context.clone(),
                cancel.clone(),
            )
            .await?;
        }
        let route: Route = serde_json::from_value(request.metadata["copilot.route"].clone())
            .map_err(|_| failure(StatusCode::BAD_REQUEST, "copilot: invalid route plan"))?;
        let model = thinking::parse_suffix(&request.model).model.to_owned();
        let (route, plan) = if catalog::tier(&model).is_empty() {
            let current = self.resolve_route(&credential, &model)?;
            if current.endpoint != route.endpoint {
                return Err(failure(
                    StatusCode::NOT_FOUND,
                    "copilot: model route changed after refresh",
                ));
            }
            (current, None)
        } else {
            let route = self
                .plan_auto(
                    &mut request,
                    credential.clone(),
                    &context,
                    catalog::tier(&model),
                    &cancel,
                    true,
                )
                .await?;
            let plan = self.auto.request_plan(context.request_id).ok_or_else(|| {
                failure(
                    StatusCode::BAD_REQUEST,
                    "copilot: expired Fusion route plan",
                )
            })?;
            (route, Some(plan))
        };
        request.metadata.insert(
            "copilot.route".into(),
            serde_json::to_value(&route).expect("route serialization"),
        );
        self.prepare_route(request, credential, context, cancel, route, plan)
            .await
    }
    pub(super) async fn prepare_route(
        &self,
        mut request: ExecutionRequest,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        route: Route,
        plan: Option<Arc<auto::Plan>>,
    ) -> Result<PreparedExecution, ExecutionError> {
        check_cancel(&cancel)?;
        let count = request.operation.as_ref() == "count_tokens";
        let stream = !count && request.stream;
        let source = request.source_format.as_ref();
        let response_format = if request.response_format.is_empty() {
            request.source_format.clone()
        } else {
            request.response_format.clone()
        };
        let target = route.format.as_str();
        if request.path.ends_with("/compact") {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "copilot: unsupported request or response protocol for this model",
            ));
        }
        if target == "openai-decisions" || source == "openai-decisions" {
            if source != target || response_format.as_ref() != target || stream || count {
                return Err(failure(
                    StatusCode::BAD_REQUEST,
                    "copilot: Decisions requires the non-streaming Decisions protocol",
                ));
            }
        }
        let original = if request.original_payload.is_empty() {
            request.payload.clone()
        } else {
            request.original_payload.clone()
        };
        let input_value: Value = serde_json::from_slice(&request.payload)
            .map_err(|_| failure(StatusCode::BAD_REQUEST, "copilot: invalid request payload"))?;
        if !input_value.is_object() {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "copilot: invalid request payload",
            ));
        }
        if target == "openai-decisions"
            && input_value
                .get("stream")
                .is_some_and(|v| v != &Value::Bool(false))
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "copilot: Decisions does not support streaming",
            ));
        }
        let mut input = state::parse_input(&input_value, source);
        let mut working = input_value.clone();
        if let Some(plan) = &plan {
            self.auto.prepare_history(plan, &mut working, source)?;
        } else if matches!(source, "openai-response" | "codex")
            && target != "openai-response"
            && !text(&working["previous_response_id"]).is_empty()
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "copilot: this model cannot resolve previous_response_id; resend the full conversation history without previous_response_id",
            ));
        }
        let fusion_input = working.clone();
        if let Some(plan) = &plan {
            if matches!(plan.step().role.as_str(), "revision" | "repair") {
                fusion::phase_history(plan, &mut working, source)?;
            }
        }
        let working_bytes = Bytes::from(serde_json::to_vec(&working).unwrap());
        let translated = translate_request_with_hooks(
            source,
            &route,
            &self.catalogs,
            working_bytes,
            &original,
            &request.payload,
            stream,
            &context,
            cancel.clone(),
        )
        .await?;
        check_cancel(&cancel)?;
        let translated_original = if original == request.payload {
            translated.body.clone()
        } else {
            let mut value: Value = serde_json::from_slice(&original)
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
            if let Some(plan) = &plan {
                self.auto.prepare_history(plan, &mut value, source)?;
                if matches!(plan.step().role.as_str(), "revision" | "repair") {
                    fusion::phase_history(plan, &mut value, source)?;
                }
            }
            translate_request_with_hooks(
                source,
                &route,
                &self.catalogs,
                Bytes::from(serde_json::to_vec(&value).unwrap()),
                &original,
                &request.payload,
                stream,
                &context,
                cancel.clone(),
            )
            .await?
            .body
        };
        let mut body: Value = serde_json::from_slice(&translated.body)
            .map_err(|_| failure(StatusCode::BAD_REQUEST, "copilot: invalid request payload"))?;
        if !body.is_object() {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "copilot: invalid request payload",
            ));
        }
        body["model"] = json!(route.info.id);
        if target != "openai-decisions" {
            let mut summary = crate::providers::request_summary::request_summary(
                &body,
                &working,
                if original == request.payload {
                    &[]
                } else {
                    &original
                },
                source,
                if target == "openai-response" {
                    "codex"
                } else {
                    target
                },
                Some(&route.info),
            );
            thinking_defaults(&mut body, &working, &route, source, stream);
            if summary.mode == SummaryMode::Unspecified
                && (!route.default_effort.is_empty() || route.default_budget > 0)
                && (target == "openai-response"
                    || target == "claude"
                        && matches!(
                            body["thinking"]["type"].as_str(),
                            Some("adaptive" | "enabled")
                        ))
            {
                summary = SummaryConfig {
                    mode: SummaryMode::Enabled,
                    detail: "auto".into(),
                };
            }
            let mut thinking_model = request.model.to_string();
            if let Some(plan) = &plan {
                thinking_model = route.info.id.to_string();
                if !plan.step().effort.is_empty() {
                    thinking_model.push('(');
                    thinking_model.push_str(&plan.step().effort);
                    thinking_model.push(')');
                } else {
                    for field in ["reasoning", "reasoning_effort", "thinking", "output_config"] {
                        body.as_object_mut().unwrap().remove(field);
                    }
                }
            }
            thinking_pipeline::apply_with_plugins(
                &mut body,
                ThinkingInput {
                    model: &thinking_model,
                    source_format: source,
                    target_format: target,
                    provider: "copilot",
                    model_info: Some(&route.info),
                    source: Some(&working),
                    summary,
                    configuration_updates_changed: translated.configuration_updates_changed,
                },
                context.translation_hooks.as_deref(),
                cancel.clone(),
            )
            .await
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
            wire::normalize(&mut body, &route, source, &working, stream);
            if target == "openai-response" {
                wire::system_prompt(&mut body, &route, source, &working);
            }
        }
        let replay_auth = plan
            .as_ref()
            .map(|p| {
                if p.step().role == "draft" {
                    p.turn.interaction.to_string()
                } else {
                    p.replay.to_string()
                }
            })
            .unwrap_or_else(|| credential.id.to_string());
        let replay_context = plan.as_ref().map(|p| {
            let mut context = (*context).clone();
            context.session_id = Some(Arc::from(p.turn.session.to_string()));
            context
        });
        let replay = self.turns.prepare_replay(
            &replay_auth,
            replay_context.as_ref().unwrap_or(&context),
            &request,
            &route,
            &working,
            &mut body,
            plan.as_ref().is_some_and(|p| p.step().role == "draft"),
            &self.config,
            &mut input,
        );
        if target == "claude" {
            cache_control(&mut body, &input_value, &original);
        }
        if plan.is_some() {
            for field in ["temperature", "top_p", "top_k"] {
                body.as_object_mut().unwrap().remove(field);
            }
        }
        let responses_input = if matches!(source, "openai-response" | "codex") {
            fusion_input["input"].clone()
        } else {
            body["input"].clone()
        };
        let original_value: Value = serde_json::from_slice(&translated_original)
            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
        let source_ids = [thinking::parse_suffix(&request.model).model];
        payload::apply(
            &mut body,
            PayloadInput {
                config: &self.config,
                model: &route.info.id,
                requested_model: &context.requested_model,
                source_model_ids: &source_ids,
                protocol: target,
                source_protocol: source,
                target_executor: "copilot",
                root: "",
                original: Some(&original_value),
                request_path: &request.path,
                headers: &request.headers,
                credential: Some(&credential),
                catalogs: &self.catalogs,
                tracked_paths: &[],
            },
        );
        if plan.is_some() && body["model"] != route.info.id.as_ref() {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "copilot: payload rules cannot change the selected Fusion model",
            ));
        }
        if plan
            .as_ref()
            .is_some_and(|p| matches!(p.step().role.as_str(), "critic" | "escalation"))
            && !array(&body["tools"]).is_empty()
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "copilot: the Fusion reviewer has no workspace tool executor",
            ));
        }
        if replay.restored && body["model"] != route.info.id.as_ref() {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "copilot: private replay cannot be sent to a different model",
            ));
        }
        if !count && body["stream"].as_bool().unwrap_or(false) != stream {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "copilot: payload stream mode does not match the requested response mode",
            ));
        }
        if !count
            && !stream
            && target == "claude"
            && route.non_streaming_output > 0
            && body["max_tokens"].as_i64().unwrap_or(0) > route.non_streaming_output
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                format!(
                    "copilot: max_tokens exceeds this model's non-streaming limit of {}; lower max_tokens or enable streaming",
                    route.non_streaming_output
                ),
            ));
        }
        let turn = plan.as_ref().map(|p| p.turn.clone()).unwrap_or_else(|| {
            self.turns
                .resolve(&credential.id, &input, &context, &request, target, &body)
        });
        let mut headers = wire::inference_headers(&route, &body, &input.initiator, &turn)?;
        if let Some(plan) = &plan {
            if !count && (self.clock)() >= plan.selection.expires_at {
                return Err(failure(
                    StatusCode::BAD_REQUEST,
                    "copilot: Fusion routing turn token expired; submit a new user turn",
                ));
            }
            if !plan.selection.session_token.is_empty() {
                wire::set_header(
                    &mut headers,
                    "copilot-session-token",
                    &plan.selection.session_token,
                )?;
            }
            if matches!(plan.step().role.as_str(), "critic" | "escalation") {
                wire::set_header(&mut headers, "x-interaction-type", "conversation-agent")?;
                wire::set_header(&mut headers, "x-interaction-id", &turn.session.to_string())?;
            }
        }
        let base = attribute(&credential, "base_url");
        if !wire::trusted_api(base) {
            return Err(failure(
                StatusCode::UNAUTHORIZED,
                "copilot: missing trusted API endpoint",
            ));
        }
        let effort =
            crate::translate::common::thinking_fields::extract_for_usage(&body, &route.format);
        let effort = if crate::translate::common::thinking_fields::has_config(&effort) {
            use crate::translate::common::thinking::{Mode, budget_to_level};
            match effort.mode {
                Mode::None => "none".to_owned(),
                Mode::Auto => "auto".to_owned(),
                Mode::Level => effort.level.trim().to_ascii_lowercase(),
                Mode::Budget => budget_to_level(effort.budget).unwrap_or("").to_owned(),
            }
        } else {
            String::new()
        };
        request
            .metadata
            .insert("reasoning_effort".into(), json!(effort));
        let usage_model = if plan.is_none() {
            thinking::parse_suffix(&request.model).model.to_owned()
        } else if self.home.is_some() {
            format!("copilot/{}", route.info.id)
        } else {
            route.info.id.to_string()
        };
        request
            .metadata
            .insert("usage_model".into(), json!(usage_model));
        request.metadata.remove("home_result_model");
        if self.home.is_some() && plan.is_some() {
            request.metadata.insert(
                "home_result_model".into(),
                json!(thinking::parse_suffix(&request.model).model),
            );
        }
        let bytes = Bytes::from(serde_json::to_vec(&body).unwrap());
        let mut outbound = PreparedRequest {
            method: Method::POST,
            url: url::Url::parse(&format!("{}{}", base.trim_end_matches('/'), route.endpoint))
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
            headers,
            body: bytes.clone(),
            proxy_override: request.proxy_override.clone(),
        };
        authorize(&mut outbound, &credential)?;
        let service_tier = Arc::from(text(&body["service_tier"]));
        let operation = request.operation.clone();
        let requested_model = context.requested_model.clone();
        let state = PreparedState {
            route: route.clone(),
            response_format,
            requested_model,
            turn,
            input,
            fusion_input,
            responses_input,
            original_request: request.clone(),
            replay,
            plan,
            credential,
        };
        Ok(PreparedExecution {
            request: outbound,
            upstream_model: Arc::from(text(&body["model"])),
            service_tier,
            operation,
            source_format: request.source_format,
            target_format: Arc::from(target),
            stream,
            original_payload: original,
            translated_payload: bytes,
            observation: None,
            state: Some(crate::providers::PreparedState::Copilot(Arc::new(state))),
            metadata: request.metadata,
        })
    }
}
async fn translate_request_with_hooks(
    source: &str,
    route: &Route,
    catalogs: &Catalogs,
    bytes: Bytes,
    original: &[u8],
    request: &[u8],
    stream: bool,
    context: &RequestContext,
    cancel: CancellationToken,
) -> Result<crate::translate::TranslatedRequest, ExecutionError> {
    let input = |body| crate::plugin::TranslationInput {
        from: source,
        to: &route.format,
        model: &route.info.id,
        original_request: original,
        request,
        body,
        stream,
    };
    check_cancel(&cancel)?;
    match translate_request(source, route, catalogs, bytes.clone(), stream, context) {
        Ok(mut translated) => {
            if let Some(hooks) = &context.translation_hooks {
                translated.body = hooks
                    .normalize_request(input(translated.body), cancel.clone())
                    .await;
            }
            check_cancel(&cancel)?;
            Ok(translated)
        }
        Err(error) => {
            if let Some(hooks) = &context.translation_hooks {
                let bytes = hooks.normalize_request(input(bytes), cancel.clone()).await;
                if let Some(body) = hooks.translate_request(input(bytes), cancel.clone()).await {
                    check_cancel(&cancel)?;
                    return Ok(crate::translate::TranslatedRequest {
                        body,
                        configuration_updates_changed: false,
                    });
                }
            }
            Err(error)
        }
    }
}
fn translate_request(
    source: &str,
    route: &Route,
    catalogs: &Catalogs,
    bytes: Bytes,
    stream: bool,
    context: &RequestContext,
) -> Result<crate::translate::TranslatedRequest, ExecutionError> {
    let source = if source == "codex" {
        "openai-response"
    } else {
        source
    };
    match route.format.as_str() {
        "claude" => {
            let mut out = claude::translate_request(
                source,
                &route.info.id,
                bytes.clone(),
                stream,
                context,
                catalogs.lookup_in(&route.info.id, "claude").as_deref(),
            )?;
            if matches!(source, "openai" | "openai-response") {
                let input: Value = serde_json::from_slice(&bytes).unwrap();
                if input.pointer("/metadata/user_id").is_none() && input.get("user").is_none() {
                    let mut value: Value = serde_json::from_slice(&out.body).unwrap();
                    if let Some(metadata) = value["metadata"].as_object_mut() {
                        metadata.remove("user_id");
                        if metadata.is_empty() {
                            value.as_object_mut().unwrap().remove("metadata");
                        }
                    }
                    out.body = Bytes::from(serde_json::to_vec(&value).unwrap());
                }
            }
            Ok(out)
        }
        "openai" => openai::translate_request_copilot(source, &route.info.id, bytes, stream),
        "openai-response" => {
            if source == "openai-response" {
                return Ok(crate::translate::TranslatedRequest {
                    body: bytes,
                    configuration_updates_changed: false,
                });
            }
            let input: Value = serde_json::from_slice(&bytes)
                .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
            let mut body = match source {
                "openai" => codex::openai::request(&route.info.id, &input, &bytes, stream)?,
                "claude" => codex::claude::request(&route.info.id, &input, &bytes, stream)?,
                "gemini" => {
                    let normalized = super::auto::normalize_gemini(input.clone())?;
                    codex::gemini::request(
                        &route.info.id,
                        &normalized,
                        &serde_json::to_vec(&normalized).unwrap(),
                    )?
                }
                "interactions" => {
                    return codex::translate_request(
                        source,
                        &route.info.id,
                        bytes,
                        stream,
                        context,
                        Some(&route.info),
                    );
                }
                _ => {
                    return Err(failure(
                        StatusCode::BAD_REQUEST,
                        "copilot: unsupported request or response protocol for this model",
                    ));
                }
            };
            body["stream"] = json!(stream);
            for field in ["store", "include", "parallel_tool_calls"] {
                body.as_object_mut().unwrap().remove(field);
            }
            if source == "openai" {
                for field in [
                    "temperature",
                    "top_p",
                    "service_tier",
                    "parallel_tool_calls",
                    "store",
                ] {
                    if let Some(value) = input.get(field) {
                        body[field] = value.clone();
                    }
                }
            }
            if source == "claude" {
                if let Some(value) = input.get("temperature") {
                    body["temperature"] = value.clone();
                }
            }
            let explicit = match source {
                "openai" => input
                    .get("reasoning_effort")
                    .is_some_and(|v| v.as_str().is_some_and(|s| !s.trim().is_empty())),
                "claude" => {
                    input.get("thinking").is_some()
                        || input.pointer("/output_config/effort").is_some()
                }
                "gemini" => {
                    input.pointer("/generationConfig/thinkingConfig").is_some()
                        || input
                            .pointer("/generation_config/thinking_config")
                            .is_some()
                }
                _ => false,
            };
            if body["reasoning"]["effort"] == "medium" && !explicit {
                body.as_object_mut().unwrap().remove("reasoning");
            }
            Ok(crate::translate::TranslatedRequest {
                body: Bytes::from(serde_json::to_vec(&body).unwrap()),
                configuration_updates_changed: false,
            })
        }
        "openai-decisions" => Ok(crate::translate::TranslatedRequest {
            body: bytes,
            configuration_updates_changed: false,
        }),
        _ => Err(failure(
            StatusCode::BAD_REQUEST,
            "copilot: unsupported request or response protocol for this model",
        )),
    }
}
fn thinking_defaults(body: &mut Value, source: &Value, route: &Route, from: &str, stream: bool) {
    let output_limit = match from {
        "gemini" => source.pointer("/generationConfig/maxOutputTokens"),
        "interactions" => source
            .pointer("/generation_config/max_output_tokens")
            .or_else(|| source.pointer("/generationConfig/maxOutputTokens")),
        "codex" | "openai-response" => source.get("max_output_tokens"),
        _ => source
            .get("max_tokens")
            .or_else(|| source.get("max_completion_tokens")),
    };
    if route.format == "claude" && (body.get("max_tokens").is_none() || output_limit.is_none()) {
        let model_limit = route
            .info
            .metadata
            .get("max_completion_tokens")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let mut limit = route.defaults.default_max_tokens;
        if limit <= 0 {
            limit = body["max_tokens"].as_i64().unwrap_or(0);
        }
        if limit <= 0 {
            limit = model_limit;
        }
        if limit <= 0 {
            limit = 4096;
        }
        if model_limit > 0 {
            limit = limit.min(model_limit);
        }
        if !stream && route.non_streaming_output > 0 {
            limit = limit.min(route.non_streaming_output);
        }
        body["max_tokens"] = json!(limit);
    }
    if !route.default_effort.is_empty() {
        match route.format.as_str() {
            "openai" if body.get("reasoning_effort").is_none() => {
                body["reasoning_effort"] = json!(route.default_effort)
            }
            "openai-response" if body.pointer("/reasoning/effort").is_none() => {
                if !body["reasoning"].is_object() {
                    body["reasoning"] = json!({});
                }
                body["reasoning"]["effort"] = json!(route.default_effort);
            }
            "claude"
                if body.pointer("/output_config/effort").is_none()
                    && (body.get("thinking").is_none()
                        || body["thinking"]["type"] == "adaptive"
                        || body["thinking"]["type"].is_null()
                            && body["thinking"].get("display").is_some()) =>
            {
                if !body["thinking"].is_object() {
                    body["thinking"] = json!({});
                }
                body["thinking"]["type"] = json!("adaptive");
                if !body["output_config"].is_object() {
                    body["output_config"] = json!({});
                }
                body["output_config"]["effort"] = json!(route.default_effort);
            }
            _ => {}
        }
    } else if route.format == "claude"
        && body.get("thinking").is_none()
        && route.default_budget > 0
        && body["max_tokens"].as_i64().unwrap_or(0) > route.default_budget
    {
        body["thinking"] = json!({"type":"enabled","budget_tokens":route.default_budget});
    }
}
fn cache_control(body: &mut Value, input: &Value, original: &[u8]) {
    let original: Value = serde_json::from_slice(original).unwrap_or(Value::Null);
    let explicit = [&*body, input, &original].iter().any(|value| {
        text(&value["prompt_cache_options"]["mode"])
            .trim()
            .eq_ignore_ascii_case("explicit")
    });
    fn has_control(value: &Value) -> bool {
        match value {
            Value::Object(map) => {
                map.get("cache_control")
                    .is_some_and(|v| v["type"] == "ephemeral")
                    || map.values().any(has_control)
            }
            Value::Array(values) => values.iter().any(has_control),
            _ => false,
        }
    }
    if !explicit && !has_control(body) {
        if let Some(tool) = body
            .get_mut("tools")
            .and_then(Value::as_array_mut)
            .and_then(|tools| {
                tools
                    .iter_mut()
                    .rev()
                    .find(|tool| tool.is_object() && tool["defer_loading"] != true)
            })
        {
            tool["cache_control"] = json!({"type":"ephemeral"});
        }
        if let Some(system) = body["system"].as_str().filter(|s| !s.trim().is_empty()) {
            body["system"] = json!([{"type":"text","text":system}]);
        }
        if let Some(system) = body
            .get_mut("system")
            .and_then(Value::as_array_mut)
            .and_then(|parts| {
                parts.iter_mut().rev().find(|p| {
                    p.is_object()
                        && matches!(text(&p["type"]), "" | "text")
                        && !text(&p["text"]).trim().is_empty()
                })
            })
        {
            system["cache_control"] = json!({"type":"ephemeral"});
        }
        let mut stamped = false;
        if let Some(messages) = body["messages"].as_array_mut() {
            for message in messages.iter_mut().rev() {
                if !matches!(text(&message["role"]), "user" | "assistant") {
                    continue;
                }
                if let Some(content) = message["content"].as_str().filter(|s| !s.trim().is_empty())
                {
                    message["content"] = json!([{"type":"text","text":content}]);
                }
                let assistant = message["role"] == "assistant";
                if let Some(parts) = message["content"].as_array_mut() {
                    for part in parts.iter_mut().rev() {
                        match text(&part["type"]) {
                            "thinking" | "redacted_thinking" if assistant => break,
                            "" | "thinking" | "redacted_thinking" => continue,
                            "text" if text(&part["text"]).trim().is_empty() => continue,
                            _ if !part.is_object() => continue,
                            _ => {
                                part["cache_control"] = json!({"type":"ephemeral"});
                                stamped = true;
                                break;
                            }
                        }
                    }
                }
                if stamped {
                    break;
                }
            }
        }
    }
    body.as_object_mut().unwrap().remove("prompt_cache_options");
}
