use super::{
    model,
    wire::{self, Prompt, Tool},
};
use crate::plugin::TranslationInput;
use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, PreparedExecution, PreparedRequest,
        RequestContext,
    },
    registry::catalog::Catalogs,
    translate::{self, common::thinking},
};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub const FORMAT_INTERACTIONS: &str = "interactions";
const MAX_TOOL_CALLS: usize = 128;

#[derive(Clone, Debug)]
pub struct PreparedState {
    pub source_format: Arc<str>,
    pub response_format: Arc<str>,
    pub requested_model: Arc<str>,
    pub model_uid: Arc<str>,
    pub original_payload: Bytes,
    pub current_payload: Bytes,
    pub translated_payload: Bytes,
    pub wire_payload: Bytes,
    pub session_id: Arc<str>,
    pub cascade_id: Arc<str>,
    pub context: Arc<RequestContext>,
    pub stream: bool,
    pub count_tokens: bool,
    pub compaction: bool,
    pub patch_names: Vec<String>,
    pub model_level_cooling: bool,
}

#[derive(Clone, Debug)]
struct Parsed {
    system: String,
    prompts: Vec<Prompt>,
    tools: Vec<Value>,
    temperature: Option<f64>,
    max_tokens: i64,
    session: String,
    cascade: String,
    effort: String,
    budget: i64,
}

pub async fn prepare(
    mut request: ExecutionRequest,
    credential: Arc<CredentialSnapshot>,
    context: Arc<RequestContext>,
    config: &Value,
    catalogs: &Catalogs,
    cancel: CancellationToken,
) -> Result<PreparedExecution, ExecutionError> {
    cancelled(&cancel)?;
    let count_tokens = request.operation.as_ref() == "count_tokens";
    if count_tokens {
        let original = if request.original_payload.is_empty() {
            request.payload.clone()
        } else {
            request.original_payload.clone()
        };
        let state = PreparedState {
            source_format: request.source_format.clone(),
            response_format: request.response_format.clone(),
            requested_model: request.model.clone(),
            model_uid: request.model.clone(),
            original_payload: original.clone(),
            current_payload: request.payload.clone(),
            translated_payload: request.payload.clone(),
            wire_payload: Bytes::new(),
            session_id: Arc::from(""),
            cascade_id: Arc::from(""),
            context,
            stream: false,
            count_tokens: true,
            compaction: false,
            patch_names: vec![],
            model_level_cooling: false,
        };
        return Ok(PreparedExecution {
            request: PreparedRequest {
                method: request.method,
                url: url::Url::parse(wire::DEFAULT_BASE_URL).expect("constant Devin URL"),
                headers: HeaderMap::new(),
                body: request.payload.clone(),
                proxy_override: request.proxy_override,
            },
            upstream_model: request.model,
            service_tier: Arc::from(""),
            operation: request.operation,
            source_format: request.source_format,
            target_format: Arc::from(FORMAT_INTERACTIONS),
            stream: false,
            original_payload: original,
            translated_payload: request.payload,
            observation: None,
            state: Some(crate::providers::PreparedState::Devin(Arc::new(state))),
            metadata: request.metadata,
        });
    }
    let mut compaction = false;
    if !count_tokens
        && matches!(
            request.source_format.as_ref(),
            "openai-response" | "openai-responses" | "codex"
        )
    {
        use crate::providers::openai::compaction as capsule;
        request.payload = capsule::expand(&request.payload, false)?;
        if !request.original_payload.is_empty() {
            request.original_payload = capsule::expand(&request.original_payload, false)?;
        }
        compaction =
            capsule::triggered(&request.payload) || capsule::triggered(&request.original_payload);
        if compaction {
            let source = if capsule::triggered(&request.payload) {
                &request.payload
            } else {
                &request.original_payload
            };
            request.payload = capsule::summary(source)?;
            request.original_payload = request.payload.clone();
            request.response_format = Arc::from("openai-response");
        }
    }
    let source = if request.source_format.is_empty() {
        FORMAT_INTERACTIONS
    } else {
        request.source_format.as_ref()
    };
    let original = if request.original_payload.is_empty() {
        request.payload.clone()
    } else {
        request.original_payload.clone()
    };
    let input: Value = serde_json::from_slice(&request.payload).map_err(|e| {
        error(
            StatusCode::BAD_REQUEST,
            format!("invalid request JSON: {e}"),
        )
    })?;
    if !input.is_object() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "request must be a JSON object",
        ));
    }
    let base = thinking::parse_suffix(&request.model).model.trim();
    let info = catalogs.lookup_devin(base);
    let source_payload = if let Some(hooks) = &context.translation_hooks {
        hooks
            .normalize_request(
                TranslationInput {
                    from: source,
                    to: FORMAT_INTERACTIONS,
                    model: base,
                    original_request: &original,
                    request: &request.payload,
                    body: request.payload.clone(),
                    stream: request.stream,
                },
                cancel.clone(),
            )
            .await
    } else {
        request.payload.clone()
    };
    let mut patch_names = Vec::new();
    let source_payload =
        if matches!(source, "openai-response" | "openai-responses" | "codex") && !count_tokens {
            let mut value: Value = serde_json::from_slice(&source_payload)
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
            let original_value = serde_json::from_slice(&original)
                .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
            patch_names =
                crate::providers::meta::patch::normalize_request(&mut value, &original_value)?;
            Bytes::from(value.to_string())
        } else {
            source_payload
        };
    let translated = if source == FORMAT_INTERACTIONS {
        source_payload.clone()
    } else if translate::interactions::Pair::from_format(source, FORMAT_INTERACTIONS).is_some() {
        translate::interactions::translate_request(
            source,
            base,
            source_payload,
            request.stream && !compaction,
            &context,
            info.as_deref(),
        )?
        .body
    } else if let Some(body) = super::hooks::request_fallback(
        &context,
        source,
        base,
        &original,
        source_payload.clone(),
        request.stream && !compaction,
        &cancel,
    )
    .await
    {
        body
    } else {
        source_payload
    };
    let native: Value = serde_json::from_slice(&translated).map_err(|e| {
        error(
            StatusCode::BAD_REQUEST,
            format!("invalid translated request: {e}"),
        )
    })?;
    if !native.is_object() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "request must be a JSON object",
        ));
    }
    let original_value = serde_json::from_slice::<Value>(&original).ok();
    let mut parsed = parse_payload(
        &native,
        original_value.as_ref().unwrap_or(&input),
        &context,
        &request,
    )?;
    if source == "claude"
        && let Some(directive) = claude_effort_directive(&request.payload)
    {
        parsed.effort = directive;
    }
    parsed.system = wire::sanitize_system_prompt(&parsed.system, config);
    parsed.session = normalize_uuid(&parsed.session);
    if parsed.cascade.trim().is_empty() {
        parsed.cascade = parsed.session.clone()
    } else {
        parsed.cascade = normalize_uuid(&parsed.cascade)
    }
    restore_tool_ids(&mut parsed.prompts);
    let model_uid = model::resolve_model(&request.model, &parsed.effort, parsed.budget, catalogs);
    if let Some(max) = info
        .as_ref()
        .and_then(|m| m.metadata.get("max_completion_tokens"))
        .and_then(Value::as_i64)
        .filter(|n| *n > 0)
    {
        parsed.max_tokens = parsed.max_tokens.min(max);
    }
    if count_tokens {
        parsed.prompts.clear();
    }
    let (token, base_url, seed) = credentials(&credential, !count_tokens)?;
    let wire = wire::build_chat_request(
        &token,
        &seed,
        &model_uid,
        &parsed.system,
        &parsed.prompts,
        &parsed.tools,
        parsed.temperature,
        parsed.max_tokens,
        &parsed.session,
        &parsed.cascade,
    );
    let (wire, final_view) = super::native_payload::finalize(
        &wire,
        &native,
        &request,
        &context.requested_model,
        &credential,
        config,
        catalogs,
    )?;
    let model_uid = final_view["model"]
        .as_str()
        .unwrap_or(&model_uid)
        .to_owned();
    let url = url::Url::parse(&format!(
        "{}{}",
        base_url.trim_end_matches('/'),
        wire::CHAT_PATH
    ))
    .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
    let headers = chat_headers(&credential, &token, true)?;
    let prepared_request = PreparedRequest {
        method: Method::POST,
        url,
        headers,
        body: wire::envelope(0, &wire),
        proxy_override: request.proxy_override.clone(),
    };
    let state = PreparedState {
        source_format: Arc::from(source),
        response_format: request.response_format.clone(),
        requested_model: request.model.clone(),
        model_uid: Arc::from(model_uid),
        original_payload: original,
        current_payload: request.payload.clone(),
        translated_payload: translated,
        wire_payload: Bytes::from(wire),
        session_id: Arc::from(parsed.session),
        cascade_id: Arc::from(parsed.cascade),
        context: context.clone(),
        stream: request.stream && !compaction,
        count_tokens,
        compaction,
        patch_names,
        model_level_cooling: config
            .pointer("/devin/model-level-cooling")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    };
    Ok(PreparedExecution {
        request: prepared_request,
        upstream_model: state.model_uid.clone(),
        service_tier: Arc::from(""),
        operation: request.operation.clone(),
        source_format: request.source_format.clone(),
        target_format: Arc::from(FORMAT_INTERACTIONS),
        stream: request.stream,
        original_payload: state.original_payload.clone(),
        translated_payload: state.translated_payload.clone(),
        observation: None,
        state: Some(crate::providers::PreparedState::Devin(Arc::new(state))),
        metadata: request.metadata,
    })
}

fn parse_payload(
    value: &Value,
    raw: &Value,
    context: &RequestContext,
    request: &ExecutionRequest,
) -> Result<Parsed, ExecutionError> {
    let generation = value
        .get("generation_config")
        .or_else(|| value.get("generationConfig"));
    let max = generation
        .and_then(|v| v.get("max_output_tokens"))
        .and_then(Value::as_i64)
        .filter(|max| *max > 0)
        .unwrap_or(128000);
    let temperature = generation
        .and_then(|v| v.get("temperature"))
        .and_then(Value::as_f64)
        .or_else(|| raw.get("temperature").and_then(Value::as_f64))
        .or_else(|| value.get("temperature").and_then(Value::as_f64));
    let mut effort = generation
        .and_then(|v| {
            v.get("thinking_level")
                .or_else(|| v.pointer("/thinking_config/thinking_level"))
        })
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let budget = generation
        .and_then(|v| v.pointer("/thinking_config/thinking_budget"))
        .or_else(|| value.pointer("/thinking/budget_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    if effort.is_empty() {
        effort = value
            .pointer("/output_config/effort")
            .or_else(|| value.pointer("/reasoning/effort"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned()
    }
    let mut session = first_string(&[
        value.get("session_id"),
        value.get("sessionId"),
        value.get("conversation_id"),
        value.get("previous_interaction_id"),
        raw.get("session_id"),
        raw.get("sessionId"),
        raw.get("conversation_id"),
        raw.get("previous_interaction_id"),
        request.metadata.get("session_id"),
    ]);
    if session.is_empty() {
        session = context.session_id.as_deref().unwrap_or_default().to_owned()
    }
    let session = session;
    let cascade = session.clone();
    let mut parsed = Parsed {
        system: value
            .get("system_instruction")
            .or_else(|| value.get("systemInstruction"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .trim()
            .to_owned(),
        prompts: Vec::new(),
        tools: Vec::new(),
        temperature,
        max_tokens: max,
        session,
        cascade,
        effort,
        budget,
    };
    if let Some(input) = value.get("input").and_then(Value::as_array) {
        parse_interactions_steps(input, &mut parsed)?;
        parse_tools(value.get("tools"), &mut parsed.tools);
    } else {
        if let Some(messages) = value.get("messages").and_then(Value::as_array) {
            parse_messages(messages, &mut parsed)?
        }
        if parsed.system.is_empty() {
            if let Some(system) = value.get("system") {
                parsed.system = text_content(system);
            }
        }
        parse_tools(value.get("tools"), &mut parsed.tools);
    }
    super::media::supplement(raw, &mut parsed.prompts);
    let mut dropped = String::new();
    let mut has_content = false;
    for prompt in &parsed.prompts {
        if prompt.source == 2 {
            if !has_content && !dropped.is_empty() {
                return Err(unsupported_media(&dropped));
            }
            dropped.clear();
            has_content = false;
        } else if prompt.source == 1 && prompt.original_tool_call_id.is_none() {
            if dropped.is_empty() {
                dropped = prompt.dropped_part.clone();
            }
            has_content |= !prompt.content.trim().is_empty() || !prompt.images.is_empty();
        } else {
            has_content = true;
        }
    }
    if !has_content && !dropped.is_empty() {
        return Err(unsupported_media(&dropped));
    }
    parsed.prompts.retain(|p| {
        !(p.source == 1
            && p.original_tool_call_id.is_none()
            && !p.dropped_part.is_empty()
            && p.content.trim().is_empty()
            && p.images.is_empty())
    });
    Ok(parsed)
}
fn first_string(values: &[Option<&Value>]) -> String {
    values
        .iter()
        .filter_map(|v| v.and_then(Value::as_str))
        .map(str::trim)
        .find(|s| !s.is_empty())
        .unwrap_or_default()
        .to_owned()
}
fn text_content(value: &Value) -> String {
    if let Some(s) = value.as_str() {
        return s.to_owned();
    }
    if let Some(a) = value.as_array() {
        return a
            .iter()
            .filter_map(|v| v.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n");
    }
    String::new()
}
use super::media::step_content;
fn parse_interactions_steps(steps: &[Value], parsed: &mut Parsed) -> Result<(), ExecutionError> {
    let mut pending = Vec::<String>::new();
    for step in steps {
        match step
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase()
            .as_str()
        {
            "user_input" => {
                let (content, images, dropped) = step_content(step);
                parsed.prompts.push(Prompt {
                    id: Uuid::new_v4().to_string(),
                    source: 1,
                    content,
                    images,
                    dropped_part: dropped,
                    ..Default::default()
                });
            }
            "model_output" | "thought" => {
                let thought = step["type"] == "thought";
                let content = step
                    .get("content")
                    .map(text_content)
                    .unwrap_or_else(|| first_string(&[step.get("text")]));
                let raw = first_string(&[step.get("signature"), step.get("thought_signature")]);
                let openai = thought
                    && step["signature_type"] == "openai"
                    && translate::interactions::devin_openai_signature(&raw);
                let (signature, signature_type) = if openai {
                    (raw.into_bytes(), "openai".into())
                } else {
                    super::media::parse_signature(&raw)
                };
                if let Some(last) = parsed
                    .prompts
                    .last_mut()
                    .filter(|p| p.source == 2 && !(openai && !p.signature.is_empty()))
                {
                    let target = if thought {
                        &mut last.thinking
                    } else {
                        &mut last.content
                    };
                    if !target.is_empty() {
                        target.push_str(if thought { "\n\n" } else { "\n" });
                    }
                    target.push_str(&content);
                    if last.signature.is_empty() && !signature.is_empty() {
                        last.signature = signature;
                        last.signature_type = signature_type;
                    }
                } else {
                    parsed.prompts.push(Prompt {
                        id: Uuid::new_v4().to_string(),
                        source: 2,
                        content: if thought {
                            String::new()
                        } else {
                            content.clone()
                        },
                        thinking: if thought { content } else { String::new() },
                        signature,
                        signature_type,
                        ..Default::default()
                    });
                }
            }
            "function_call" => {
                let args = step
                    .get("arguments")
                    .map(|v| {
                        if v.is_string() {
                            v.as_str().unwrap_or_default().to_owned()
                        } else {
                            v.to_string()
                        }
                    })
                    .unwrap_or_default();
                let id = first_string(&[step.get("id"), step.get("call_id")]);
                let tool = Tool {
                    id: id.clone(),
                    name: step
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    arguments: args,
                    ..Default::default()
                };
                if let Some(last) = parsed.prompts.last_mut().filter(|p| p.source == 2) {
                    last.tools.push(tool)
                } else {
                    parsed.prompts.push(Prompt {
                        id: Uuid::new_v4().to_string(),
                        source: 2,
                        tools: vec![tool],
                        ..Default::default()
                    })
                }
                pending.push(id);
            }
            "function_result" => {
                let id = first_string(&[step.get("call_id"), step.get("id")]);
                let (matched, actual) = match_pending(&mut pending, &id);
                let (content, images) = super::media::result_content(step);
                parsed.prompts.push(Prompt {
                    id: Uuid::new_v4().to_string(),
                    source: if matched { 4 } else { 1 },
                    tool_call_id: actual,
                    original_tool_call_id: (!matched).then_some(id),
                    content,
                    images,
                    ..Default::default()
                });
            }
            _ => {}
        }
    }
    Ok(())
}
fn parse_messages(messages: &[Value], parsed: &mut Parsed) -> Result<(), ExecutionError> {
    let mut pending = Vec::<String>::new();
    for message in messages {
        let role = message
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let (content, images, dropped) = step_content(message);
        match role.as_str() {
            "system" | "developer" => {
                if parsed.system.is_empty() {
                    parsed.system = content;
                }
            }
            "user" => {
                parsed.prompts.push(Prompt {
                    id: Uuid::new_v4().to_string(),
                    source: 1,
                    content,
                    images,
                    dropped_part: dropped,
                    ..Default::default()
                });
            }
            "assistant" => {
                let mut tools = Vec::new();
                if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
                    for call in calls.iter().take(MAX_TOOL_CALLS) {
                        let func = call.get("function").unwrap_or(call);
                        let id = first_string(&[call.get("id"), call.get("call_id")]);
                        let args = func
                            .get("arguments")
                            .map(|v| {
                                if v.is_string() {
                                    v.as_str().unwrap_or_default().to_owned()
                                } else {
                                    v.to_string()
                                }
                            })
                            .unwrap_or_default();
                        tools.push(Tool {
                            id: id.clone(),
                            name: first_string(&[func.get("name")]),
                            arguments: args,
                            ..Default::default()
                        });
                        pending.push(id);
                    }
                }
                if let Some(parts) = message.get("content").and_then(Value::as_array) {
                    for item in parts {
                        if item.get("type").and_then(Value::as_str) == Some("tool_use") {
                            let id = first_string(&[item.get("id")]);
                            tools.push(Tool {
                                id: id.clone(),
                                name: first_string(&[item.get("name")]),
                                arguments: item
                                    .get("input")
                                    .map(Value::to_string)
                                    .unwrap_or_else(|| "{}".into()),
                                ..Default::default()
                            });
                            pending.push(id);
                        }
                    }
                }
                parsed.prompts.push(Prompt {
                    id: Uuid::new_v4().to_string(),
                    source: 2,
                    content,
                    tools,
                    ..Default::default()
                });
            }
            "tool" => {
                let id = first_string(&[
                    message.get("tool_call_id"),
                    message.get("id"),
                    message.get("call_id"),
                ]);
                let (matched, actual) = match_pending(&mut pending, &id);
                let (content, images) = super::media::result_content(message);
                parsed.prompts.push(Prompt {
                    id: Uuid::new_v4().to_string(),
                    source: if matched { 4 } else { 1 },
                    tool_call_id: actual,
                    original_tool_call_id: (!matched).then_some(id),
                    content,
                    images,
                    ..Default::default()
                });
            }
            _ => {}
        }
    }
    Ok(())
}
fn parse_tools(value: Option<&Value>, out: &mut Vec<Value>) {
    let Some(tools) = value.and_then(Value::as_array) else {
        return;
    };
    for tool in tools {
        if tool.get("type").and_then(Value::as_str) == Some("namespace")
            && tool
                .get("name")
                .and_then(Value::as_str)
                .is_some_and(|n| n.trim().eq_ignore_ascii_case("mcp__codex_app"))
        {
            if let Some(children) = tool
                .get("tools")
                .and_then(Value::as_array)
                .or_else(|| tool.get("children").and_then(Value::as_array))
            {
                out.extend(
                    children
                        .iter()
                        .filter(|child| {
                            !child
                                .get("name")
                                .and_then(Value::as_str)
                                .is_some_and(|name| {
                                    name.trim().eq_ignore_ascii_case("automation_update")
                                })
                        })
                        .cloned(),
                );
            }
        } else if let Some(decls) = tool
            .get("function_declarations")
            .or_else(|| tool.get("functionDeclarations"))
            .and_then(Value::as_array)
        {
            out.extend(decls.iter().cloned());
        } else {
            out.push(tool.clone())
        }
    }
}
fn match_pending(pending: &mut Vec<String>, id: &str) -> (bool, String) {
    let idx = if id.is_empty() {
        (!pending.is_empty()).then_some(0)
    } else {
        pending.iter().position(|x| x == id)
    };
    if let Some(i) = idx {
        let found = pending.remove(i);
        (true, if id.is_empty() { found } else { id.to_owned() })
    } else {
        (false, String::new())
    }
}
fn unsupported_media(kind: &str) -> ExecutionError {
    error(
        StatusCode::BAD_REQUEST,
        format!("unsupported content part: {kind}"),
    )
}

fn restore_tool_ids(prompts: &mut [Prompt]) {
    for prompt in prompts {
        prompt.tool_call_id = decode_tool_id(&prompt.tool_call_id);
        for call in &mut prompt.tools {
            call.id = decode_tool_id(&call.id)
        }
    }
}
fn decode_tool_id(id: &str) -> String {
    let Some(encoded) = id.strip_prefix("cpa_tid_v1_") else {
        return id.to_owned();
    };
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let Ok(decoded) = URL_SAFE_NO_PAD.decode(encoded) else {
        return id.to_owned();
    };
    let Ok(text) = String::from_utf8(decoded) else {
        return id.to_owned();
    };
    text
}
fn normalize_uuid(raw: &str) -> String {
    let raw = raw.trim();
    if let Ok(u) = Uuid::parse_str(raw) {
        return u.to_string();
    }
    if raw.is_empty() {
        return Uuid::new_v4().to_string();
    }
    Uuid::new_v5(&Uuid::NAMESPACE_OID, raw.as_bytes()).to_string()
}
fn claude_effort_directive(payload: &[u8]) -> Option<String> {
    let v: Value = serde_json::from_slice(payload).ok()?;
    if matches!(
        v.pointer("/thinking/type")
            .and_then(Value::as_str)
            .map(str::trim)
            .map(str::to_ascii_lowercase)
            .as_deref(),
        Some("disabled" | "between_tools")
    ) {
        return None;
    }
    v.get("messages")?
        .as_array()?
        .iter()
        .filter(|m| {
            m.get("role")
                .and_then(Value::as_str)
                .is_some_and(|r| r.trim().eq_ignore_ascii_case("system"))
        })
        .filter_map(|m| m.pointer("/output_config/effort").and_then(Value::as_str))
        .map(str::trim)
        .filter(|effort| !effort.is_empty())
        .last()
        .map(str::to_ascii_lowercase)
}
pub(super) fn credentials(
    auth: &CredentialSnapshot,
    required: bool,
) -> Result<(String, String, String), ExecutionError> {
    let attr = |key: &str| {
        auth.attributes
            .get(key)
            .map(String::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    let meta = |key: &str| {
        auth.metadata
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
    };
    let token = attr("api_key")
        .or_else(|| attr("session_token"))
        .or_else(|| attr("token"))
        .or_else(|| meta("api_key"))
        .or_else(|| meta("session_token"))
        .unwrap_or("")
        .to_owned();
    if required && token.is_empty() {
        return Err(error(
            StatusCode::UNAUTHORIZED,
            "devin credentials missing: api_key or session_token required",
        ));
    }
    let base = attr("base_url")
        .or_else(|| meta("base_url"))
        .unwrap_or(wire::DEFAULT_BASE_URL)
        .to_owned();
    let seed = attr("device_seed")
        .or_else(|| meta("device_seed"))
        .unwrap_or("")
        .to_owned();
    Ok((token, base, seed))
}
pub fn headers(
    auth: &CredentialSnapshot,
    token: &str,
    chat: bool,
) -> Result<HeaderMap, ExecutionError> {
    chat_headers(auth, token, chat)
}
fn chat_headers(
    auth: &CredentialSnapshot,
    token: &str,
    chat: bool,
) -> Result<HeaderMap, ExecutionError> {
    let mut h = HeaderMap::new();
    let value = HeaderValue::from_str(&format!("Basic {token}-{token}"))
        .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
    h.insert(http::header::AUTHORIZATION, value);
    h.insert("connect-protocol-version", HeaderValue::from_static("1"));
    h.insert(http::header::ACCEPT, HeaderValue::from_static("*/*"));
    h.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static(if chat {
            "application/connect+proto"
        } else {
            "application/proto"
        }),
    );
    if chat {
        h.insert(
            "sentry-trace",
            HeaderValue::from_str(&wire::sentry_trace())
                .map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))?,
        );
    }
    for (k, v) in &auth.attributes {
        if let Some(name) = k.strip_prefix("header:") {
            if let (Ok(n), Ok(v)) = (
                http::header::HeaderName::from_bytes(name.as_bytes()),
                HeaderValue::from_str(v),
            ) {
                h.insert(n, v);
            }
        }
    }
    Ok(h)
}
fn cancelled(cancel: &CancellationToken) -> Result<(), ExecutionError> {
    if cancel.is_cancelled() {
        Err(error(StatusCode::REQUEST_TIMEOUT, "request cancelled"))
    } else {
        Ok(())
    }
}
fn error(status: StatusCode, message: impl Into<String>) -> ExecutionError {
    let message = message.into();
    ExecutionError {
        status,
        body: Bytes::copy_from_slice(message.as_bytes()),
        message: message.into_boxed_str(),
        headers: HeaderMap::new(),
        retry_after: None,
        request_scoped: true,
        credential_scoped: false,
        stream_truncated: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}

pub(super) fn retry_after(h: &HeaderMap) -> Option<Duration> {
    let v = h.get("retry-after")?.to_str().ok()?.trim();
    if let Ok(s) = v.parse::<u64>() {
        return Some(Duration::from_secs(s));
    }
    let time = chrono::DateTime::parse_from_rfc2822(v).ok()?.timestamp();
    let now = chrono::Utc::now().timestamp();
    let d = time.saturating_sub(now);
    (d > 0).then(|| Duration::from_secs(d as u64))
}
pub(super) fn parse_reset(v: &str) -> Option<Duration> {
    let t = chrono::DateTime::parse_from_rfc3339(v.trim())
        .ok()?
        .timestamp();
    let now = chrono::Utc::now().timestamp();
    let d = t.saturating_sub(now);
    (d > 0 && d <= 8 * 24 * 60 * 60).then(|| Duration::from_secs(d as u64))
}
