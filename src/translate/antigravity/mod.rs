// Antigravity v1internal request envelope and response conversion.
mod claude_grounding;
mod first_wins;
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
    translate::TranslatedRequest,
};
use bytes::Bytes;
pub use first_wins::parse as parse_request;
use serde_json::{Value, json};

pub const ANTIGRAVITY: &str = "antigravity";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pair {
    Claude,
    Codex,
    Gemini,
    Interactions,
    OpenAiChat,
    OpenAiResponses,
    Antigravity,
}
impl Pair {
    pub fn from_format(source: &str, target: &str) -> Option<Self> {
        if target != ANTIGRAVITY {
            return None;
        }
        match source {
            "claude" => Some(Self::Claude),
            "codex" | "openai-response" => Some(Self::Codex),
            "gemini" => Some(Self::Gemini),
            "interactions" => Some(Self::Interactions),
            "openai" => Some(Self::OpenAiChat),
            "openai-responses" => Some(Self::OpenAiResponses),
            "antigravity" => Some(Self::Antigravity),
            _ => None,
        }
    }
}

pub fn translate_request(
    source: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
    context: &RequestContext,
    model_info: Option<&ModelInfo>,
) -> Result<TranslatedRequest, ExecutionError> {
    let pair = Pair::from_format(source, ANTIGRAVITY)
        .ok_or_else(|| gemini::error(format!("unsupported Antigravity source format: {source}")))?;
    let mut input = parse_request(&payload).map_err(|e| gemini::error(e.to_string()))?;
    if !input.is_object() {
        return Err(gemini::error("request must be a JSON object"));
    }
    if pair == Pair::Antigravity {
        // The native request model is selected by the executor, not caller JSON.
        input["model"] = json!(model);
        return Ok(TranslatedRequest {
            body: Bytes::from(
                serde_json::to_vec(&input).map_err(|e| gemini::error(e.to_string()))?,
            ),
            configuration_updates_changed: false,
        });
    }
    if pair == Pair::Claude {
        let supported = model_info.is_some_and(|info| {
            info.native_capabilities
                .as_ref()
                .and_then(|caps| caps.get("web_search"))
                .and_then(Value::as_bool)
                .unwrap_or_else(|| {
                    info.metadata
                        .get("supports_web_search")
                        .and_then(Value::as_bool)
                        == Some(true)
                })
        });
        if let Some(native) = claude_grounding::request(model, &input, supported) {
            return Ok(TranslatedRequest {
                body: Bytes::from(
                    serde_json::to_vec(&native).map_err(|e| gemini::error(e.to_string()))?,
                ),
                configuration_updates_changed: false,
            });
        }
    }
    let canonical =
        Bytes::from(serde_json::to_vec(&input).map_err(|e| gemini::error(e.to_string()))?);
    let translated =
        gemini::translate_request(source, model, canonical, stream, context, model_info)?;
    let mut converted: Value =
        serde_json::from_slice(&translated.body).map_err(|e| gemini::error(e.to_string()))?;
    normalize_request(&mut converted);
    let mut envelope = json!({"project":"","request":converted,"model":model});
    if pair == Pair::Claude {
        envelope.as_object_mut().unwrap().remove("project");
    }
    let body = serde_json::to_vec(&envelope)
        .map(Bytes::from)
        .map_err(|e| gemini::error(e.to_string()))?;
    Ok(TranslatedRequest {
        body,
        configuration_updates_changed: false,
    })
}

fn normalize_request(request: &mut Value) {
    gemini::attach_safety(request);
    if let Some(object) = request.as_object_mut() {
        object.remove("model");
    }
    if request.get("system_instruction").is_some() {
        if request.get("systemInstruction").is_none() {
            request["systemInstruction"] = request["system_instruction"].clone();
        }
        if let Some(object) = request.as_object_mut() {
            object.remove("system_instruction");
        }
    }
    if let Some(instruction) = request.get_mut("systemInstruction") {
        if instruction.is_object() {
            instruction["role"] = json!("user");
            let mut texts = Vec::new();
            for part in instruction["parts"].as_array().into_iter().flatten() {
                if let Some(s) = part["text"].as_str().filter(|s| !s.is_empty()) {
                    texts.push(s.to_owned());
                }
            }
            if !texts.is_empty() {
                instruction["parts"] = json!([{"text":texts.join("\n\n")}]);
            }
        }
    }
    if let Some(contents) = request.get_mut("contents").and_then(Value::as_array_mut) {
        let mut prev = "";
        for content in contents {
            let has_response = content["parts"].as_array().is_some_and(|parts| {
                parts.iter().any(|part| {
                    part.get("functionResponse").is_some()
                        || part.get("function_response").is_some()
                })
            });
            if !matches!(content["role"].as_str(), Some("user" | "model")) {
                content["role"] = json!(if has_response || prev != "user" {
                    "user"
                } else {
                    "model"
                });
            }
            prev = if content["role"] == "user" {
                "user"
            } else {
                "model"
            };
            for part in content["parts"].as_array_mut().into_iter().flatten() {
                for (from, to) in [
                    ("function_call", "functionCall"),
                    ("function_response", "functionResponse"),
                    ("inline_data", "inlineData"),
                    ("file_data", "fileData"),
                    ("thought_signature", "thoughtSignature"),
                ] {
                    if let Some(v) = part.as_object_mut().and_then(|o| o.remove(from)) {
                        if let Some(object) = part.as_object_mut() {
                            object.entry(to.to_owned()).or_insert(v);
                        }
                    }
                }
                if let Some(response) = part
                    .get_mut("functionResponse")
                    .and_then(Value::as_object_mut)
                {
                    if response.get("response").is_some_and(Value::is_string) {
                        let old = response.remove("response").unwrap_or(Value::Null);
                        response.insert("response".into(), json!({"output":old}));
                    }
                }
            }
        }
    }
}

pub struct ResponseState {
    pub gemini: gemini::ResponseState,
    pub source: std::sync::Arc<str>,
    pub native_alt: Option<String>,
    grounding: claude_grounding::Stream,
}
impl ResponseState {
    pub fn new(source: &str, model: &str) -> Self {
        let mut gemini = gemini::ResponseState::new(source, model);
        gemini.antigravity = true;
        Self {
            gemini,
            source: source.into(),
            native_alt: None,
            grounding: Default::default(),
        }
    }
}

pub fn translate_response(
    source: &str,
    model: &str,
    original: Bytes,
    translated: Bytes,
    frame: Bytes,
    state: &mut ResponseState,
    context: &RequestContext,
    model_info: Option<&ModelInfo>,
) -> Result<Vec<Bytes>, ExecutionError> {
    let data = gemini::event_data(&frame);
    if source == "claude" {
        let enabled = *state
            .grounding
            .enabled
            .get_or_insert_with(|| claude_grounding::enabled(&original, &translated));
        state.gemini.claude_web_search_mode = enabled;
        if enabled && !state.grounding.grounded {
            if data == b"[DONE]" {
                let buffered = std::mem::take(&mut state.grounding.buffered);
                let mut output = Vec::new();
                if !buffered.is_empty() {
                    let flush = json!({"candidates":[{"content":{"parts":[{"text":buffered}]}}]});
                    output.extend(gemini::translate_response(
                        source,
                        model,
                        original.clone(),
                        translated.clone(),
                        Bytes::from(
                            serde_json::to_vec(&flush).map_err(|e| gemini::error(e.to_string()))?,
                        ),
                        &mut state.gemini,
                        context,
                        model_info,
                    )?);
                }
                output.extend(gemini::translate_response(
                    source,
                    model,
                    original,
                    translated,
                    frame,
                    &mut state.gemini,
                    context,
                    model_info,
                )?);
                return Ok(output);
            }
            let value: Value = serde_json::from_slice(data)
                .map_err(|e| gemini::error(format!("invalid Antigravity event: {e}")))?;
            let metadata = claude_grounding::metadata(&value);
            let mut inner = value
                .get("response")
                .cloned()
                .unwrap_or_else(|| value.clone());
            let mut blocks = Vec::new();
            state
                .grounding
                .buffered
                .push_str(&claude_grounding::text(&value));
            if claude_grounding::valid(metadata) {
                blocks = claude_grounding::content(
                    &std::mem::take(&mut state.grounding.buffered),
                    metadata,
                );
                state.grounding.grounded = true;
                state.gemini.claude_web_search_requests = 1;
            }
            if let Some(candidate) = inner.pointer_mut("/candidates/0") {
                if candidate.get("content").is_none() {
                    candidate["content"] = json!({});
                }
                candidate["content"]["parts"] =
                    if !state.grounding.grounded && candidate.get("finishReason").is_some() {
                        let text = std::mem::take(&mut state.grounding.buffered);
                        if text.is_empty() {
                            json!([])
                        } else {
                            json!([{"text":text}])
                        }
                    } else {
                        json!([])
                    };
            }
            let start = state.gemini.reserve_claude_blocks(blocks.len());
            let mut output = gemini::translate_response(
                source,
                model,
                original,
                translated,
                Bytes::from(serde_json::to_vec(&inner).map_err(|e| gemini::error(e.to_string()))?),
                &mut state.gemini,
                context,
                model_info,
            )?;
            let insertion = usize::from(
                output
                    .first()
                    .is_some_and(|frame| frame.starts_with(b"event: message_start\n")),
            );
            output.splice(
                insertion..insertion,
                claude_grounding::stream_blocks(start, &blocks),
            );
            return Ok(output);
        }
    }
    if data == b"[DONE]" {
        let mut output = gemini::translate_response(
            source,
            model,
            original,
            translated,
            frame,
            &mut state.gemini,
            context,
            model_info,
        )?;
        if source == "gemini" {
            match state.native_alt.as_deref() {
                None => output.clear(),
                Some("") => {}
                Some(_) => {
                    for chunk in &mut output {
                        let value: Value = serde_json::from_slice(chunk)
                            .map_err(|e| gemini::error(e.to_string()))?;
                        *chunk = Bytes::from(
                            serde_json::to_vec(&json!([value]))
                                .map_err(|e| gemini::error(e.to_string()))?,
                        );
                    }
                }
            }
        }
        return Ok(output);
    }
    let value: Value = serde_json::from_slice(data)
        .map_err(|e| gemini::error(format!("invalid Antigravity event: {e}")))?;
    if source == "gemini" {
        let Some(alt) = &state.native_alt else {
            return Ok(Vec::new());
        };
        if !alt.is_empty() {
            let responses: Vec<_> = value
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|item| item.get("response"))
                .collect();
            for response in &responses {
                state.gemini.observe(response);
            }
            return Ok(vec![Bytes::from(
                serde_json::to_vec(&responses).map_err(|e| gemini::error(e.to_string()))?,
            )]);
        }
    }
    let inner = value.get("response").cloned().unwrap_or(value);
    if source == ANTIGRAVITY {
        return Ok(vec![frame]);
    }
    let bytes = Bytes::from(serde_json::to_vec(&inner).map_err(|e| gemini::error(e.to_string()))?);
    gemini::translate_response(
        source,
        model,
        original,
        translated,
        bytes,
        &mut state.gemini,
        context,
        model_info,
    )
}
pub fn translate_nonstream(
    source: &str,
    model: &str,
    original: Bytes,
    translated: Bytes,
    raw: Bytes,
    _context: &RequestContext,
    _model_info: Option<&ModelInfo>,
) -> Result<Bytes, ExecutionError> {
    if source == ANTIGRAVITY {
        return Ok(raw);
    }
    let value: Value = serde_json::from_slice(&raw)
        .map_err(|e| gemini::error(format!("invalid Antigravity response: {e}")))?;
    let request = serde_json::from_slice(&original).unwrap_or(Value::Null);
    let mut output = gemini::render_response(source, model, &request, &value, true)?;
    if source == "claude" && claude_grounding::enabled(&original, &translated) {
        let metadata = claude_grounding::metadata(&value);
        if claude_grounding::valid(metadata) {
            claude_grounding::message_metadata(&mut output, &value);
            output["content"] = json!(claude_grounding::content(
                &claude_grounding::text(&value),
                metadata
            ));
            output["usage"]["server_tool_use"] = json!({"web_search_requests":1});
        }
    }
    serde_json::to_vec(&output)
        .map(Bytes::from)
        .map_err(|e| gemini::error(e.to_string()))
}
pub fn translate_count(source: &str, count: i64, raw: Bytes) -> Bytes {
    gemini::translate_count(source, count, raw)
}
use crate::translate::gemini;
