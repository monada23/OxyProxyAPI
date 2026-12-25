// Ported from CLIProxyAPI (MIT), revision 1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd.
mod request;
mod response;
pub(crate) mod responses_request;
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
    translate::TranslatedRequest,
};
use bytes::Bytes;
use http::{HeaderMap, StatusCode};
pub(crate) use request::{claude_system_reminder, valid_gpt_signature};
pub use response::{
    ResponseState, SseDecoder, event_data, translate_nonstream, translate_response,
};
use serde_json::{Value, json};
pub const OPENAI: &str = "openai";
pub const OPENAI_RESPONSES: &str = "openai-response";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pair {
    OpenAiChat,
    OpenAiResponses,
    Claude,
    Gemini,
    Interactions,
}
impl Pair {
    pub fn from_format(source: &str, target: &str) -> Option<Self> {
        if target != OPENAI {
            return None;
        }
        match source {
            OPENAI => Some(Self::OpenAiChat),
            OPENAI_RESPONSES | "openai-responses" => Some(Self::OpenAiResponses),
            "claude" => Some(Self::Claude),
            "gemini" => Some(Self::Gemini),
            "interactions" => Some(Self::Interactions),
            _ => None,
        }
    }
}
pub fn translate_request(
    source: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
    _context: &RequestContext,
    _model_info: Option<&ModelInfo>,
) -> Result<TranslatedRequest, ExecutionError> {
    translate_request_compat(source, model, payload, stream, false)
}
pub fn translate_request_compat(
    source: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
    preserve_thinking: bool,
) -> Result<TranslatedRequest, ExecutionError> {
    translate_request_with_media(source, model, payload, stream, preserve_thinking, false)
}

pub(crate) fn translate_request_copilot(
    source: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
) -> Result<TranslatedRequest, ExecutionError> {
    translate_request_with_media(source, model, payload, stream, true, true)
}

fn translate_request_with_media(
    source: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
    preserve_thinking: bool,
    inline_tool_media: bool,
) -> Result<TranslatedRequest, ExecutionError> {
    let pair = Pair::from_format(source, OPENAI);
    // Registry fallback still replaces the selected model before asking plugins.
    if pair.is_none() {
        return Ok(TranslatedRequest {
            body: if let Ok(mut value) = serde_json::from_slice::<Value>(&payload)
                && value.is_object()
                && !model.is_empty()
                && value["model"].as_str() != Some(model)
            {
                value["model"] = json!(model);
                encode(&value)
            } else {
                payload
            },
            configuration_updates_changed: false,
        });
    }
    let Ok(mut input) = serde_json::from_slice::<Value>(&payload) else {
        if pair == Some(Pair::OpenAiChat) {
            return Ok(TranslatedRequest {
                body: payload,
                configuration_updates_changed: false,
            });
        }
        return Err(error("invalid request JSON"));
    };
    if pair == Some(Pair::OpenAiChat) {
        if input.get("model").and_then(Value::as_str) == Some(model) || !input.is_object() {
            return Ok(TranslatedRequest {
                body: payload,
                configuration_updates_changed: false,
            });
        }
        input["model"] = json!(model);
    } else {
        input = match pair.unwrap() {
            Pair::Claude => {
                request::claude(&input, model, stream, preserve_thinking, inline_tool_media)?
            }
            Pair::Gemini => request::gemini(&input, model, stream)?,
            Pair::OpenAiResponses => request::responses(&input, model, stream, inline_tool_media)?,
            Pair::Interactions => request::interactions(&input, model, stream)?,
            Pair::OpenAiChat => unreachable!(),
        };
    }
    Ok(TranslatedRequest {
        body: encode(&input),
        configuration_updates_changed: false,
    })
}
pub fn translate_count(source: &str, count: i64, raw: Bytes) -> Bytes {
    match source {
        "claude" => encode(&json!({"input_tokens":count})),
        "gemini" => encode(
            &json!({"totalTokens":count,"promptTokensDetails":[{"modality":"TEXT","tokenCount":count}]}),
        ),
        _ => raw,
    }
}
pub(crate) fn encode(value: &Value) -> Bytes {
    Bytes::from(serde_json::to_vec(value).expect("JSON serialization"))
}
pub(crate) fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}
pub(crate) fn array(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}
pub(crate) fn kind(value: &Value) -> &str {
    text(&value["type"])
}
pub(crate) fn first<'a>(value: &'a Value, keys: &[&str]) -> &'a Value {
    keys.iter()
        .find_map(|key| value.get(*key))
        .unwrap_or(&Value::Null)
}
pub(crate) fn copy(input: &Value, output: &mut Value, from: &str, to: &str) {
    if let Some(v) = input.get(from) {
        output[to] = v.clone();
    }
}
pub(crate) fn error(message: impl Into<String>) -> ExecutionError {
    let message = message.into();
    ExecutionError {
        status: StatusCode::BAD_REQUEST,
        body: Bytes::from(message.clone()),
        message: message.into(),
        headers: HeaderMap::new(),
        retry_after: None,
        request_scoped: true,
        stream_truncated: false,
        credential_scoped: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
