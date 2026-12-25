// Translated from CLIProxyAPI (MIT), revision 1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd.
pub mod hooks;
mod request;
mod response;
pub(crate) mod responses_tools;
pub mod tool_input;
use std::sync::atomic::{AtomicBool, Ordering};
static CLIENT_TOOL_SEARCH: AtomicBool = AtomicBool::new(false);
pub fn set_client_tool_search_enabled(enabled: bool) {
    CLIENT_TOOL_SEARCH.store(enabled, Ordering::Relaxed);
}
pub fn client_tool_search_enabled() -> bool {
    CLIENT_TOOL_SEARCH.load(Ordering::Relaxed)
}
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
    translate::TranslatedRequest,
};
use bytes::Bytes;
pub use response::{
    ResponseState, SseDecoder, event_data, translate_count, translate_nonstream,
    translate_nonstream_with_state, translate_response,
};
use serde_json::Value;
use std::sync::Arc;
pub const CLAUDE: &str = "claude";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pair {
    Claude,
    OpenAiChat,
    OpenAiResponses,
    Gemini,
    Interactions,
}
impl Pair {
    pub fn from_format(source: &str, target: &str) -> Option<Self> {
        if target != CLAUDE {
            return None;
        }
        match source {
            "claude" => Some(Self::Claude),
            "openai" => Some(Self::OpenAiChat),
            "openai-response" => Some(Self::OpenAiResponses),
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
    context: &RequestContext,
    model_info: Option<&ModelInfo>,
) -> Result<TranslatedRequest, ExecutionError> {
    translate_request_with_options(
        source,
        model,
        payload,
        stream,
        context,
        model_info,
        client_tool_search_enabled(),
    )
}
pub fn translate_request_with_options(
    source: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
    context: &RequestContext,
    model_info: Option<&ModelInfo>,
    tool_search: bool,
) -> Result<TranslatedRequest, ExecutionError> {
    let pair = Pair::from_format(source, CLAUDE)
        .ok_or_else(|| error(format!("unsupported Claude source format: {source}")))?;
    if pair == Pair::Claude {
        return Ok(TranslatedRequest {
            body: payload,
            configuration_updates_changed: false,
        });
    }
    let input: Value = serde_json::from_slice(&payload)
        .map_err(|e| error(format!("invalid request JSON: {e}")))?;
    if !input.is_object() {
        return Err(error("request must be a JSON object"));
    }
    let output = request::convert(
        pair,
        model,
        &input,
        stream,
        context,
        model_info,
        tool_search,
    )?;
    Ok(TranslatedRequest {
        body: serde_json::to_vec(&output)
            .map(Bytes::from)
            .map_err(|e| error(e.to_string()))?,
        configuration_updates_changed: false,
    })
}

pub(crate) fn error(message: impl Into<String>) -> ExecutionError {
    let message = message.into();
    ExecutionError {
        status: http::StatusCode::BAD_REQUEST,
        body: Bytes::from(message.clone()),
        message: message.into(),
        headers: http::HeaderMap::new(),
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
pub(crate) fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}
pub(crate) fn kind(value: &Value) -> &str {
    text(&value["type"])
}
pub(crate) fn array(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}
pub(crate) fn encode(value: &Value) -> Bytes {
    Bytes::from(serde_json::to_vec(value).expect("JSON value serialization"))
}
pub(crate) fn sanitize_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .take(64)
        .collect()
}
pub(crate) fn sanitize_id(id: &str) -> String {
    if id.is_empty() {
        format!("toolu_{}", uuid::Uuid::new_v4().simple())
    } else {
        id.chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    }
}
pub(crate) fn copy(from: &Value, to: &mut Value, source: &str, target: &str) {
    if let Some(value) = from.get(source) {
        to[target] = value.clone();
    }
}
pub(crate) fn first<'a>(value: &'a Value, names: &[&str]) -> Option<&'a Value> {
    names.iter().find_map(|name| value.get(*name))
}

pub struct RequestState {
    pub original: Bytes,
    pub translated: Bytes,
    pub source: Arc<str>,
    pub model: Arc<str>,
}
