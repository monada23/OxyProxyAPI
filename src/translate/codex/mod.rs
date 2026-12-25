//! Target-Codex translators, ported from CLIProxyAPI (MIT), revision 1c0d1cd5.
pub mod claude;
pub mod gemini;
pub mod hooks;
pub mod interactions;
pub mod openai;
pub mod openai_responses;
mod response;
mod util;
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
    translate::{Format, TranslatedRequest},
};
use bytes::Bytes;
pub use response::{
    StreamState, translate_nonstream, translate_nonstream_with_options, translate_response,
};
use serde_json::Value;
use std::sync::Arc;
pub use util::{SseDecoder, event_data};
pub const CODEX: &str = "codex";
pub const OPENAI: &str = "openai";
pub const OPENAI_RESPONSE: &str = "openai-response";
pub const GEMINI: &str = "gemini";
pub const INTERACTIONS: &str = "interactions";
pub const CLAUDE: &str = "claude";
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pair {
    OpenAiChat,
    OpenAiResponses,
    Gemini,
    Interactions,
    Claude,
}
impl Pair {
    pub fn from_format(from: &str, to: &str) -> Option<Self> {
        if to != CODEX {
            return None;
        }
        match from {
            OPENAI => Some(Self::OpenAiChat),
            OPENAI_RESPONSE => Some(Self::OpenAiResponses),
            GEMINI => Some(Self::Gemini),
            INTERACTIONS => Some(Self::Interactions),
            CLAUDE => Some(Self::Claude),
            _ => None,
        }
    }
}
#[derive(Clone, Debug, Default)]
pub struct RequestState {
    pub original: Bytes,
    pub translated: Bytes,
    pub pair: Option<Pair>,
}
pub fn translate_request(
    from: &str,
    model: &str,
    raw: Bytes,
    stream: bool,
    _context: &RequestContext,
    _model_info: Option<&ModelInfo>,
) -> Result<TranslatedRequest, ExecutionError> {
    let pair = Pair::from_format(from, CODEX)
        .ok_or_else(|| util::error(format!("unsupported Codex source format: {from}")))?;
    let source: Value = serde_json::from_slice(&raw)
        .map_err(|e| util::error(format!("invalid JSON request: {e}")))?;
    if !source.is_object() {
        return Err(util::error("request must be a JSON object"));
    }
    let value = match pair {
        Pair::OpenAiChat => openai::request(model, &source, &raw, stream)?,
        Pair::OpenAiResponses => openai_responses::request(&source),
        Pair::Gemini => gemini::request(model, &source, &raw)?,
        Pair::Interactions => interactions::request(model, &source, &raw, stream)?,
        Pair::Claude => claude::request(model, &source, &raw, stream)?,
    };
    let changed = source
        .get("input")
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items.iter().any(|item| {
                item.get("type").and_then(Value::as_str) == Some("configuration_update")
            })
        })
        && value.get("input") != source.get("input");
    Ok(TranslatedRequest {
        body: serde_json::to_vec(&value)
            .map(Bytes::from)
            .map_err(|e| util::error(e.to_string()))?,
        configuration_updates_changed: changed,
    })
}
pub fn token_count_response(from: &str, count: i64) -> Result<Bytes, ExecutionError> {
    let value = match from {
        GEMINI => {
            serde_json::json!({"totalTokens":count,"promptTokensDetails":[{"modality":"TEXT","tokenCount":count}]})
        }
        CLAUDE => serde_json::json!({"input_tokens":count}),
        _ => {
            serde_json::json!({"response":{"usage":{"input_tokens":count,"output_tokens":0,"total_tokens":count}}})
        }
    };
    Ok(serde_json::to_vec(&value)
        .map_err(|e| util::error(e.to_string()))?
        .into())
}
pub fn source_format(pair: Pair) -> Format {
    Arc::from(match pair {
        Pair::OpenAiChat => OPENAI,
        Pair::OpenAiResponses => OPENAI_RESPONSE,
        Pair::Gemini => GEMINI,
        Pair::Interactions => INTERACTIONS,
        Pair::Claude => CLAUDE,
    })
}
