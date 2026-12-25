pub mod antigravity;
pub mod claude;
pub mod codex;
pub mod common;
pub mod gemini;
pub mod interactions;
pub mod openai;

use bytes::Bytes;
use std::sync::Arc;

pub type Format = Arc<str>;

pub struct TranslatedRequest {
    pub body: Bytes,
    pub configuration_updates_changed: bool,
}
pub fn normalize_executor_format(format: &str) -> Option<String> {
    let trimmed = format.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("none") {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    Some(match lower.as_str() {
        "chat-completions"
        | "chat_completions"
        | "openai-chat-completions"
        | "openai_chat_completions" => "openai".to_owned(),
        "responses" | "openai-responses" | "openai_responses" => "openai-response".to_owned(),
        "anthropic" => "claude".to_owned(),
        _ => trimmed.to_owned(),
    })
}

pub fn normalize_executor_formats(formats: &[String]) -> Vec<Format> {
    let mut normalized = Vec::with_capacity(formats.len());
    for format in formats {
        let Some(format) = normalize_executor_format(format) else {
            continue;
        };
        if !normalized
            .iter()
            .any(|current: &Format| current.as_ref() == format)
        {
            normalized.push(Arc::from(format));
        }
    }
    normalized
}

pub fn has_native_request_transformer(from: &str, to: &str) -> bool {
    if from == to {
        return true;
    }
    match to {
        "openai" => matches!(
            from,
            "claude" | "gemini" | "interactions" | "openai-response"
        ),
        "claude" => matches!(
            from,
            "openai" | "gemini" | "interactions" | "openai-response"
        ),
        "gemini" => matches!(from, "openai" | "claude" | "interactions"),
        "codex" | "antigravity" => matches!(
            from,
            "openai" | "claude" | "gemini" | "interactions" | "openai-response"
        ),
        "interactions" => matches!(from, "openai" | "claude" | "gemini" | "openai-response"),
        "openai-response" => from == "interactions",
        _ => false,
    }
}

pub fn translate_request(
    from: &str,
    to: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
    context: &crate::core::RequestContext,
    model_info: Option<&crate::registry::ModelInfo>,
) -> Result<TranslatedRequest, crate::core::ExecutionError> {
    if from == to {
        return Ok(TranslatedRequest {
            body: payload,
            configuration_updates_changed: false,
        });
    }
    if !has_native_request_transformer(from, to) {
        return Err(openai::error(format!(
            "No request translation from {from} to {to}"
        )));
    }
    match to {
        "openai" => openai::translate_request_compat(from, model, payload, stream, false),
        "claude" => claude::translate_request(from, model, payload, stream, context, model_info),
        "gemini" => gemini::translate_request(from, model, payload, stream, context, model_info),
        "codex" => codex::translate_request(from, model, payload, stream, context, model_info),
        "antigravity" => {
            antigravity::translate_request(from, model, payload, stream, context, model_info)
        }
        "interactions" => {
            interactions::translate_request(from, model, payload, stream, context, model_info)
        }
        "openai-response" if from == "interactions" => Ok(TranslatedRequest {
            body: openai::responses_request::interactions(model, &payload, stream),
            configuration_updates_changed: false,
        }),
        _ => Err(openai::error(format!(
            "No request translation from {from} to {to}"
        ))),
    }
}

pub async fn translate_request_envelope(
    from: &str,
    to: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
    context: &crate::core::RequestContext,
    model_info: Option<&crate::registry::ModelInfo>,
    cancel: tokio_util::sync::CancellationToken,
) -> Result<TranslatedRequest, crate::core::ExecutionError> {
    if from == to || from.is_empty() {
        return Ok(TranslatedRequest {
            body: payload,
            configuration_updates_changed: false,
        });
    }
    let source = serde_json::from_slice(&payload).ok();
    let summary = source
        .as_ref()
        .map(|source| common::summary::translated(source, from, to))
        .unwrap_or_default();
    let mut translated = translate_request(
        from,
        to,
        model,
        payload.clone(),
        stream,
        context,
        model_info,
    )?;
    if summary.mode != common::summary::SummaryMode::Unspecified {
        if let Ok(mut body) = serde_json::from_slice::<serde_json::Value>(&translated.body) {
            common::summary::apply(&mut body, to, to, model_info, &summary);
            translated.body = Bytes::from(body.to_string());
        }
    }
    // Only normalizer edits to Responses updates affect source-intent preservation.
    translated.configuration_updates_changed = false;
    if let Some(hooks) = &context.translation_hooks {
        let before = serde_json::from_slice::<serde_json::Value>(&translated.body).ok();
        let normalized = hooks
            .normalize_request(
                crate::plugin::TranslationInput {
                    from,
                    to,
                    model,
                    original_request: &payload,
                    request: &translated.body,
                    body: translated.body.clone(),
                    stream,
                },
                cancel,
            )
            .await;
        if normalized != translated.body {
            let after = serde_json::from_slice::<serde_json::Value>(&normalized).ok();
            let updates = |value: Option<serde_json::Value>| {
                value
                    .and_then(|mut body| {
                        body.get_mut("input")
                            .and_then(serde_json::Value::as_array_mut)
                            .map(std::mem::take)
                    })
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|item| {
                        item.get("type").and_then(serde_json::Value::as_str)
                            == Some("configuration_update")
                    })
                    .collect::<Vec<_>>()
            };
            translated.configuration_updates_changed = updates(before) != updates(after);
        }
        translated.body = normalized;
    }
    Ok(translated)
}

#[cfg(test)]
mod executor_format_tests {
    use super::*;

    #[test]
    fn executor_format_declarations_normalize_deduplicate_and_keep_case() {
        let formats = [
            " Responses ".to_owned(),
            "openai_responses".to_owned(),
            "anthropic".to_owned(),
            "CustomProto".to_owned(),
            "customproto".to_owned(),
            "none".to_owned(),
        ];
        let normalized = normalize_executor_formats(&formats);
        assert_eq!(
            normalized.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
            ["openai-response", "claude", "CustomProto", "customproto"]
        );
    }

    #[test]
    fn executor_input_availability_is_direct_and_pinned() {
        assert!(has_native_request_transformer(
            "interactions",
            "openai-response"
        ));
        assert!(has_native_request_transformer("claude", "gemini"));
        assert!(!has_native_request_transformer("openai-response", "gemini"));
        assert!(!has_native_request_transformer("antigravity", "gemini"));
        assert!(!has_native_request_transformer("codex", "openai-response"));
    }
}
