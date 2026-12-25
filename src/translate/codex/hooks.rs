use super::{CODEX, Pair, StreamState, translate_response};
use crate::{
    core::{ExecutionError, RequestContext},
    plugin::TranslationInput,
    registry::ModelInfo,
    translate::TranslatedRequest,
};
use bytes::Bytes;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

pub async fn request(
    from: &str,
    model: &str,
    raw: Bytes,
    stream: bool,
    context: &RequestContext,
    model_info: Option<&ModelInfo>,
    is_compat: bool,
    cancel: &CancellationToken,
) -> Result<TranslatedRequest, ExecutionError> {
    request_with_options(
        from, model, raw, stream, context, model_info, is_compat, false, cancel,
    )
    .await
}

pub async fn request_with_options(
    from: &str,
    model: &str,
    raw: Bytes,
    stream: bool,
    context: &RequestContext,
    _model_info: Option<&ModelInfo>,
    is_compat: bool,
    visible_commentary: bool,
    cancel: &CancellationToken,
) -> Result<TranslatedRequest, ExecutionError> {
    let native = Pair::from_format(from, CODEX);
    let mut body: Bytes = if let Some(pair) = native {
        let source: Value = serde_json::from_slice(&raw)
            .map_err(|error| super::util::error(format!("invalid JSON request: {error}")))?;
        if !source.is_object() {
            return Err(super::util::error("request must be a JSON object"));
        }
        let value = match pair {
            Pair::OpenAiChat => super::openai::request(model, &source, &raw, stream)?,
            Pair::OpenAiResponses => super::openai_responses::request(&source),
            Pair::Gemini => super::gemini::request(model, &source, &raw)?,
            Pair::Interactions => super::interactions::request(model, &source, &raw, stream)?,
            Pair::Claude => super::claude::request_with_options(
                model,
                &source,
                &raw,
                stream,
                is_compat,
                visible_commentary,
            )?,
        };
        serde_json::to_vec(&value)
            .map_err(|error| super::util::error(error.to_string()))?
            .into()
    } else {
        let mut source: Value = serde_json::from_slice(&raw)
            .map_err(|error| super::util::error(format!("invalid JSON request: {error}")))?;
        if !source.is_object() {
            return Err(super::util::error("request must be a JSON object"));
        }
        if !model.is_empty() && source.get("model").and_then(Value::as_str) != Some(model) {
            source["model"] = Value::String(model.to_owned());
            serde_json::to_vec(&source)
                .map_err(|error| super::util::error(error.to_string()))?
                .into()
        } else {
            raw.clone()
        }
    };
    let mut changed = false;
    if let Some(hooks) = &context.translation_hooks {
        let normalized = hooks
            .normalize_request(
                TranslationInput {
                    from,
                    to: CODEX,
                    model,
                    original_request: &raw,
                    request: &body,
                    body: body.clone(),
                    stream,
                },
                cancel.clone(),
            )
            .await;
        changed = updates_changed(&body, &normalized);
        body = normalized;
        if native.is_none()
            && let Some(translated) = hooks
                .translate_request(
                    TranslationInput {
                        from,
                        to: CODEX,
                        model,
                        original_request: &raw,
                        request: &body,
                        body: body.clone(),
                        stream,
                    },
                    cancel.clone(),
                )
                .await
        {
            body = translated;
        }
    }
    Ok(TranslatedRequest {
        configuration_updates_changed: changed,
        body,
    })
}

fn updates_changed(before: &[u8], after: &[u8]) -> bool {
    let updates = |body: &[u8]| {
        serde_json::from_slice::<Value>(body)
            .ok()
            .and_then(|mut body| {
                body.get_mut("input")
                    .and_then(Value::as_array_mut)
                    .map(std::mem::take)
            })
            .unwrap_or_default()
            .into_iter()
            .filter(|item| item.get("type").and_then(Value::as_str) == Some("configuration_update"))
            .collect::<Vec<_>>()
    };
    updates(before) != updates(after)
}

pub async fn response_event(
    source: &str,
    pair: Option<Pair>,
    model: &str,
    original: Bytes,
    translated: Bytes,
    raw: Bytes,
    state: &mut StreamState,
    context: &RequestContext,
    cancel: &CancellationToken,
) -> Result<Vec<Bytes>, ExecutionError> {
    let before = if let Some(hooks) = &context.translation_hooks {
        hooks
            .normalize_response_before(
                response_input(source, model, &original, &translated, raw, true),
                cancel.clone(),
            )
            .await
    } else {
        raw
    };
    let mut output = if let Some(pair) = pair {
        translate_response(
            pair,
            model,
            original.clone(),
            translated.clone(),
            before,
            state,
        )
    } else {
        let translated_body = if let Some(hooks) = &context.translation_hooks {
            hooks
                .translate_response(
                    response_input(source, model, &original, &translated, before.clone(), true),
                    cancel.clone(),
                )
                .await
        } else {
            None
        };
        vec![translated_body.unwrap_or(before)]
    };
    if let Some(hooks) = &context.translation_hooks {
        for body in &mut output {
            *body = hooks
                .normalize_response_after(
                    response_input(source, model, &original, &translated, body.clone(), true),
                    cancel.clone(),
                )
                .await;
        }
    }
    Ok(output)
}

pub async fn response_nonstream(
    source: &str,
    pair: Option<Pair>,
    model: &str,
    original: Bytes,
    translated: Bytes,
    raw: Bytes,
    visible_commentary: bool,
    context: &RequestContext,
    cancel: &CancellationToken,
) -> Result<Bytes, ExecutionError> {
    let before = if let Some(hooks) = &context.translation_hooks {
        hooks
            .normalize_response_before(
                response_input(source, model, &original, &translated, raw, false),
                cancel.clone(),
            )
            .await
    } else {
        raw
    };
    let output = if let Some(pair) = pair {
        super::translate_nonstream_with_options(
            pair,
            model,
            original.clone(),
            translated.clone(),
            before,
            visible_commentary,
        )
    } else {
        let translated_body = if let Some(hooks) = &context.translation_hooks {
            hooks
                .translate_response(
                    response_input(source, model, &original, &translated, before.clone(), false),
                    cancel.clone(),
                )
                .await
        } else {
            None
        };
        translated_body.unwrap_or(before)
    };
    Ok(if let Some(hooks) = &context.translation_hooks {
        hooks
            .normalize_response_after(
                response_input(source, model, &original, &translated, output, false),
                cancel.clone(),
            )
            .await
    } else {
        output
    })
}

fn response_input<'a>(
    source: &'a str,
    model: &'a str,
    original: &'a [u8],
    translated: &'a [u8],
    body: Bytes,
    stream: bool,
) -> TranslationInput<'a> {
    TranslationInput {
        from: CODEX,
        to: source,
        model,
        original_request: original,
        request: translated,
        body,
        stream,
    }
}
