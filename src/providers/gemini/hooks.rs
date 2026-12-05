use super::*;
use crate::{
    plugin::TranslationInput,
    registry::ModelInfo,
    translate::{TranslatedRequest, antigravity},
};

pub(crate) async fn request(
    source: &str,
    target: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
    context: &RequestContext,
    info: Option<&ModelInfo>,
    cancel: &CancellationToken,
) -> Result<TranslatedRequest, ExecutionError> {
    let native = match target {
        "antigravity" => antigravity::Pair::from_format(source, target).is_some(),
        "interactions" => interactions::Pair::from_format(source, target).is_some(),
        _ => gemini::Pair::from_format(source, target).is_some(),
    };
    let mut translated = if native {
        match target {
            "antigravity" => {
                antigravity::translate_request(source, model, payload, stream, context, info)?
            }
            "interactions" => {
                interactions::translate_request(source, model, payload, stream, context, info)?
            }
            _ => gemini::translate_request(source, model, payload, stream, context, info)?,
        }
    } else {
        TranslatedRequest {
            body: payload,
            configuration_updates_changed: false,
        }
    };
    if let Some(hooks) = &context.translation_hooks {
        let before = serde_json::from_slice::<Value>(&translated.body)
            .ok()
            .and_then(|v| v.get("configuration_updates").cloned());
        translated.body = hooks
            .normalize_request(
                TranslationInput {
                    from: source,
                    to: target,
                    model,
                    original_request: &[],
                    request: &[],
                    body: translated.body,
                    stream,
                },
                cancel.clone(),
            )
            .await;
        translated.configuration_updates_changed |= before
            != serde_json::from_slice::<Value>(&translated.body)
                .ok()
                .and_then(|v| v.get("configuration_updates").cloned());
        if !native {
            if let Some(body) = hooks
                .translate_request(
                    TranslationInput {
                        from: source,
                        to: target,
                        model,
                        original_request: &[],
                        request: &[],
                        body: translated.body.clone(),
                        stream,
                    },
                    cancel.clone(),
                )
                .await
            {
                translated.body = body;
                return Ok(translated);
            }
        }
    }
    if !native {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            format!("unsupported translation: {source} -> {target}"),
        ));
    }
    Ok(translated)
}

pub(crate) async fn before(
    prepared: &PreparedExecution,
    context: &RequestContext,
    body: Bytes,
    cancel: &CancellationToken,
) -> Bytes {
    if let Some(hooks) = &context.translation_hooks {
        hooks
            .normalize_response_before(
                TranslationInput {
                    from: &prepared.target_format,
                    to: &prepared.source_format,
                    model: &prepared.upstream_model,
                    original_request: &prepared.original_payload,
                    request: &prepared.translated_payload,
                    body,
                    stream: prepared.stream,
                },
                cancel.clone(),
            )
            .await
    } else {
        body
    }
}
pub(crate) async fn after(
    prepared: &PreparedExecution,
    context: &RequestContext,
    body: Bytes,
    cancel: &CancellationToken,
) -> Bytes {
    if let Some(hooks) = &context.translation_hooks {
        hooks
            .normalize_response_after(
                TranslationInput {
                    from: &prepared.target_format,
                    to: &prepared.source_format,
                    model: &prepared.upstream_model,
                    original_request: &prepared.original_payload,
                    request: &prepared.translated_payload,
                    body,
                    stream: prepared.stream,
                },
                cancel.clone(),
            )
            .await
    } else {
        body
    }
}
pub(crate) async fn fallback(
    prepared: &PreparedExecution,
    context: &RequestContext,
    body: Bytes,
    cancel: &CancellationToken,
) -> Option<Bytes> {
    if let Some(hooks) = &context.translation_hooks {
        hooks
            .translate_response(
                TranslationInput {
                    from: &prepared.target_format,
                    to: &prepared.source_format,
                    model: &prepared.upstream_model,
                    original_request: &prepared.original_payload,
                    request: &prepared.translated_payload,
                    body,
                    stream: prepared.stream,
                },
                cancel.clone(),
            )
            .await
    } else {
        None
    }
}
