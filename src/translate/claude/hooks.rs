use super::{Pair, ResponseState, error};
use crate::{
    core::{ExecutionError, RequestContext},
    plugin::TranslationInput,
    registry::ModelInfo,
    translate::TranslatedRequest,
};
use bytes::Bytes;
use tokio_util::sync::CancellationToken;

pub async fn request(
    request: &crate::core::ExecutionRequest,
    model: &str,
    stream: bool,
    context: &RequestContext,
    info: Option<&ModelInfo>,
    search: bool,
    cancel: &CancellationToken,
) -> Result<TranslatedRequest, ExecutionError> {
    let payload = request.payload.clone();
    let original = if request.original_payload.is_empty() {
        &request.payload
    } else {
        &request.original_payload
    };
    let source = request.source_format.as_ref();
    let normalized = if let Some(hooks) = &context.translation_hooks {
        hooks
            .normalize_request(
                TranslationInput {
                    from: source,
                    to: "claude",
                    model,
                    original_request: original,
                    request: &payload,
                    body: payload.clone(),
                    stream,
                },
                cancel.clone(),
            )
            .await
    } else {
        payload
    };
    if Pair::from_format(source, "claude").is_some() {
        return super::translate_request_with_options(
            source, model, normalized, stream, context, info, search,
        );
    }
    if let Some(hooks) = &context.translation_hooks {
        if let Some(body) = hooks
            .translate_request(
                TranslationInput {
                    from: source,
                    to: "claude",
                    model,
                    original_request: original,
                    request: &normalized,
                    body: normalized.clone(),
                    stream,
                },
                cancel.clone(),
            )
            .await
        {
            return Ok(TranslatedRequest {
                body,
                configuration_updates_changed: false,
            });
        }
    }
    Err(error(format!(
        "unsupported Claude request format: {source}"
    )))
}

pub async fn frame(
    frame: Bytes,
    state: &mut ResponseState,
    context: &RequestContext,
    cancel: &CancellationToken,
) -> Result<Vec<Bytes>, ExecutionError> {
    let Some(hooks) = &context.translation_hooks else {
        return super::translate_response(
            &state.source.clone(),
            &state.requested_model.clone(),
            state.original.clone(),
            state.translated.clone(),
            frame,
            state,
            context,
            None,
        );
    };
    let mut native = state.native.take().unwrap_or_else(|| {
        Box::new(ResponseState::new(
            "claude",
            &state.requested_model,
            state.original.clone(),
            state.translated.clone(),
            context,
            None,
        ))
    });
    super::translate_response(
        "claude",
        &state.requested_model,
        state.original.clone(),
        state.translated.clone(),
        frame.clone(),
        &mut native,
        context,
        None,
    )?;
    let source = state.source.clone();
    let model = state.requested_model.clone();
    let original = state.original.clone();
    let translated = state.translated.clone();
    let normalized = hooks
        .normalize_response_before(
            TranslationInput {
                from: "claude",
                to: &source,
                model: &model,
                original_request: &original,
                request: &translated,
                body: frame,
                stream: true,
            },
            cancel.clone(),
        )
        .await;
    let frames = if matches!(
        source.as_ref(),
        "claude" | "openai" | "openai-response" | "gemini" | "interactions"
    ) {
        super::translate_response(
            &source,
            &model,
            original.clone(),
            translated.clone(),
            normalized,
            state,
            context,
            None,
        )?
    } else {
        vec![
            hooks
                .translate_response(
                    TranslationInput {
                        from: "claude",
                        to: &source,
                        model: &model,
                        original_request: &original,
                        request: &translated,
                        body: normalized,
                        stream: true,
                    },
                    cancel.clone(),
                )
                .await
                .ok_or_else(|| error(format!("unsupported Claude response format: {source}")))?,
        ]
    };
    state.terminal = native.terminal;
    state.failed |= native.failed;
    state.native = Some(native);
    let mut result = Vec::with_capacity(frames.len());
    for body in frames {
        result.push(
            hooks
                .normalize_response_after(
                    TranslationInput {
                        from: "claude",
                        to: &source,
                        model: &model,
                        original_request: &original,
                        request: &translated,
                        body,
                        stream: true,
                    },
                    cancel.clone(),
                )
                .await,
        );
    }
    Ok(result)
}

pub async fn nonstream(
    body: Bytes,
    state: &mut ResponseState,
    context: &RequestContext,
    cancel: &CancellationToken,
) -> Result<Bytes, ExecutionError> {
    let source = state.source.clone();
    let Some(hooks) = &context.translation_hooks else {
        return super::translate_nonstream_with_state(&source, body, state);
    };
    let model = state.requested_model.clone();
    let original = state.original.clone();
    let translated = state.translated.clone();
    let normalized = hooks
        .normalize_response_before(
            TranslationInput {
                from: "claude",
                to: &source,
                model: &model,
                original_request: &original,
                request: &translated,
                body,
                stream: false,
            },
            cancel.clone(),
        )
        .await;
    let result = if matches!(
        source.as_ref(),
        "claude" | "openai" | "openai-response" | "gemini" | "interactions"
    ) {
        super::translate_nonstream_with_state(&source, normalized, state)?
    } else {
        hooks
            .translate_response(
                TranslationInput {
                    from: "claude",
                    to: &source,
                    model: &model,
                    original_request: &original,
                    request: &translated,
                    body: normalized,
                    stream: false,
                },
                cancel.clone(),
            )
            .await
            .ok_or_else(|| error(format!("unsupported Claude response format: {source}")))?
    };
    Ok(hooks
        .normalize_response_after(
            TranslationInput {
                from: "claude",
                to: &source,
                model: &model,
                original_request: &original,
                request: &translated,
                body: result,
                stream: false,
            },
            cancel.clone(),
        )
        .await)
}
