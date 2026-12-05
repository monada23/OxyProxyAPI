use super::request::PreparedState;
use crate::{
    core::{ExecutionError, RequestContext},
    plugin::TranslationInput,
    translate::interactions,
};
use bytes::Bytes;
use tokio_util::sync::CancellationToken;

pub(super) async fn request_fallback(
    context: &RequestContext,
    from: &str,
    model: &str,
    original: &Bytes,
    body: Bytes,
    stream: bool,
    cancel: &CancellationToken,
) -> Option<Bytes> {
    context
        .translation_hooks
        .as_ref()?
        .translate_request(
            TranslationInput {
                from,
                to: "interactions",
                model,
                original_request: original,
                request: &body,
                body: body.clone(),
                stream,
            },
            cancel.clone(),
        )
        .await
}
pub(super) async fn before(
    state: &PreparedState,
    body: Bytes,
    cancel: &CancellationToken,
) -> Bytes {
    let Some(hooks) = &state.context.translation_hooks else {
        return body;
    };
    hooks
        .normalize_response_before(
            TranslationInput {
                from: "interactions",
                to: &state.response_format,
                model: &state.requested_model,
                original_request: &state.original_payload,
                request: &state.current_payload,
                body,
                stream: state.stream,
            },
            cancel.clone(),
        )
        .await
}
pub(super) async fn after(state: &PreparedState, body: Bytes, cancel: &CancellationToken) -> Bytes {
    let Some(hooks) = &state.context.translation_hooks else {
        return body;
    };
    hooks
        .normalize_response_after(
            TranslationInput {
                from: "interactions",
                to: &state.response_format,
                model: &state.requested_model,
                original_request: &state.original_payload,
                request: &state.current_payload,
                body,
                stream: state.stream,
            },
            cancel.clone(),
        )
        .await
}
pub(super) async fn fallback(
    state: &PreparedState,
    body: Bytes,
    cancel: &CancellationToken,
) -> Bytes {
    let Some(hooks) = &state.context.translation_hooks else {
        return body;
    };
    hooks
        .translate_response(
            TranslationInput {
                from: "interactions",
                to: &state.response_format,
                model: &state.requested_model,
                original_request: &state.original_payload,
                request: &state.current_payload,
                body: body.clone(),
                stream: state.stream,
            },
            cancel.clone(),
        )
        .await
        .unwrap_or(body)
}
pub(super) async fn nonstream(
    state: &PreparedState,
    body: Bytes,
    cancel: &CancellationToken,
) -> Result<Bytes, ExecutionError> {
    let body = before(state, body, cancel).await;
    let translated = if state.response_format.is_empty()
        || state.response_format.as_ref() == "interactions"
    {
        body
    } else if interactions::Pair::from_format(&state.response_format, "interactions").is_some() {
        interactions::translate_nonstream(
            &state.response_format,
            &state.requested_model,
            state.original_payload.clone(),
            state.current_payload.clone(),
            body,
            &state.context,
            None,
        )?
    } else {
        fallback(state, body, cancel).await
    };
    Ok(after(state, translated, cancel).await)
}
