use super::*;
use crate::plugin::TranslationInput;

/// Native registrations take precedence; plugins supply only missing pairs.
pub async fn translate_request_with_hooks(
    source: &str,
    target: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
    is_compat: bool,
    context: &RequestContext,
    cancel: CancellationToken,
) -> Result<Bytes, ExecutionError> {
    let native_responses = target == "openai-response" && source == "interactions";
    let native = native_responses
        || (target == "openai" && openai::Pair::from_format(source, target).is_some());
    let mut body = if native_responses {
        openai::responses_request::interactions(model, &payload, stream)
    } else if native {
        openai::translate_request_compat(source, model, payload, stream, is_compat)?.body
    } else {
        let mut body = payload;
        if !model.is_empty()
            && let Ok(mut value) = serde_json::from_slice::<Value>(&body)
            && value.is_object()
            && value["model"].as_str() != Some(model)
        {
            value["model"] = json!(model);
            body = Bytes::from(value.to_string());
        }
        body
    };
    if let Some(hooks) = &context.translation_hooks {
        body = hooks
            .normalize_request(
                TranslationInput {
                    from: source,
                    to: target,
                    model,
                    original_request: &[],
                    request: &[],
                    body,
                    stream,
                },
                cancel.clone(),
            )
            .await;
        if !native
            && let Some(translated) = hooks
                .translate_request(
                    TranslationInput {
                        from: source,
                        to: target,
                        model,
                        original_request: &[],
                        request: &[],
                        body: body.clone(),
                        stream,
                    },
                    cancel,
                )
                .await
        {
            body = translated;
        }
    }
    Ok(body)
}

pub(super) async fn response_before(
    state: &PreparedState,
    prepared: &PreparedExecution,
    body: Bytes,
    cancel: CancellationToken,
) -> Bytes {
    if let Some(hooks) = &state.context.translation_hooks {
        hooks
            .normalize_response_before(
                TranslationInput {
                    from: &state.native_format,
                    to: &state.response_format,
                    model: &state.model,
                    original_request: &prepared.original_payload,
                    request: &prepared.translated_payload,
                    body,
                    stream: prepared.stream && !state.compaction,
                },
                cancel,
            )
            .await
    } else {
        body
    }
}

pub(super) async fn response_after(
    state: &PreparedState,
    prepared: &PreparedExecution,
    body: Bytes,
    native: bool,
    cancel: CancellationToken,
) -> Bytes {
    let Some(hooks) = &state.context.translation_hooks else {
        return body;
    };
    let stream = prepared.stream && !state.compaction;
    let mut body = body;
    if !native
        && let Some(translated) = hooks
            .translate_response(
                TranslationInput {
                    from: &state.native_format,
                    to: &state.response_format,
                    model: &state.model,
                    original_request: &prepared.original_payload,
                    request: &prepared.translated_payload,
                    body: body.clone(),
                    stream,
                },
                cancel.clone(),
            )
            .await
    {
        body = translated;
    }
    hooks
        .normalize_response_after(
            TranslationInput {
                from: &state.native_format,
                to: &state.response_format,
                model: &state.model,
                original_request: &prepared.original_payload,
                request: &prepared.translated_payload,
                body,
                stream,
            },
            cancel,
        )
        .await
}
