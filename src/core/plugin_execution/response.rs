use std::{collections::VecDeque, sync::Arc};

use axum::body::Body;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::StatusCode;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::{
    core::{
        ExecutionError, ExecutionRequest, ExecutionResponse, RequestContext, coordinator::failure,
    },
    plugin::{TranslationHooks, TranslationInput},
    translate::{antigravity, claude, codex, gemini, interactions, openai},
};

#[path = "response_deframe.rs"]
mod deframe;

// These are response registrations, not the broader request converter pairs.
pub(super) fn has_native_transform(output: &str, requested: &str) -> bool {
    match output {
        "openai" => matches!(
            requested,
            "openai" | "claude" | "gemini" | "interactions" | "openai-response"
        ),
        "claude" => matches!(
            requested,
            "openai" | "gemini" | "interactions" | "openai-response"
        ),
        "gemini" => matches!(
            requested,
            "gemini" | "claude" | "openai" | "interactions" | "openai-response"
        ),
        "antigravity" | "codex" => matches!(
            requested,
            "claude" | "gemini" | "openai" | "interactions" | "openai-response"
        ),
        "interactions" => matches!(
            requested,
            "interactions" | "claude" | "gemini" | "openai" | "openai-response"
        ),
        "openai-response" => requested == "interactions",
        _ => false,
    }
}

pub(super) async fn translate(
    mut response: ExecutionResponse,
    request: &ExecutionRequest,
    output_format: &str,
    requested_format: &str,
    context: Arc<RequestContext>,
    cancel: CancellationToken,
) -> Result<ExecutionResponse, ExecutionError> {
    let streaming = request.stream && request.operation.as_ref() != "count_tokens";
    let same = output_format == requested_format;
    if requested_format.is_empty()
        || (!streaming && same && requested_format != "openai-response")
        || (streaming
            && same
            && requested_format != "openai-response"
            && !has_native_transform(output_format, requested_format)
            && !context
                .translation_hooks
                .as_ref()
                .is_some_and(|hooks| hooks.has_response_hooks()))
    {
        return Ok(response);
    }
    let translation = Translation {
        request: request.clone(),
        output: Arc::from(output_format),
        requested: Arc::from(requested_format),
        context,
        cancel,
    };
    if !streaming {
        let body = tokio::select! {
            biased;
            _ = translation.cancel.cancelled() => return Err(cancelled()),
            body = axum::body::to_bytes(response.body, 64 << 20) => body.map_err(|error| {
                ExecutionError::from_body_error(&error).unwrap_or_else(|| translation_error(error.to_string()))
            })?,
        };
        let body = if request.operation.as_ref() == "count_tokens" && !same {
            match translate_count(output_format, requested_format, &body) {
                Some(body) => body,
                None => translation.nonstream(body).await?,
            }
        } else {
            translation.nonstream(body).await?
        };
        response.body = Body::from(body);
        return Ok(response);
    }
    let native = NativeStream::new(&translation);
    let deframer = (same && has_native_transform(output_format, requested_format))
        .then(deframe::Deframer::default);
    response.body = Body::from_stream(stream::unfold(
        (
            response.body.into_data_stream(),
            translation,
            native,
            deframer,
            VecDeque::<Result<Bytes, axum::Error>>::new(),
            false,
        ),
        |(mut body, translation, mut native, mut deframer, mut pending, mut eof)| async move {
            loop {
                if translation.cancel.is_cancelled() {
                    return None;
                }
                if let Some(chunk) = pending.pop_front() {
                    return Some((chunk, (body, translation, native, deframer, pending, eof)));
                }
                if eof {
                    return None;
                }
                let chunk = tokio::select! {
                    biased;
                    _ = translation.cancel.cancelled() => return None,
                    chunk = body.next() => chunk,
                };
                let mut payloads = Vec::new();
                let mut upstream_error = None;
                match chunk {
                    Some(Ok(bytes)) => {
                        if let Some(deframer) = &mut deframer {
                            match deframer.feed(bytes) {
                                Ok(frames) => payloads = frames,
                                Err(error) => {
                                    pending.push_back(Err(axum::Error::new(error)));
                                    eof = true;
                                }
                            }
                        } else {
                            payloads.push(bytes);
                        }
                    }
                    Some(Err(error)) => {
                        if let Some(tail) = deframer.as_mut().and_then(deframe::Deframer::finish) {
                            payloads.push(tail);
                        }
                        upstream_error = Some(error);
                    }
                    None => {
                        eof = true;
                        if let Some(tail) = deframer.as_mut().and_then(deframe::Deframer::finish) {
                            payloads.push(tail);
                        }
                        // Only OpenAI's translator owns an EOF sentinel. The deframer never does.
                        if translation.output.as_ref() == "openai" {
                            payloads.push(Bytes::from_static(b"data: [DONE]"));
                        }
                    }
                }
                for payload in payloads {
                    match translation.stream(payload, &mut native).await {
                        Ok(frames) => pending
                            .extend(frames.into_iter().filter(|frame| !frame.is_empty()).map(Ok)),
                        Err(error) => {
                            pending.push_back(Err(axum::Error::new(error)));
                            eof = true;
                            break;
                        }
                    }
                }
                if let Some(error) = upstream_error {
                    pending.push_back(Err(error));
                }
            }
        },
    ));
    Ok(response)
}

struct Translation {
    request: ExecutionRequest,
    output: Arc<str>,
    requested: Arc<str>,
    context: Arc<RequestContext>,
    cancel: CancellationToken,
}

impl Translation {
    fn original(&self) -> &Bytes {
        if self.request.original_payload.is_empty() {
            &self.request.payload
        } else {
            &self.request.original_payload
        }
    }

    fn input(&self, body: Bytes, stream: bool) -> TranslationInput<'_> {
        TranslationInput {
            from: &self.output,
            to: &self.requested,
            model: &self.request.model,
            original_request: self.original(),
            request: &self.request.payload,
            body,
            stream,
        }
    }

    async fn nonstream(&self, mut body: Bytes) -> Result<Bytes, ExecutionError> {
        if self.output != self.requested {
            let hooks = self.context.translation_hooks.as_deref();
            if let Some(hooks) = hooks {
                body = hooks
                    .normalize_response_before(self.input(body, false), self.cancel.clone())
                    .await;
            }
            if has_native_transform(&self.output, &self.requested) {
                body = self.native_nonstream(body)?;
            } else if let Some(hooks) = hooks {
                if let Some(next) = hooks
                    .translate_response(self.input(body.clone(), false), self.cancel.clone())
                    .await
                {
                    body = next;
                }
            }
            if let Some(hooks) = hooks {
                body = hooks
                    .normalize_response_after(self.input(body, false), self.cancel.clone())
                    .await;
            }
        }
        if self.cancel.is_cancelled() {
            return Err(cancelled());
        }
        Ok(if self.requested.as_ref() == "openai-response" {
            ensure_responses_usage(body)
        } else {
            body
        })
    }

    fn native_nonstream(&self, body: Bytes) -> Result<Bytes, ExecutionError> {
        let model = &self.request.model;
        let original = self.original().clone();
        let request = self.request.payload.clone();
        let to = self.requested.as_ref();
        match self.output.as_ref() {
            "openai" => {
                openai::translate_nonstream(to, model, original, request, body, &self.context, None)
            }
            "claude" => {
                claude::translate_nonstream(to, model, original, request, body, &self.context, None)
            }
            "gemini" => {
                gemini::translate_nonstream(to, model, original, request, body, &self.context, None)
            }
            "antigravity" => antigravity::translate_nonstream(
                to,
                model,
                original,
                request,
                body,
                &self.context,
                None,
            ),
            "interactions" => interactions::translate_nonstream(
                to,
                model,
                original,
                request,
                body,
                &self.context,
                None,
            ),
            "codex" => Ok(codex::translate_nonstream(
                codex_pair(to)?,
                model,
                original,
                request,
                body,
            )),
            "openai-response" => Ok(codex::openai_responses::translate_interactions_nonstream(
                model, body,
            )),
            _ => unreachable!("native response registration checked"),
        }
    }

    async fn stream(
        &self,
        mut body: Bytes,
        native: &mut NativeStream,
    ) -> Result<Vec<Bytes>, ExecutionError> {
        let raw = body.clone();
        let hooks: Option<&TranslationHooks> = self.context.translation_hooks.as_deref();
        if let Some(hooks) = hooks {
            body = hooks
                .normalize_response_before(self.input(body, true), self.cancel.clone())
                .await;
        }
        let mut frames = if matches!(native, NativeStream::None) {
            if let Some(hooks) = hooks.filter(|hooks| hooks.has_response_translator()) {
                body = hooks
                    .translate_response(self.input(body.clone(), true), self.cancel.clone())
                    .await
                    .unwrap_or(body);
            }
            vec![body]
        } else {
            native.translate(self, body)?
        };
        if !native.tool_input_failed() {
            for frame in &mut frames {
                if let Some(hooks) = hooks {
                    *frame = hooks
                        .normalize_response_after(
                            self.input(frame.clone(), true),
                            self.cancel.clone(),
                        )
                        .await;
                }
            }
        }
        // Registry fallback is detected after normalizers, against the original upstream payload.
        if self.output != self.requested
            && !self.output.is_empty()
            && has_native_transform(&self.output, &self.requested)
            && frames.len() == 1
            && frames[0] == raw
        {
            return Ok(Vec::new());
        }
        if self.requested.as_ref() == "openai-response" {
            for frame in &mut frames {
                *frame = ensure_responses_usage(frame.clone());
            }
        }
        if self.cancel.is_cancelled() {
            return Err(cancelled());
        }
        Ok(frames)
    }
}

// One state lives for the entire execution; allocating every provider state would be wasteful.
enum NativeStream {
    None,
    Chat { done: bool },
    OpenAi(openai::ResponseState),
    Claude(claude::ResponseState),
    Gemini(gemini::ResponseState),
    Antigravity(antigravity::ResponseState),
    Interactions(interactions::ResponseState),
    Codex(codex::StreamState),
    Responses(codex::openai_responses::InteractionsResponseState),
}

impl NativeStream {
    fn new(translation: &Translation) -> Self {
        if !has_native_transform(&translation.output, &translation.requested) {
            return Self::None;
        }
        let to = translation.requested.as_ref();
        let model = &translation.request.model;
        match translation.output.as_ref() {
            "openai" if to == "openai" => Self::Chat { done: false },
            "openai" => Self::OpenAi(openai::ResponseState::new(
                model,
                translation.original().clone(),
            )),
            "claude" => Self::Claude(claude::ResponseState::new(
                to,
                model,
                translation.original().clone(),
                translation.request.payload.clone(),
                &translation.context,
                None,
            )),
            "gemini" => Self::Gemini(gemini::ResponseState::new(to, model)),
            "antigravity" => Self::Antigravity(antigravity::ResponseState::new(to, model)),
            "interactions" => Self::Interactions(interactions::ResponseState::new(to, model)),
            "codex" => Self::Codex(codex::StreamState::default()),
            "openai-response" => Self::Responses(Default::default()),
            _ => unreachable!("native response registration checked"),
        }
    }

    fn translate(
        &mut self,
        translation: &Translation,
        body: Bytes,
    ) -> Result<Vec<Bytes>, ExecutionError> {
        let to = translation.requested.as_ref();
        let model = &translation.request.model;
        let original = translation.original().clone();
        let request = translation.request.payload.clone();
        let context = &translation.context;
        match self {
            Self::None => Ok(vec![body]),
            Self::Chat { done } => {
                if *done {
                    return Ok(Vec::new());
                }
                let payload = if body.starts_with(b"data:")
                    || body.starts_with(b"event:")
                    || body.starts_with(b":")
                {
                    Bytes::from(codex::event_data(&body))
                } else {
                    body
                };
                let start = payload.len() - payload.trim_ascii_start().len();
                let length = payload.trim_ascii().len();
                if &payload[start..start + length] == b"[DONE]" {
                    *done = true;
                    return Ok(Vec::new());
                }
                Ok((length != 0)
                    .then(|| payload.slice(start..start + length))
                    .into_iter()
                    .collect())
            }
            Self::OpenAi(state) => {
                openai::translate_response(to, model, original, request, body, state, context, None)
            }
            Self::Claude(state) => {
                claude::translate_response(to, model, original, request, body, state, context, None)
            }
            Self::Gemini(state) => {
                gemini::translate_response(to, model, original, request, body, state, context, None)
            }
            Self::Antigravity(state) => antigravity::translate_response(
                to, model, original, request, body, state, context, None,
            ),
            Self::Interactions(state) => interactions::translate_response(
                to, model, original, request, body, state, context, None,
            ),
            Self::Codex(state) => Ok(codex::translate_response(
                codex_pair(to)?,
                model,
                original,
                request,
                body,
                state,
            )),
            Self::Responses(state) => Ok(codex::openai_responses::translate_interactions_response(
                model, body, state,
            )),
        }
    }
    fn tool_input_failed(&self) -> bool {
        matches!(self, Self::Claude(state) if state.tool_input_failed())
    }
}

fn codex_pair(format: &str) -> Result<codex::Pair, ExecutionError> {
    codex::Pair::from_format(format, "codex")
        .ok_or_else(|| translation_error("unsupported Codex response format"))
}

fn translate_count(output: &str, requested: &str, body: &Bytes) -> Option<Bytes> {
    let value: Value = serde_json::from_slice(body).ok()?;
    if [
        "/choices",
        "/content",
        "/candidates",
        "/output",
        "/response/output",
    ]
    .iter()
    .any(|path| value.pointer(path).is_some())
    {
        return None;
    }
    let paths: &[&str] = if output == "gemini" {
        &[
            "/totalTokens",
            "/usageMetadata/promptTokenCount",
            "/input_tokens",
            "/total_tokens",
        ]
    } else {
        &[
            "/usage/prompt_tokens",
            "/input_tokens",
            "/response/usage/input_tokens",
            "/totalTokens",
            "/total_tokens",
        ]
    };
    let count = paths.iter().find_map(|path| {
        value
            .pointer(path)
            .and_then(Value::as_i64)
            .filter(|count| *count >= 0)
    })?;
    match (output, requested) {
        ("openai", "claude" | "gemini") => {
            Some(openai::translate_count(requested, count, body.clone()))
        }
        ("gemini" | "claude", "gemini") | ("gemini", "claude") => {
            Some(gemini::translate_count(requested, count, body.clone()))
        }
        ("antigravity", "claude" | "gemini") => {
            Some(antigravity::translate_count(requested, count, body.clone()))
        }
        ("codex", "claude" | "gemini") => codex::token_count_response(requested, count).ok(),
        _ => None,
    }
}

fn ensure_responses_usage(chunk: Bytes) -> Bytes {
    let patch = |payload: &[u8]| {
        let mut value: Value = serde_json::from_slice(payload).ok()?;
        if value["object"] == "response.compaction" {
            return None;
        }
        let needs_details = ["/response/usage", "/usage"]
            .iter()
            .filter_map(|path| value.pointer(path))
            .filter(|usage| usage.is_object())
            .any(|usage| {
                [
                    ("input_tokens_details", "cached_tokens"),
                    ("output_tokens_details", "reasoning_tokens"),
                ]
                .iter()
                .any(|(details, field)| {
                    !usage[*details].is_object()
                        || usage[*details].get(*field).is_none_or(Value::is_null)
                })
            });
        if !needs_details {
            return None;
        }
        crate::providers::meta::ensure_usage_details(&mut value);
        serde_json::to_vec(&value).ok()
    };
    let trimmed = chunk.trim_ascii();
    if trimmed.starts_with(b"{") {
        return patch(trimmed).map(Bytes::from).unwrap_or(chunk);
    }
    let mut updated = Vec::new();
    let mut copied = 0;
    let mut offset = 0;
    for line in chunk.split_inclusive(|byte| *byte == b'\n') {
        let trimmed = line.trim_ascii_start();
        if let Some(data) = trimmed.strip_prefix(b"data:") {
            let payload = data.trim_ascii();
            if let Some(value) = patch(payload) {
                let start = offset + line.len() - data.trim_ascii_start().len();
                let end = start + payload.len();
                updated.extend_from_slice(&chunk[copied..start]);
                updated.extend_from_slice(&value);
                copied = end;
            }
        }
        offset += line.len();
    }
    if copied == 0 {
        chunk
    } else {
        updated.extend_from_slice(&chunk[copied..]);
        updated.into()
    }
}

fn translation_error(message: impl Into<String>) -> ExecutionError {
    let mut error = failure(
        StatusCode::BAD_GATEWAY,
        "response_translation_error",
        &message.into(),
    );
    error.accepted = true;
    error
}

fn cancelled() -> ExecutionError {
    failure(
        StatusCode::REQUEST_TIMEOUT,
        "request_cancelled",
        "request cancelled",
    )
}

#[cfg(test)]
#[path = "response_tests.rs"]
mod tests;
