use super::*;
use crate::{
    core::ExecutionObservation,
    translate::{codex, openai},
};
use futures_util::{StreamExt, stream};
use std::{collections::VecDeque, io};

pub(super) fn cancel_body(
    body: Body,
    cancel: CancellationToken,
    observation: Option<ExecutionObservation>,
) -> Body {
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), cancel, observation),
        |(mut body, cancel, observation)| async move {
            tokio::select! {_ = cancel.cancelled()=>None,chunk=body.next()=>match chunk{Some(chunk)=>Some((chunk,(body,cancel,observation))),None=>{if let Some(o)=observation{o.mark_terminal();}None}}}
        },
    ))
}
struct State {
    body: axum::body::BodyDataStream,
    decoder: crate::http::public::sse::SseDecoder,
    frames: VecDeque<Bytes>,
    out: VecDeque<Result<Bytes, io::Error>>,
    prepared: PreparedExecution,
    translation: openai::ResponseState,
    codex: codex::StreamState,
    interactions_responses: crate::translate::codex::openai_responses::InteractionsResponseState,
    seed: Arc<PreparedState>,
    cancel: CancellationToken,
    eof: bool,
    done: bool,
    terminal: bool,
    seen_finish: bool,
    capture: Option<crate::logging::AttemptCapture>,
    native_patch: crate::providers::meta::patch::Bridge,
    headers: HeaderMap,
}
pub(crate) fn response(
    prepared: PreparedExecution,
    seed: Arc<PreparedState>,
    response: crate::transport::TransportResponse,
    cancel: CancellationToken,
    capture: Option<crate::logging::AttemptCapture>,
) -> Result<ExecutionResponse, ExecutionError> {
    let mut original: Value =
        serde_json::from_slice(&prepared.original_payload).unwrap_or(Value::Null);
    let names = if seed.native_format.as_ref() == "openai-response" {
        crate::providers::meta::patch::normalize_request(
            &mut original,
            &serde_json::from_slice(&prepared.original_payload).unwrap_or(Value::Null),
        )?
    } else {
        Vec::new()
    };
    let native_patch =
        crate::providers::meta::patch::Bridge::for_request(&names, &prepared.original_payload);
    let state = State {
        body: response.body.into_data_stream(),
        decoder: Default::default(),
        frames: VecDeque::new(),
        out: VecDeque::new(),
        translation: openai::ResponseState::new(&seed.model, prepared.original_payload.clone()),
        codex: codex::StreamState::default(),
        interactions_responses: Default::default(),
        prepared,
        seed,
        cancel,
        eof: false,
        done: false,
        terminal: false,
        seen_finish: false,
        capture,
        native_patch,
        headers: response.headers.clone(),
    };
    let body = Body::from_stream(stream::unfold(state, |mut state| async move {
        loop {
            if let Some(chunk) = state.out.pop_front() {
                return Some((chunk, state));
            }
            if state.done {
                return None;
            }
            if state.cancel.is_cancelled() {
                return None;
            }
            if let Some(frame) = state
                .frames
                .pop_front()
                .or_else(|| state.decoder.next_frame())
            {
                match state.process(frame).await {
                    Ok(()) => {}
                    Err(e) => {
                        if e.replay != crate::core::ReplayDisposition::StructuredRejection {
                            if let Some(frame) = state.translation.patch_failure_event() {
                                state.out.push_back(Ok(frame));
                            }
                            if let Some(value) = state.native_patch.failure_event() {
                                state.out.push_back(Ok(Bytes::from(format!(
                                    "event: response.failed\ndata: {value}\n\n"
                                ))));
                            }
                        }
                        state.out.push_back(Err(io::Error::other(e)));
                        state.done = true;
                    }
                }
                continue;
            }
            if state.eof {
                let result = state
                    .translation
                    .finish_patch_stream()
                    .and_then(|()| state.native_patch.finish_stream());
                if let Err(error) = result {
                    if let Some(frame) = state.translation.patch_failure_event() {
                        state.out.push_back(Ok(frame));
                    }
                    if let Some(value) = state.native_patch.failure_event() {
                        state.out.push_back(Ok(Bytes::from(format!(
                            "event: response.failed\ndata: {value}\n\n"
                        ))));
                    }
                    state.out.push_back(Err(io::Error::other(error)));
                    state.done = true;
                    continue;
                }
                if !state.terminal {
                    let source = state.seed.response_format.as_ref();
                    let native = state.seed.native_format.as_ref();
                    if native == "openai"
                        && !state.seed.media
                        && (!matches!(source, "claude" | "openai-response" | "openai-responses")
                            || state.seen_finish)
                    {
                        if let Err(e) = state.process(Bytes::from_static(b"data: [DONE]\n\n")).await
                        {
                            state.done = true;
                            return Some((Err(io::Error::other(e)), state));
                        }
                    } else {
                        state.done = true;
                        return Some((
                            Err(io::Error::other("upstream stream closed before [DONE]")),
                            state,
                        ));
                    }
                }
                state.done = true;
                continue;
            }
            let chunk = tokio::select! {_ = state.cancel.cancelled()=>return None,chunk=state.body.next()=>chunk};
            match chunk {
                Some(Ok(bytes)) => {
                    if !state.decoder.push_bounded(&bytes) {
                        state.done = true;
                        return Some((
                            Err(io::Error::other("upstream SSE frame exceeds 8 MiB")),
                            state,
                        ));
                    }
                }
                Some(Err(e)) => {
                    state.done = true;
                    return Some((Err(io::Error::other(e)), state));
                }
                None => {
                    state.eof = true;
                    if let Some(last) = state.decoder.finish() {
                        state.frames.push_back(last);
                    }
                }
            }
        }
    }));
    Ok(ExecutionResponse {
        status: response.status,
        headers: response.headers,
        body,
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}
impl State {
    async fn process(&mut self, frame: Bytes) -> Result<(), ExecutionError> {
        if let Some(capture) = &self.capture {
            for line in frame.split(|b| *b == b'\n') {
                let _ = capture.append_response_chunk(line);
            }
        }
        let event = frame
            .split(|b| *b == b'\n')
            .find_map(|line| line.strip_prefix(b"event:"))
            .map(|s| String::from_utf8_lossy(s).trim().to_owned())
            .unwrap_or_default();
        let has_data = frame
            .split(|b| *b == b'\n')
            .any(|line| line.starts_with(b"data:"));
        if !has_data {
            if matches!(
                event.as_str(),
                "error" | "response.error" | "response.failed"
            ) {
                return Err(failure(
                    StatusCode::BAD_GATEWAY,
                    "upstream error event ended without data",
                ));
            }
            if frame
                .trim_ascii()
                .first()
                .is_some_and(|b| matches!(b, b'{' | b'['))
            {
                return Err(failure(
                    StatusCode::BAD_GATEWAY,
                    String::from_utf8_lossy(&frame).into_owned(),
                ));
            }
            return Ok(());
        }
        let payload = openai::event_data(&frame);
        let payload = payload.trim_ascii();
        let done = payload == b"[DONE]";
        if done
            && matches!(
                event.as_str(),
                "error" | "response.error" | "response.failed"
            )
        {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "upstream error event ended before [DONE]",
            ));
        }
        if !done {
            let value: Value = serde_json::from_slice(payload).map_err(|_| {
                failure(
                    StatusCode::BAD_GATEWAY,
                    "upstream stream ended with incomplete SSE data frame",
                )
            })?;
            if value.get("error").is_some_and(|e| !e.is_null())
                || value
                    .pointer("/response/error")
                    .is_some_and(|e| !e.is_null())
                || value.get("code").is_some() && value.get("message").is_some()
                || matches!(
                    event.as_str(),
                    "error" | "response.error" | "response.failed"
                )
                || matches!(
                    value["type"].as_str(),
                    Some("error" | "response.failed" | "response.error")
                )
            {
                let status = [
                    "/status",
                    "/status_code",
                    "/error/status",
                    "/error/status_code",
                    "/response/error/status",
                    "/response/error/status_code",
                ]
                .iter()
                .filter_map(|path| value.pointer(path))
                .filter_map(|v| {
                    v.as_u64()
                        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                })
                .filter_map(|n| u16::try_from(n).ok())
                .filter_map(|n| StatusCode::from_u16(n).ok())
                .find(|s| s.is_client_error() || s.is_server_error())
                .unwrap_or(StatusCode::BAD_GATEWAY);
                let mut error = upstream_error(
                    status,
                    self.headers.clone(),
                    Bytes::copy_from_slice(payload),
                    SystemTime::now(),
                );
                error.accepted = true;
                error.request_scoped = matches!(status.as_u16(), 400 | 422);
                error.replay = crate::core::ReplayDisposition::StructuredRejection;
                if let Some(observation) = &self.prepared.observation {
                    observation.mark_terminal();
                }
                return Err(error);
            }
            if array_finish(&value) {
                self.seen_finish = true;
            }
            let native = self.seed.native_format.as_ref();
            let detail = if self.seed.media && self.prepared.operation.as_ref() == "images" {
                crate::usage::parse_openai_image(
                    &value,
                    &serde_json::from_slice(&self.prepared.request.body).unwrap_or(Value::Null),
                )
            } else if native == "openai-response" {
                crate::usage::parse_codex(&value)
            } else {
                crate::usage::parse_openai(&value)
            };
            if let Some(o) = &self.prepared.observation {
                if let Some(detail) = detail {
                    o.replace_primary_detail(detail);
                }
            }
            if native == "openai-response"
                && matches!(
                    value["type"].as_str(),
                    Some("response.completed" | "response.incomplete")
                )
                || self.seed.media
                    && matches!(
                        value["type"].as_str(),
                        Some("image_generation.completed" | "image_edit.completed")
                    )
            {
                self.terminal = true;
            }
        }
        let frame = if self.seed.media {
            frame
        } else {
            hooks::response_before(&self.seed, &self.prepared, frame, self.cancel.clone()).await
        };
        let native_response = if self.seed.native_format.as_ref() == "openai-response" {
            self.seed.native_format != self.seed.response_format
                && codex::Pair::from_format(&self.seed.response_format, codex::CODEX).is_some()
        } else {
            openai::Pair::from_format(&self.seed.response_format, "openai").is_some()
        };
        let native_frames = if self.seed.native_format.as_ref() == "openai-response" && !done {
            let value = serde_json::from_slice(&openai::event_data(&frame))
                .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
            self.native_patch
                .transform(value)?
                .into_iter()
                .map(|value| {
                    Bytes::from(format!(
                        "event: {}\ndata: {value}\n\n",
                        value["type"].as_str().unwrap_or("message")
                    ))
                })
                .collect::<Vec<_>>()
        } else {
            vec![frame]
        };
        let mut chunks = Vec::new();
        for frame in native_frames {
            let next = if self.seed.media
                || self.seed.native_format == self.seed.response_format
                    && self.seed.native_format.as_ref() != "openai"
            {
                vec![frame]
            } else if self.seed.native_format.as_ref() == "openai-response"
                && self.seed.response_format.as_ref() == "interactions"
            {
                codex::openai_responses::translate_interactions_response(
                    &self.seed.model,
                    frame,
                    &mut self.interactions_responses,
                )
            } else if self.seed.native_format.as_ref() == "openai-response" {
                if let Some(pair) =
                    codex::Pair::from_format(&self.seed.response_format, codex::CODEX)
                {
                    codex::translate_response(
                        pair,
                        &self.seed.model,
                        self.prepared.original_payload.clone(),
                        self.prepared.translated_payload.clone(),
                        frame,
                        &mut self.codex,
                    )
                } else {
                    vec![frame]
                }
            } else {
                openai::translate_response(
                    &self.seed.response_format,
                    &self.seed.model,
                    self.prepared.original_payload.clone(),
                    self.prepared.translated_payload.clone(),
                    frame,
                    &mut self.translation,
                    &self.seed.context,
                    None,
                )?
            };
            chunks.extend(next);
        }
        for chunk in chunks {
            let chunk = if self.seed.media {
                chunk
            } else {
                hooks::response_after(
                    &self.seed,
                    &self.prepared,
                    chunk,
                    native_response,
                    self.cancel.clone(),
                )
                .await
            };
            self.out.push_back(Ok(chunk));
        }
        if done {
            self.terminal = true;
            self.done = true;
        }
        if self.terminal {
            if let Some(o) = &self.prepared.observation {
                o.mark_terminal();
            }
        }
        Ok(())
    }
}
fn array_finish(value: &Value) -> bool {
    value["choices"].as_array().is_some_and(|a| {
        a.iter()
            .any(|c| c["finish_reason"].as_str().is_some_and(|s| !s.is_empty()))
    })
}
