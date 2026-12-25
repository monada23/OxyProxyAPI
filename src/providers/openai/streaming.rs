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
    require_primary_finish: bool,
    capture: Option<crate::logging::AttemptCapture>,
    native_patch: crate::providers::meta::patch::Bridge,
    usage: UsageBuffer,
    response_model_final: bool,
    headers: HeaderMap,
}
pub(crate) fn response(
    prepared: PreparedExecution,
    seed: Arc<PreparedState>,
    response: crate::transport::TransportResponse,
    cancel: CancellationToken,
    capture: Option<crate::logging::AttemptCapture>,
) -> Result<ExecutionResponse, ExecutionError> {
    response_with_policy(prepared, seed, response, cancel, capture, false, None)
}
pub(super) fn response_with_policy(
    prepared: PreparedExecution,
    seed: Arc<PreparedState>,
    response: crate::transport::TransportResponse,
    cancel: CancellationToken,
    capture: Option<crate::logging::AttemptCapture>,
    require_primary_finish: bool,
    image_request: Option<Value>,
) -> Result<ExecutionResponse, ExecutionError> {
    if seed.media && prepared.operation.as_ref() == "images" {
        return image_response(prepared, response, cancel, capture, image_request);
    }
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
    let mut translation =
        openai::ResponseState::new(&seed.model, prepared.original_payload.clone());
    if !require_primary_finish
        && !seed.media
        && seed.context.source_format.as_ref() == "claude"
        && seed.response_format.as_ref() == "claude"
        && seed.native_format.as_ref() == "openai"
    {
        translation = translation.with_claude_input_tokens();
    }
    let state = State {
        body: response.body.into_data_stream(),
        decoder: Default::default(),
        frames: VecDeque::new(),
        out: VecDeque::new(),
        translation,
        codex: codex::StreamState::default(),
        interactions_responses: Default::default(),
        prepared,
        seed,
        cancel,
        eof: false,
        done: false,
        terminal: false,
        seen_finish: false,
        require_primary_finish,
        capture,
        native_patch,
        headers: response.headers.clone(),
        usage: UsageBuffer::default(),
        response_model_final: false,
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
                match state.process(frame, false).await {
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
                        && (state.seen_finish
                            || !state.require_primary_finish
                                && !matches!(
                                    source,
                                    "claude" | "openai-response" | "openai-responses"
                                ))
                    {
                        if let Err(e) = state
                            .process(Bytes::from_static(b"data: [DONE]\n\n"), true)
                            .await
                        {
                            state.done = true;
                            return Some((Err(io::Error::other(e)), state));
                        }
                    } else {
                        if state.require_primary_finish {
                            let mut error = failure(
                                StatusCode::BAD_GATEWAY,
                                "upstream stream closed before [DONE]",
                            );
                            error.accepted = true;
                            error.stream_truncated = true;
                            if let Some(observation) = &state.prepared.observation {
                                observation.mark_failed();
                            }
                            state.done = true;
                            return Some((Err(io::Error::other(error)), state));
                        }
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
    async fn process(&mut self, frame: Bytes, synthetic: bool) -> Result<(), ExecutionError> {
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
        if let Some(observation) = &self.prepared.observation {
            if !payload.is_empty() && !synthetic {
                observation.observe_first_byte();
            }
            if done && !synthetic {
                observation.observe_token_event();
            }
        }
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
            if let Some(observation) = &self.prepared.observation {
                if !self.response_model_final {
                    self.response_model_final = observe_response_model(observation, &value);
                }
                if chat_token_event(&value) {
                    observation.observe_token_event();
                }
            }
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
            let finished = if self.require_primary_finish {
                value
                    .pointer("/choices/0/finish_reason")
                    .and_then(Value::as_str)
                    .is_some_and(|reason| !reason.trim().is_empty())
            } else {
                array_finish(&value)
            };
            if finished {
                self.seen_finish = true;
            }
            let native = self.seed.native_format.as_ref();
            if let Some(observation) = &self.prepared.observation {
                if native == "openai-response" {
                    if let Some(detail) = crate::usage::parse_codex(&value) {
                        observation.replace_primary_detail(detail);
                    }
                } else {
                    self.usage.observe(&value, None, observation);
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

pub(super) fn observe_response_model(observation: &ExecutionObservation, value: &Value) -> bool {
    let event = value["event_type"]
        .as_str()
        .filter(|s| !s.is_empty())
        .or_else(|| value["type"].as_str())
        .unwrap_or("");
    let interaction_terminal = matches!(
        event,
        "interaction.completed"
            | "interaction.done"
            | "interaction.failed"
            | "interaction.cancelled"
    ) || matches!(
        value["interaction"]["status"].as_str(),
        Some("completed" | "incomplete" | "failed" | "cancelled")
    );
    for (path, terminal) in [
        (
            "/response/model",
            matches!(
                value["type"].as_str(),
                Some("response.completed" | "response.done" | "response.incomplete")
            ),
        ),
        ("/interaction/model", interaction_terminal),
        (
            "/modelVersion",
            value
                .pointer("/candidates/0/finishReason")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty()),
        ),
        (
            "/response/modelVersion",
            value
                .pointer("/response/candidates/0/finishReason")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty()),
        ),
        ("/message/model", false),
        (
            "/model",
            value["object"] == "chat.completion"
                || value
                    .pointer("/choices/0/finish_reason")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
                || matches!(value["status"].as_str(), Some("completed" | "incomplete")),
        ),
    ] {
        if let Some(model) = value.pointer(path).and_then(Value::as_str) {
            let model = model.trim();
            if model.len() <= 128 {
                observation.observe_response_model(model);
                return terminal;
            }
        }
    }
    interaction_terminal || event == "message_stop"
}

pub(crate) fn chat_token_event(value: &Value) -> bool {
    if value.get("error").is_some() {
        return true;
    }
    value["choices"].as_array().is_some_and(|choices| {
        choices.iter().any(|choice| {
            for (node, streaming) in [(&choice["delta"], true), (&choice["message"], false)] {
                for key in ["content", "reasoning_content", "refusal", "reasoning"] {
                    if (streaming || key != "reasoning")
                        && node[key].as_str().is_some_and(|s| !s.is_empty())
                    {
                        return true;
                    }
                }
                if node["tool_calls"].as_array().is_some_and(|calls| {
                    calls.iter().any(|call| {
                        ["/function/arguments", "/function/name", "/custom/input"]
                            .iter()
                            .any(|path| {
                                (streaming || *path != "/custom/input")
                                    && call
                                        .pointer(path)
                                        .and_then(Value::as_str)
                                        .is_some_and(|s| !s.is_empty())
                            })
                    })
                }) {
                    return true;
                }
            }
            choice["finish_reason"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
        })
    })
}

const TOKEN_SNAPSHOT: &[&str] = &[
    "input_tokens",
    "output_tokens",
    "reasoning_tokens",
    "cached_tokens",
    "cache_read_tokens",
    "cache_creation_tokens",
    "total_tokens",
    "token_breakdown",
];

#[derive(Default)]
struct UsageBuffer {
    detail: serde_json::Map<String, Value>,
    images: u64,
    explicit_image_count: bool,
}

impl UsageBuffer {
    fn observe(
        &mut self,
        value: &Value,
        request: Option<&Value>,
        observation: &ExecutionObservation,
    ) {
        let mut changed = false;
        if let Some(Value::Object(update)) = crate::usage::parse_openai(value) {
            changed = true;
            let token_frame = [
                "/total_tokens",
                "/prompt_tokens",
                "/input_tokens",
                "/completion_tokens",
                "/output_tokens",
                "/prompt_tokens_details/cached_tokens",
                "/input_tokens_details/cached_tokens",
                "/prompt_tokens_details/cache_write_tokens",
                "/prompt_tokens_details/cache_creation_tokens",
                "/input_tokens_details/cache_write_tokens",
                "/input_tokens_details/cache_creation_tokens",
                "/completion_tokens_details/reasoning_tokens",
                "/output_tokens_details/reasoning_tokens",
                "/reasoning_tokens",
            ]
            .iter()
            .any(|path| value["usage"].pointer(path).is_some());
            let observe_tier = !self
                .detail
                .get("response_service_tier")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
                || value.get("usage").is_some();
            let previous_write = self
                .detail
                .get("cache_creation_tokens")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            let next_write = update
                .get("cache_creation_tokens")
                .and_then(Value::as_i64)
                .unwrap_or(if token_frame { 0 } else { previous_write });
            self.explicit_image_count |= update.contains_key("image_count");
            // A token frame replaces the token snapshot; metadata frames only merge structured fields.
            if token_frame {
                if !update.contains_key("cache_details") && next_write != previous_write {
                    self.detail.remove("cache_details");
                }
                for key in TOKEN_SNAPSHOT {
                    self.detail.remove(*key);
                }
            }
            for (key, mut next) in update {
                if !observe_tier
                    && matches!(
                        key.as_str(),
                        "response_service_tier" | "upstream_service_tier"
                    )
                {
                    continue;
                }
                if let Some(previous) = self.detail.get(&key) {
                    match key.as_str() {
                        "cost_details" | "tool_usage_details" => {
                            if let (Some(next), Some(previous)) =
                                (next.as_object_mut(), previous.as_object())
                            {
                                for (field, old) in previous {
                                    if key == "tool_usage_details" && field == "extra" {
                                        if let (Some(extra), Some(old)) = (
                                            next.get_mut(field).and_then(Value::as_object_mut),
                                            old.as_object(),
                                        ) {
                                            for (name, count) in old {
                                                if !extra.contains_key(name)
                                                    || extra[name].as_i64() == Some(0)
                                                        && count.as_i64().is_some_and(|n| n > 0)
                                                {
                                                    extra.insert(name.clone(), count.clone());
                                                }
                                            }
                                            continue;
                                        }
                                    }
                                    if !next.contains_key(field)
                                        || key == "tool_usage_details"
                                            && next[field].as_i64() == Some(0)
                                            && old.as_i64().is_some_and(|n| n > 0)
                                    {
                                        next.insert(field.clone(), old.clone());
                                    }
                                }
                            }
                        }
                        "response_service_tier"
                        | "upstream_service_tier"
                        | "speed"
                        | "inference_geo" => {
                            if next.as_str().is_none_or(|s| s.trim().is_empty()) {
                                continue;
                            }
                        }
                        "cache_details"
                            if next_write == 0
                                && previous_write > 0
                                && !next.as_object().is_some_and(|fields| {
                                    fields.iter().any(|(key, value)| {
                                        key.starts_with("ephemeral_")
                                            && value.as_i64().is_some_and(|n| n > 0)
                                    }) || next.get("by_ttl").and_then(Value::as_object).is_some_and(
                                        |fields| {
                                            fields
                                                .values()
                                                .any(|value| value.as_i64().is_some_and(|n| n > 0))
                                        },
                                    )
                                }) =>
                        {
                            continue;
                        }
                        "iterations" if next.as_array().is_some_and(Vec::is_empty) => continue,
                        key if !TOKEN_SNAPSHOT.contains(&key)
                            && !matches!(key, "cost" | "cost_in_usd_ticks")
                            && next.as_i64() == Some(0)
                            && previous.as_i64().is_some_and(|n| n > 0) =>
                        {
                            continue;
                        }
                        _ => {}
                    }
                }
                self.detail.insert(key, next);
            }
        }
        if matches!(
            value["type"].as_str(),
            Some("image_generation.completed" | "image_edit.completed")
        ) {
            changed = true;
            self.images += 1;
            let mut details = serde_json::Map::new();
            for key in [
                "size",
                "quality",
                "background",
                "output_format",
                "mime_type",
            ] {
                if let Some(text) = value[key].as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    details.insert(key.into(), Value::String(text.into()));
                }
            }
            if !details.is_empty() {
                self.detail
                    .insert("image_details".into(), Value::Object(details));
            }
            if !self.detail.contains_key("requested_image_details") {
                if let Some(details) = request.and_then(crate::usage::parse_request_image_details) {
                    self.detail
                        .insert("requested_image_details".into(), details);
                }
            }
        }
        if self.images > 0
            && (!self.explicit_image_count || !self.detail.contains_key("image_count"))
        {
            self.detail
                .insert("image_count".into(), Value::from(self.images));
        }
        if changed && !self.detail.is_empty() {
            observation.replace_primary_detail(Value::Object(self.detail.clone()));
        }
    }
}

#[derive(Default)]
struct ImageObserver {
    line: Vec<u8>,
    data: Vec<u8>,
    lines: usize,
    line_overflow: bool,
    event_overflow: bool,
    response_model_final: bool,
    usage: UsageBuffer,
}

impl ImageObserver {
    // CPA bounds accounting observation at 256 MiB, never the opaque delivery path.
    const LIMIT: usize = 256 << 20;

    fn feed(&mut self, mut chunk: &[u8], request: &Value, observation: &ExecutionObservation) {
        while !chunk.is_empty() {
            let newline = chunk.iter().position(|b| *b == b'\n');
            let len = newline.unwrap_or(chunk.len());
            if !self.line_overflow {
                if self.line.len().saturating_add(len) > Self::LIMIT {
                    self.line.clear();
                    self.data.clear();
                    self.event_overflow = true;
                    self.line_overflow = true;
                } else {
                    self.line.extend_from_slice(&chunk[..len]);
                }
            }
            let Some(newline) = newline else { break };
            chunk = &chunk[newline + 1..];
            if !self.line_overflow {
                let mut line = std::mem::take(&mut self.line);
                self.line(&line, request, observation);
                line.clear();
                self.line = line;
            }
            self.line_overflow = false;
        }
    }

    fn line(&mut self, line: &[u8], request: &Value, observation: &ExecutionObservation) {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if line.is_empty() {
            self.flush(request, observation);
        } else if !self.event_overflow {
            if let Some(payload) = line.strip_prefix(b"data:") {
                let payload = payload.strip_prefix(b" ").unwrap_or(payload);
                if self
                    .data
                    .len()
                    .saturating_add(payload.len())
                    .saturating_add((self.lines + 1) * 32)
                    > Self::LIMIT
                    || self.lines >= 2048
                {
                    self.data.clear();
                    self.event_overflow = true;
                } else {
                    if self.lines > 0 {
                        self.data.push(b'\n');
                    }
                    self.data.extend_from_slice(payload);
                    self.lines += 1;
                }
            }
        }
    }

    fn flush(&mut self, request: &Value, observation: &ExecutionObservation) {
        if !self.event_overflow {
            if let Ok(value) = serde_json::from_slice::<Value>(&self.data) {
                if !self.response_model_final {
                    self.response_model_final = observe_response_model(observation, &value);
                }
                self.usage.observe(&value, Some(request), observation);
            }
        }
        self.data.clear();
        self.lines = 0;
        self.event_overflow = false;
    }

    fn finish(&mut self, request: &Value, observation: &ExecutionObservation) {
        if !self.line_overflow && !self.line.is_empty() {
            let line = std::mem::take(&mut self.line);
            self.line(&line, request, observation);
        }
        self.flush(request, observation);
    }
}

struct ImageStream {
    input: axum::body::BodyDataStream,
    prepared: PreparedExecution,
    observer: ImageObserver,
    request: Value,
    requested: u64,
    cancel: CancellationToken,
    capture: Option<crate::logging::AttemptCapture>,
    done: bool,
}

impl Drop for ImageStream {
    fn drop(&mut self) {
        if let Some(observation) = &self.prepared.observation {
            self.observer.finish(&self.request, observation);
            if self
                .observer
                .usage
                .detail
                .get("image_count")
                .and_then(Value::as_u64)
                .is_some_and(|count| count >= self.requested)
            {
                observation.mark_terminal();
            }
        }
    }
}

fn image_response(
    prepared: PreparedExecution,
    response: crate::transport::TransportResponse,
    cancel: CancellationToken,
    capture: Option<crate::logging::AttemptCapture>,
    request: Option<Value>,
) -> Result<ExecutionResponse, ExecutionError> {
    let request = request
        .unwrap_or_else(|| serde_json::from_slice(&prepared.request.body).unwrap_or(Value::Null));
    let requested = request["n"].as_u64().filter(|n| *n > 0).unwrap_or(1);
    let state = ImageStream {
        input: response.body.into_data_stream(),
        prepared,
        observer: ImageObserver::default(),
        request,
        requested,
        cancel,
        capture,
        done: false,
    };
    let body = Body::from_stream(stream::unfold(state, |mut state| async move {
        if state.done {
            return None;
        }
        let chunk = tokio::select! {biased; _ = state.cancel.cancelled() => return None, chunk = state.input.next() => chunk};
        match chunk {
            Some(Ok(bytes)) => {
                if let Some(capture) = &state.capture {
                    let _ = capture.append_response_chunk(&bytes);
                }
                if let Some(observation) = &state.prepared.observation {
                    if !bytes.is_empty() {
                        observation.observe_first_byte();
                    }
                    state.observer.feed(&bytes, &state.request, observation);
                    if state
                        .observer
                        .usage
                        .detail
                        .get("image_count")
                        .and_then(Value::as_u64)
                        .is_some_and(|count| count >= state.requested)
                    {
                        observation.mark_terminal();
                    }
                }
                Some((Ok(bytes), state))
            }
            Some(Err(error)) => {
                if let Some(observation) = &state.prepared.observation {
                    state.observer.finish(&state.request, observation);
                    observation.mark_failed();
                }
                state.done = true;
                Some((Err(io::Error::other(error)), state))
            }
            None => {
                if let Some(observation) = &state.prepared.observation {
                    observation.mark_terminal();
                }
                None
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
