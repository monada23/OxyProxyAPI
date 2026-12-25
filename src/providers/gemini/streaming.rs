use std::{collections::VecDeque, sync::Arc};

use axum::body::{Body, BodyDataStream};
use bytes::{Bytes, BytesMut};
use futures_util::{StreamExt, stream};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::{
    core::{PreparedExecution, RequestContext},
    translate::{antigravity, gemini, interactions},
};

const MAX_FRAME: usize = 256 * 1024 * 1024;

enum Translator {
    Gemini(gemini::ResponseState),
    Interactions(interactions::ResponseState),
    Antigravity(antigravity::ResponseState),
}

struct State {
    input: BodyDataStream,
    decoder: crate::http::public::sse::SseDecoder,
    buffered: usize,
    pending: BytesMut,
    output: VecDeque<Bytes>,
    translator: Translator,
    prepared: PreparedExecution,
    context: Arc<RequestContext>,
    cancel: CancellationToken,
    provider: Arc<str>,
    terminal: bool,
    eof: bool,
    usage: super::usage::StreamUsage,
    guard: Option<super::semantics::StreamGuard>,
    failure: Option<crate::core::ExecutionError>,
    continuation: Option<super::continuation::Tracker>,
}

pub(crate) fn body(
    input: Body,
    prepared: PreparedExecution,
    context: Arc<RequestContext>,
    provider: Arc<str>,
    cancel: CancellationToken,
) -> Body {
    let source = prepared.source_format.as_ref();
    let model = prepared.upstream_model.as_ref();
    let translator = match prepared.target_format.as_ref() {
        "interactions" => Translator::Interactions(interactions::ResponseState::new(source, model)),
        "antigravity" => Translator::Antigravity(antigravity::ResponseState::new(source, model)),
        _ => Translator::Gemini(gemini::ResponseState::new(source, model)),
    };
    let usage = super::usage::StreamUsage::new(&prepared.translated_payload);
    let guard = (prepared.target_format.as_ref() != "interactions")
        .then(|| super::semantics::StreamGuard::new(&prepared.source_format, false));
    let continuation = super::continuation::Tracker::from_prepared(prepared.state.as_ref());
    let state = State {
        input: input.into_data_stream(),
        decoder: crate::http::public::sse::SseDecoder::default(),
        pending: BytesMut::new(),
        buffered: 0,
        output: VecDeque::new(),
        translator,
        prepared,
        context,
        cancel,
        provider,
        terminal: false,
        eof: false,
        usage,
        guard,
        failure: None,
        continuation,
    };
    Body::from_stream(stream::unfold(state, |mut state| async move {
        loop {
            if let Some(bytes) = state.output.pop_front() {
                return Some((Ok::<_, std::io::Error>(bytes), state));
            }
            if let Some(error) = state.failure.take() {
                if let Some(observation) = &state.prepared.observation {
                    observation.record_failure(Arc::new(error.clone()));
                }
                return Some((Err(std::io::Error::other(error)), state));
            }
            if state.eof {
                return None;
            }
            if state.cancel.is_cancelled() {
                return None;
            }
            let frame = if state.prepared.target_format.as_ref() == "interactions" {
                state.decoder.next_frame()
            } else {
                state
                    .pending
                    .iter()
                    .position(|b| *b == b'\n')
                    .map(|end| state.pending.split_to(end + 1).freeze())
            };
            if let Some(frame) = frame {
                state.buffered = state.buffered.saturating_sub(frame.len());
                if frame.len() > MAX_FRAME {
                    state.eof = true;
                    return Some((
                        Err(std::io::Error::other(
                            "Gemini stream frame exceeds scanner limit",
                        )),
                        state,
                    ));
                }
                if let Err(error) = state.translate(frame).await {
                    state.eof = true;
                    state.failure = Some(error);
                }
                continue;
            }
            if state.buffered > MAX_FRAME {
                state.eof = true;
                return Some((
                    Err(std::io::Error::other(
                        "Gemini stream frame exceeds scanner limit",
                    )),
                    state,
                ));
            }
            let item = tokio::select! {
                biased;
                _ = state.cancel.cancelled() => return None,
                item = state.input.next() => item,
            };
            match item {
                Some(Ok(bytes)) => {
                    state.buffered = state.buffered.saturating_add(bytes.len());
                    if state.prepared.target_format.as_ref() == "interactions" {
                        state.decoder.push(&bytes);
                    } else {
                        state.pending.extend_from_slice(&bytes);
                    }
                }
                Some(Err(error)) => {
                    state.eof = true;
                    return Some((Err(std::io::Error::other(error)), state));
                }
                None => {
                    let frame = if state.prepared.target_format.as_ref() == "interactions" {
                        state.decoder.finish()
                    } else {
                        (!state.pending.is_empty()).then(|| state.pending.split().freeze())
                    };
                    if let Some(frame) = frame {
                        state.buffered = 0;
                        if let Err(error) = state.translate(frame).await {
                            state.failure = Some(error);
                        }
                    }
                    state.eof = true;
                    if state.failure.is_some() {
                        continue;
                    }
                    if let Err(error) = state.finalize_guard().await {
                        state.failure = Some(error);
                        continue;
                    }
                    if state.prepared.target_format.as_ref() != "interactions" {
                        let requires_terminal_response =
                            matches!(state.prepared.source_format.as_ref(), "claude" | "openai");
                        if !state.terminal && requires_terminal_response {
                            let mut error = super::failure(
                                http::StatusCode::BAD_GATEWAY,
                                "upstream stream closed before finishReason",
                            );
                            error.stream_truncated = true;
                            state.failure = Some(error);
                            continue;
                        }
                        if let Err(error) = state.finish().await {
                            state.failure = Some(error);
                            continue;
                        }
                        state.terminal = true;
                        if let Some(observation) = &state.prepared.observation {
                            observation.mark_terminal();
                        }
                    }
                    if let Some(bytes) = state.output.pop_front() {
                        return Some((Ok(bytes), state));
                    }
                    return None;
                }
            }
        }
    }))
}

impl State {
    async fn finish(&mut self) -> Result<(), crate::core::ExecutionError> {
        if self.prepared.source_format.as_ref() == "interactions"
            && self.prepared.target_format.as_ref() == "interactions"
        {
            return Ok(());
        }
        let frame = super::hooks::before(
            &self.prepared,
            &self.context,
            Bytes::from_static(b"[DONE]"),
            &self.cancel,
        )
        .await;
        let source = &self.prepared.source_format;
        let model = &self.prepared.upstream_model;
        let native = match &self.translator {
            Translator::Gemini(_) => gemini::Pair::from_format(source, "gemini").is_some(),
            Translator::Interactions(_) => {
                interactions::Pair::from_format(source, "interactions").is_some()
            }
            Translator::Antigravity(_) => {
                antigravity::Pair::from_format(source, "antigravity").is_some()
            }
        };
        let output = if !native {
            Ok(vec![
                super::hooks::fallback(&self.prepared, &self.context, frame.clone(), &self.cancel)
                    .await
                    .unwrap_or(frame),
            ])
        } else {
            match &mut self.translator {
                Translator::Gemini(state) => gemini::translate_response(
                    source,
                    model,
                    self.prepared.original_payload.clone(),
                    self.prepared.translated_payload.clone(),
                    frame,
                    state,
                    &self.context,
                    None,
                ),
                Translator::Interactions(state) => interactions::translate_response(
                    source,
                    model,
                    self.prepared.original_payload.clone(),
                    self.prepared.translated_payload.clone(),
                    frame,
                    state,
                    &self.context,
                    None,
                ),
                Translator::Antigravity(state) => antigravity::translate_response(
                    source,
                    model,
                    self.prepared.original_payload.clone(),
                    self.prepared.translated_payload.clone(),
                    frame,
                    state,
                    &self.context,
                    None,
                ),
            }
        }?;
        for bytes in output {
            let bytes =
                super::hooks::after(&self.prepared, &self.context, bytes, &self.cancel).await;
            if bytes.starts_with(b"event:") || bytes.starts_with(b"data:") {
                self.output.push_back(bytes);
            } else {
                self.output.push_back(Bytes::from(format!(
                    "data: {}\n\n",
                    String::from_utf8_lossy(&bytes)
                )));
            }
        }
        Ok(())
    }
    fn guard_action(
        &mut self,
        action: super::semantics::Action,
    ) -> Result<(), crate::core::ExecutionError> {
        use super::semantics::Action;
        if matches!(action, Action::Fail | Action::EmitErrorThenFail) {
            let guard = self.guard.as_ref().expect("semantic guard");
            if action == Action::EmitErrorThenFail {
                self.output.push_back(guard.error_event());
            }
            return Err(guard.failure());
        }
        Ok(())
    }
    async fn finalize_guard(&mut self) -> Result<(), crate::core::ExecutionError> {
        if let Some(guard) = &mut self.guard {
            let (shells, action) = guard.finalize();
            self.guard_action(action)?;
            for shell in shells {
                self.emit_value(shell).await?;
            }
        }
        Ok(())
    }
    async fn translate(&mut self, frame: Bytes) -> Result<(), crate::core::ExecutionError> {
        let native_interactions = self.prepared.source_format.as_ref() == "interactions"
            && self.prepared.target_format.as_ref() == "interactions";
        let frame = if native_interactions {
            normalize_native_frame(frame)
        } else {
            frame
        };
        let frame = if native_interactions {
            super::hooks::before(&self.prepared, &self.context, frame, &self.cancel).await
        } else {
            frame
        };
        let payload = if self.prepared.target_format.as_ref() == "interactions" {
            let data = crate::http::public::sse::event_data(&frame);
            if data.is_empty() && frame.trim_ascii().starts_with(b"{") {
                frame.trim_ascii().to_vec()
            } else {
                data
            }
        } else {
            let raw = frame.trim_ascii();
            if raw.is_empty()
                || raw.starts_with(b":")
                || raw.starts_with(b"event:")
                || raw.starts_with(b"id:")
                || raw.starts_with(b"retry:")
            {
                return Ok(());
            }
            gemini::event_data(raw).to_vec()
        };
        if native_interactions {
            if !payload.is_empty() && payload != b"[DONE]" {
                if let Ok(value) = serde_json::from_slice::<Value>(&payload) {
                    for value in if let Value::Array(items) = value {
                        items
                    } else {
                        vec![value]
                    } {
                        self.observe(&value);
                        if !self.terminal && terminal(&value, "interactions") {
                            self.terminal = true;
                            if let Some(observation) = &self.prepared.observation {
                                observation.mark_terminal();
                            }
                        }
                    }
                }
            } else if payload == b"[DONE]" {
                self.terminal = true;
            }
            let output =
                super::hooks::after(&self.prepared, &self.context, frame, &self.cancel).await;
            if !output.is_empty() {
                self.output.push_back(output);
            }
            if self.terminal {
                if let Some(observation) = &self.prepared.observation {
                    observation.mark_terminal();
                }
            }
            return Ok(());
        }
        if payload.is_empty() || payload == b"[DONE]" {
            return Ok(());
        }
        let value: Value = serde_json::from_slice(&payload).map_err(|e| {
            super::failure(
                http::StatusCode::BAD_GATEWAY,
                format!("invalid upstream stream event: {e}"),
            )
        })?;
        for value in if let Value::Array(items) = value {
            items
        } else {
            vec![value]
        } {
            self.observe(&value);
            if let Some(guard) = &mut self.guard {
                if let Some(message) = super::semantics::prompt_block(&value) {
                    return Err(super::semantics::error(message));
                }
                let (shells, action) = guard.observe(&value, false);
                self.guard_action(action)?;
                if action == super::semantics::Action::Continue {
                    continue;
                }
                for shell in shells {
                    self.emit_value(shell).await?;
                }
            }
            self.emit_value(value).await?;
        }
        Ok(())
    }
    fn observe(&mut self, value: &Value) {
        if let Some(tracker) = &mut self.continuation {
            tracker.observe(value);
        }
        if let Some(detail) = self.usage.observe(
            if self.prepared.target_format.as_ref() == "interactions" {
                "interactions"
            } else {
                &self.provider
            },
            value,
        ) && let Some(observation) = &self.prepared.observation
        {
            observation.replace_primary_detail(Value::Object(detail.clone()));
        }
    }
    async fn emit_value(&mut self, value: Value) -> Result<(), crate::core::ExecutionError> {
        let terminal = terminal(&value, &self.prepared.target_format);
        let frame = Bytes::from(serde_json::to_vec(&value).expect("JSON value serializes"));
        let frame = super::hooks::before(&self.prepared, &self.context, frame, &self.cancel).await;
        let source = &self.prepared.source_format;
        let model = &self.prepared.upstream_model;
        let native = match &self.translator {
            Translator::Gemini(_) => gemini::Pair::from_format(source, "gemini").is_some(),
            Translator::Interactions(_) => {
                interactions::Pair::from_format(source, "interactions").is_some()
            }
            Translator::Antigravity(_) => {
                antigravity::Pair::from_format(source, "antigravity").is_some()
            }
        };
        let output = if !native {
            Ok(vec![
                super::hooks::fallback(&self.prepared, &self.context, frame.clone(), &self.cancel)
                    .await
                    .unwrap_or(frame),
            ])
        } else {
            match &mut self.translator {
                Translator::Gemini(state) => gemini::translate_response(
                    source,
                    model,
                    self.prepared.original_payload.clone(),
                    self.prepared.translated_payload.clone(),
                    frame,
                    state,
                    &self.context,
                    None,
                ),
                Translator::Interactions(state) => interactions::translate_response(
                    source,
                    model,
                    self.prepared.original_payload.clone(),
                    self.prepared.translated_payload.clone(),
                    frame,
                    state,
                    &self.context,
                    None,
                ),
                Translator::Antigravity(state) => antigravity::translate_response(
                    source,
                    model,
                    self.prepared.original_payload.clone(),
                    self.prepared.translated_payload.clone(),
                    frame,
                    state,
                    &self.context,
                    None,
                ),
            }
        }?;
        for bytes in output {
            let bytes =
                super::hooks::after(&self.prepared, &self.context, bytes, &self.cancel).await;
            if bytes.is_empty() {
                continue;
            }
            if let Some(guard) = &mut self.guard {
                guard.mark_emitted();
            }
            if bytes.starts_with(b"data:") || bytes.starts_with(b"event:") {
                self.output.push_back(bytes);
            } else {
                let mut framed = BytesMut::with_capacity(bytes.len() + 8);
                framed.extend_from_slice(b"data: ");
                framed.extend_from_slice(&bytes);
                framed.extend_from_slice(b"\n\n");
                self.output.push_back(framed.freeze());
            }
        }
        if terminal {
            self.terminal = true;
            if let Some(observation) = &self.prepared.observation {
                observation.mark_terminal();
            }
        }
        Ok(())
    }
}

pub(crate) fn terminal(value: &Value, target: &str) -> bool {
    if target == "interactions" {
        let event = value
            .get("event_type")
            .or_else(|| value.get("type"))
            .and_then(Value::as_str)
            .unwrap_or_default();
        return matches!(
            event,
            "interaction.completed" | "interaction.failed" | "interaction.cancelled"
        ) || value
            .get("status")
            .or_else(|| value.pointer("/interaction/status"))
            .and_then(Value::as_str)
            .is_some_and(|s| {
                matches!(s, "completed" | "requires_action" | "failed" | "cancelled")
            });
    }
    let root = value.get("response").unwrap_or(value);
    root.get("candidates")
        .and_then(Value::as_array)
        .is_some_and(|candidates| {
            candidates.iter().any(|candidate| {
                candidate
                    .get("finishReason")
                    .or_else(|| candidate.get("finish_reason"))
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty() && !s.eq_ignore_ascii_case("CONTINUATION"))
            })
        })
}

fn normalize_native_frame(mut frame: Bytes) -> Bytes {
    while matches!(frame.last(), Some(b'\r' | b'\n')) {
        frame = frame.slice(..frame.len() - 1);
    }
    let mut normalized = BytesMut::with_capacity(frame.len() + 2);
    normalized.extend_from_slice(&frame);
    normalized.extend_from_slice(b"\n\n");
    normalized.freeze()
}
