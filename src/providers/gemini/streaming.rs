use std::{collections::VecDeque, sync::Arc};

use axum::body::{Body, BodyDataStream};
use bytes::{Bytes, BytesMut};
use futures_util::{StreamExt, stream};
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::{
    core::{ExecutionObservation, PreparedExecution, RequestContext},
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
    pending: BytesMut,
    output: VecDeque<Bytes>,
    translator: Translator,
    prepared: PreparedExecution,
    context: Arc<RequestContext>,
    cancel: CancellationToken,
    provider: Arc<str>,
    terminal: bool,
    eof: bool,
    detail: Value,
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
    let state = State {
        input: input.into_data_stream(),
        pending: BytesMut::new(),
        output: VecDeque::new(),
        translator,
        prepared,
        context,
        cancel,
        provider,
        terminal: false,
        eof: false,
        detail: Value::Object(Default::default()),
    };
    Body::from_stream(stream::unfold(state, |mut state| async move {
        loop {
            if let Some(bytes) = state.output.pop_front() {
                return Some((Ok::<_, std::io::Error>(bytes), state));
            }
            if state.eof {
                return None;
            }
            if let Some(newline) = state.pending.iter().position(|b| *b == b'\n') {
                let mut line = state.pending.split_to(newline + 1).freeze();
                line.truncate(line.len() - 1);
                if line.ends_with(b"\r") {
                    line.truncate(line.len() - 1);
                }
                if let Err(error) = state.translate(line).await {
                    state.eof = true;
                    return Some((Err(std::io::Error::other(error)), state));
                }
                continue;
            }
            let item = tokio::select! {
                biased;
                _ = state.cancel.cancelled() => { state.eof = true; return None; }
                item = state.input.next() => item,
            };
            match item {
                Some(Ok(bytes)) => {
                    if state.pending.len().saturating_add(bytes.len()) > MAX_FRAME {
                        state.eof = true;
                        return Some((
                            Err(std::io::Error::other(
                                "Gemini stream frame exceeds scanner limit",
                            )),
                            state,
                        ));
                    }
                    state.pending.extend_from_slice(&bytes);
                }
                Some(Err(error)) => {
                    state.eof = true;
                    return Some((Err(std::io::Error::other(error)), state));
                }
                None => {
                    if !state.pending.is_empty() {
                        let line = state.pending.split().freeze();
                        if let Err(error) = state.translate(line).await {
                            state.eof = true;
                            return Some((Err(std::io::Error::other(error)), state));
                        }
                    }
                    state.eof = true;
                    if state.terminal {
                        if let Err(error) = state.finish().await {
                            return Some((Err(std::io::Error::other(error)), state));
                        }
                    }
                    if !state.terminal {
                        return Some((
                            Err(std::io::Error::other(
                                "upstream stream closed before terminal response",
                            )),
                            state,
                        ));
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
    async fn translate(&mut self, line: Bytes) -> Result<(), crate::core::ExecutionError> {
        let raw = line.trim_ascii();
        if raw.is_empty()
            || raw.starts_with(b":")
            || raw.starts_with(b"event:")
            || raw.starts_with(b"id:")
            || raw.starts_with(b"retry:")
        {
            return Ok(());
        }
        let payload = gemini::event_data(raw);
        if payload.is_empty() || payload == b"[DONE]" {
            return Ok(());
        }
        let value: Value = serde_json::from_slice(payload).map_err(|e| {
            super::failure(
                http::StatusCode::BAD_GATEWAY,
                format!("invalid upstream stream event: {e}"),
            )
        })?;
        let frames = if let Value::Array(items) = value {
            items
        } else {
            vec![value]
        };
        for value in frames {
            let terminal = terminal(&value, self.prepared.target_format.as_ref());
            observe(
                self.prepared.observation.as_ref(),
                if self.prepared.target_format.as_ref() == "interactions" {
                    "interactions"
                } else {
                    &self.provider
                },
                &value,
                &mut self.detail,
            );
            let frame = Bytes::from(serde_json::to_vec(&value).expect("JSON value serializes"));
            let frame =
                super::hooks::before(&self.prepared, &self.context, frame, &self.cancel).await;
            let args = (
                &*self.prepared.source_format,
                &*self.prepared.upstream_model,
            );
            let native = match &self.translator {
                Translator::Gemini(_) => gemini::Pair::from_format(args.0, "gemini").is_some(),
                Translator::Interactions(_) => {
                    interactions::Pair::from_format(args.0, "interactions").is_some()
                }
                Translator::Antigravity(_) => {
                    antigravity::Pair::from_format(args.0, "antigravity").is_some()
                }
            };
            let output = if !native {
                Ok(vec![
                    super::hooks::fallback(
                        &self.prepared,
                        &self.context,
                        frame.clone(),
                        &self.cancel,
                    )
                    .await
                    .unwrap_or(frame),
                ])
            } else {
                match &mut self.translator {
                    Translator::Gemini(state) => gemini::translate_response(
                        args.0,
                        args.1,
                        self.prepared.original_payload.clone(),
                        self.prepared.translated_payload.clone(),
                        frame,
                        state,
                        &self.context,
                        None,
                    ),
                    Translator::Interactions(state) => interactions::translate_response(
                        args.0,
                        args.1,
                        self.prepared.original_payload.clone(),
                        self.prepared.translated_payload.clone(),
                        frame,
                        state,
                        &self.context,
                        None,
                    ),
                    Translator::Antigravity(state) => antigravity::translate_response(
                        args.0,
                        args.1,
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
            .is_some_and(|s| matches!(s, "completed" | "failed" | "cancelled"));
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

pub(crate) fn observe(
    observation: Option<&ExecutionObservation>,
    provider: &str,
    value: &Value,
    detail: &mut Value,
) {
    let Some(observation) = observation else {
        return;
    };
    if let Some(Value::Object(update)) = crate::usage::parse_provider(provider, value) {
        if let Some(current) = detail.as_object_mut() {
            current.extend(update);
        }
        observation.replace_primary_detail(detail.clone());
    }
}
