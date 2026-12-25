use super::*;
use crate::{
    logging::AttemptCapture,
    plugin::TranslationInput,
    providers::meta::patch::{Bridge, normalize_request},
    translate::{codex, openai as translate},
    transport::{ConnectionPool, DispatchStatus, TransportProfile, request_from_prepared},
};
use std::{collections::VecDeque, io};

pub(super) async fn execute(
    transport: &Transport,
    prepared: PreparedExecution,
    seed: Arc<PreparedState>,
    credential: Arc<CredentialSnapshot>,
    cancel: CancellationToken,
) -> Result<ExecutionResponse, ExecutionError> {
    openai::cancelled(&cancel)?;
    let mut original: Value = serde_json::from_slice(&prepared.original_payload)
        .map_err(|e| openai::failure(StatusCode::BAD_REQUEST, e.to_string()))?;
    let names = normalize_request(&mut original, &Value::Null)?;
    let bridge = Bridge::for_request(&names, &prepared.original_payload);
    let capture = seed.context.request_capture.as_ref().and_then(|capture| {
        capture
            .record_api_request(crate::logging::UpstreamRequest {
                url: prepared.request.url.as_str(),
                method: prepared.request.method.as_str(),
                headers: &prepared.request.headers,
                body: &prepared.request.body,
                provider: "kimi",
                auth_id: &credential.id,
                auth_label: &credential.label,
                auth_type: "apikey",
                auth_value: token(&credential),
            })
            .unwrap_or_else(|error| {
                tracing::warn!(%error, "Kimi upstream request capture failed");
                None
            })
    });
    let outbound = request_from_prepared(
        &prepared.request,
        TransportProfile::Standard,
        openai::proxy(&prepared.request, &credential),
        ConnectionPool::for_credential(&credential),
        Vec::new(),
    );
    let response = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(openai::failure(StatusCode::REQUEST_TIMEOUT, "request cancelled")),
        response = transport.send_with_dispatch(outbound) => response.map_err(|error| {
            let mut failure = openai::failure(StatusCode::BAD_GATEWAY, error.to_string());
            failure.accepted = error.dispatch == DispatchStatus::MayHaveDispatched;
            if failure.accepted && let Some(observation) = &prepared.observation {
                observation.mark_accepted();
            }
            failure
        })?,
    };
    prepared.observe_response_headers(&response.headers);
    if let Some(capture) = &capture {
        let _ = capture.response_metadata(response.status.as_u16(), &response.headers);
    }
    if !response.status.is_success() {
        let bytes = openai::collect_body(response.body, &cancel).await?;
        if let Some(capture) = &capture {
            let _ = capture.append_response_chunk(&bytes);
        }
        return Err(ExecutionError {
            body: bytes.clone(),
            headers: response.headers,
            ..openai::failure(
                response.status,
                String::from_utf8_lossy(&bytes).into_owned(),
            )
        });
    }
    if let Some(observation) = &prepared.observation {
        observation.mark_accepted();
    }
    let state = State {
        body: response.body.into_data_stream(),
        decoder: Default::default(),
        frames: VecDeque::new(),
        output: VecDeque::new(),
        prepared,
        seed,
        bridge,
        patch: !names.is_empty(),
        translation: Default::default(),
        capture,
        cancel,
        terminal: false,
        failure: None,
        eof: false,
        done: false,
        closed: false,
        terminal_delivered: false,
    };
    Ok(ExecutionResponse {
        status: response.status,
        headers: response.headers,
        body: Body::from_stream(stream::unfold(state, |mut state| async move {
            loop {
                if state.cancel.is_cancelled() {
                    if !state.terminal_delivered {
                        if let Some(observation) = &state.prepared.observation {
                            observation.mark_failed();
                        }
                        if let Some(capture) = &state.capture {
                            let message = state
                                .failure
                                .as_ref()
                                .map_or("request cancelled", |error| error.message.as_ref());
                            let _ = capture.record_error(message);
                        }
                    }
                    return None;
                }
                if let Some((chunk, terminal)) = state.output.pop_front() {
                    state.terminal_delivered |= terminal;
                    if terminal && let Some(observation) = &state.prepared.observation {
                        observation.mark_terminal();
                    }
                    return Some((chunk, state));
                }
                if state.done {
                    return None;
                }
                if let Some(frame) = state.frames.pop_front() {
                    if let Err(error) = state.process(frame).await {
                        if let Some(event) = state.bridge.failure_event() {
                            state.emit(event_frame(&event), false).await;
                        }
                        state.fail(error);
                    }
                    continue;
                }
                if state.eof {
                    if let Some(error) = state.failure.take() {
                        state.fail(error);
                    } else if let Err(error) = state.bridge.finish_stream() {
                        if let Some(event) = state.bridge.failure_event() {
                            state.emit(event_frame(&event), false).await;
                        }
                        state.fail(error);
                    } else if !state.terminal {
                        let mut error = openai::failure(
                            StatusCode::BAD_GATEWAY,
                            "upstream stream closed before terminal event",
                        );
                        error.stream_truncated = true;
                        state.fail(error);
                    } else {
                        state.done = true;
                    }
                    continue;
                }
                let chunk = tokio::select! {
                    _ = state.cancel.cancelled() => continue,
                    chunk = state.body.next() => chunk,
                };
                match chunk {
                    Some(Ok(bytes)) => {
                        if let Some(capture) = &state.capture {
                            let _ = capture.append_response_chunk(&bytes);
                        }
                        state.frames.extend(state.decoder.push(&bytes));
                    }
                    Some(Err(error)) => {
                        let error = state.failure.take().unwrap_or_else(|| {
                            openai::failure(StatusCode::BAD_GATEWAY, error.to_string())
                        });
                        state.fail(error);
                    }
                    None => {
                        state.eof = true;
                        if let Some(frame) = state.decoder.finish() {
                            state.frames.push_back(frame);
                        }
                    }
                }
            }
        })),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}

fn event_frame(event: &Value) -> Bytes {
    Bytes::from(format!(
        "event: {}\ndata: {event}\n\n",
        event["type"].as_str().unwrap_or("message")
    ))
}

struct State {
    body: axum::body::BodyDataStream,
    decoder: translate::SseDecoder,
    frames: VecDeque<Bytes>,
    output: VecDeque<(Result<Bytes, io::Error>, bool)>,
    prepared: PreparedExecution,
    seed: Arc<PreparedState>,
    bridge: Bridge,
    patch: bool,
    translation: codex::StreamState,
    capture: Option<AttemptCapture>,
    cancel: CancellationToken,
    terminal: bool,
    failure: Option<ExecutionError>,
    eof: bool,
    done: bool,
    closed: bool,
    terminal_delivered: bool,
}
impl State {
    fn fail(&mut self, mut error: ExecutionError) {
        error.accepted = true;
        if let Some(observation) = &self.prepared.observation {
            observation.mark_failed();
        }
        if let Some(capture) = &self.capture {
            let _ = capture.record_error(&error.to_string());
        }
        self.output.push_back((Err(io::Error::other(error)), false));
        self.done = true;
    }
    async fn process(&mut self, frame: Bytes) -> Result<(), ExecutionError> {
        let event = frame
            .split(|b| *b == b'\n')
            .find_map(|line| line.strip_prefix(b"event:"))
            .map(|event| String::from_utf8_lossy(event).trim().to_owned())
            .unwrap_or_default();
        let has_data = frame
            .split(|b| *b == b'\n')
            .any(|line| line.starts_with(b"data:"));
        let payload = if has_data {
            translate::event_data(&frame)
        } else {
            Vec::new()
        };
        if self.patch && payload.trim_ascii() == b"[DONE]" {
            self.bridge.finish_stream()?;
            self.emit(Bytes::from_static(b"data: [DONE]\n\n"), false)
                .await;
            if let Some(error) = self.failure.take() {
                self.fail(error);
            }
            self.done = true;
            return Ok(());
        }
        if self.patch && self.closed {
            return Ok(());
        }
        let value: Value = serde_json::from_slice(&payload).unwrap_or(Value::Null);
        let kind = value["type"].as_str().unwrap_or("");
        let terminal = has_data
            && [kind, &event].into_iter().any(|kind| {
                matches!(
                    kind.trim(),
                    "response.completed" | "response.incomplete" | "response.done"
                )
            });
        if terminal {
            self.terminal = true;
            self.failure = None;
            if let Some(observation) = &self.prepared.observation {
                if let Some(detail) =
                    crate::usage::parse_codex(&value).or_else(|| crate::usage::parse_openai(&value))
                {
                    observation.replace_primary_detail(detail);
                }
            }
        } else {
            let error_event = [kind, &event].into_iter().any(|kind| {
                ["error", "response.error", "response.failed"]
                    .iter()
                    .any(|error| kind.eq_ignore_ascii_case(error))
            });
            if error_event
                || value.get("error").is_some_and(|v| !v.is_null())
                || value
                    .pointer("/response/error")
                    .is_some_and(|v| !v.is_null())
                || value.get("code").is_some() && value.get("message").is_some()
            {
                let status = [
                    "/status",
                    "/status_code",
                    "/error/status",
                    "/error/status_code",
                    "/response/error/status",
                    "/response/error/status_code",
                ]
                .into_iter()
                .filter_map(|path| value.pointer(path))
                .filter_map(|v| {
                    v.as_u64()
                        .or_else(|| v.as_str().and_then(|v| v.parse().ok()))
                })
                .find(|n| (400..=599).contains(n))
                .unwrap_or(502) as u16;
                let message = if payload.trim_ascii().is_empty() {
                    "upstream error event ended without data".into()
                } else {
                    String::from_utf8_lossy(&payload).into_owned()
                };
                self.failure = Some(openai::failure(
                    StatusCode::from_u16(status).unwrap(),
                    message,
                ));
            }
        }
        let frame = if (terminal || self.failure.is_some())
            && !frame.ends_with(b"\n\n")
            && !frame.ends_with(b"\r\n\r\n")
        {
            let mut bytes = frame.to_vec();
            if !bytes.ends_with(b"\n") {
                bytes.push(b'\n');
            }
            bytes.push(b'\n');
            Bytes::from(bytes)
        } else {
            frame
        };
        if self.patch && !value.is_null() {
            let converted = self.bridge.transform(value.clone())?;
            self.closed = matches!(
                kind,
                "response.completed" | "response.incomplete" | "response.done" | "response.failed"
            );
            for event in converted {
                let terminal = matches!(
                    event["type"].as_str(),
                    Some("response.completed" | "response.incomplete" | "response.done")
                );
                let frame = if event == value {
                    frame.clone()
                } else {
                    event_frame(&event)
                };
                self.emit(frame, terminal).await;
            }
        } else {
            self.emit(frame, terminal).await;
        }
        Ok(())
    }
    async fn emit(&mut self, mut body: Bytes, terminal: bool) {
        if self.seed.native_format == self.seed.response_format {
            self.output.push_back((Ok(body), terminal));
            return;
        }
        let hooks = self.seed.context.translation_hooks.as_ref();
        if let Some(hooks) = hooks {
            body = hooks
                .normalize_response_before(
                    TranslationInput {
                        from: &self.seed.native_format,
                        to: &self.seed.response_format,
                        model: &self.seed.model,
                        original_request: &self.prepared.original_payload,
                        request: &self.prepared.translated_payload,
                        body,
                        stream: true,
                    },
                    self.cancel.clone(),
                )
                .await;
        }
        let pair = (self.seed.native_format != self.seed.response_format)
            .then(|| codex::Pair::from_format(&self.seed.response_format, codex::CODEX))
            .flatten();
        let chunks = if let Some(pair) = pair {
            codex::translate_response(
                pair,
                &self.seed.model,
                self.prepared.original_payload.clone(),
                self.prepared.translated_payload.clone(),
                body,
                &mut self.translation,
            )
        } else {
            vec![body]
        };
        let last = chunks.len().saturating_sub(1);
        for (index, mut body) in chunks.into_iter().enumerate() {
            if let Some(hooks) = hooks {
                if pair.is_none()
                    && let Some(translated) = hooks
                        .translate_response(
                            TranslationInput {
                                from: &self.seed.native_format,
                                to: &self.seed.response_format,
                                model: &self.seed.model,
                                original_request: &self.prepared.original_payload,
                                request: &self.prepared.translated_payload,
                                body: body.clone(),
                                stream: true,
                            },
                            self.cancel.clone(),
                        )
                        .await
                {
                    body = translated;
                }
                body = hooks
                    .normalize_response_after(
                        TranslationInput {
                            from: &self.seed.native_format,
                            to: &self.seed.response_format,
                            model: &self.seed.model,
                            original_request: &self.prepared.original_payload,
                            request: &self.prepared.translated_payload,
                            body,
                            stream: true,
                        },
                        self.cancel.clone(),
                    )
                    .await;
            }
            self.output.push_back((Ok(body), terminal && index == last));
        }
    }
}
