use super::execute::accumulate_usage;
use super::*;
use bytes::BytesMut;
use futures_util::{StreamExt, stream};
use std::collections::VecDeque;

struct StreamState {
    provider: AntigravityProvider,
    prepared: PreparedExecution,
    state: Arc<PreparedState>,
    context: Arc<RequestContext>,
    cancel: CancellationToken,
    input: axum::body::BodyDataStream,
    pending: BytesMut,
    output: VecDeque<Bytes>,
    translator: antigravity::ResponseState,
    usage: Value,
    leg_usage: Value,
    continuation: Option<String>,
    saw_continuation: bool,
    saw_json: bool,
    observed_usage: super::super::gemini::usage::StreamUsage,
    guard: super::super::gemini::semantics::StreamGuard,
    failure: Option<ExecutionError>,
    terminal: bool,
    saw_terminal: bool,
    done: bool,
    leg: usize,
    replay: super::replay::Turn,
}
impl AntigravityProvider {
    pub(super) async fn execute_stream(
        &self,
        prepared: PreparedExecution,
        state: Arc<PreparedState>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let response = self
            .send_leg(
                &prepared.request,
                &state,
                &context,
                prepared.observation.as_ref(),
                &cancel,
                false,
            )
            .await?;
        let status = response.status;
        let mut headers = response.headers;
        if !status.is_success() {
            return Err(upstream_error(
                status,
                headers,
                bounded(response.body, &cancel, 1 << 20).await?,
            ));
        }
        if let Some(observation) = &prepared.observation {
            observation.mark_accepted();
        }
        headers.remove(http::header::CONTENT_LENGTH);
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        let mut translator =
            antigravity::ResponseState::new(&prepared.source_format, &prepared.upstream_model);
        let alt = state
            .request
            .query
            .iter()
            .find(|(key, _)| key == "alt")
            .or_else(|| state.request.query.iter().find(|(key, _)| key == "$alt"))
            .map(|(_, value)| value.as_str())
            .unwrap_or("");
        translator.native_alt = Some(if alt == "sse" {
            String::new()
        } else {
            alt.to_owned()
        });
        let observed_usage =
            super::super::gemini::usage::StreamUsage::new(&prepared.translated_payload);
        let guard =
            super::super::gemini::semantics::StreamGuard::new(&prepared.source_format, true);
        let replay = self.replay.turn(&state, &context);
        let stream_state = StreamState {
            provider: self.clone(),
            prepared,
            state,
            context,
            cancel,
            input: response.body.into_data_stream(),
            pending: BytesMut::new(),
            output: VecDeque::new(),
            translator,
            usage: Value::Null,
            leg_usage: Value::Null,
            continuation: None,
            saw_continuation: false,
            saw_json: false,
            observed_usage,
            guard,
            failure: None,
            terminal: false,
            saw_terminal: false,
            done: false,
            leg: 1,
            replay,
        };
        let stream = stream::unfold(stream_state, |mut state| async move {
            loop {
                if let Some(output) = state.output.pop_front() {
                    return Some((Ok::<Bytes, std::io::Error>(output), state));
                }
                if let Some(error) = state.failure.take() {
                    return Some((Err(std::io::Error::other(error)), state));
                }
                if state.done {
                    return None;
                }
                if let Some(newline) = state.pending.iter().position(|byte| *byte == b'\n') {
                    let line = state.pending.split_to(newline + 1).freeze();
                    if let Err(error) = state.frame(line).await {
                        state.failure = Some(error);
                        continue;
                    }
                    continue;
                }
                let item = tokio::select! {biased; _ = state.cancel.cancelled() => {
                    if state.terminal {
                        state.settle_credits().await;
                    }
                    return None;
                }, item = state.input.next() => item};
                match item {
                    Some(Ok(bytes)) => {
                        if state.pending.len().saturating_add(bytes.len()) > 256 * 1024 * 1024 {
                            state.done = true;
                            return Some((
                                Err(std::io::Error::other(
                                    "Antigravity frame exceeds scanner limit",
                                )),
                                state,
                            ));
                        }
                        state.pending.extend_from_slice(&bytes);
                    }
                    Some(Err(error)) => {
                        state.done = true;
                        return Some((Err(std::io::Error::other(error)), state));
                    }
                    None => {
                        if !state.pending.is_empty() {
                            let line = state.pending.split().freeze();
                            if let Err(error) = state.frame(line).await {
                                state.failure = Some(error);
                                continue;
                            }
                        }
                        let next = state.next_leg().await;
                        match next {
                            Ok(true) => continue,
                            Ok(false) => {
                                state.done = true;
                                if !state.terminal
                                    && !(state.state.native_continuation
                                        && state.continuation.is_some())
                                {
                                    state.failure = Some(failure(
                                        StatusCode::BAD_GATEWAY,
                                        "upstream stream closed before terminal response",
                                    ));
                                }
                            }
                            Err(error) => {
                                state.done = true;
                                state.failure = Some(error);
                                continue;
                            }
                        }
                    }
                }
            }
        });
        // HTTP bodies may be polled again after EOF; unfold itself is not fused.
        let body = Body::from_stream(stream.fuse());
        Ok(ExecutionResponse {
            status,
            headers,
            body,
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }
}
impl StreamState {
    async fn frame(&mut self, line: Bytes) -> Result<(), ExecutionError> {
        let raw = line.trim_ascii();
        if raw.is_empty()
            || raw.starts_with(b":")
            || raw.starts_with(b"event:")
            || raw.starts_with(b"id:")
            || raw.starts_with(b"retry:")
        {
            return Ok(());
        }
        let data = crate::translate::gemini::event_data(raw);
        if data == b"[DONE]" || data.is_empty() {
            return Ok(());
        }
        let raw: Value = serde_json::from_slice(data)
            .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
        self.saw_json = true;
        if let Some(error) = rpc_error(&raw, &HeaderMap::new()) {
            self.provider
                .invalidate_replay(&self.state, error.status, &error.body, &self.cancel)
                .await;
            self.provider
                .credits_response(
                    &self.state.credential,
                    &self.prepared.upstream_model,
                    self.context.antigravity_credits,
                    error.status,
                    &error.headers,
                    &error.body,
                    &self.cancel,
                )
                .await?;
            return Err(error);
        }
        let mut value = codec::response(raw);
        self.provider
            .grounding(&mut value, &self.state.credential, &self.cancel)
            .await;
        self.provider
            .replay
            .observe(
                &value,
                &self.state.credential,
                &self.prepared.upstream_model,
                self.provider.home.as_deref(),
                &self.cancel,
            )
            .await;
        self.replay.accumulator.push(&value);
        let root = value.get("response").unwrap_or(&value);
        if let Some(usage) = root.get("usageMetadata") {
            self.leg_usage = usage.clone();
            value["response"]["usageMetadata"] = accumulate_usage(&self.usage, &self.leg_usage)?;
        }
        if let Some(detail) = self.observed_usage.observe("antigravity", &value)
            && let Some(obs) = &self.prepared.observation
        {
            obs.replace_primary_detail(Value::Object(detail.clone()));
        }
        let continuation = codec::continuation(&value);
        let is_continuation = !matches!(&continuation, Ok(None));
        let token = continuation.ok().flatten().map(str::to_owned);
        self.saw_continuation |= is_continuation;
        if let Some(token) = token {
            self.continuation = Some(token);
        }
        if self.state.native_continuation
            && !super::super::gemini::streaming::terminal(&value, "antigravity")
            && let Some(token) = &self.continuation
        {
            self.provider
                .replay
                .handoff(&self.state, &self.context, token, &mut self.replay);
        }
        if is_continuation {
            if !self.state.native_continuation {
                if let Some(candidate) = value
                    .pointer_mut("/response/candidates/0")
                    .and_then(Value::as_object_mut)
                {
                    candidate.remove("finishReason");
                    candidate.remove("finish_reason");
                    candidate.remove("continuationToken");
                    candidate.remove("continuation_token");
                }
                value["response"]
                    .as_object_mut()
                    .unwrap()
                    .remove("usageMetadata");
            }
        }
        self.guard_value(value).await
    }
    async fn guard_value(&mut self, value: Value) -> Result<(), ExecutionError> {
        let allow_early_usage = self
            .provider
            .config
            .pointer("/oauth/providers/antigravity/preserve-stream-usage-metadata")
            .or_else(|| {
                self.provider
                    .config
                    .pointer("/antigravity/preserve-stream-usage-metadata")
            })
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let (shells, action) = self.guard.observe(&value, allow_early_usage);
        self.guard_action(action)?;
        if action == super::super::gemini::semantics::Action::Continue {
            return Ok(());
        }
        for shell in shells {
            self.emit_value(shell).await?;
        }
        self.emit_value(value).await
    }
    fn guard_action(
        &mut self,
        action: super::super::gemini::semantics::Action,
    ) -> Result<(), ExecutionError> {
        use super::super::gemini::semantics::Action;
        if matches!(action, Action::Fail | Action::EmitErrorThenFail) {
            if action == Action::EmitErrorThenFail {
                self.output.push_back(self.guard.error_event());
            }
            return Err(self.guard.failure());
        }
        Ok(())
    }
    async fn emit_value(&mut self, value: Value) -> Result<(), ExecutionError> {
        self.saw_terminal |= crate::providers::gemini::streaming::terminal(&value, "antigravity");
        let bytes = super::super::gemini::hooks::before(
            &self.prepared,
            &self.context,
            codec::encode(&value),
            &self.cancel,
        )
        .await;
        let output = if antigravity::Pair::from_format(&self.prepared.source_format, "antigravity")
            .is_some()
        {
            antigravity::translate_response(
                &self.prepared.source_format,
                &self.prepared.upstream_model,
                self.prepared.original_payload.clone(),
                self.prepared.translated_payload.clone(),
                bytes,
                &mut self.translator,
                &self.context,
                None,
            )?
        } else {
            vec![
                super::super::gemini::hooks::fallback(
                    &self.prepared,
                    &self.context,
                    bytes.clone(),
                    &self.cancel,
                )
                .await
                .unwrap_or(bytes),
            ]
        };
        let terminal_output = !self.terminal
            && self.saw_terminal
            && output.iter().any(|bytes| {
                bytes.split(|byte| *byte == b'\n').any(|line| {
                    let data = crate::translate::gemini::event_data(line.trim_ascii());
                    let Ok(value) = serde_json::from_slice::<Value>(data) else {
                        return false;
                    };
                    matches!(
                        value["type"].as_str(),
                        Some(
                            "response.completed"
                                | "response.incomplete"
                                | "response.done"
                                | "message_stop"
                        )
                    ) || value["event_type"] == "interaction.completed"
                        || [
                            "/choices/0/finish_reason",
                            "/response/choices/0/finish_reason",
                            "/candidates/0/finishReason",
                            "/response/candidates/0/finishReason",
                        ]
                        .iter()
                        .any(|path| {
                            value
                                .pointer(path)
                                .and_then(Value::as_str)
                                .is_some_and(|reason| {
                                    let reason = reason.trim();
                                    !reason.is_empty()
                                        && !reason.eq_ignore_ascii_case("CONTINUATION")
                                })
                        })
                })
            });
        if terminal_output && !self.terminal {
            self.complete().await;
        }
        self.enqueue(output).await;
        Ok(())
    }
    async fn complete(&mut self) {
        self.terminal = true;
        if let Some(obs) = &self.prepared.observation {
            obs.mark_terminal();
        }
        self.provider
            .publish_replay(&mut self.replay, &self.context, &self.cancel)
            .await;
    }
    async fn settle_credits(&mut self) {
        let cancel = if self.cancel.is_cancelled() {
            CancellationToken::new()
        } else {
            self.cancel.clone()
        };
        self.provider
            .credits_response(
                &self.state.credential,
                &self.prepared.upstream_model,
                self.context.antigravity_credits,
                StatusCode::OK,
                &HeaderMap::new(),
                &[],
                &cancel,
            )
            .await
            .ok();
    }
    async fn enqueue(&mut self, output: Vec<Bytes>) {
        for bytes in output {
            let bytes = super::super::gemini::hooks::after(
                &self.prepared,
                &self.context,
                bytes,
                &self.cancel,
            )
            .await;
            if bytes.is_empty() {
                continue;
            }
            self.guard.mark_emitted();
            if bytes.starts_with(b"event:") || bytes.starts_with(b"data:") {
                self.output.push_back(bytes);
            } else {
                let mut framed = BytesMut::with_capacity(bytes.len() + 8);
                framed.extend_from_slice(b"data: ");
                framed.extend_from_slice(&bytes);
                framed.extend_from_slice(b"\n\n");
                self.output.push_back(framed.freeze());
            }
        }
    }
    async fn next_leg(&mut self) -> Result<bool, ExecutionError> {
        if !self.saw_json {
            return Err(self.guard.failure());
        }
        if self.saw_continuation && self.continuation.is_none() {
            return Err(super::super::gemini::semantics::error(
                "upstream returned CONTINUATION finishReason without continuationToken".into(),
            ));
        }
        if !self.state.native_continuation
            && let Some(token) = self.continuation.take()
        {
            if self.leg == 32 {
                let value = json!({"response": {"candidates": [{"index": 0, "content": {"role": "model", "parts": []}, "finishReason": "MAX_TOKENS"}], "usageMetadata": accumulate_usage(&self.usage, &self.leg_usage)?}});
                if let Some(detail) = self.observed_usage.observe("antigravity", &value)
                    && let Some(obs) = &self.prepared.observation
                {
                    obs.replace_primary_detail(Value::Object(detail.clone()));
                }
                self.guard_value(value).await?;
            } else {
                let request = self
                    .provider
                    .continuation(
                        &self.prepared,
                        &self.state,
                        &self.context,
                        &token,
                        &self.cancel,
                    )
                    .await?;
                let response = self
                    .provider
                    .send_leg(
                        &request,
                        &self.state,
                        &self.context,
                        self.prepared.observation.as_ref(),
                        &self.cancel,
                        true,
                    )
                    .await?;
                if !response.status.is_success() {
                    return Err(upstream_error(
                        response.status,
                        response.headers,
                        bounded(response.body, &self.cancel, 1 << 20).await?,
                    ));
                }
                self.usage = accumulate_usage(&self.usage, &self.leg_usage)?;
                self.leg_usage = Value::Null;
                self.saw_json = false;
                self.saw_continuation = false;
                self.input = response.body.into_data_stream();
                self.leg += 1;
                return Ok(true);
            }
        }
        let (shells, action) = self.guard.finalize();
        self.guard_action(action)?;
        for shell in shells {
            self.emit_value(shell).await?;
        }
        let native_continuation = self.state.native_continuation && self.continuation.is_some();
        if !native_continuation {
            let frame = super::super::gemini::hooks::before(
                &self.prepared,
                &self.context,
                Bytes::from_static(b"[DONE]"),
                &self.cancel,
            )
            .await;
            let output =
                if antigravity::Pair::from_format(&self.prepared.source_format, "antigravity")
                    .is_some()
                {
                    antigravity::translate_response(
                        &self.prepared.source_format,
                        &self.prepared.upstream_model,
                        self.prepared.original_payload.clone(),
                        self.prepared.translated_payload.clone(),
                        frame,
                        &mut self.translator,
                        &self.context,
                        None,
                    )?
                } else {
                    vec![
                        super::super::gemini::hooks::fallback(
                            &self.prepared,
                            &self.context,
                            frame.clone(),
                            &self.cancel,
                        )
                        .await
                        .unwrap_or(frame),
                    ]
                };
            if !self.terminal {
                self.complete().await;
            }
            self.enqueue(output).await;
            self.settle_credits().await;
        }
        Ok(false)
    }
}
