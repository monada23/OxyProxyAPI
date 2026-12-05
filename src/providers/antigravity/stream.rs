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
    terminal: bool,
    done: bool,
    leg: usize,
    replay: super::replay_index::Accumulator,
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
                &state.credential,
                &context,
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
            terminal: false,
            done: false,
            leg: 1,
            replay: Default::default(),
        };
        let body = Body::from_stream(stream::unfold(stream_state, |mut state| async move {
            loop {
                if let Some(output) = state.output.pop_front() {
                    return Some((Ok::<Bytes, std::io::Error>(output), state));
                }
                if state.done {
                    return None;
                }
                if let Some(newline) = state.pending.iter().position(|byte| *byte == b'\n') {
                    let line = state.pending.split_to(newline + 1).freeze();
                    if let Err(error) = state.frame(line).await {
                        state.done = true;
                        return Some((Err(std::io::Error::other(error)), state));
                    }
                    continue;
                }
                let item = tokio::select! {biased; _ = state.cancel.cancelled() => {state.done = true; return None;}, item = state.input.next() => item};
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
                                state.done = true;
                                return Some((Err(std::io::Error::other(error)), state));
                            }
                        }
                        let next = state.next_leg().await;
                        match next {
                            Ok(true) => continue,
                            Ok(false) => {
                                state.done = true;
                                if !state.terminal && !state.state.native_continuation {
                                    return Some((
                                        Err(std::io::Error::other(
                                            "upstream stream closed before terminal response",
                                        )),
                                        state,
                                    ));
                                }
                            }
                            Err(error) => {
                                state.done = true;
                                return Some((Err(std::io::Error::other(error)), state));
                            }
                        }
                    }
                }
            }
        }));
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
        if let Some(error) = rpc_error(&raw, &HeaderMap::new()) {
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
        self.replay.push(&value);
        let root = value.get("response").unwrap_or(&value);
        if let Some(usage) = root.get("usageMetadata") {
            self.leg_usage = usage.clone();
        }
        let usage = accumulate_usage(&self.usage, &self.leg_usage)?;
        if !usage.is_null() {
            value["response"]["usageMetadata"] = usage;
            if let Some(obs) = &self.prepared.observation {
                if let Some(detail) = crate::usage::parse_provider("antigravity", &value) {
                    obs.replace_primary_detail(detail);
                }
            }
        }
        if let Some(token) = codec::continuation(&value) {
            self.continuation = Some(token.to_owned());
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
        } else if crate::providers::gemini::streaming::terminal(&value, "antigravity") {
            self.terminal = true;
            if let Some(obs) = &self.prepared.observation {
                obs.mark_terminal();
            }
        }
        if self.terminal && self.provider.home.is_none() {
            let response = self.replay.finish();
            self.provider.replay.index.remember(
                &self.state.canonical_body,
                Some(&response),
                &self.state.credential,
                &self.context,
                &self.prepared.upstream_model,
                Instant::now(),
            );
        }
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
        self.enqueue(output).await;
        Ok(())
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
        if let Some(token) = self
            .continuation
            .take()
            .filter(|_| !self.state.native_continuation)
        {
            if self.leg == 32 {
                self.terminal = true;
                let value = json!({"response": {"candidates": [{"index": 0, "content": {"role": "model", "parts": []}, "finishReason": "MAX_TOKENS"}], "usageMetadata": accumulate_usage(&self.usage, &self.leg_usage)?}});
                if let Some(obs) = &self.prepared.observation {
                    obs.mark_terminal();
                }
                let output = antigravity::translate_response(
                    &self.prepared.source_format,
                    &self.prepared.upstream_model,
                    self.prepared.original_payload.clone(),
                    self.prepared.translated_payload.clone(),
                    codec::encode(&value),
                    &mut self.translator,
                    &self.context,
                    None,
                )?;
                self.enqueue(output).await;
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
                        &self.state.credential,
                        &self.context,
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
                self.input = response.body.into_data_stream();
                self.leg += 1;
                return Ok(true);
            }
        }
        if self.terminal {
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
            self.enqueue(output).await;
        }
        Ok(false)
    }
}
