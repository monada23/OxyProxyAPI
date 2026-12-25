use super::state::ChatCapture;
use super::*;
use crate::translate::{claude, codex, openai};
use futures_util::{StreamExt, stream};
use std::collections::VecDeque;
#[derive(Default)]
pub(super) struct NativeOutput {
    pub message: Value,
    pub items: BTreeMap<usize, Value>,
    pub blocks: BTreeMap<usize, Value>,
    pub usage: Value,
    pub terminal: bool,
    pub chat_finished: bool,
    pub chat: ChatCapture,
    pub text: String,
    pub tools: bool,
    pub detail: Option<Value>,
}
use uuid::Uuid;
impl NativeOutput {
    pub fn observe(
        &mut self,
        format: &str,
        event: &Value,
        stream: bool,
    ) -> Result<(), ExecutionError> {
        response_error(event)?;
        match format {
            "openai" => {
                self.detail = crate::usage::parse_openai(event).or_else(|| self.detail.take());
                for message in self.chat.observe(event) {
                    self.message = json!({"choices":[{"index":0,"message":message}]});
                }
                if !stream {
                    self.message = event.clone();
                }
                for choice in array(&event["choices"]) {
                    self.chat_finished |= !text(&choice["finish_reason"]).is_empty();
                    let node = choice.get("delta").unwrap_or(&choice["message"]);
                    if choice["index"].as_i64().unwrap_or(0) == 0 {
                        if let Some(s) = node["content"].as_str() {
                            self.text.push_str(s);
                        } else if node["content"].is_array() {
                            self.text.push_str(&blocks_text(&node["content"]).0);
                        }
                        self.tools |= !array(&node["tool_calls"]).is_empty();
                    }
                }
            }
            "claude" => {
                if !stream {
                    self.message = event.clone();
                    self.detail = crate::usage::parse_claude(event);
                    let (t, tools) = blocks_text(&event["content"]);
                    self.text = t;
                    self.tools = tools;
                    return Ok(());
                }
                match text(&event["type"]) {
                    "message_start" => {
                        self.message = event["message"].clone();
                        self.usage = event["message"]["usage"].clone();
                        for (index, block) in array(&event["message"]["content"]).iter().enumerate()
                        {
                            self.blocks.insert(index, block.clone());
                        }
                    }
                    "content_block_start" => {
                        let index = event["index"].as_u64().unwrap_or(0) as usize;
                        let block = event["content_block"].clone();
                        if block["type"] == "text" {
                            self.text.push_str(text(&block["text"]));
                        }
                        self.tools |= block["type"] == "tool_use";
                        self.blocks.insert(index, block);
                    }
                    "content_block_delta" => {
                        let index = event["index"].as_u64().unwrap_or(0) as usize;
                        if let Some(block) = self.blocks.get_mut(&index) {
                            match text(&event["delta"]["type"]) {
                                "text_delta" => {
                                    let delta = text(&event["delta"]["text"]);
                                    self.text.push_str(delta);
                                    block["text"] =
                                        json!(format!("{}{delta}", text(&block["text"])));
                                }
                                "thinking_delta" => {
                                    block["thinking"] = json!(format!(
                                        "{}{}",
                                        text(&block["thinking"]),
                                        text(&event["delta"]["thinking"])
                                    ))
                                }
                                "signature_delta" => {
                                    block["signature"] = json!(format!(
                                        "{}{}",
                                        text(&block["signature"]),
                                        text(&event["delta"]["signature"])
                                    ))
                                }
                                "input_json_delta" => {
                                    if text(&block["_partial_json"]).len()
                                        + text(&event["delta"]["partial_json"]).len()
                                        > 16 << 20
                                    {
                                        return Err(failure(
                                            StatusCode::BAD_GATEWAY,
                                            "copilot: upstream tool call exceeds size limit",
                                        ));
                                    }
                                    let raw = format!(
                                        "{}{}",
                                        text(&block["_partial_json"]),
                                        text(&event["delta"]["partial_json"])
                                    );
                                    block["_partial_json"] = json!(raw);
                                }
                                _ => {}
                            }
                        }
                    }
                    "content_block_stop" => {
                        let index = event["index"].as_u64().unwrap_or(0) as usize;
                        if let Some(block) = self.blocks.get_mut(&index) {
                            if let Some(partial) =
                                block.as_object_mut().unwrap().remove("_partial_json")
                            {
                                block["input"] =
                                    serde_json::from_str(text(&partial)).map_err(|_| {
                                        failure(
                                            StatusCode::BAD_GATEWAY,
                                            "copilot: unable to translate upstream tool call",
                                        )
                                    })?;
                            }
                        }
                    }
                    "message_delta" => {
                        if let Some(usage) = event["usage"].as_object() {
                            if !self.usage.is_object() {
                                self.usage = json!({});
                            }
                            for (key, value) in usage {
                                self.usage[key] = value.clone();
                            }
                        }
                        if let Some(delta) = event["delta"].as_object() {
                            if !self.message.is_object() {
                                self.message = json!({});
                            }
                            for (key, value) in delta {
                                self.message[key] = value.clone();
                            }
                        }
                    }
                    "message_stop" => self.terminal = true,
                    _ => {}
                }
                self.message["usage"] = self.usage.clone();
                self.message["content"] = json!(self.blocks.values().collect::<Vec<_>>());
                self.detail =
                    crate::usage::parse_claude(&self.message).or_else(|| self.detail.take());
            }
            "openai-response" => {
                if !stream {
                    self.message = event.clone();
                    self.detail = crate::usage::parse_openai(event);
                    let (t, tools) = blocks_text(&event["output"]);
                    self.text = t;
                    self.tools = tools;
                    return Ok(());
                }
                let typ = text(&event["type"]);
                if matches!(
                    typ,
                    "response.output_item.added" | "response.output_item.done"
                ) {
                    if let Some(index) = event["output_index"].as_u64().filter(|i| *i < 128) {
                        self.items.insert(index as usize, event["item"].clone());
                    }
                    self.tools |= matches!(
                        text(&event["item"]["type"]),
                        "function_call" | "custom_tool_call"
                    );
                }
                if typ == "response.output_text.delta" {
                    self.text.push_str(text(&event["delta"]));
                }
                if matches!(typ, "response.completed" | "response.incomplete") {
                    self.terminal = true;
                    self.message = event["response"].clone();
                    if array(&self.message["output"]).len() < self.items.len()
                        && self.items.keys().copied().eq(0..self.items.len())
                    {
                        self.message["output"] = json!(self.items.values().collect::<Vec<_>>());
                    }
                    let (t, tools) = blocks_text(&self.message["output"]);
                    if !t.is_empty() {
                        self.text = t;
                    }
                    self.tools |= tools;
                    self.detail =
                        crate::usage::parse_openai(&self.message).or_else(|| self.detail.take());
                }
            }
            "openai-decisions" => {
                self.message = event.clone();
                self.detail = crate::usage::parse_openai(event);
            }
            _ => {}
        }
        Ok(())
    }
    pub fn publish(&self, observation: Option<&crate::core::ExecutionObservation>) {
        if let Some(observation) = observation {
            if let Some(detail) = &self.detail {
                observation.replace_primary_detail(detail.clone());
            }
            if self.terminal {
                observation.mark_terminal();
            }
        }
    }
}
pub(super) fn response_error(root: &Value) -> Result<(), ExecutionError> {
    let failure = root
        .get("error")
        .filter(|v| !v.is_null())
        .or_else(|| root.pointer("/response/error").filter(|v| !v.is_null()));
    if failure.is_none()
        && !matches!(text(&root["type"]), "error" | "response.failed")
        && root["status"] != "failed"
    {
        return Ok(());
    }
    let code = failure
        .and_then(|v| v.get("code"))
        .and_then(Value::as_str)
        .unwrap_or_else(|| text(&root["code"]));
    let mut error = if code == "rate_limit_exceeded"
        || failure.is_some_and(|v| v["type"] == "rate_limit_error")
    {
        failure_error(
            StatusCode::TOO_MANY_REQUESTS,
            "copilot: upstream rate limit",
        )
    } else {
        failure_error(
            StatusCode::BAD_GATEWAY,
            "copilot: upstream reported a generation error",
        )
    };
    error.accepted = true;
    Err(error)
}
fn failure_error(status: StatusCode, message: &str) -> ExecutionError {
    super::failure(status, message)
}
pub(super) fn blocks_text(blocks: &Value) -> (String, bool) {
    let mut out = String::new();
    let mut tools = false;
    for block in array(blocks) {
        match text(&block["type"]) {
            "text" | "output_text" => out.push_str(text(&block["text"])),
            "tool_use" | "function_call" | "custom_tool_call" => tools = true,
            "message" => {
                let (t, _) = blocks_text(&block["content"]);
                out.push_str(&t);
            }
            _ => {}
        }
    }
    (out, tools)
}
impl CopilotProvider {
    pub async fn execute(
        &self,
        prepared: PreparedExecution,
        _credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        check_cancel(&cancel)?;
        let state = prepared_state(&prepared)?;
        if prepared.operation.as_ref() == "count_tokens" {
            return tokens::execute(prepared, &state);
        }
        let mut replay_guard = None;
        let mut replay_slot = None;
        if let Some(plan) = &state.plan {
            if plan
                .tools
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .continued
            {
                let key = Uuid::new_v5(
                    &plan.turn.interaction,
                    format!(
                        "{}\0{}\0{}\0{}\0{}",
                        state.original_request.model,
                        state.original_request.source_format,
                        state.response_format,
                        prepared.stream,
                        state
                            .original_request
                            .headers
                            .get("idempotency-key")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or_default()
                    )
                    .as_bytes(),
                );
                let key = Uuid::new_v5(&key, &state.original_request.payload);
                let key = Uuid::new_v5(&key, &state.original_request.original_payload);
                let gate = plan
                    .tools
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .replies
                    .entry(key)
                    .or_default()
                    .clone();
                let guard = tokio::select! {_=cancel.cancelled()=>return Err(cancelled()),guard=gate.clone().lock_owned()=>guard};
                if let Some(cached) = &*guard {
                    if let Some(observation) = &prepared.observation {
                        observation.mark_terminal();
                        observation.replace_primary_detail(
                            json!({"input_tokens":0,"output_tokens":0,"total_tokens":0}),
                        );
                    }
                    return Ok(ExecutionResponse {
                        status: cached.status,
                        headers: cached.headers.clone(),
                        body: Body::from(cached.body.clone()),
                        incomplete: cached.incomplete,
                        metadata: BTreeMap::new(),
                    });
                }
                if plan
                    .tools
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .completed
                    .contains(&key)
                {
                    return Err(failure(
                        StatusCode::CONFLICT,
                        "copilot: Fusion routing the original tool-result reply is no longer available for replay",
                    ));
                }
                replay_slot = Some((plan.clone(), key, gate));
                replay_guard = Some(guard);
            }
        }
        let (prepared, response) = if state.plan.is_some() {
            self.open_fusion(prepared, state.clone(), context.clone(), cancel.clone())
                .await?
        } else {
            let response = self
                .send_prepared(&prepared, &state, &context, &cancel)
                .await?;
            (prepared, response)
        };
        let state = prepared_state(&prepared)?;
        let mut response = self
            .translate_response(prepared, state, response, context, cancel.clone())
            .await?;
        if let Some(mut guard) = replay_guard {
            let bytes = collect(response.body, 64 << 20, &cancel).await?;
            *guard = Some(auto::CachedReply {
                status: response.status,
                headers: response.headers.clone(),
                body: bytes.clone(),
                incomplete: response.incomplete,
            });
            let (plan, key, gate) = replay_slot.take().unwrap();
            plan.tools
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .completed
                .insert(key);
            drop(guard);
            self.auto.prune_replies(gate, bytes.len()).await;
            response.body = Body::from(bytes);
        }
        Ok(response)
    }
    pub(super) async fn send_prepared(
        &self,
        prepared: &PreparedExecution,
        state: &PreparedState,
        context: &RequestContext,
        cancel: &CancellationToken,
    ) -> Result<TransportResponse, ExecutionError> {
        check_cancel(cancel)?;
        if let Some(observation) = &prepared.observation {
            observation.observe_reasoning_effort(
                prepared
                    .metadata
                    .get("reasoning_effort")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .into(),
            );
        }
        if let Some(plan) = &state.plan {
            if (self.clock)() >= plan.selection.expires_at {
                return Err(failure(
                    StatusCode::BAD_REQUEST,
                    "copilot: Fusion routing turn token expired; submit a new user turn",
                ));
            }
        }
        tracing::debug!(provider="copilot",model=%prepared.upstream_model,credential=%state.credential.id,endpoint=%prepared.request.url.path(),"upstream request");
        let attempt = capture::begin(context, &prepared.request, &state.credential);
        let response = self
            .send_request(&prepared.request, &state.credential, cancel)
            .await
            .map_err(|error| {
                if let Some(attempt) = &attempt {
                    let _ = attempt.record_error(&error.to_string());
                }
                error
            })?;
        prepared.observe_response_headers(&response.headers);
        if let Some(attempt) = &attempt {
            let _ = attempt.response_metadata(response.status.as_u16(), &response.headers);
        }
        let status = response.status;
        let mut headers = response.headers;
        headers.remove("copilot-session-token");
        headers.remove("content-length");
        headers.remove("content-encoding");
        let body = capture::body(attempt.clone(), response.body);
        let body = crate::translate::common::stream_decode::sniff_gzip(body, cancel.clone())
            .await
            .map_err(|error| {
                if let Some(attempt) = &attempt {
                    let _ = attempt.record_error(&error.to_string());
                }
                failure(
                    StatusCode::BAD_GATEWAY,
                    "copilot: invalid upstream content encoding",
                )
            })?;
        if !status.is_success() {
            let mut body = collect(body, 64 << 10, cancel).await?;
            if let Some(plan) = &state.plan {
                body = redact(body, &plan.selection.session_token);
            }
            return Err(upstream_error(status, headers, body));
        }
        if let Some(observation) = &prepared.observation {
            observation.mark_accepted();
        }
        Ok(TransportResponse {
            status,
            headers,
            body,
        })
    }
    async fn translate_response(
        &self,
        prepared: PreparedExecution,
        state: Arc<PreparedState>,
        response: TransportResponse,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        if !prepared.stream {
            let bytes = collect(response.body, 64 << 20, &cancel).await?;
            let mut native: Value = serde_json::from_slice(&bytes).map_err(|_| {
                let mut e = failure(
                    StatusCode::BAD_GATEWAY,
                    "copilot: invalid upstream JSON response",
                );
                e.accepted = true;
                e
            })?;
            response_error(&native)?;
            let mut output = NativeOutput::default();
            output.observe(&state.route.format, &native, false)?;
            output.terminal = true;
            output.publish(prepared.observation.as_ref());
            self.turns
                .observe(&state.turn, &state.route.format, &native);
            if let Some(plan) = &state.plan {
                self.auto
                    .observe_delivery(plan, &state.route.format, &native);
            }
            let incomplete = native["status"] == "incomplete";
            let unmodified = native.clone();
            if state.route.format == "openai" && state.response_format.as_ref() != "openai" {
                wire::visible_chat(&mut native, false);
            }
            if state.route.format == "openai-response" && state.response_format.as_ref() == "claude"
            {
                wire::visible_responses(&mut native);
            }
            let translated = translate_flat(
                &prepared,
                &state,
                Bytes::from(serde_json::to_vec(&native).unwrap()),
                &context,
                cancel.clone(),
            )
            .await?;
            let visible: Value = serde_json::from_slice(&translated).map_err(|_| {
                failure(
                    StatusCode::BAD_GATEWAY,
                    "copilot: unable to translate upstream response",
                )
            })?;
            self.turns
                .capture_reply(&state.replay, &unmodified, &visible);
            if let Some(plan) = &state.plan {
                self.auto
                    .observe_delivery(plan, &state.response_format, &visible);
                if matches!(state.response_format.as_ref(), "openai-response" | "codex") {
                    self.auto.observe_response(
                        plan,
                        &state.responses_input,
                        &visible,
                        &visible["output"],
                    );
                }
            }
            return Ok(ExecutionResponse {
                status: response.status,
                headers: response.headers,
                body: Body::from(translated),
                incomplete,
                metadata: BTreeMap::new(),
            });
        }
        let mut headers = response.headers;
        headers.insert(
            "content-type",
            http::HeaderValue::from_static("text/event-stream"),
        );
        let translator = Translator::new(&prepared, &state, &context);
        let input = response.body.into_data_stream();
        let body = stream::unfold(
            (
                input,
                claude::SseDecoder::default(),
                prepared.source_format.as_ref() != "claude"
                    || state.route.format == "claude"
                    || state.response_format.as_ref() != "claude",
                translator,
                NativeOutput::default(),
                NativeOutput::default(),
                VecDeque::new(),
                false,
                prepared,
                state,
                context,
                cancel,
                self.turns.clone(),
                self.auto.clone(),
            ),
            |(
                mut input,
                mut decoder,
                mut input_tokens_handled,
                mut translator,
                mut native,
                mut public,
                mut queue,
                mut ended,
                prepared,
                state,
                context,
                cancel,
                turns,
                auto,
            )| async move {
                loop {
                    if let Some(bytes) = queue.pop_front() {
                        return Some((
                            bytes,
                            (
                                input,
                                decoder,
                                input_tokens_handled,
                                translator,
                                native,
                                public,
                                queue,
                                ended,
                                prepared,
                                state,
                                context,
                                cancel,
                                turns,
                                auto,
                            ),
                        ));
                    }
                    if ended {
                        return None;
                    }
                    let next = tokio::select! {biased;_=cancel.cancelled()=>{ended=true;None},next=input.next()=>next};
                    let mut frames = VecDeque::new();
                    match next {
                        Some(Ok(bytes)) => {
                            decoder.push(&bytes);
                            while let Some(frame) = decoder.next_frame() {
                                frames.push_back(frame);
                            }
                        }
                        Some(Err(error)) => {
                            queue.push_back(Err(std::io::Error::other(error)));
                            ended = true;
                            continue;
                        }
                        None => {
                            if let Some(frame) = decoder.finish() {
                                frames.push_back(frame);
                            } else {
                                if native.chat_finished
                                    && state.route.format == "openai"
                                    && !cancel.is_cancelled()
                                {
                                    frames.push_back(Bytes::from_static(b"data: [DONE]\n\n"));
                                } else if !native.terminal && !cancel.is_cancelled() {
                                    queue.push_back(Err(std::io::Error::other(
                                        "copilot: upstream stream ended before a terminal event",
                                    )));
                                    native.publish(prepared.observation.as_ref());
                                    if let Some(observation) = &prepared.observation {
                                        observation.mark_failed();
                                    }
                                    ended = true;
                                    continue;
                                } else {
                                    ended = true;
                                    continue;
                                }
                            }
                        }
                    }
                    while let Some(frame) = frames.pop_front() {
                        let data = claude::event_data(&frame);
                        if data.is_empty() {
                            continue;
                        }
                        let done = data == b"[DONE]";
                        if done {
                            native.terminal = true;
                        }
                        let event = if done {
                            None
                        } else {
                            match serde_json::from_slice::<Value>(&data) {
                                Ok(event) => Some(event),
                                Err(_) => {
                                    queue.push_back(Err(std::io::Error::other(
                                        "copilot: invalid SSE data",
                                    )));
                                    ended = true;
                                    break;
                                }
                            }
                        };
                        if let Some(event) = &event {
                            if let Err(error) = native.observe(&state.route.format, event, true) {
                                queue.push_back(Err(std::io::Error::other(error)));
                                ended = true;
                                break;
                            }
                            turns.observe(&state.turn, &state.route.format, event);
                            if let Some(plan) = &state.plan {
                                auto.observe_delivery(plan, &state.route.format, event);
                            }
                        }
                        let mut visible = event.clone();
                        if let Some(root) = &mut visible {
                            if state.route.format == "openai"
                                && state.response_format.as_ref() != "openai"
                            {
                                wire::visible_chat(root, true);
                            }
                            if state.route.format == "openai-response"
                                && state.response_format.as_ref() == "claude"
                                && !wire::visible_responses(root)
                            {
                                continue;
                            }
                        }
                        let raw = if visible == event {
                            frame
                        } else if let Some(root) = &visible {
                            sse_frame(root)
                        } else {
                            Bytes::from_static(b"data: [DONE]\n\n")
                        };
                        if !done
                            || state.route.format != "openai"
                            || state.response_format.as_ref() != "openai"
                        {
                            match translator
                                .translate(
                                    &prepared,
                                    &state,
                                    raw,
                                    &context,
                                    cancel.clone(),
                                    &mut input_tokens_handled,
                                )
                                .await
                            {
                                Ok(chunks) => {
                                    for chunk in chunks {
                                        let mut decoder = claude::SseDecoder::default();
                                        decoder.push(&chunk);
                                        while let Some(frame) =
                                            decoder.next_frame().or_else(|| decoder.finish())
                                        {
                                            if let Ok(event) = serde_json::from_slice::<Value>(
                                                &claude::event_data(&frame),
                                            ) {
                                                let _ = public.observe(
                                                    &state.response_format,
                                                    &event,
                                                    true,
                                                );
                                                if let Some(plan) = &state.plan {
                                                    auto.observe_delivery(
                                                        plan,
                                                        &state.response_format,
                                                        &event,
                                                    );
                                                }
                                            }
                                        }
                                        queue.push_back(Ok(ensure_frame(chunk)));
                                    }
                                }
                                Err(error) => {
                                    queue.push_back(Err(std::io::Error::other(error)));
                                    ended = true;
                                    break;
                                }
                            }
                        }
                        native.publish(prepared.observation.as_ref());
                        if native.terminal {
                            let visible = if public.message.is_null() {
                                translator.collected(&native)
                            } else {
                                public.message.clone()
                            };
                            turns.capture_reply(&state.replay, &native.message, &visible);
                            if let Some(plan) = &state.plan {
                                if matches!(
                                    state.response_format.as_ref(),
                                    "openai-response" | "codex"
                                ) {
                                    auto.observe_response(
                                        plan,
                                        &state.responses_input,
                                        &visible,
                                        &visible["output"],
                                    );
                                }
                            }
                            ended = true;
                            break;
                        }
                    }
                }
            },
        );
        Ok(ExecutionResponse {
            status: response.status,
            headers,
            body: Body::from_stream(body),
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }
}
pub(super) fn prepared_state(
    prepared: &PreparedExecution,
) -> Result<Arc<PreparedState>, ExecutionError> {
    match &prepared.state {
        Some(crate::providers::PreparedState::Copilot(state)) => Ok(state.clone()),
        _ => Err(failure(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Copilot prepared state missing",
        )),
    }
}
async fn translate_flat(
    prepared: &PreparedExecution,
    state: &PreparedState,
    body: Bytes,
    context: &RequestContext,
    cancel: CancellationToken,
) -> Result<Bytes, ExecutionError> {
    let to = state.response_format.as_ref();
    let from = state.route.format.as_str();
    let hook_input = |body| crate::plugin::TranslationInput {
        from,
        to,
        model: &state.requested_model,
        original_request: &prepared.original_payload,
        request: &prepared.translated_payload,
        body,
        stream: false,
    };
    let body = if let Some(hooks) = &context.translation_hooks {
        hooks
            .normalize_response_before(hook_input(body), cancel.clone())
            .await
    } else {
        body
    };
    check_cancel(&cancel)?;
    let result: Result<Bytes, ExecutionError> = (|| {
        Ok(
            if from == to || from == "openai-response" && to == "codex" {
                body.clone()
            } else {
                match from {
                    "claude" => claude::translate_nonstream(
                        to,
                        &state.requested_model,
                        prepared.original_payload.clone(),
                        prepared.translated_payload.clone(),
                        body.clone(),
                        context,
                        Some(&state.route.info),
                    )?,
                    "openai" => openai::translate_nonstream(
                        to,
                        &state.requested_model,
                        prepared.original_payload.clone(),
                        prepared.translated_payload.clone(),
                        body.clone(),
                        context,
                        Some(&state.route.info),
                    )?,
                    "openai-response" => {
                        let pair = codex::Pair::from_format(to, "codex").ok_or_else(|| {
                            failure(
                                StatusCode::BAD_REQUEST,
                                "copilot: unsupported request or response protocol for this model",
                            )
                        })?;
                        codex::translate_nonstream(
                            pair,
                            &state.requested_model,
                            prepared.original_payload.clone(),
                            prepared.translated_payload.clone(),
                            body.clone(),
                        )
                    }
                    _ => body.clone(),
                }
            },
        )
    })();
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            if let Some(hooks) = &context.translation_hooks {
                if let Some(result) = hooks
                    .translate_response(hook_input(body.clone()), cancel.clone())
                    .await
                {
                    result
                } else {
                    return Err(error);
                }
            } else {
                return Err(error);
            }
        }
    };
    check_cancel(&cancel)?;
    if result.is_empty() {
        Err(failure(
            StatusCode::BAD_GATEWAY,
            "copilot: unable to translate upstream response",
        ))
    } else {
        let result = if let Some(hooks) = &context.translation_hooks {
            hooks
                .normalize_response_after(hook_input(result), cancel.clone())
                .await
        } else {
            result
        };
        Ok(finalize_translated_usage(result, to, &[], &mut true))
    }
}
enum Translator {
    Claude(claude::ResponseState),
    Responses(codex::StreamState),
    Chat(openai::ResponseState),
    Native,
}
impl Translator {
    fn new(prepared: &PreparedExecution, state: &PreparedState, context: &RequestContext) -> Self {
        if state.route.format == state.response_format.as_ref()
            || state.route.format == "openai-response" && state.response_format.as_ref() == "codex"
        {
            return Self::Native;
        }
        match state.route.format.as_str() {
            "claude" => Self::Claude(claude::ResponseState::new(
                &state.response_format,
                &state.requested_model,
                prepared.original_payload.clone(),
                prepared.translated_payload.clone(),
                context,
                Some(&state.route.info),
            )),
            "openai-response" => Self::Responses(codex::StreamState::default()),
            "openai" => Self::Chat(openai::ResponseState::new(
                &state.requested_model,
                prepared.original_payload.clone(),
            )),
            _ => Self::Native,
        }
    }
    async fn translate(
        &mut self,
        prepared: &PreparedExecution,
        state: &PreparedState,
        raw: Bytes,
        context: &RequestContext,
        cancel: CancellationToken,
        input_tokens_handled: &mut bool,
    ) -> Result<Vec<Bytes>, ExecutionError> {
        let hook_input = |body| crate::plugin::TranslationInput {
            from: &state.route.format,
            to: &state.response_format,
            model: &state.requested_model,
            original_request: &prepared.original_payload,
            request: &prepared.translated_payload,
            body,
            stream: true,
        };
        let raw = if let Some(hooks) = &context.translation_hooks {
            hooks
                .normalize_response_before(hook_input(raw), cancel.clone())
                .await
        } else {
            raw
        };
        check_cancel(&cancel)?;
        let translated = match self {
            Self::Claude(translator) => claude::translate_response(
                &state.response_format,
                &state.requested_model,
                prepared.original_payload.clone(),
                prepared.translated_payload.clone(),
                raw.clone(),
                translator,
                context,
                Some(&state.route.info),
            ),
            Self::Responses(translator) => {
                match codex::Pair::from_format(&state.response_format, "codex") {
                    Some(pair) => Ok(codex::translate_response(
                        pair,
                        &state.requested_model,
                        prepared.original_payload.clone(),
                        prepared.translated_payload.clone(),
                        raw.clone(),
                        translator,
                    )),
                    None => Err(failure(
                        StatusCode::BAD_REQUEST,
                        "copilot: unsupported request or response protocol for this model",
                    )),
                }
            }
            Self::Chat(translator) => openai::translate_response(
                &state.response_format,
                &state.requested_model,
                prepared.original_payload.clone(),
                prepared.translated_payload.clone(),
                raw.clone(),
                translator,
                context,
                Some(&state.route.info),
            ),
            Self::Native => Ok(vec![raw.clone()]),
        };
        let chunks = match translated {
            Ok(chunks) => chunks,
            Err(error) => {
                if let Some(hooks) = &context.translation_hooks {
                    if let Some(body) = hooks
                        .translate_response(hook_input(raw), cancel.clone())
                        .await
                    {
                        vec![body]
                    } else {
                        return Err(error);
                    }
                } else {
                    return Err(error);
                }
            }
        };
        let mut output = Vec::with_capacity(chunks.len());
        for chunk in chunks {
            let chunk = if let Some(hooks) = &context.translation_hooks {
                hooks
                    .normalize_response_after(hook_input(chunk), cancel.clone())
                    .await
            } else {
                chunk
            };
            output.push(
                if state.route.format != state.response_format.as_ref()
                    || state.route.format == "openai"
                {
                    finalize_translated_usage(
                        chunk,
                        &state.response_format,
                        &prepared.original_payload,
                        input_tokens_handled,
                    )
                } else {
                    chunk
                },
            );
        }
        check_cancel(&cancel)?;
        Ok(output)
    }
    fn collected(&self, native: &NativeOutput) -> Value {
        match self {
            Self::Claude(state) if state.source.as_ref() == "claude" => state.collected_message(),
            _ => native.message.clone(),
        }
    }
}
fn finalize_translated_usage(
    chunk: Bytes,
    format: &str,
    original: &[u8],
    input_tokens_handled: &mut bool,
) -> Bytes {
    if format != "openai-response" && *input_tokens_handled {
        return chunk;
    }
    let mut patch = |payload: &[u8]| {
        let mut value: Value = serde_json::from_slice(payload).ok()?;
        if value["object"] == "response.compaction" {
            return None;
        }
        if format == "openai-response" {
            crate::providers::meta::ensure_usage_details(&mut value);
        } else if !*input_tokens_handled && value["type"] == "message_start" {
            *input_tokens_handled = true;
            if value
                .pointer("/message/usage/input_tokens")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                != 0
            {
                return None;
            }
            match crate::providers::meta::tokens::count_claude_input(original) {
                Ok(count) if count != 0 => {
                    value["message"]["usage"]["input_tokens"] = json!(count);
                }
                Err(error) => {
                    tracing::warn!(%error, "failed to estimate Claude input tokens");
                    return None;
                }
                _ => return None,
            }
        } else {
            return None;
        }
        serde_json::to_vec(&value).ok()
    };
    let trimmed = chunk.trim_ascii();
    if trimmed.starts_with(b"{") && format == "openai-response" {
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

pub(super) fn sse_frame(event: &Value) -> Bytes {
    let typ = text(&event["type"]);
    let raw = serde_json::to_string(event).unwrap();
    if typ.is_empty() {
        Bytes::from(format!("data: {raw}\n\n"))
    } else {
        Bytes::from(format!("event: {typ}\ndata: {raw}\n\n"))
    }
}
fn ensure_frame(bytes: Bytes) -> Bytes {
    if bytes.ends_with(b"\n\n") || bytes.ends_with(b"\r\n\r\n") {
        bytes
    } else {
        let mut frame = bytes.to_vec();
        frame.extend_from_slice(b"\n\n");
        frame.into()
    }
}
pub(super) fn redact(body: Bytes, token: &str) -> Bytes {
    if token.is_empty() {
        body
    } else {
        Bytes::from(String::from_utf8_lossy(&body).replace(token, "[REDACTED]"))
    }
}
pub(super) fn cancel_body(body: Body, cancel: CancellationToken) -> Body {
    let stream = stream::unfold(
        (body.into_data_stream(), cancel),
        |(mut input, cancel)| async move {
            let item =
                tokio::select! {biased;_=cancel.cancelled()=>return None,item=input.next()=>item};
            item.map(|item| (item, (input, cancel)))
        },
    );
    Body::from_stream(stream)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn responses_usage_preserves_sse_fields_line_endings_and_each_data_line() {
        let raw = Bytes::from_static(b"id: upstream\r\nevent: response.completed\r\n  data:\t{\"response\":{\"usage\":{\"input_tokens\":12,\"output_tokens\":3}}} \t\r\nretry: 100\r\ndata: {\"usage\":{\"output_tokens_details\":{\"reasoning_tokens\":2}}}\r\n\r\n");
        let actual = finalize_translated_usage(raw, "openai-response", &[], &mut true);
        let expected = format!(
            "id: upstream\r\nevent: response.completed\r\n  data:\t{} \t\r\nretry: 100\r\ndata: {}\r\n\r\n",
            json!({"response":{"usage":{"input_tokens":12,"output_tokens":3,"input_tokens_details":{"cached_tokens":0},"output_tokens_details":{"reasoning_tokens":0}}}}),
            json!({"usage":{"output_tokens_details":{"reasoning_tokens":2},"input_tokens_details":{"cached_tokens":0}}}),
        );
        assert_eq!(actual.as_ref(), expected.as_bytes());
    }

    #[test]
    fn claude_input_usage_is_estimated_once_with_sse_layout_intact() {
        let original = br#"{"messages":[{"role":"user","content":"Hello from the fixture"}]}"#;
        let count = crate::providers::meta::tokens::count_claude_input(original).unwrap();
        assert!(count > 0);
        let raw = Bytes::from_static(b"id: message\r\nevent: message_start\r\n\tdata:  {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":0,\"output_tokens\":0}}}\t\r\n\r\n");
        let mut handled = false;
        let actual = finalize_translated_usage(raw.clone(), "claude", original, &mut handled);
        let expected = format!(
            "id: message\r\nevent: message_start\r\n\tdata:  {}\t\r\n\r\n",
            json!({"type":"message_start","message":{"usage":{"input_tokens":count,"output_tokens":0}}})
        );
        assert_eq!(actual.as_ref(), expected.as_bytes());
        assert!(handled);
        assert_eq!(
            finalize_translated_usage(raw.clone(), "claude", original, &mut handled),
            raw
        );
    }
}
