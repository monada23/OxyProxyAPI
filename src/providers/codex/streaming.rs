use super::*;
use crate::{
    core::ExecutionObservation,
    translate::codex::{self, Pair, StreamState},
    transport::TransportResponse,
};
use futures_util::{StreamExt, stream};
use serde_json::Value;
use std::collections::VecDeque;
#[derive(Default)]
pub(super) struct OutputItems {
    indexed: BTreeMap<i64, Value>,
    fallback: Vec<Value>,
    published: bool,
    response_model_final: bool,
    saw_output_delta: bool,
}
impl OutputItems {
    pub(super) fn observe(
        &mut self,
        value: &Value,
        request: &Value,
        observer: Option<&ExecutionObservation>,
    ) {
        let ty = value.get("type").and_then(Value::as_str).unwrap_or("");
        self.saw_output_delta |= matches!(
            ty,
            "response.output_text.delta"
                | "response.refusal.delta"
                | "response.reasoning_text.delta"
                | "response.reasoning_summary_text.delta"
                | "response.function_call_arguments.delta"
        ) && value["delta"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty());
        if let Some(observer) = observer {
            observer.observe_first_byte();
            if token_event(value) {
                observer.observe_token_event();
            }
        }
        if !self.response_model_final
            && matches!(
                ty.trim(),
                "response.created"
                    | "response.in_progress"
                    | "response.completed"
                    | "response.incomplete"
                    | "response.done"
            )
        {
            if let Some(observer) = observer
                && let Some(model) = value.pointer("/response/model").and_then(Value::as_str)
            {
                let model = model.trim();
                if model.len() <= 128 {
                    observer.observe_response_model(model);
                }
            }
            self.response_model_final = matches!(
                ty.trim(),
                "response.completed" | "response.incomplete" | "response.done"
            );
        }
        if ty == "response.output_item.done" {
            if let Some(item) = value.get("item") {
                if let Some(index) = value.get("output_index").and_then(Value::as_i64) {
                    self.indexed.insert(index, item.clone());
                } else {
                    self.fallback.push(item.clone());
                }
            }
        }
        if !matches!(
            ty,
            "response.completed" | "response.incomplete" | "response.failed"
        ) {
            return;
        }
        let Some(observer) = observer else { return };
        let mut items: Vec<Value> = self.indexed.values().cloned().collect();
        items.extend(self.fallback.iter().cloned());
        let response = value.get("response").unwrap_or(value);
        if let Some(detail) = crate::usage::parse_codex_with_output_items(response, &items) {
            observer.replace_primary_detail(detail)
        }
        if !self.published {
            if let Some(detail) =
                crate::usage::parse_codex_image_with_context(response, &items, request)
            {
                let detail = crate::usage::normalize_detail(&detail, "codex", "codex");
                if ![
                    "input_tokens",
                    "output_tokens",
                    "reasoning_tokens",
                    "cached_tokens",
                    "cache_read_tokens",
                    "cache_creation_tokens",
                    "total_tokens",
                ]
                .iter()
                .any(|key| detail.get(*key).and_then(Value::as_i64).unwrap_or_default() != 0)
                    && detail
                        .pointer("/token_breakdown/total_tokens")
                        .and_then(Value::as_i64)
                        .unwrap_or_default()
                        == 0
                {
                    observer.mark_terminal();
                    return;
                }
                let model = request
                    .get("tools")
                    .and_then(Value::as_array)
                    .and_then(|tools| {
                        tools.iter().find(|t| {
                            t.get("type").and_then(Value::as_str) == Some("image_generation")
                        })
                    })
                    .and_then(|tool| tool.get("model"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("gpt-image-2");
                observer.publish_additional(
                    Arc::from(model),
                    Arc::from(""),
                    Arc::from("images"),
                    detail,
                );
                self.published = true;
            }
        }
        observer.mark_terminal();
    }
    pub(super) fn empty_incomplete(&self, value: &Value) -> bool {
        value["type"] == "response.incomplete"
            && !self.saw_output_delta
            && self.indexed.is_empty()
            && self.fallback.is_empty()
            && value
                .pointer("/response/output")
                .and_then(Value::as_array)
                .is_none_or(Vec::is_empty)
            && value
                .pointer("/response/usage/output_tokens")
                .is_some_and(|n| n.is_u64() && n.as_u64() == Some(0))
    }
    pub(super) fn fill_terminal_output(&self, value: &mut Value) {
        if let Some(output) = value
            .pointer_mut("/response/output")
            .and_then(Value::as_array_mut)
            .filter(|output| !output.is_empty())
        {
            for (index, item) in output.iter_mut().enumerate() {
                if item.get("id").is_none_or(|id| {
                    id.is_null() || id.as_str().is_some_and(|id| id.trim().is_empty())
                }) {
                    if let Some(id) = self
                        .indexed
                        .get(&(index as i64))
                        .and_then(|item| item.get("id"))
                        .filter(|id| id.as_str().is_some_and(|id| !id.trim().is_empty()))
                    {
                        item["id"] = id.clone();
                    }
                }
            }
        } else if !self.indexed.is_empty() || !self.fallback.is_empty() {
            let mut output: Vec<Value> = self.indexed.values().cloned().collect();
            output.extend(self.fallback.iter().cloned());
            value["response"]["output"] = Value::Array(output);
        }
    }
}
pub(super) fn response_pair(prepared: &PreparedExecution) -> Option<Pair> {
    let format = prepared
        .metadata
        .get("codex.response_format")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&prepared.source_format);
    Pair::from_format(format, codex::CODEX)
}
pub(super) async fn translate_event(
    prepared: &PreparedExecution,
    pair: Option<Pair>,
    state: &mut StreamState,
    frame: Bytes,
    cancel: &CancellationToken,
) -> Result<Vec<Bytes>, ExecutionError> {
    let Some(crate::providers::PreparedState::Codex(frozen)) = &prepared.state else {
        return Err(request_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "missing frozen Codex response context",
        ));
    };
    state.visible_commentary = frozen.visible_commentary;
    codex::hooks::response_event(
        prepared
            .metadata
            .get("codex.response_format")
            .and_then(Value::as_str)
            .unwrap_or(&prepared.source_format),
        pair,
        &prepared.upstream_model,
        prepared.original_payload.clone(),
        prepared.translated_payload.clone(),
        frame,
        state,
        &frozen.context,
        cancel,
    )
    .await
}
pub(super) fn frame_output(pair: Option<Pair>, bytes: Bytes) -> Bytes {
    if bytes.is_empty() {
        return bytes;
    }
    if matches!(pair, Some(Pair::Claude | Pair::Interactions)) {
        return bytes;
    }
    if bytes.starts_with(b"data:") || bytes.starts_with(b"event:") {
        let mut v = bytes.to_vec();
        if !v.ends_with(b"\n\n") {
            v.extend_from_slice(b"\n\n")
        }
        v.into()
    } else {
        let mut v = Vec::with_capacity(bytes.len() + 8);
        v.extend_from_slice(b"data: ");
        v.extend_from_slice(&bytes);
        v.extend_from_slice(b"\n\n");
        v.into()
    }
}

pub(super) fn model_level_cooling(prepared: &PreparedExecution) -> bool {
    matches!(&prepared.state, Some(crate::providers::PreparedState::Codex(state)) if state.model_level_cooling)
}

pub(super) fn normalize_event(value: &mut Value) -> bool {
    if value["type"] == "response.done" {
        value["type"] = Value::String("response.completed".into());
        true
    } else {
        false
    }
}

pub(super) fn truncation() -> ExecutionError {
    let mut error = request_error(
        StatusCode::BAD_GATEWAY,
        "Codex stream closed before a terminal response event",
    );
    error.accepted = true;
    error.request_scoped = false;
    error.stream_truncated = true;
    error
}

pub(super) fn rejection(
    prepared: &PreparedExecution,
    value: &Value,
    headers: &HeaderMap,
    items: &OutputItems,
) -> Option<ExecutionError> {
    let mut error = if items.empty_incomplete(value) {
        let mut error = request_error(
            StatusCode::BAD_GATEWAY,
            "stream error: upstream terminated with incomplete empty response (0 tokens)",
        );
        error.request_scoped = false;
        error.stream_truncated = true;
        error
    } else {
        super::errors::terminal(value, model_level_cooling(prepared))?
    };
    for name in headers.keys() {
        if !error.headers.contains_key(name) {
            for value in headers.get_all(name) {
                error.headers.append(name.clone(), value.clone());
            }
        }
    }
    error.retry_after = error
        .retry_after
        .or_else(|| crate::core::request_scoped::retry_after(&error.headers));
    error.accepted = true;
    if let Some(observer) = &prepared.observation {
        observer.mark_terminal();
        observer.record_failure(Arc::new(error.clone()));
    }
    Some(error)
}

pub(crate) fn token_event(value: &Value) -> bool {
    let nonempty = |key: &str| {
        value
            .pointer(key)
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
    };
    match value["type"].as_str().unwrap_or("") {
        "response.reasoning_summary_text.delta"
        | "response.reasoning.delta"
        | "response.reasoning_text.delta"
        | "response.output_text.delta"
        | "response.text.delta"
        | "response.function_call_arguments.delta"
        | "response.custom_tool_call_input.delta"
        | "response.code_interpreter_call_code.delta"
        | "response.mcp_call_arguments.delta"
        | "response.shell_call_command.delta"
        | "response.refusal.delta"
        | "response.audio.transcript.delta" => nonempty("/delta"),
        "response.audio.delta" => nonempty("/delta") || nonempty("/data"),
        "response.image_generation_call.partial_image" => nonempty("/partial_image_b64"),
        "response.shell_call_command.added" | "response.shell_call_command.done" => {
            nonempty("/command")
        }
        "response.reasoning_summary_text.done"
        | "response.reasoning_text.done"
        | "response.output_text.done" => nonempty("/text"),
        "response.refusal.done" => nonempty("/refusal"),
        "response.function_call_arguments.done" | "response.mcp_call_arguments.done" => {
            nonempty("/arguments")
        }
        "response.custom_tool_call_input.done" => nonempty("/input"),
        "response.code_interpreter_call_code.done" => nonempty("/code"),
        "response.reasoning_summary_part.done" => nonempty("/part/text"),
        "response.content_part.done" => nonempty("/part/text") || nonempty("/part/refusal"),
        "response.output_item.done" => match value["item"]["type"].as_str().unwrap_or("") {
            "function_call" => nonempty("/item/arguments"),
            "custom_tool_call" => nonempty("/item/input"),
            "reasoning" => ["summary", "content"].iter().any(|key| {
                value["item"][key].as_array().is_some_and(|parts| {
                    parts
                        .iter()
                        .any(|part| part["text"].as_str().is_some_and(|s| !s.is_empty()))
                })
            }),
            "message" => value["item"]["content"].as_array().is_some_and(|parts| {
                parts.iter().any(|part| {
                    part["text"].as_str().is_some_and(|s| !s.is_empty())
                        || part["refusal"].as_str().is_some_and(|s| !s.is_empty())
                })
            }),
            _ => false,
        },
        "response.completed"
        | "response.done"
        | "response.incomplete"
        | "response.failed"
        | "error" => true,
        _ => false,
    }
}

pub(super) struct Bootstrap {
    pub(super) active: bool,
    pub(super) enabled: bool,
    pub(super) timed: bool,
    pub(super) deadline: tokio::time::Instant,
    frames: usize,
    bytes: usize,
    irreversible: bool,
    pub(super) held: VecDeque<Bytes>,
}
impl Bootstrap {
    pub(super) fn new(prepared: &PreparedExecution) -> Self {
        let (active, timeout) = match &prepared.state {
            Some(crate::providers::PreparedState::Codex(state)) => {
                (state.bootstrap_buffering, state.bootstrap_timeout)
            }
            _ => (false, Duration::ZERO),
        };
        Self {
            active,
            enabled: active,
            timed: !timeout.is_zero(),
            irreversible: false,
            deadline: tokio::time::Instant::now() + timeout,
            frames: 0,
            bytes: 0,
            held: VecDeque::new(),
        }
    }
    pub(super) fn expired(&self) -> bool {
        self.active && self.timed && tokio::time::Instant::now() >= self.deadline
    }
    pub(super) fn hold(
        &mut self,
        value: Option<&Value>,
        raw: &[u8],
        chunks: Vec<Bytes>,
        websocket: bool,
    ) -> Vec<Bytes> {
        self.irreversible |= value.is_some_and(|value| !bufferable(value));
        if !self.active {
            return chunks;
        }
        self.frames += if websocket {
            1
        } else {
            raw.iter().filter(|b| **b == b'\n').count().max(1)
        };
        self.bytes += raw.len() + chunks.iter().map(Bytes::len).sum::<usize>();
        if !self.expired()
            && self.frames <= 48
            && self.bytes <= 1 << 20
            && value.is_none_or(bufferable)
        {
            self.held.extend(chunks);
            return Vec::new();
        }
        self.active = false;
        self.held.drain(..).chain(chunks).collect()
    }
    pub(super) fn retry(&self, error: &mut ExecutionError) -> bool {
        if !self.active || self.expired() {
            return false;
        }
        let body: Value = serde_json::from_slice(&error.body).unwrap_or(Value::Null);
        let kind = body["error"]["type"]
            .as_str()
            .unwrap_or("")
            .to_ascii_lowercase();
        let code = body["error"]["code"]
            .as_str()
            .unwrap_or("")
            .to_ascii_lowercase();
        let message = body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .to_ascii_lowercase();
        let billing = kind == "insufficient_quota"
            || matches!(
                code.as_str(),
                "insufficient_quota" | "credit_balance_exhausted"
            );
        let overload = error.transient_rate_limit
            || matches!(
                kind.as_str(),
                "service_unavailable_error" | "rate_limit_error"
            )
            || matches!(
                code.as_str(),
                "server_is_overloaded" | "rate_limit_exceeded"
            )
            || (kind == "server_error" || code == "server_error")
                && message.contains("you can retry your request");
        if billing || overload {
            if overload
                && !(error.status == StatusCode::TOO_MANY_REQUESTS && error.retry_after.is_some())
            {
                error.status = StatusCode::SERVICE_UNAVAILABLE;
            }
            error.replay = crate::core::ReplayDisposition::StructuredRejection;
            true
        } else {
            false
        }
    }
    pub(super) fn over_budget(&self, pending: &[u8], websocket: bool) -> bool {
        self.bytes + pending.len() > 1 << 20
            || self.frames
                + if websocket {
                    1
                } else {
                    pending.iter().filter(|b| **b == b'\n').count()
                }
                > 48
    }
}

fn empty_part(part: &Value) -> bool {
    match part["type"].as_str().unwrap_or("") {
        "output_text" | "summary_text" | "text" | "reasoning_text" => {
            part["text"].as_str().is_none_or(str::is_empty)
        }
        "refusal" => part["refusal"].as_str().is_none_or(str::is_empty),
        _ => false,
    }
}
fn bufferable(value: &Value) -> bool {
    let empty_list = |list: &Value| {
        list.as_array()
            .is_none_or(|parts| parts.iter().all(empty_part))
    };
    match value["type"].as_str().unwrap_or("") {
        "response.created"
        | "response.in_progress"
        | "codex.rate_limits"
        | "codex.response.metadata"
        | "response.metadata"
        | "keepalive" => true,
        "response.content_part.added" | "response.reasoning_summary_part.added" => {
            empty_part(&value["part"])
        }
        "response.output_item.added" => match value["item"]["type"].as_str().unwrap_or("") {
            "message" => empty_list(&value["item"]["content"]),
            "reasoning" => {
                value["item"]["encrypted_content"]
                    .as_str()
                    .is_none_or(str::is_empty)
                    && empty_list(&value["item"]["summary"])
                    && empty_list(&value["item"]["content"])
            }
            "function_call" => value["item"]["arguments"]
                .as_str()
                .is_none_or(str::is_empty),
            "custom_tool_call" => value["item"]["input"].as_str().is_none_or(str::is_empty),
            _ => false,
        },
        _ => false,
    }
}
pub(super) async fn record_replay(
    prepared: &PreparedExecution,
    value: &Value,
    cancel: &CancellationToken,
) -> Result<(), ExecutionError> {
    if value["type"] == "response.completed"
        && let Some(crate::providers::PreparedState::Codex(state)) = &prepared.state
        && let Some(scope) = &state.reasoning_scope
    {
        if let Err(error) = scope.completed(value, cancel).await {
            tracing::warn!(%error, "Codex reasoning replay cache write failed");
        }
    }
    Ok(())
}
pub(super) async fn invalidate_replay(
    prepared: &PreparedExecution,
    error: &ExecutionError,
    cancel: &CancellationToken,
) -> Result<(), ExecutionError> {
    if let Some(crate::providers::PreparedState::Codex(state)) = &prepared.state
        && let Some(scope) = &state.reasoning_scope
    {
        scope.invalidate(error.status, &error.body, cancel).await?;
    }
    Ok(())
}
pub(super) async fn translate_nonstream(
    prepared: &PreparedExecution,
    pair: Option<Pair>,
    raw: Bytes,
    cancel: &CancellationToken,
) -> Result<Bytes, ExecutionError> {
    let Some(crate::providers::PreparedState::Codex(state)) = &prepared.state else {
        return Err(request_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "missing frozen Codex response context",
        ));
    };
    codex::hooks::response_nonstream(
        prepared
            .metadata
            .get("codex.response_format")
            .and_then(Value::as_str)
            .unwrap_or(&prepared.source_format),
        pair,
        &prepared.upstream_model,
        prepared.original_payload.clone(),
        prepared.translated_payload.clone(),
        raw,
        state.visible_commentary,
        &state.context,
        cancel,
    )
    .await
}

pub(super) async fn response(
    prepared: PreparedExecution,
    response: TransportResponse,
    cancel: CancellationToken,
    capture: Option<crate::logging::AttemptCapture>,
) -> Result<ExecutionResponse, ExecutionError> {
    if let Some(observer) = prepared.observation.as_ref() {
        observer.mark_accepted()
    }
    let compact = prepared.request.url.path().ends_with("/compact");
    let pair = response_pair(&prepared);
    if compact {
        let body = collect(response.body, &cancel).await?;
        if let Some(observer) = prepared.observation.as_ref() {
            let value: Value = serde_json::from_slice(&body)
                .map_err(|e| request_error(StatusCode::BAD_GATEWAY, e.to_string()))?;
            if let Some(detail) = crate::usage::parse_codex(&value) {
                observer.replace_primary_detail(detail)
            }
            observer.mark_terminal()
        }
        return Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: Body::from(body),
            incomplete: false,
            metadata: BTreeMap::new(),
        });
    }
    let request: Value = serde_json::from_slice(&prepared.translated_payload)
        .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
    if !prepared.stream {
        return nonstream(prepared, response, cancel, request, pair).await;
    }
    let input = response.body.into_data_stream();
    let status = response.status;
    let mut headers = response.headers;
    headers.remove(http::header::CONTENT_LENGTH);
    headers.remove(http::header::CONTENT_ENCODING);
    let error_headers = headers.clone();
    let bootstrap = Bootstrap::new(&prepared);
    let output = stream::unfold(
        (
            input,
            codex::SseDecoder::default(),
            StreamState::default(),
            OutputItems::default(),
            VecDeque::<Result<Bytes, std::io::Error>>::new(),
            prepared,
            request,
            cancel,
            false,
            false,
            false,
            bootstrap,
            error_headers,
            capture,
        ),
        move |(
            mut input,
            mut decoder,
            mut state,
            mut items,
            mut queue,
            prepared,
            request,
            cancel,
            mut ended,
            mut emitted,
            mut eof,
            mut bootstrap,
            headers,
            capture,
        )| async move {
            loop {
                if cancel.is_cancelled() {
                    return None;
                }
                if let Some(chunk) = queue.pop_front() {
                    emitted |= chunk.as_ref().is_ok_and(|bytes| !bytes.is_empty());
                    return Some((
                        chunk,
                        (
                            input, decoder, state, items, queue, prepared, request, cancel, ended,
                            emitted, eof, bootstrap, headers, capture,
                        ),
                    ));
                }
                if ended || cancel.is_cancelled() {
                    return None;
                }
                if bootstrap.expired() {
                    bootstrap.active = false;
                    queue.extend(bootstrap.held.drain(..).map(Ok));
                    if !queue.is_empty() {
                        continue;
                    }
                }
                let frame = decoder
                    .next_frame()
                    .or_else(|| if eof { decoder.finish() } else { None });
                if let Some(frame) = frame {
                    let payload = codex::event_data(&frame);
                    if payload.is_empty() {
                        queue.extend(
                            bootstrap
                                .hold(None, &frame, vec![frame.clone()], false)
                                .into_iter()
                                .map(Ok),
                        );
                        continue;
                    }
                    if payload == b"[DONE]" {
                        continue;
                    }
                    let Ok(mut value) = serde_json::from_slice::<Value>(&payload) else {
                        bootstrap.active = false;
                        queue.extend(bootstrap.held.drain(..).map(Ok));
                        continue;
                    };
                    let normalized = normalize_event(&mut value);
                    items.observe(&value, &request, prepared.observation.as_ref());
                    if bootstrap.active && bootstrap.over_budget(&frame, false) {
                        bootstrap.active = false;
                    }
                    if let Some(mut error) = rejection(&prepared, &value, &headers, &items) {
                        super::capture::error(capture.as_ref(), "Codex upstream stream failed");
                        if let Err(invalidation) =
                            invalidate_replay(&prepared, &error, &cancel).await
                        {
                            error = invalidation;
                        }
                        let retry = !emitted
                            && if bootstrap.active {
                                bootstrap.retry(&mut error)
                            } else {
                                !bootstrap.enabled
                                    && !bootstrap.irreversible
                                    && !items.empty_incomplete(&value)
                                    && prepared.metadata.get("public_http_generation")
                                        == Some(&Value::Bool(true))
                            };
                        if retry {
                            error.replay = crate::core::ReplayDisposition::StructuredRejection;
                        } else {
                            queue.extend(bootstrap.held.drain(..).map(Ok));
                        }
                        if let Some(observer) = &prepared.observation {
                            observer.record_failure(Arc::new(error.clone()));
                        }
                        queue.push_back(Err(std::io::Error::other(error)));
                        ended = true;
                        continue;
                    }
                    let terminal = matches!(
                        value["type"].as_str(),
                        Some("response.completed" | "response.incomplete")
                    );
                    if terminal {
                        items.fill_terminal_output(&mut value);
                        if let Err(error) = record_replay(&prepared, &value, &cancel).await {
                            queue.extend(bootstrap.held.drain(..).map(Ok));
                            queue.push_back(Err(std::io::Error::other(error)));
                            ended = true;
                            continue;
                        }
                    }
                    let translated_frame = if terminal || normalized {
                        Bytes::from(format!("data: {}", value))
                    } else {
                        frame.clone()
                    };
                    match translate_event(&prepared, pair, &mut state, translated_frame, &cancel)
                        .await
                    {
                        Ok(chunks) => {
                            let chunks = chunks
                                .into_iter()
                                .filter(|b| !b.is_empty())
                                .map(|b| frame_output(pair, b))
                                .collect();
                            queue.extend(
                                bootstrap
                                    .hold(Some(&value), &frame, chunks, false)
                                    .into_iter()
                                    .map(Ok),
                            );
                        }
                        Err(error) => {
                            queue.extend(bootstrap.held.drain(..).map(Ok));
                            queue.push_back(Err(std::io::Error::other(error)));
                            ended = true;
                        }
                    }
                    ended |= terminal;
                    continue;
                }
                if eof {
                    let error = truncation();
                    super::capture::error(capture.as_ref(), &error.message);
                    if let Some(observer) = &prepared.observation {
                        observer.record_failure(Arc::new(error.clone()));
                    }
                    queue.extend(bootstrap.held.drain(..).map(Ok));
                    queue.push_back(Err(std::io::Error::other(error)));
                    ended = true;
                    continue;
                }
                if bootstrap.active && bootstrap.over_budget(decoder.buffered(), false) {
                    bootstrap.active = false;
                    queue.extend(bootstrap.held.drain(..).map(Ok));
                    if !queue.is_empty() {
                        continue;
                    }
                }
                let next = tokio::select! { biased;
                    _ = cancel.cancelled() => return None,
                    _ = tokio::time::sleep_until(bootstrap.deadline), if bootstrap.active && bootstrap.timed => {
                        bootstrap.active = false;
                        queue.extend(bootstrap.held.drain(..).map(Ok));
                        continue;
                    },
                    next = input.next() => next,
                };
                match next {
                    Some(Ok(bytes)) => {
                        if !bytes.is_empty()
                            && let Some(observer) = &prepared.observation
                        {
                            observer.observe_first_byte();
                        }
                        decoder.push(&bytes);
                    }
                    Some(Err(error)) => {
                        let mut failure = truncation();
                        failure.message = error.to_string().into();
                        if let Some(observer) = &prepared.observation {
                            observer.record_failure(Arc::new(failure.clone()));
                        }
                        queue.extend(bootstrap.held.drain(..).map(Ok));
                        queue.push_back(Err(std::io::Error::other(failure)));
                        ended = true;
                    }
                    None => eof = true,
                }
            }
        },
    );
    Ok(ExecutionResponse {
        status,
        headers,
        body: Body::from_stream(output),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}
async fn nonstream(
    prepared: PreparedExecution,
    response: TransportResponse,
    cancel: CancellationToken,
    request: Value,
    pair: Option<Pair>,
) -> Result<ExecutionResponse, ExecutionError> {
    let status = response.status;
    let mut headers = response.headers;
    let mut input = response.body.into_data_stream();
    let mut decoder = codex::SseDecoder::default();
    let mut items = OutputItems::default();
    let mut complete = None;
    let mut raw = Vec::new();
    loop {
        while let Some(frame) = decoder.next_frame() {
            let payload = codex::event_data(&frame);
            if let Ok(mut value) = serde_json::from_slice::<Value>(&payload) {
                normalize_event(&mut value);
                items.observe(&value, &request, prepared.observation.as_ref());
                if matches!(
                    value.get("type").and_then(Value::as_str),
                    Some(
                        "response.completed" | "response.incomplete" | "response.failed" | "error"
                    )
                ) {
                    complete = Some(value);
                    break;
                }
            }
        }
        if complete.is_some() {
            break;
        }
        match tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),r=input.next()=>r} {
            Some(Ok(bytes)) => {
                if !bytes.is_empty()
                    && let Some(observer) = &prepared.observation
                {
                    observer.observe_first_byte();
                }
                raw.extend_from_slice(&bytes);
                decoder.push(&bytes)
            }
            Some(Err(error)) => {
                let mut e = request_error(StatusCode::BAD_GATEWAY, error.to_string());
                e.accepted = true;
                e.stream_truncated = true;
                return Err(e);
            }
            None => break,
        }
    }
    if complete.is_none() {
        if let Some(frame) = decoder.finish() {
            if let Ok(mut value) = serde_json::from_slice::<Value>(&codex::event_data(&frame)) {
                normalize_event(&mut value);
                if matches!(
                    value.get("type").and_then(Value::as_str),
                    Some(
                        "response.completed" | "response.incomplete" | "response.failed" | "error"
                    )
                ) {
                    items.observe(&value, &request, prepared.observation.as_ref());
                    complete = Some(value)
                }
            }
        }
    }
    if complete.is_none() {
        if let Ok(value) = serde_json::from_slice::<Value>(&raw) {
            if value.get("output").is_some()
                && matches!(
                    value.get("status").and_then(Value::as_str),
                    Some("completed" | "incomplete" | "failed")
                )
            {
                let ty = format!("response.{}", value["status"].as_str().unwrap_or("failed"));
                let event = serde_json::json!({"type":ty,"response":value});
                items.observe(&event, &request, prepared.observation.as_ref());
                complete = Some(event)
            }
        }
    }
    let Some(mut value) = complete else {
        let mut e = request_error(
            StatusCode::BAD_GATEWAY,
            "Codex stream closed before a terminal response event",
        );
        e.accepted = true;
        e.stream_truncated = true;
        return Err(e);
    };
    items.fill_terminal_output(&mut value);
    let rejection = rejection(&prepared, &value, &headers, &items);
    if let Some(mut error) = rejection {
        error.accepted = true;
        invalidate_replay(&prepared, &error, &cancel).await?;
        return Err(error);
    }
    let incomplete = value.get("type").and_then(Value::as_str) == Some("response.incomplete");
    let raw: Bytes = serde_json::to_vec(&value)
        .map_err(|e| request_error(StatusCode::BAD_GATEWAY, e.to_string()))?
        .into();
    record_replay(&prepared, &value, &cancel).await?;
    if let Some(crate::providers::PreparedState::Codex(state)) = &prepared.state
        && state.compaction
    {
        let summary = Bytes::from(
            serde_json::to_vec(value.get("response").unwrap_or(&value))
                .map_err(|e| request_error(StatusCode::BAD_GATEWAY, e.to_string()))?,
        );
        let body = crate::providers::openai::compaction::response(
            &prepared.upstream_model,
            &summary,
            state.compaction_stream,
        )?;
        headers.remove(http::header::CONTENT_LENGTH);
        headers.remove(http::header::CONTENT_ENCODING);
        headers.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static(if state.compaction_stream {
                "text/event-stream"
            } else {
                "application/json"
            }),
        );
        return Ok(ExecutionResponse {
            status,
            headers,
            body: Body::from(body),
            incomplete: false,
            metadata: BTreeMap::new(),
        });
    }
    let converted = translate_nonstream(&prepared, pair, raw, &cancel).await?;
    headers.remove(http::header::CONTENT_LENGTH);
    headers.remove(http::header::CONTENT_ENCODING);
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    Ok(ExecutionResponse {
        status,
        headers,
        body: Body::from(converted),
        incomplete,
        metadata: BTreeMap::new(),
    })
}
pub(super) fn cancel_body(body: Body, cancel: CancellationToken) -> Body {
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), cancel),
        |(mut input, cancel)| async move {
            tokio::select! {_ = cancel.cancelled()=>None,r=input.next()=>r.map(|r|(r,(input,cancel)))}
        },
    ))
}

#[cfg(test)]
mod additional_usage_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn served_model_tracks_authoritative_events_until_completion() {
        let observation = ExecutionObservation::default();
        let mut items = OutputItems::default();
        for event in [
            json!({"type":"response.created","response":{"model":"  served-initial  "}}),
            json!({"type":"response.in_progress","response":{"model":"served-final"}}),
            json!({"type":"response.output_text.delta","response":{"model":"delta-metadata"}}),
            json!({"type":"response.completed","response":{"model":"x".repeat(129),"usage":{"input_tokens":2,"output_tokens":3}}}),
            json!({"type":"response.created","response":{"model":"another-turn"}}),
        ] {
            items.observe(&event, &json!({}), Some(&observation));
        }
        let detail = observation.take().primary_detail.unwrap();
        assert_eq!(detail["response_model"], "served-final");
        assert_eq!(detail["input_tokens"], 2);
        assert_eq!(detail["output_tokens"], 3);
    }

    #[test]
    fn image_additional_requires_nonzero_tokens_and_publishes_once() {
        let request = json!({"tools":[{"type":"image_generation","model":"image-model"}]});
        for tokens in [0, 3] {
            let observer = ExecutionObservation::default();
            let event = json!({"type":"response.completed","response":{
                "usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0},
                "tool_usage":{"image_gen":{"input_tokens":tokens,"output_tokens":0,"total_tokens":tokens}},
                "output":[{"type":"image_generation_call","status":"completed","result":"image"}]
            }});
            let mut items = OutputItems::default();
            items.observe(&event, &request, Some(&observer));
            items.observe(&event, &request, Some(&observer));
            let usage = observer.take();
            assert!(usage.terminal);
            assert!(usage.primary_detail.is_some());
            assert_eq!(usage.additional.len(), usize::from(tokens != 0));
            if tokens != 0 {
                assert_eq!(usage.additional[0].model.as_ref(), "image-model");
                assert_eq!(usage.additional[0].detail["input_tokens"], tokens);
            }
        }
    }
    #[tokio::test(start_paused = true)]
    async fn metadata_first_packet_and_substantive_ttft_are_independent() {
        let observation = ExecutionObservation::default();
        let mut items = OutputItems::default();
        items.observe(
            &json!({"type":"response.created","response":{"model":"served"}}),
            &json!({}),
            Some(&observation),
        );
        for value in [
            json!({"type":"response.metadata","metadata":{}}),
            json!({"type":"response.output_text.delta","delta":""}),
            json!({"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"opaque","summary":[]}}),
            json!({"type":"response.shell_call_output_content.delta","delta":"side effect"}),
        ] {
            items.observe(&value, &json!({}), Some(&observation));
        }
        tokio::time::advance(Duration::from_millis(1250)).await;
        items.observe(
            &json!({"type":"response.function_call_arguments.delta","delta":"{}"}),
            &json!({}),
            Some(&observation),
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        items.observe(&json!({"type":"response.completed","response":{"output":[],"usage":{"output_tokens":1}}}), &json!({}), Some(&observation));
        let usage = observation.take();
        assert_eq!(usage.first_byte, Some(Duration::ZERO));
        assert_eq!(usage.first_token_event, Some(Duration::from_millis(1250)));
        assert!(usage.terminal);
    }

    #[tokio::test(start_paused = true)]
    async fn bootstrap_deadline_and_closed_allowlist_preserve_replay_boundary() {
        let mut bootstrap = Bootstrap {
            active: true,
            enabled: true,
            timed: true,
            irreversible: false,
            deadline: tokio::time::Instant::now() + Duration::from_secs(1),
            frames: 0,
            bytes: 0,
            held: VecDeque::new(),
        };
        let created = json!({"type":"response.created"});
        assert!(
            bootstrap
                .hold(
                    Some(&created),
                    b"data: {}\n\n",
                    vec![Bytes::from_static(b"created")],
                    false
                )
                .is_empty()
        );
        tokio::time::advance(Duration::from_secs(1)).await;
        let mut overload = super::super::errors::terminal(
            &json!({"type":"error","error":{"code":"server_is_overloaded"}}),
            false,
        )
        .unwrap();
        assert!(!bootstrap.retry(&mut overload));
        assert_eq!(
            bootstrap.hold(Some(&created), b"data: {}\n\n", Vec::new(), false),
            vec![Bytes::from_static(b"created")]
        );
        for value in [
            json!({"type":"response.output_item.added","item":{"type":"web_search_call"}}),
            json!({"type":"response.shell_call_output_content.delta","delta":""}),
            json!({"type":"response.content_part.added","part":{"type":"output_audio"}}),
        ] {
            assert!(!bufferable(&value));
        }
    }
}
