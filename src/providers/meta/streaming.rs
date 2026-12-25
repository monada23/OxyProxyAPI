use super::*;
use crate::{core::ExecutionObservation, transport::TransportResponse};
use futures_util::{StreamExt, stream};
use std::collections::{HashSet, VecDeque};

struct Guard {
    observation: Option<ExecutionObservation>,
    terminal: bool,
    emitted: bool,
}
impl Drop for Guard {
    fn drop(&mut self) {
        if !self.terminal {
            if let Some(observation) = &self.observation {
                observation.mark_failed();
            }
        }
    }
}
#[derive(Default)]
struct Tracker {
    items: BTreeMap<i64, Value>,
    fallback: Vec<Value>,
    added: Keys,
    seen: Keys,
    parts: HashSet<(String, i64)>,
    part_indices: HashSet<(i64, i64)>,
    part_fallback: HashSet<(i64, i64)>,
    unkeyed: bool,
    sequence: i64,
    response_model_final: bool,
}
#[derive(Default)]
struct Keys {
    ids: HashSet<String>,
    indices: HashSet<i64>,
    fallback: HashSet<i64>,
}
impl Keys {
    fn insert(&mut self, id: &str, index: Option<i64>) -> bool {
        if !id.is_empty() {
            self.ids.insert(id.into());
            if let Some(index) = index {
                self.fallback.insert(index);
            }
            true
        } else if let Some(index) = index {
            self.indices.insert(index);
            true
        } else {
            false
        }
    }
    fn contains(&self, id: &str, index: i64) -> bool {
        self.ids.contains(id)
            || self.indices.contains(&index)
            || (id.is_empty() && self.fallback.contains(&index))
    }
}
impl Tracker {
    fn observe(&mut self, value: &Value) {
        self.sequence = self
            .sequence
            .max(value["sequence_number"].as_i64().unwrap_or(0));
        let index = value["output_index"].as_i64();
        let item_id = value["item_id"].as_str().unwrap_or("");
        match value["type"].as_str().unwrap_or("") {
            "response.output_item.done" => {
                if let Some(item) = value.get("item") {
                    if let Some(index) = index {
                        self.items.insert(index, item.clone());
                    } else {
                        self.fallback.push(item.clone());
                    }
                    if item["type"] == "message"
                        && !self.seen.insert(item["id"].as_str().unwrap_or(""), index)
                    {
                        self.unkeyed = true;
                    }
                }
            }
            "response.output_item.added"
                if value.pointer("/item/type").and_then(Value::as_str) == Some("message") =>
            {
                self.added.insert(
                    value
                        .pointer("/item/id")
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                    index,
                );
            }
            "response.output_text.delta" | "response.refusal.delta"
                if value["delta"].as_str().is_some_and(|s| !s.is_empty()) =>
            {
                if !self.seen.insert(item_id, index) {
                    self.unkeyed = true;
                }
            }
            "response.content_part.added"
                if matches!(
                    value.pointer("/part/type").and_then(Value::as_str),
                    Some("output_text" | "refusal")
                ) =>
            {
                if let Some(content) = value["content_index"].as_i64() {
                    if !item_id.is_empty() {
                        self.parts.insert((item_id.into(), content));
                        if let Some(index) = index {
                            self.part_fallback.insert((index, content));
                        }
                    } else if let Some(index) = index {
                        self.part_indices.insert((index, content));
                    }
                }
            }
            _ => {}
        }
    }
    fn fill(&self, value: &mut Value) {
        if let Some(output) = value
            .pointer_mut("/response/output")
            .and_then(Value::as_array_mut)
            .filter(|a| !a.is_empty())
        {
            for (index, item) in output.iter_mut().enumerate() {
                if item.get("id").is_none_or(|id| {
                    id.is_null() || id.as_str().is_some_and(|s| s.trim().is_empty())
                }) {
                    if let Some(id) = self
                        .items
                        .get(&(index as i64))
                        .and_then(|i| i.get("id"))
                        .filter(|id| id.as_str().is_some_and(|s| !s.trim().is_empty()))
                    {
                        item["id"] = id.clone();
                    }
                }
            }
        } else if !self.items.is_empty() || !self.fallback.is_empty() {
            let mut items = self.items.values().cloned().collect::<Vec<_>>();
            items.extend(self.fallback.iter().cloned());
            value["response"]["output"] = json!(items);
        }
    }
    fn event(&mut self, kind: &str, mut value: Value) -> Value {
        self.sequence += 1;
        value["type"] = json!(kind);
        value["sequence_number"] = json!(self.sequence);
        value
    }
    fn synthesize(&mut self, value: &mut Value) -> Vec<Value> {
        let mut out = vec![];
        for (index, item) in value
            .pointer("/response/output")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .enumerate()
        {
            if item["type"] != "message" {
                continue;
            }
            let index = index as i64;
            let id = item["id"].as_str().unwrap_or("");
            if self.unkeyed || self.seen.contains(id, index) {
                continue;
            }
            if !self.added.contains(id, index) {
                let mut added = item.clone();
                added["status"] = json!("in_progress");
                added["content"] = json!([]);
                out.push(self.event(
                    "response.output_item.added",
                    json!({"output_index":index,"item":added}),
                ));
            }
            for (content, part) in item["content"].as_array().into_iter().flatten().enumerate() {
                let content = content as i64;
                let refusal = part["type"] == "refusal";
                if !refusal && part["type"] != "output_text" {
                    continue;
                }
                let mut common = json!({"output_index":index,"content_index":content});
                if !id.is_empty() {
                    common["item_id"] = json!(id);
                }
                if !self.parts.contains(&(id.into(), content))
                    && !self.part_indices.contains(&(index, content))
                    && !(id.is_empty() && self.part_fallback.contains(&(index, content)))
                {
                    let mut event = common.clone();
                    event["part"] = if refusal {
                        json!({"type":"refusal","refusal":""})
                    } else {
                        json!({"type":"output_text","text":"","annotations":[]})
                    };
                    out.push(self.event("response.content_part.added", event));
                }
                let text = if refusal {
                    part["refusal"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .or_else(|| part["text"].as_str())
                        .unwrap_or("")
                } else {
                    part["text"].as_str().unwrap_or("")
                };
                if !text.is_empty() {
                    let mut event = common.clone();
                    event["delta"] = json!(text);
                    out.push(self.event(
                        if refusal {
                            "response.refusal.delta"
                        } else {
                            "response.output_text.delta"
                        },
                        event,
                    ));
                }
                let mut event = common.clone();
                event[if refusal { "refusal" } else { "text" }] = json!(text);
                out.push(self.event(
                    if refusal {
                        "response.refusal.done"
                    } else {
                        "response.output_text.done"
                    },
                    event,
                ));
                common["part"] = part.clone();
                out.push(self.event("response.content_part.done", common));
            }
            out.push(self.event(
                "response.output_item.done",
                json!({"output_index":index,"item":item}),
            ));
        }
        if !out.is_empty()
            && value["sequence_number"]
                .as_i64()
                .is_some_and(|s| s <= self.sequence)
        {
            self.sequence += 1;
            value["sequence_number"] = json!(self.sequence);
        }
        out
    }
    fn usage(&mut self, value: &Value, observation: Option<&ExecutionObservation>) {
        if let Some(observation) = observation {
            if !self.response_model_final {
                if let Some(model) = [value.pointer("/response/model"), value.get("model")]
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .find(|model| model.len() <= 128)
                {
                    observation.observe_response_model(model);
                    self.response_model_final = terminal(value)
                        || matches!(value["status"].as_str(), Some("completed" | "incomplete"));
                }
            }
            let mut items = self.items.values().cloned().collect::<Vec<_>>();
            items.extend(self.fallback.iter().cloned());
            if let Some(detail) = crate::usage::parse_codex_with_output_items(
                value.get("response").unwrap_or(value),
                &items,
            ) {
                observation.replace_primary_detail(detail);
            }
        }
    }
}
fn terminal(value: &Value) -> bool {
    matches!(
        value["type"].as_str(),
        Some("response.completed" | "response.incomplete" | "response.done")
    )
}
fn event_error(value: &Value, guard: &mut Guard) -> Option<ExecutionError> {
    if !matches!(value["type"].as_str(), Some("error" | "response.failed")) {
        return None;
    }
    let status = value
        .pointer("/error/code")
        .and_then(Value::as_u64)
        .filter(|n| (400..=599).contains(n))
        .and_then(|n| StatusCode::from_u16(n as u16).ok())
        .unwrap_or(StatusCode::BAD_GATEWAY);
    let mut error = upstream_error(status, HeaderMap::new(), Bytes::from(value.to_string()));
    error.accepted = true;
    error.stream_truncated = guard.emitted;
    if !guard.emitted {
        error.replay = crate::core::ReplayDisposition::StructuredRejection;
        guard.terminal = true;
        if let Some(observer) = &guard.observation {
            observer.mark_terminal();
        }
    }
    if let Some(observer) = &guard.observation {
        observer.mark_failed();
    }
    Some(error)
}
fn token_event(value: &Value) -> bool {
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
        "response.output_item.done" => match value
            .pointer("/item/type")
            .and_then(Value::as_str)
            .unwrap_or("")
        {
            "function_call" => nonempty("/item/arguments"),
            "custom_tool_call" => nonempty("/item/input"),
            "reasoning" => ["/item/summary", "/item/content"].iter().any(|path| {
                value
                    .pointer(path)
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .any(|p| p["text"].as_str().is_some_and(|s| !s.is_empty()))
            }),
            "message" => value
                .pointer("/item/content")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .any(|p| {
                    p["text"].as_str().is_some_and(|s| !s.is_empty())
                        || p["refusal"].as_str().is_some_and(|s| !s.is_empty())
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
fn normalize_done(value: &mut Value) {
    if value["type"] == "response.done" {
        value["type"] = json!(if value
            .pointer("/response/status")
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("incomplete"))
        {
            "response.incomplete"
        } else {
            "response.completed"
        });
    }
}
fn filtered(frame: &Bytes, value: &Value) -> bool {
    value["type"] == "response.subscription_usage"
        || (value
            .get("type")
            .is_none_or(|v| v.as_str().is_none_or(str::is_empty))
            && value.get("subscription").is_some_and(Value::is_object))
        || frame
            .split(|b| *b == b'\n')
            .any(|line| line.trim_ascii() == b"event: response.subscription_usage")
            && value
                .get("type")
                .is_none_or(|v| v.as_str().is_none_or(str::is_empty))
}
fn framed(value: &Value, event_header: bool) -> Bytes {
    if event_header {
        format!(
            "event: {}\ndata: {}\n\n",
            value["type"].as_str().unwrap_or(""),
            value
        )
        .into()
    } else {
        format!("data: {value}\n\n").into()
    }
}
async fn translate(
    prepared: &PreparedExecution,
    state: &PreparedState,
    translator: &mut codex::StreamState,
    mut value: Value,
    event_header: bool,
    cancel: &CancellationToken,
) -> Vec<Bytes> {
    let pair = codex::Pair::from_format(&state.response_format, "codex");
    let input = |body: Bytes| crate::plugin::TranslationInput {
        from: "codex",
        to: &state.response_format,
        model: &state.requested_model,
        original_request: &prepared.original_payload,
        request: &prepared.translated_payload,
        body,
        stream: true,
    };
    super::ensure_usage_details(&mut value);
    let frame = framed(&value, event_header);
    let frame = if let Some(hooks) = &state.context.translation_hooks {
        hooks
            .normalize_response_before(input(frame), cancel.clone())
            .await
    } else {
        frame
    };
    let mut converted = if let Some(pair) = pair {
        codex::translate_response(
            pair,
            &state.requested_model,
            prepared.original_payload.clone(),
            prepared.translated_payload.clone(),
            frame,
            translator,
        )
    } else if let Some(hooks) = &state.context.translation_hooks {
        vec![
            hooks
                .translate_response(input(frame.clone()), cancel.clone())
                .await
                .unwrap_or(frame),
        ]
    } else {
        vec![frame]
    };
    if prepared.source_format.as_ref() == "claude" && state.response_format.as_ref() == "claude" {
        for chunk in &mut converted {
            let payload = codex::event_data(chunk);
            if let Ok(mut value) = serde_json::from_slice::<Value>(&payload) {
                if value["type"] == "message_start"
                    && value
                        .pointer("/message/usage/input_tokens")
                        .and_then(Value::as_i64)
                        .unwrap_or(0)
                        == 0
                {
                    if let Ok(count) = super::tokens::count_claude_input(&prepared.original_payload)
                    {
                        if count != 0 {
                            value["message"]["usage"]["input_tokens"] = json!(count);
                            *chunk = format!("event: message_start\ndata: {value}\n\n").into();
                        }
                    }
                }
            }
        }
    }
    if let Some(hooks) = &state.context.translation_hooks {
        for chunk in &mut converted {
            *chunk = hooks
                .normalize_response_after(input(chunk.clone()), cancel.clone())
                .await;
        }
    }
    converted
        .into_iter()
        .filter(|b| !b.is_empty())
        .map(|bytes| {
            if matches!(pair, Some(codex::Pair::Claude | codex::Pair::Interactions))
                || bytes.ends_with(b"\n\n")
            {
                bytes
            } else if bytes.starts_with(b"data:") || bytes.starts_with(b"event:") {
                let mut out = bytes.to_vec();
                out.extend_from_slice(b"\n\n");
                out.into()
            } else {
                let mut out = b"data: ".to_vec();
                out.extend_from_slice(&bytes);
                out.extend_from_slice(b"\n\n");
                out.into()
            }
        })
        .collect()
}

pub(super) async fn response(
    prepared: PreparedExecution,
    response: TransportResponse,
    cancel: CancellationToken,
) -> Result<ExecutionResponse, ExecutionError> {
    let Some(crate::providers::PreparedState::Meta(state)) = prepared.state.as_ref() else {
        return Err(error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "missing prepared Meta state",
        ));
    };
    let state = state.clone();
    if let Some(observer) = &prepared.observation {
        observer.mark_accepted();
    }
    let guard = Guard {
        observation: prepared.observation.clone(),
        terminal: false,
        emitted: false,
    };
    if !prepared.stream || state.compaction {
        return nonstream(prepared, response, cancel, state, guard).await;
    }
    let mut headers = response.headers;
    headers.remove(http::header::CONTENT_LENGTH);
    headers.remove(http::header::CONTENT_ENCODING);
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("text/event-stream"),
    );
    let status = response.status;
    let output = stream::unfold(
        (
            response.body.into_data_stream(),
            codex::SseDecoder::default(),
            codex::StreamState::default(),
            Tracker::default(),
            super::patch::Bridge::for_request(&state.patch_names, &prepared.original_payload),
            VecDeque::<(Result<Bytes, std::io::Error>, bool)>::new(),
            prepared,
            state,
            cancel,
            guard,
            false,
            false,
        ),
        |(
            mut input,
            mut decoder,
            mut translator,
            mut tracker,
            mut patch,
            mut queue,
            prepared,
            state,
            cancel,
            mut guard,
            mut eof,
            mut ended,
        )| async move {
            loop {
                if let Some((bytes, terminal)) = queue.pop_front() {
                    guard.emitted |= bytes.is_ok();
                    if terminal {
                        guard.terminal = true;
                        if let Some(observer) = &guard.observation {
                            observer.mark_terminal();
                        }
                    } else if bytes.is_err() {
                        if let Some(observer) = &guard.observation {
                            observer.mark_failed();
                        }
                    }
                    return Some((
                        bytes,
                        (
                            input, decoder, translator, tracker, patch, queue, prepared, state,
                            cancel, guard, eof, ended,
                        ),
                    ));
                }
                if ended {
                    return None;
                }
                let frame = decoder
                    .next_frame()
                    .or_else(|| if eof { decoder.finish() } else { None });
                if let Some(frame) = frame {
                    let payload = codex::event_data(&frame);
                    if payload.trim_ascii() == b"[DONE]" {
                        if let Err(err) = patch.finish_stream() {
                            if let Some(value) = patch.failure_event() {
                                queue.extend(
                                    translate(
                                        &prepared,
                                        &state,
                                        &mut translator,
                                        value,
                                        false,
                                        &cancel,
                                    )
                                    .await
                                    .into_iter()
                                    .map(|bytes| (Ok(bytes), false)),
                                );
                            }
                            queue.push_back((Err(std::io::Error::other(err)), false));
                            ended = true;
                        }
                        continue;
                    }
                    let Ok(mut value) = serde_json::from_slice::<Value>(&payload) else {
                        if payload.is_empty() {
                            queue.push_back((Ok(frame), false));
                        }
                        continue;
                    };
                    if filtered(&frame, &value) {
                        continue;
                    }
                    if let Some(observer) = &guard.observation {
                        if token_event(&value) {
                            observer.observe_token_event();
                        }
                    }
                    tracker.usage(&value, guard.observation.as_ref());
                    if let Some(err) = event_error(&value, &mut guard) {
                        return Some((
                            Err(std::io::Error::other(err)),
                            (
                                input, decoder, translator, tracker, patch, queue, prepared, state,
                                cancel, guard, eof, true,
                            ),
                        ));
                    }
                    let is_terminal = terminal(&value);
                    let event_header = frame
                        .split(|b| *b == b'\n')
                        .any(|line| line.starts_with(b"event:"));
                    let mut events = vec![];
                    if is_terminal {
                        tracker.fill(&mut value);
                        events.extend(tracker.synthesize(&mut value));
                        if state.response_format.as_ref() != "openai-response" {
                            normalize_done(&mut value);
                        }
                    } else {
                        tracker.observe(&value);
                    }
                    events.push(value);
                    for value in events {
                        match patch.transform(value) {
                            Ok(events) => {
                                for value in events {
                                    queue.extend(
                                        translate(
                                            &prepared,
                                            &state,
                                            &mut translator,
                                            value,
                                            event_header,
                                            &cancel,
                                        )
                                        .await
                                        .into_iter()
                                        .map(|bytes| (Ok(bytes), false)),
                                    );
                                }
                            }
                            Err(err) => {
                                if let Some(value) = patch.failure_event() {
                                    queue.extend(
                                        translate(
                                            &prepared,
                                            &state,
                                            &mut translator,
                                            value,
                                            event_header,
                                            &cancel,
                                        )
                                        .await
                                        .into_iter()
                                        .map(|bytes| (Ok(bytes), false)),
                                    );
                                }
                                queue.push_back((Err(std::io::Error::other(err)), false));
                                ended = true;
                                break;
                            }
                        }
                    }
                    if is_terminal && !ended {
                        if let Some((_, last)) = queue.back_mut() {
                            *last = true;
                        } else {
                            guard.terminal = true;
                            if let Some(observer) = &guard.observation {
                                observer.mark_terminal();
                            }
                        }
                    }
                    continue;
                }
                if eof {
                    let patch_error = patch.finish_stream().err();
                    if guard.terminal && patch_error.is_none() {
                        return None;
                    }
                    if patch_error.is_some() {
                        if let Some(value) = patch.failure_event() {
                            queue.extend(
                                translate(
                                    &prepared,
                                    &state,
                                    &mut translator,
                                    value,
                                    false,
                                    &cancel,
                                )
                                .await
                                .into_iter()
                                .map(|bytes| (Ok(bytes), false)),
                            );
                        }
                    }
                    let err = patch_error.unwrap_or_else(|| {
                        let mut err = error(
                            StatusCode::BAD_GATEWAY,
                            "upstream stream closed before terminal event",
                        );
                        err.stream_truncated = true;
                        err.accepted = true;
                        err
                    });
                    queue.push_back((Err(std::io::Error::other(err)), false));
                    ended = true;
                    continue;
                }
                match tokio::select! {biased;_=cancel.cancelled()=>return None,chunk=input.next()=>chunk}
                {
                    Some(Ok(bytes)) => {
                        if let Some(observer) = &guard.observation {
                            observer.observe_first_byte();
                        }
                        decoder.push(&bytes);
                    }
                    Some(Err(err)) => {
                        let patch_error = patch.finish_stream().err();
                        if let Some(value) =
                            patch_error.as_ref().and_then(|_| patch.failure_event())
                        {
                            queue.extend(
                                translate(
                                    &prepared,
                                    &state,
                                    &mut translator,
                                    value,
                                    false,
                                    &cancel,
                                )
                                .await
                                .into_iter()
                                .map(|bytes| (Ok(bytes), false)),
                            );
                        }
                        let error = patch_error
                            .map(std::io::Error::other)
                            .unwrap_or_else(|| std::io::Error::other(err));
                        queue.push_back((Err(error), false));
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
    state: Arc<PreparedState>,
    mut guard: Guard,
) -> Result<ExecutionResponse, ExecutionError> {
    let mut input = response.body.into_data_stream();
    let mut raw = Vec::new();
    while let Some(chunk) = tokio::select! {biased;_=cancel.cancelled()=>return Err(cancelled()),chunk=input.next()=>chunk}
    {
        let bytes = chunk.map_err(|e| {
            let mut err = error(StatusCode::BAD_GATEWAY, e.to_string());
            err.accepted = true;
            err.stream_truncated = true;
            err
        })?;
        if let Some(observer) = &guard.observation {
            observer.observe_first_byte();
        }
        raw.extend_from_slice(&bytes);
    }
    let mut decoder = codex::SseDecoder::default();
    decoder.push(&raw);
    let mut tracker = Tracker::default();
    let mut patch =
        super::patch::Bridge::for_request(&state.patch_names, &prepared.original_payload);
    let mut complete = None;
    loop {
        let Some(frame) = decoder.next_frame().or_else(|| decoder.finish()) else {
            break;
        };
        let payload = codex::event_data(&frame);
        let Ok(mut value) = serde_json::from_slice::<Value>(&payload) else {
            continue;
        };
        if filtered(&frame, &value) {
            continue;
        }
        tracker.usage(&value, guard.observation.as_ref());
        if let Some(err) = event_error(&value, &mut guard) {
            return Err(err);
        }
        if terminal(&value) {
            tracker.fill(&mut value);
            normalize_done(&mut value);
        }
        for event in patch.transform(value)? {
            if terminal(&event) {
                tracker.usage(&event, guard.observation.as_ref());
                complete = Some(event);
                break;
            }
            tracker.observe(&event);
        }
        if complete.is_some() {
            break;
        }
    }
    if complete.is_none() {
        if let Ok(value) = serde_json::from_slice::<Value>(&raw) {
            let mut event = if terminal(&value) {
                value
            } else if value["object"] == "response" || value.get("output").is_some() {
                json!({"type":"response.completed","response":value})
            } else {
                Value::Null
            };
            if !event.is_null() {
                normalize_done(&mut event);
                tracker.fill(&mut event);
                for event in patch.transform(event)? {
                    if terminal(&event) {
                        tracker.usage(&event, guard.observation.as_ref());
                        complete = Some(event);
                    }
                }
            }
        }
    }
    let Some(mut value) = complete else {
        patch.finish_stream()?;
        let mut err = error(
            StatusCode::REQUEST_TIMEOUT,
            "meta stream error: stream disconnected before response.completed or response.incomplete",
        );
        err.accepted = true;
        err.stream_truncated = true;
        return Err(err);
    };
    let incomplete = value["type"] == "response.incomplete";
    super::ensure_usage_details(&mut value);
    let bare = value.get("response").unwrap_or(&value);
    let input = |body: Bytes| crate::plugin::TranslationInput {
        from: "codex",
        to: &state.response_format,
        model: &state.requested_model,
        original_request: &prepared.original_payload,
        request: &prepared.translated_payload,
        body,
        stream: false,
    };
    let raw = Bytes::from(value.to_string());
    let raw = if let Some(hooks) = &state.context.translation_hooks {
        hooks
            .normalize_response_before(input(raw), cancel.clone())
            .await
    } else {
        raw
    };
    let body = if state.compaction {
        protocol::compaction_response(&state.requested_model, bare, prepared.stream)?
    } else if let Some(pair) = codex::Pair::from_format(&state.response_format, "codex") {
        codex::translate_nonstream(
            pair,
            &state.requested_model,
            prepared.original_payload.clone(),
            prepared.translated_payload.clone(),
            raw,
        )
    } else if let Some(hooks) = &state.context.translation_hooks {
        hooks
            .translate_response(input(raw.clone()), cancel.clone())
            .await
            .unwrap_or(Bytes::from(bare.to_string()))
    } else {
        Bytes::from(bare.to_string())
    };
    let body = if let Some(hooks) = &state.context.translation_hooks {
        hooks
            .normalize_response_after(input(body), cancel.clone())
            .await
    } else {
        body
    };
    guard.terminal = true;
    if let Some(observer) = &guard.observation {
        observer.mark_terminal();
    }
    let mut headers = response.headers;
    headers.remove(http::header::CONTENT_LENGTH);
    headers.remove(http::header::CONTENT_ENCODING);
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static(if state.compaction && prepared.stream {
            "text/event-stream"
        } else {
            "application/json"
        }),
    );
    Ok(ExecutionResponse {
        status: response.status,
        headers,
        body: Body::from(body),
        incomplete,
        metadata: BTreeMap::new(),
    })
}
pub(super) fn cancel_body(body: Body, cancel: CancellationToken) -> Body {
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), cancel),
        |(mut input, cancel)| async move {
            tokio::select! {biased;_=cancel.cancelled()=>None,chunk=input.next()=>chunk.map(|chunk|(chunk,(input,cancel)))}
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn token_ttft_and_terminal_disconnect_have_distinct_boundaries() {
        let observation = ExecutionObservation::default();
        observation.observe_first_byte();
        for value in [
            json!({"type":"response.created"}),
            json!({"type":"response.output_text.delta","delta":""}),
            json!({"type":"response.subscription_usage","subscription":{}}),
            json!({"type":"response.output_item.done","item":{"type":"reasoning","encrypted_content":"opaque","summary":[]}}),
        ] {
            assert!(!token_event(&value));
        }
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(token_event(
            &json!({"type":"response.reasoning_summary_text.delta","delta":"thinking"})
        ));
        observation.observe_token_event();
        tokio::time::advance(Duration::from_secs(1)).await;
        observation.observe_token_event();
        let mut guard = Guard {
            observation: Some(observation.clone()),
            terminal: false,
            emitted: false,
        };
        guard.terminal = true;
        observation.mark_terminal();
        drop(guard);
        let usage = observation.take();
        assert_eq!(usage.first_byte, Some(Duration::ZERO));
        assert_eq!(usage.first_token_event, Some(Duration::from_secs(1)));
        assert!(usage.terminal);
        assert!(!usage.failed);
        let observation = ExecutionObservation::default();
        drop(Guard {
            observation: Some(observation.clone()),
            terminal: false,
            emitted: false,
        });
        assert!(observation.take().failed);
    }
    #[test]
    fn refusal_synthesis_does_not_duplicate_streamed_output() {
        let mut tracker = Tracker::default();
        let mut value = json!({"type":"response.completed","sequence_number":2,"response":{"output":[{"id":"msg","type":"message","content":[{"type":"refusal","refusal":"No."}]}]}});
        let events = tracker.synthesize(&mut value);
        assert_eq!(
            events
                .iter()
                .filter(|e| e["type"] == "response.refusal.delta")
                .count(),
            1
        );
        assert!(events.iter().any(|e| e["delta"] == "No."));
        let mut tracker = Tracker::default();
        tracker.observe(&json!({"type":"response.refusal.delta","item_id":"msg","output_index":0,"delta":"No."}));
        assert!(tracker.synthesize(&mut value).is_empty());
    }
    #[test]
    fn source_responses_usage_defaults_preserve_compaction() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/meta/usage_defaults.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let mut value = case["input"].clone();
            super::ensure_usage_details(&mut value);
            assert_eq!(value, case["output"]);
        }
    }
}
