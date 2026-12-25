use super::{
    execution::{Reader, status_error},
    request::PreparedState,
    response::{self, Accumulator},
    wire::{self, Delta, Tool},
};
use crate::{
    core::{CredentialSnapshot, ExecutionError},
    translate::interactions,
};
use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

#[derive(Default)]
struct Utf8Buffer(Vec<u8>);
impl Utf8Buffer {
    fn feed(&mut self, bytes: &[u8]) -> String {
        self.0.extend_from_slice(bytes);
        let mut end = self.0.len();
        if let Err(error) = std::str::from_utf8(&self.0) {
            if error.error_len().is_none() {
                end = error.valid_up_to();
            } else {
                let mut pos = error.valid_up_to() + error.error_len().unwrap();
                while pos < self.0.len() {
                    match std::str::from_utf8(&self.0[pos..]) {
                        Ok(_) => break,
                        Err(error) => {
                            pos += error.valid_up_to();
                            if let Some(length) = error.error_len() {
                                pos += length;
                            } else {
                                end = pos;
                                break;
                            }
                        }
                    }
                }
            }
        }
        let text = String::from_utf8_lossy(&self.0[..end]).into_owned();
        self.0.drain(..end);
        text
    }
}
struct Slot {
    index: usize,
    tool: Tool,
    has_json: bool,
    invalid: bool,
    buffer: String,
}
enum Action {
    Text(String),
    Tool(Tool),
}
struct Producer {
    id: String,
    next: usize,
    thought: Option<usize>,
    last_thought: Option<usize>,
    content: Option<usize>,
    deferred_thought: Vec<usize>,
    signatures: BTreeMap<usize, String>,
    signature_type: String,
    slots: Vec<Slot>,
    last_slot: Option<usize>,
    post_tool: Vec<String>,
    actions: Vec<Action>,
    thinking: Utf8Buffer,
    text: Utf8Buffer,
    created: bool,
}
impl Producer {
    fn new() -> Self {
        Self {
            id: response::interaction_id(),
            next: 0,
            thought: None,
            last_thought: None,
            content: None,
            deferred_thought: vec![],
            signatures: BTreeMap::new(),
            signature_type: String::new(),
            slots: vec![],
            last_slot: None,
            post_tool: vec![],
            actions: vec![],
            thinking: Utf8Buffer::default(),
            text: Utf8Buffer::default(),
            created: false,
        }
    }
    fn emit(&mut self, event: Value, state: &PreparedState, out: &mut Vec<Value>) {
        if !self.created {
            self.created = true;
            out.push(json!({"event_type":"interaction.created","interaction":{"id":self.id,"model":state.requested_model}}));
        }
        out.push(event);
    }
    fn stop_thought(&mut self, state: &PreparedState, out: &mut Vec<Value>) {
        if let Some(index) = self.thought.take() {
            self.emit(json!({"event_type":"step.stop","index":index}), state, out);
            self.next += 1;
        }
    }
    fn stop_content(&mut self, state: &PreparedState, out: &mut Vec<Value>) {
        if let Some(index) = self.content.take() {
            self.emit(json!({"event_type":"step.stop","index":index}), state, out);
            self.next += 1;
        }
    }
    fn text(&mut self, text: String, state: &PreparedState, out: &mut Vec<Value>) {
        if let Some(index) = self.thought.take() {
            if state.response_format.as_ref() == "openai-response" {
                self.deferred_thought.push(index);
            } else {
                self.emit(json!({"event_type":"step.stop","index":index}), state, out);
            }
            self.next += 1;
        }
        if !self.slots.is_empty() {
            self.post_tool.push(text);
            return;
        }
        let index = if let Some(index) = self.content {
            index
        } else {
            let index = self.next;
            self.content = Some(index);
            self.emit(
                json!({"event_type":"step.start","index":index,"step":{"type":"model_output"}}),
                state,
                out,
            );
            index
        };
        self.emit(
            json!({"event_type":"step.delta","index":index,"delta":{"type":"text","text":text}}),
            state,
            out,
        );
    }
    fn args(
        &mut self,
        index: usize,
        args: String,
        invalid: bool,
        state: &PreparedState,
        out: &mut Vec<Value>,
    ) {
        let mut event = json!({"event_type":"step.delta","index":index,"delta":{"type":"arguments_delta","arguments":args}});
        if invalid {
            event["delta"]["invalid_json_str"] = json!(true);
        }
        self.emit(event, state, out);
    }
    fn tool(&mut self, mut tool: Tool, state: &PreparedState, out: &mut Vec<Value>) {
        self.stop_thought(state, out);
        self.stop_content(state, out);
        tool.id = response::encode_tool_id(&tool.id);
        let slot = self
            .slots
            .iter()
            .position(|slot| !tool.id.is_empty() && slot.tool.id == tool.id)
            .or_else(|| {
                if tool.id.is_empty() {
                    self.last_slot
                } else {
                    None
                }
            });
        let position = if let Some(position) = slot {
            let slot = &mut self.slots[position];
            let mut updated = false;
            if slot.tool.id.is_empty() && !tool.id.is_empty() {
                slot.tool.id = tool.id.clone();
                updated = true;
            }
            if slot.tool.name.is_empty() && !tool.name.is_empty() {
                slot.tool.name = tool.name.clone();
                updated = true;
            }
            if updated {
                let event = json!({"event_type":"step.start","index":slot.index,"step":{"type":"function_call","name":slot.tool.name,"id":slot.tool.id,"call_id":slot.tool.id,"arguments":{}}});
                self.emit(event, state, out);
            }
            position
        } else {
            if self.slots.len() >= 128 {
                return;
            }
            let index = self.next;
            self.next += 1;
            self.emit(json!({"event_type":"step.start","index":index,"step":{"type":"function_call","name":tool.name,"id":tool.id,"call_id":tool.id,"arguments":{}}}),state,out);
            self.slots.push(Slot {
                index,
                tool: tool.clone(),
                has_json: false,
                invalid: false,
                buffer: String::new(),
            });
            self.slots.len() - 1
        };
        self.last_slot = Some(position);
        let slot = &mut self.slots[position];
        slot.has_json |= !tool.arguments.is_empty();
        slot.invalid |= !tool.invalid_json.is_empty();
        if !tool.invalid_error.is_empty() {
            slot.tool.invalid_error = tool.invalid_error.clone();
        }
        let patch = state.patch_names.iter().any(|name| name == &slot.tool.name);
        let index = slot.index;
        if slot.invalid
            && !slot.buffer.is_empty()
            && !slot.tool.name.is_empty()
            && (!patch || slot.has_json || !bare_prefix(&slot.buffer))
        {
            let buffered = std::mem::take(&mut slot.buffer);
            if !patch {
                slot.invalid = false;
            }
            self.args(index, buffered, true, state, out);
        }
        let slot = &mut self.slots[position];
        if !tool.invalid_json.is_empty()
            && !state.patch_names.is_empty()
            && (slot.tool.name.is_empty() || patch)
        {
            slot.buffer.push_str(&tool.invalid_json);
            if !slot.tool.name.is_empty() && (slot.has_json || !bare_prefix(&slot.buffer)) {
                let raw = std::mem::take(&mut slot.buffer);
                self.args(index, raw, true, state, out);
            }
            return;
        }
        if !tool.arguments.is_empty()
            && slot.invalid
            && !state.patch_names.is_empty()
            && (slot.tool.name.is_empty() || patch)
        {
            slot.buffer.push_str(&tool.arguments);
            if !slot.tool.name.is_empty() {
                let raw = std::mem::take(&mut slot.buffer);
                self.args(index, raw, true, state, out);
            }
            return;
        }
        let invalid = tool.arguments.is_empty() && !tool.invalid_json.is_empty();
        let args = if tool.arguments.is_empty() {
            tool.invalid_json
        } else {
            tool.arguments
        };
        if !args.is_empty() {
            self.args(index, args, invalid, state, out);
        }
    }
    fn flush(&mut self, state: &PreparedState, out: &mut Vec<Value>) {
        self.stop_thought(state, out);
        for action in std::mem::take(&mut self.actions) {
            match action {
                Action::Text(text) => self.text(text, state, out),
                Action::Tool(tool) => self.tool(tool, state, out),
            }
        }
    }
    fn delta(&mut self, delta: Delta, state: &PreparedState) -> Vec<Value> {
        let mut out = Vec::new();
        if !delta.signature_type.is_empty() {
            self.signature_type = delta.signature_type.clone();
        }
        if !delta.thinking_bytes.is_empty() {
            if !self.actions.is_empty() {
                self.flush(state, &mut out);
            }
            let text = self.thinking.feed(&delta.thinking_bytes);
            if !text.is_empty() {
                self.stop_content(state, &mut out);
                let index = if let Some(index) = self.thought {
                    index
                } else {
                    let index = self.next;
                    self.thought = Some(index);
                    self.last_thought = Some(index);
                    self.emit(
                        json!({"event_type":"step.start","index":index,"step":{"type":"thought"}}),
                        state,
                        &mut out,
                    );
                    index
                };
                self.emit(json!({"event_type":"step.delta","index":index,"delta":{"type":"thought_summary","text":text,"content":{"type":"text","text":text}}}),state,&mut out);
            }
        }
        let responses = matches!(
            state.response_format.as_ref(),
            "openai-response" | "openai-responses" | "codex"
        );
        let late_type = responses
            && !delta.signature_type.is_empty()
            && self
                .last_thought
                .is_some_and(|index| self.signatures.get(&index).is_some_and(|s| !s.is_empty()));
        if !delta.signature.is_empty() || late_type {
            if self.last_thought.is_none() && (self.content.is_none() || responses) {
                self.stop_content(state, &mut out);
                let index = self.next;
                self.thought = Some(index);
                self.last_thought = Some(index);
                self.emit(
                    json!({"event_type":"step.start","index":index,"step":{"type":"thought"}}),
                    state,
                    &mut out,
                );
            }
            let index = self.last_thought.unwrap_or(0);
            let mut signature = String::from_utf8_lossy(&delta.signature).into_owned();
            let mut kind = delta.signature_type.clone();
            if responses {
                let buffer = self.signatures.entry(index).or_default();
                buffer.push_str(&signature);
                signature = buffer.clone();
                kind = self.signature_type.clone();
            }
            let mut event = json!({"event_type":"step.delta","index":index,"delta":{"type":"thought_signature","signature":signature}});
            if !kind.is_empty() {
                event["delta"]["signature_type"] = json!(kind);
            }
            self.emit(event, state, &mut out);
        }
        for tool in delta.tools {
            if self.thought.is_some() {
                self.actions.push(Action::Tool(tool));
            } else {
                self.tool(tool, state, &mut out);
            }
        }
        let text = self.text.feed(&delta.content_bytes);
        if !text.is_empty() {
            if self.thought.is_some()
                && (!matches!(
                    state.response_format.as_ref(),
                    "openai" | "openai-response" | "openai-responses" | "codex"
                ) || !self.actions.is_empty())
            {
                self.actions.push(Action::Text(text));
            } else {
                self.text(text, state, &mut out);
            }
        }
        out
    }
    fn close(&mut self, state: &PreparedState, clean: bool) -> Result<Vec<Value>, ExecutionError> {
        let mut out = Vec::new();
        for index in std::mem::take(&mut self.deferred_thought) {
            self.emit(
                json!({"event_type":"step.stop","index":index}),
                state,
                &mut out,
            );
        }
        self.flush(state, &mut out);
        for position in 0..self.slots.len() {
            let slot = &mut self.slots[position];
            let index = slot.index;
            if slot.invalid && !slot.buffer.is_empty() {
                let raw = std::mem::take(&mut slot.buffer);
                let recovered = if clean
                    && !slot.has_json
                    && state.patch_names.iter().any(|name| name == &slot.tool.name)
                {
                    response::recover_patch(&raw)
                } else {
                    None
                };
                let invalid = recovered.is_none();
                self.args(index, recovered.unwrap_or(raw), invalid, state, &mut out);
            }
            self.emit(
                json!({"event_type":"step.stop","index":index}),
                state,
                &mut out,
            );
        }
        if !self.post_tool.is_empty() {
            let index = self.next;
            self.content = Some(index);
            self.emit(
                json!({"event_type":"step.start","index":index,"step":{"type":"model_output"}}),
                state,
                &mut out,
            );
            for text in std::mem::take(&mut self.post_tool) {
                self.emit(json!({"event_type":"step.delta","index":index,"delta":{"type":"text","text":text}}),state,&mut out);
            }
        }
        self.stop_content(state, &mut out);
        Ok(out)
    }
}
fn bare_prefix(raw: &str) -> bool {
    let raw = raw.trim_start_matches([' ', '\t', '\r', '\n']);
    let marker = "*** Begin Patch";
    if raw.len() <= marker.len() {
        marker.starts_with(raw)
    } else {
        raw.starts_with(marker) && matches!(raw.as_bytes()[marker.len()], b'\n' | b'\r')
    }
}

struct Stream {
    reader: Reader,
    prepared: Arc<PreparedState>,
    credential: Arc<CredentialSnapshot>,
    accumulator: Accumulator,
    producer: Producer,
    translator: interactions::ResponseState,
    patch: crate::providers::meta::patch::Bridge,
    output: VecDeque<Result<Bytes, ExecutionError>>,
    ended: bool,
}
impl Drop for Stream {
    fn drop(&mut self) {
        if !self.ended {
            if let Some(observation) = &self.reader.observation {
                observation.mark_failed();
                observation.mark_accepted();
            }
            if let Some(capture) = &self.reader.capture {
                let _=capture.append_response_chunk(b"\n=== DEVIN UPSTREAM RESPONSE SUMMARY ===\n{\"status\":\"read_error: context canceled\"}\n");
            }
            self.reader.cancel.cancel();
        }
    }
}
impl Stream {
    async fn events(&mut self, events: Vec<Value>) -> Result<(), ExecutionError> {
        for value in events {
            let body = Bytes::from(value.to_string());
            let body = super::hooks::before(&self.prepared, body, &self.reader.cancel).await;
            let frames = if self.prepared.response_format.is_empty()
                || self.prepared.response_format.as_ref() == "interactions"
            {
                vec![Bytes::from(format!(
                    "data: {}\n\n",
                    String::from_utf8_lossy(&body)
                ))]
            } else if interactions::Pair::from_format(
                &self.prepared.response_format,
                "interactions",
            )
            .is_some()
            {
                interactions::translate_response(
                    &self.prepared.response_format,
                    &self.prepared.requested_model,
                    self.prepared.original_payload.clone(),
                    self.prepared.current_payload.clone(),
                    body,
                    &mut self.translator,
                    &self.prepared.context,
                    None,
                )?
            } else {
                vec![super::hooks::fallback(&self.prepared, body, &self.reader.cancel).await]
            };
            for frame in frames {
                let mut frame =
                    super::hooks::after(&self.prepared, frame, &self.reader.cancel).await;
                if self.prepared.response_format.as_ref() == "openai-response" {
                    let raw = crate::translate::gemini::event_data(&frame);
                    if let Ok(mut value) = serde_json::from_slice::<Value>(raw) {
                        crate::providers::meta::ensure_usage_details(&mut value);
                        let name = value["type"].as_str().unwrap_or("");
                        frame = Bytes::from(format!("event: {name}\ndata: {value}\n\n"));
                    }
                }
                let raw = crate::translate::gemini::event_data(&frame);
                if !self.prepared.patch_names.is_empty() && raw != b"[DONE]" {
                    let value: Value = serde_json::from_slice(raw)
                        .map_err(|e| super::failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
                    for event in self.patch.transform(value)? {
                        let name = event["type"].as_str().unwrap_or("");
                        self.output.push_back(Ok(Bytes::from(format!(
                            "event: {name}\ndata: {event}\n\n"
                        ))));
                    }
                } else if frame.starts_with(b"data:") || frame.starts_with(b"event:") {
                    self.output.push_back(Ok(frame));
                } else {
                    self.output.push_back(Ok(Bytes::from(format!(
                        "data: {}\n\n",
                        String::from_utf8_lossy(&frame)
                    ))));
                }
            }
        }
        Ok(())
    }
    async fn fail(&mut self, error: ExecutionError) {
        let (mut error, diagnostic) = self
            .accumulator
            .patch_failure(&self.prepared.patch_names, error);
        self.ended = true;
        if let Some(observation) = &self.reader.observation {
            observation.mark_failed();
        }
        if !self.reader.cancel.is_cancelled() {
            crate::providers::meta::capture::error(
                self.reader.capture.as_ref(),
                diagnostic.as_deref().unwrap_or(&error.message),
            );
        }
        if self.producer.created && !self.reader.cancel.is_cancelled() {
            let code = if error.stream_truncated {
                "stream_truncated".to_owned()
            } else {
                error.status.as_u16().to_string()
            };
            let event = json!({"event_type":"response.failed","error":{"message":error.message,"code":code}});
            if let Err(translated) = self.events(vec![event]).await {
                error = translated;
            }
        }
        if let Some(observation) = &self.reader.observation {
            observation.record_failure(Arc::new(error.clone()));
        }
        self.output.push_back(Err(error));
    }
    async fn next(&mut self) -> Option<Result<Bytes, ExecutionError>> {
        loop {
            if let Some(output) = self.output.pop_front() {
                return Some(output);
            }
            if self.ended {
                return None;
            }
            match self.reader.frame().await {
                Ok(Some(frame)) if frame.flag & 2 == 0 => {
                    if let Ok(delta) = wire::parse_delta(&frame.payload) {
                        self.accumulator
                            .push(&delta, self.reader.observation.as_ref());
                        let events = self.producer.delta(delta, &self.prepared);
                        if let Err(error) = self.events(events).await {
                            self.fail(error).await;
                        }
                    }
                }
                Ok(Some(frame)) => {
                    if let Some((code, message)) = wire::trailer_error(&frame.payload) {
                        if let Some(observation) = &self.reader.observation {
                            observation.mark_terminal();
                        }
                        if let Ok(events) = self.producer.close(&self.prepared, false) {
                            let _ = self.events(events).await;
                        }
                        self.fail(status_error(
                            StatusCode::from_u16(code).unwrap_or(StatusCode::BAD_GATEWAY),
                            HeaderMap::new(),
                            Bytes::from(message),
                            &self.credential,
                            self.prepared.model_level_cooling,
                        ))
                        .await;
                        continue;
                    }
                    self.accumulator.eos = true;
                    let result=async{
                        self.accumulator.validate()?;
                        let events=self.producer.close(&self.prepared,true)?;self.events(events).await?;
                        let(status,finish)=response::completion(self.accumulator.stop);
                        let usage=self.accumulator.usage.as_ref().map(response::usage_value).unwrap_or_else(||json!({"total_input_tokens":0,"total_output_tokens":0,"total_cached_tokens":0}));
                        let mut interaction=json!({"id":self.producer.id,"model":self.prepared.requested_model,"status":status,"usage":usage});
                        if let Some(finish)=finish{interaction["finish_reason"]=json!(finish);}
                        self.events(vec![json!({"event_type":"interaction.completed","interaction":interaction})]).await?;
                        self.patch.finish()?;
                        Ok::<_,ExecutionError>(())
                    }.await;
                    if let Err(error) = result {
                        self.fail(error).await;
                        continue;
                    }
                    if let Some(observation) = &self.reader.observation {
                        observation.mark_terminal();
                    }
                    self.ended = true;
                    if matches!(self.prepared.response_format.as_ref(), "" | "interactions") {
                        self.output
                            .push_back(Ok(Bytes::from_static(b"data: [DONE]\n\n")));
                    } else {
                        if let Err(error) = self.events(vec![json!({"event_type":"done"})]).await {
                            self.fail(error).await;
                        }
                    }
                }
                result => {
                    let error = match result {
                        Err(error) if self.reader.cancel.is_cancelled() => error,
                        Err(error) => self.accumulator.read_failure(format!(
                            "devin upstream stream read error: {}",
                            error.message
                        )),
                        _ => self
                            .accumulator
                            .read_failure("devin stream terminated prematurely before EOS trailer"),
                    };
                    if !self.reader.cancel.is_cancelled() {
                        if let Ok(events) = self.producer.close(&self.prepared, false) {
                            let _ = self.events(events).await;
                        }
                    }
                    self.fail(error).await;
                }
            }
        }
    }
}
pub(super) async fn body(
    reader: Reader,
    prepared: Arc<PreparedState>,
    credential: Arc<CredentialSnapshot>,
) -> Result<Body, ExecutionError> {
    let translator =
        interactions::ResponseState::new(&prepared.response_format, &prepared.requested_model);
    let patch = crate::providers::meta::patch::Bridge::for_request(
        &prepared.patch_names,
        &prepared.original_payload,
    );
    let mut state = Stream {
        reader,
        prepared,
        credential,
        accumulator: Accumulator::default(),
        producer: Producer::new(),
        translator,
        patch,
        output: VecDeque::new(),
        ended: false,
    };
    let first = state.next().await.transpose()?;
    if let Some(first) = first {
        state.output.push_front(Ok(first));
    }
    Ok(Body::from_stream(futures_util::stream::unfold(
        state,
        |mut state| async move {
            state
                .next()
                .await
                .map(|item| (item.map_err(std::io::Error::other), state))
        },
    )))
}
