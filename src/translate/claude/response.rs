use super::{Pair, array, encode, error, kind, sanitize_name, text};
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
};
use bytes::{Bytes, BytesMut};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Default)]
pub struct SseDecoder {
    buffer: BytesMut,
}
impl SseDecoder {
    pub fn push(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }
    pub fn next_frame(&mut self) -> Option<Bytes> {
        let lf = self
            .buffer
            .windows(2)
            .position(|v| v == b"\n\n")
            .map(|i| (i, 2));
        let crlf = self
            .buffer
            .windows(4)
            .position(|v| v == b"\r\n\r\n")
            .map(|i| (i, 4));
        let (end, delimiter) = match (lf, crlf) {
            (Some(a), Some(b)) => {
                if a.0 < b.0 {
                    a
                } else {
                    b
                }
            }
            (Some(a), None) => a,
            (None, Some(b)) => b,
            _ => return None,
        };
        Some(self.buffer.split_to(end + delimiter).freeze())
    }
    pub fn finish(&mut self) -> Option<Bytes> {
        if self.buffer.is_empty() {
            None
        } else {
            Some(self.buffer.split().freeze())
        }
    }
}
pub fn event_data(frame: &[u8]) -> Vec<u8> {
    let mut data = Vec::new();
    for line in frame.split(|b| *b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if let Some(value) = line.strip_prefix(b"data:") {
            if !data.is_empty() {
                data.push(b'\n');
            }
            data.extend_from_slice(value.strip_prefix(b" ").unwrap_or(value));
        }
    }
    data
}
fn framed(event: &str, value: &Value) -> Bytes {
    Bytes::from(format!("event: {event}\ndata: {}\n\n", value))
}
fn data(value: &Value) -> Bytes {
    Bytes::from(format!("data: {}\n\n", value))
}

#[derive(Default)]
struct Block {
    value: Value,
    args: String,
    output_index: usize,
    tool_index: usize,
    args_emitted: bool,
    stopped: bool,
}

pub struct ResponseState {
    pub original: Bytes,
    pub translated: Bytes,
    pub source: Arc<str>,
    pub requested_model: Arc<str>,
    pub id: String,
    pub model: String,
    pub created: i64,
    pub usage: Value,
    pub terminal: bool,
    pub stop_reason: String,
    blocks: BTreeMap<usize, Block>,
    next_output: usize,
    next_tool: usize,
    sequence: u64,
    completed: bool,
    active_step: Option<usize>,
    step_index: usize,
    restored_names: BTreeMap<String, String>,
    output_items: BTreeMap<usize, Value>,
}
impl ResponseState {
    pub fn new(
        source: &str,
        model: &str,
        original: Bytes,
        translated: Bytes,
        _context: &RequestContext,
        _info: Option<&ModelInfo>,
    ) -> Self {
        let mut restored_names = BTreeMap::new();
        if let Ok(value) = serde_json::from_slice::<Value>(&original) {
            if source == "openai-response" {
                restored_names = super::responses_tools::response_name_map(
                    &value,
                    super::client_tool_search_enabled(),
                );
            } else {
                for tool in array(&value["tools"]) {
                    let name = tool
                        .pointer("/function/name")
                        .and_then(Value::as_str)
                        .unwrap_or_else(|| text(&tool["name"]));
                    if !name.is_empty() {
                        restored_names
                            .entry(sanitize_name(name))
                            .or_insert_with(|| name.to_owned());
                    }
                }
            }
        }
        Self {
            original,
            translated,
            source: Arc::from(source),
            requested_model: Arc::from(model),
            id: String::new(),
            model: model.into(),
            created: 0,
            usage: Value::Null,
            terminal: false,
            stop_reason: String::new(),
            blocks: BTreeMap::new(),
            next_output: 0,
            next_tool: 0,
            sequence: 0,
            completed: false,
            active_step: None,
            step_index: 0,
            restored_names,
            output_items: BTreeMap::new(),
        }
    }
    pub fn observe(&mut self, event: &Value) {
        match kind(event) {
            "message_start" => {
                let msg = &event["message"];
                self.id = text(&msg["id"]).to_owned();
                if let Some(model) = msg["model"].as_str().filter(|s| !s.is_empty()) {
                    self.model = model.to_owned();
                }
                if self.created == 0 {
                    self.created = chrono::Utc::now().timestamp();
                }
                merge_usage(&mut self.usage, &msg["usage"]);
            }
            "message_delta" => {
                merge_usage(&mut self.usage, &event["usage"]);
                if let Some(reason) = event["delta"]["stop_reason"].as_str() {
                    self.stop_reason = reason.to_owned();
                }
            }
            "message_stop" => self.terminal = true,
            _ => {}
        }
    }
    fn name(&self, name: &str) -> String {
        self.restored_names
            .get(name)
            .cloned()
            .unwrap_or_else(|| name.to_owned())
    }
    fn event(&mut self, name: &str, mut value: Value) -> Bytes {
        self.sequence += 1;
        value["type"] = json!(name);
        value["sequence_number"] = json!(self.sequence);
        framed(name, &value)
    }
    fn message(&self) -> Value {
        json!({"id":self.id,"type":"message","role":"assistant","model":self.model,"content":self.blocks.values().map(|b|b.value.clone()).collect::<Vec<_>>(),"stop_reason":if self.stop_reason.is_empty(){Value::Null}else{json!(self.stop_reason)},"stop_sequence":null,"usage":self.usage})
    }
    pub fn collected_message(&self) -> Value {
        self.message()
    }
    fn absorb_block(&mut self, event: &Value) {
        let index = event["index"].as_u64().unwrap_or(0) as usize;
        match kind(event) {
            "content_block_start" => {
                let output_index = self.next_output;
                self.next_output += 1;
                let value = event["content_block"].clone();
                let tool_index = self.next_tool;
                if kind(&value) == "tool_use" {
                    self.next_tool += 1;
                }
                self.blocks.insert(
                    index,
                    Block {
                        value,
                        output_index,
                        tool_index,
                        ..Default::default()
                    },
                );
            }
            "content_block_delta" => {
                if let Some(block) = self.blocks.get_mut(&index) {
                    let delta = &event["delta"];
                    let (field, fragment) = match kind(delta) {
                        "text_delta" => ("text", text(&delta["text"])),
                        "thinking_delta" => ("thinking", text(&delta["thinking"])),
                        "signature_delta" => ("signature", text(&delta["signature"])),
                        "input_json_delta" => {
                            block.args.push_str(text(&delta["partial_json"]));
                            block.args_emitted = true;
                            return;
                        }
                        _ => return,
                    };
                    let mut value = text(&block.value[field]).to_owned();
                    value.push_str(fragment);
                    block.value[field] = json!(value);
                }
            }
            "content_block_stop" => {
                if let Some(block) = self.blocks.get_mut(&index) {
                    block.stopped = true;
                    if kind(&block.value) == "tool_use" && !block.args.is_empty() {
                        if let Ok(input) = serde_json::from_str::<Value>(&block.args) {
                            block.value["input"] = input;
                        }
                    }
                }
            }
            _ => {}
        }
    }
}
fn merge_usage(target: &mut Value, update: &Value) {
    if let Some(update) = update.as_object() {
        if !target.is_object() {
            *target = json!({});
        }
        for (key, value) in update {
            if value.is_object() {
                merge_usage(&mut target[key], value);
            } else {
                target[key] = value.clone();
            }
        }
    }
}
fn n(value: &Value, key: &str) -> i64 {
    value[key].as_i64().unwrap_or(0)
}
fn chat_usage(usage: &Value) -> Value {
    let read = n(usage, "cache_read_input_tokens");
    let write = n(usage, "cache_creation_input_tokens");
    let input = n(usage, "input_tokens") + read + write;
    let output = n(usage, "output_tokens");
    let mut out = json!({"prompt_tokens":input,"completion_tokens":output,"total_tokens":input+output,"prompt_tokens_details":{"cached_tokens":read,"cached_creation_tokens":write,"cache_write_tokens":write}});
    if let Some(thinking) = usage.pointer("/output_tokens_details/thinking_tokens") {
        out["completion_tokens_details"]["reasoning_tokens"] = thinking.clone();
    }
    out
}
fn responses_usage(usage: &Value) -> Value {
    let read = n(usage, "cache_read_input_tokens");
    let input = n(usage, "input_tokens") + read + n(usage, "cache_creation_input_tokens");
    let output = n(usage, "output_tokens");
    json!({"input_tokens":input,"input_tokens_details":{"cached_tokens":read},"output_tokens":output,"output_tokens_details":{},"total_tokens":input+output})
}
fn gemini_usage(usage: &Value) -> Value {
    let mut out = json!({"trafficType":"PROVISIONED_THROUGHPUT"});
    if !usage.is_object() {
        return out;
    }
    let input = n(usage, "input_tokens")
        + n(usage, "cache_read_input_tokens")
        + n(usage, "cache_creation_input_tokens");
    let output = n(usage, "output_tokens");
    let thinking = usage
        .get("thinking_tokens")
        .or_else(|| usage.pointer("/output_tokens_details/thinking_tokens"));
    out["promptTokenCount"] = json!(input);
    out["candidatesTokenCount"] = json!(output - thinking.and_then(Value::as_i64).unwrap_or(0));
    out["totalTokenCount"] = json!(input + output);
    if let Some(read) = usage.get("cache_read_input_tokens") {
        out["cachedContentTokenCount"] = read.clone();
    }
    if let Some(thinking) = thinking {
        out["thoughtsTokenCount"] = thinking.clone();
    }
    out
}
fn interactions_usage(usage: &Value) -> Value {
    let mut out = json!({});
    for (source, fields) in [
        ("input_tokens", ["input_tokens", "total_input_tokens"]),
        ("output_tokens", ["output_tokens", "total_output_tokens"]),
    ] {
        if let Some(value) = usage.get(source) {
            for field in fields {
                out[field] = value.clone();
            }
        }
    }
    if usage.get("input_tokens").is_some() || usage.get("output_tokens").is_some() {
        out["total_tokens"] = json!(n(usage, "input_tokens") + n(usage, "output_tokens"));
    }
    let cache = n(usage, "cache_read_input_tokens") + n(usage, "cache_creation_input_tokens");
    if cache != 0 {
        out["cached_tokens"] = json!(cache);
        out["total_cached_tokens"] = json!(cache);
    }
    if let Some(thinking) = usage
        .get("thinking_tokens")
        .filter(|v| v.as_i64() != Some(0))
    {
        out["reasoning_tokens"] = thinking.clone();
        out["total_thought_tokens"] = thinking.clone();
    }
    out
}
fn finish(reason: &str) -> &str {
    match reason {
        "tool_use" => "tool_calls",
        "max_tokens" | "model_context_window_exceeded" => "length",
        "refusal" | "sensitive" => "content_filter",
        _ => "stop",
    }
}
fn interaction_status(reason: &str) -> &str {
    match reason {
        "tool_use" => "requires_action",
        "max_tokens" | "model_context_window_exceeded" => "incomplete",
        _ => "completed",
    }
}
fn response_status(reason: &str) -> &str {
    if matches!(reason, "max_tokens" | "model_context_window_exceeded") {
        "incomplete"
    } else {
        "completed"
    }
}
fn interaction_step(part: &Value) -> Option<Value> {
    match kind(part) {
        "text" => {
            Some(json!({"type":"model_output","content":[{"type":"text","text":part["text"]}]}))
        }
        "thinking" => {
            Some(json!({"type":"thought","content":[{"type":"text","text":part["thinking"]}]}))
        }
        "tool_use" => {
            let mut step = json!({"type":"function_call","name":part["name"],"arguments":part.get("input").cloned().unwrap_or_else(||json!({}))});
            if let Some(id) = part.get("id") {
                step["id"] = id.clone();
                step["call_id"] = id.clone();
            }
            Some(step)
        }
        _ => None,
    }
}
fn response_item(part: &Value, id: &str, index: usize, state: &ResponseState) -> Option<Value> {
    match kind(part) {
        "text" => Some(
            json!({"id":format!("msg_{id}_{index}"),"type":"message","status":"completed","content":[{"type":"output_text","annotations":[],"logprobs":[],"text":part["text"]}],"role":"assistant"}),
        ),
        "thinking" => Some(
            json!({"id":format!("rs_{id}_{index}"),"type":"reasoning","status":"completed","encrypted_content":part.get("signature").cloned().unwrap_or(json!("")),"summary":if text(&part["thinking"]).is_empty(){json!([])}else{json!([{"type":"summary_text","text":part["thinking"]}])}}),
        ),
        "tool_use" => Some(
            json!({"id":format!("fc_{}",text(&part["id"])),"type":"function_call","status":"completed","arguments":part.get("input").cloned().unwrap_or_else(||json!({})).to_string(),"call_id":part["id"],"name":state.name(text(&part["name"]))}),
        ),
        "server_tool_use" if part["name"] == "web_search" => Some(
            json!({"id":part["id"],"type":"web_search_call","status":"completed","action":{"type":"search","query":part["input"]["query"]}}),
        ),
        _ => None,
    }
}
fn echo_response(out: &mut Value, original: &[u8]) {
    if let Ok(request) = serde_json::from_slice::<Value>(original) {
        for field in [
            "instructions",
            "max_output_tokens",
            "model",
            "parallel_tool_calls",
            "previous_response_id",
            "prompt",
            "reasoning",
            "service_tier",
            "store",
            "temperature",
            "text",
            "tool_choice",
            "tools",
            "top_logprobs",
            "top_p",
            "truncation",
            "user",
            "metadata",
        ] {
            if let Some(value) = request.get(field) {
                out[field] = value.clone();
            }
        }
    }
}
fn render_message(
    source: &str,
    message: &Value,
    state: &ResponseState,
) -> Result<Value, ExecutionError> {
    let id = message["id"].as_str().unwrap_or(&state.id);
    let model = message["model"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or(&state.model);
    let usage = &message["usage"];
    let reason = text(&message["stop_reason"]);
    let created = if state.created == 0 {
        chrono::Utc::now().timestamp()
    } else {
        state.created
    };
    match source {
        "claude" => Ok(message.clone()),
        "openai" => {
            let mut text_parts = String::new();
            let mut reasoning = String::new();
            let mut calls = Vec::new();
            for block in array(&message["content"]) {
                match kind(block){"text"=>text_parts.push_str(text(&block["text"])),"thinking"=>reasoning.push_str(text(&block["thinking"])),"tool_use"=>calls.push(json!({"id":block["id"],"type":"function","function":{"name":state.name(text(&block["name"])),"arguments":block.get("input").cloned().unwrap_or_else(||json!({})).to_string()}})),_=>{}}
            }
            let mut out = json!({"id":id,"object":"chat.completion","created":created,"model":model,"choices":[{"index":0,"message":{"role":"assistant","content":text_parts},"finish_reason":finish(reason)}],"usage":if usage.is_object(){chat_usage(usage)}else{json!({"prompt_tokens":0,"completion_tokens":0,"total_tokens":0})}});
            if !reasoning.is_empty() {
                out["choices"][0]["message"]["reasoning_content"] = json!(reasoning);
            }
            if !calls.is_empty() {
                out["choices"][0]["message"]["tool_calls"] = json!(calls);
            }
            Ok(out)
        }
        "openai-response" => {
            let items: Vec<Value> = array(&message["content"])
                .iter()
                .enumerate()
                .filter_map(|(i, b)| response_item(b, id, i, state))
                .collect();
            let mut out = json!({"id":id,"object":"response","created_at":created,"status":response_status(reason),"background":false,"error":null,"incomplete_details":null,"output":items,"usage":responses_usage(usage),"model":model});
            if response_status(reason) == "incomplete" {
                out["incomplete_details"] = json!({"reason":"max_output_tokens"});
            }
            echo_response(&mut out, &state.original);
            out["model"] = json!(model);
            Ok(out)
        }
        "gemini" => {
            let mut parts = Vec::new();
            for block in array(&message["content"]) {
                match kind(block) {
                    "text" => parts.push(json!({"text":block["text"]})),
                    "thinking" => {
                        if !text(&block["thinking"]).is_empty() {
                            parts.push(json!({"thought":true,"text":block["thinking"]}));
                        }
                    }
                    "tool_use" => {
                        let mut call = json!({"functionCall":{"name":block["name"],"args":block.get("input").cloned().unwrap_or_else(||json!({}))}});
                        if block.get("id").is_some() {
                            call["functionCall"]["id"] = block["id"].clone();
                        }
                        parts.push(call);
                    }
                    _ => {}
                }
            }
            Ok(
                json!({"candidates":[{"content":{"role":"model","parts":parts},"finishReason":if reason=="max_tokens"{"MAX_TOKENS"}else{"STOP"}}],"usageMetadata":gemini_usage(usage),"modelVersion":state.requested_model,"createTime":chrono::DateTime::from_timestamp(created,0).unwrap_or_default().to_rfc3339_opts(chrono::SecondsFormat::Secs,true),"responseId":id}),
            )
        }
        "interactions" => {
            let steps: Vec<Value> = array(&message["content"])
                .iter()
                .filter_map(interaction_step)
                .collect();
            let mut out = json!({"id":id,"object":"interaction","status":interaction_status(reason),"model":model,"steps":steps});
            if usage.is_object() {
                out["usage"] = interactions_usage(usage);
            }
            Ok(out)
        }
        _ => Err(error(format!(
            "unsupported Claude response format: {source}"
        ))),
    }
}
pub fn translate_nonstream(
    source: &str,
    model: &str,
    original: Bytes,
    translated: Bytes,
    body: Bytes,
    context: &RequestContext,
    info: Option<&ModelInfo>,
) -> Result<Bytes, ExecutionError> {
    let mut state = ResponseState::new(source, model, original, translated, context, info);
    if let Ok(message) = serde_json::from_slice::<Value>(&body) {
        if message.get("error").is_some() {
            return Ok(encode(&message));
        }
        return render_message(source, &message, &state).map(|v| encode(&v));
    }
    let mut decoder = SseDecoder::default();
    decoder.push(&body);
    while let Some(frame) = decoder.next_frame().or_else(|| decoder.finish()) {
        let payload = event_data(&frame);
        if let Ok(event) = serde_json::from_slice::<Value>(&payload) {
            state.observe(&event);
            state.absorb_block(&event);
        }
    }
    render_message(source, &state.message(), &state).map(|v| encode(&v))
}
pub fn translate_count(source: &str, input_tokens: i64, body: Bytes) -> Bytes {
    if source == "gemini" {
        encode(&json!({"totalTokens":input_tokens}))
    } else {
        body
    }
}

pub fn translate_response(
    source: &str,
    model: &str,
    original: Bytes,
    translated: Bytes,
    frame: Bytes,
    state: &mut ResponseState,
    context: &RequestContext,
    info: Option<&ModelInfo>,
) -> Result<Vec<Bytes>, ExecutionError> {
    let _ = (model, original, translated, context, info);
    if source == "claude" {
        let payload = event_data(&frame);
        if let Ok(event) = serde_json::from_slice::<Value>(&payload) {
            state.observe(&event);
            state.absorb_block(&event);
        }
        return Ok(vec![frame]);
    }
    let payload = event_data(&frame);
    if payload.is_empty() {
        return Ok(vec![]);
    }
    if payload == b"[DONE]" {
        if source == "interactions" {
            return Ok(vec![Bytes::from_static(b"event: done\ndata: [DONE]\n\n")]);
        }
        return Ok(vec![]);
    }
    let event: Value = serde_json::from_slice(&payload)
        .map_err(|e| error(format!("invalid Claude event: {e}")))?;
    state.observe(&event);
    state.absorb_block(&event);
    match source {
        "openai" => chat_stream(&event, state),
        "gemini" => gemini_stream(&event, state),
        "openai-response" => responses_stream(&event, state),
        "interactions" => interactions_stream(&event, state),
        _ => Err(error(format!(
            "unsupported Claude response format: {source}"
        ))),
    }
}
fn chat_chunk(state: &ResponseState) -> Value {
    json!({"id":state.id,"object":"chat.completion.chunk","created":state.created,"model":state.model,"choices":[{"index":0,"delta":{},"finish_reason":null}]})
}
fn chat_stream(event: &Value, state: &mut ResponseState) -> Result<Vec<Bytes>, ExecutionError> {
    let mut out = chat_chunk(state);
    let index = event["index"].as_u64().unwrap_or(0) as usize;
    match kind(event) {
        "message_start" => out["choices"][0]["delta"]["role"] = json!("assistant"),
        "content_block_start" => {
            let block = &event["content_block"];
            if kind(block) != "tool_use" {
                return Ok(vec![]);
            }
            let tool_index = state.blocks.get(&index).map_or(0, |b| b.tool_index);
            out["choices"][0]["delta"]["tool_calls"] = json!([{"index":tool_index,"id":block["id"],"type":"function","function":{"name":state.name(text(&block["name"])),"arguments":""}}]);
        }
        "content_block_delta" => {
            let delta = &event["delta"];
            match kind(delta) {
                "text_delta" => out["choices"][0]["delta"]["content"] = delta["text"].clone(),
                "thinking_delta" => {
                    out["choices"][0]["delta"]["reasoning_content"] = delta["thinking"].clone()
                }
                "input_json_delta" => {
                    if text(&delta["partial_json"]).is_empty() {
                        return Ok(vec![]);
                    }
                    let Some(block) = state.blocks.get(&index) else {
                        return Ok(vec![]);
                    };
                    out["choices"][0]["delta"]["tool_calls"] = json!([{"index":block.tool_index,"function":{"arguments":delta["partial_json"]}}]);
                }
                _ => return Ok(vec![]),
            }
        }
        "content_block_stop" => {
            let Some(block) = state
                .blocks
                .get(&index)
                .filter(|b| kind(&b.value) == "tool_use" && !b.args_emitted)
            else {
                return Ok(vec![]);
            };
            out["choices"][0]["delta"]["tool_calls"] =
                json!([{"index":block.tool_index,"function":{"arguments":"{}"}}]);
        }
        "message_delta" => {
            if !state.stop_reason.is_empty() {
                out["choices"][0]["finish_reason"] = json!(finish(&state.stop_reason));
            }
            if event.get("usage").is_some() {
                out["usage"] = chat_usage(&state.usage);
            }
        }
        "message_stop" => {
            if state.completed || !state.usage.is_object() {
                return Ok(vec![]);
            }
            state.completed = true;
            out["choices"] = json!([]);
            out["usage"] = chat_usage(&state.usage);
        }
        "error" => {
            return Ok(vec![data(
                &json!({"error":{"message":event["error"]["message"],"type":event["error"]["type"]}}),
            )]);
        }
        _ => return Ok(vec![]),
    }
    Ok(vec![data(&out)])
}
fn gemini_stream(event: &Value, state: &mut ResponseState) -> Result<Vec<Bytes>, ExecutionError> {
    let mut parts = Vec::new();
    let mut finish_reason = None;
    match kind(event) {
        "content_block_delta" => {
            let delta = &event["delta"];
            match kind(delta) {
                "text_delta" => parts.push(json!({"text":delta["text"]})),
                "thinking_delta" => parts.push(json!({"thought":true,"text":delta["thinking"]})),
                _ => return Ok(vec![]),
            }
        }
        "content_block_stop" => {
            let index = event["index"].as_u64().unwrap_or(0) as usize;
            let Some(block) = state
                .blocks
                .get(&index)
                .filter(|b| kind(&b.value) == "tool_use")
            else {
                return Ok(vec![]);
            };
            let mut call =
                json!({"functionCall":{"name":block.value["name"],"args":block.value["input"]}});
            if block.value.get("id").is_some() {
                call["functionCall"]["id"] = block.value["id"].clone();
            }
            parts.push(call);
        }
        "message_delta" => {
            if !state.stop_reason.is_empty() {
                finish_reason = Some(if state.stop_reason == "max_tokens" {
                    "MAX_TOKENS"
                } else {
                    "STOP"
                });
            }
        }
        _ => return Ok(vec![]),
    }
    let mut out = json!({"candidates":[{"content":{"role":"model","parts":parts}}],"usageMetadata":{"trafficType":"PROVISIONED_THROUGHPUT"},"modelVersion":state.model,"createTime":chrono::DateTime::from_timestamp(state.created,0).unwrap_or_default().to_rfc3339_opts(chrono::SecondsFormat::Secs,true),"responseId":state.id});
    if let Some(reason) = finish_reason {
        out["candidates"][0]["finishReason"] = json!(reason);
    }
    if let Some(usage) = event.get("usage") {
        out["usageMetadata"] = gemini_usage(usage);
    }
    Ok(vec![data(&out)])
}
fn responses_stream(
    event: &Value,
    state: &mut ResponseState,
) -> Result<Vec<Bytes>, ExecutionError> {
    let mut out = Vec::new();
    let index = event["index"].as_u64().unwrap_or(0) as usize;
    match kind(event) {
        "message_start" => {
            let response = json!({"id":state.id,"object":"response","created_at":state.created,"status":"in_progress","background":false,"error":null,"output":[],"model":state.model});
            out.push(state.event("response.created", json!({"response":response})));
            out.push(state.event("response.in_progress",json!({"response":{"id":state.id,"object":"response","created_at":state.created,"status":"in_progress","output":[],"model":state.model}})));
        }
        "content_block_start" => {
            let pending: Vec<usize> = state
                .blocks
                .iter()
                .filter(|(_, b)| b.stopped && !state.output_items.contains_key(&b.output_index))
                .map(|(i, _)| *i)
                .collect();
            for previous in pending {
                close_response_block(previous, state, &mut out);
            }
            let Some(block) = state.blocks.get(&index) else {
                return Ok(out);
            };
            let output_index = block.output_index;
            let value = block.value.clone();
            let Some(mut item) = response_item(&value, &state.id, output_index, state) else {
                return Ok(out);
            };
            item["status"] = json!("in_progress");
            let item_id = item["id"].clone();
            match kind(&value) {
                "text" => item["content"] = json!([]),
                "tool_use" => item["arguments"] = json!(""),
                "thinking" => {
                    item["summary"] = json!([]);
                    item.as_object_mut().unwrap().remove("encrypted_content");
                }
                _ => {}
            }
            out.push(state.event(
                "response.output_item.added",
                json!({"output_index":output_index,"item":item}),
            ));
            if kind(&value) == "text" {
                out.push(state.event("response.content_part.added",json!({"item_id":item_id,"output_index":output_index,"content_index":0,"part":{"type":"output_text","annotations":[],"logprobs":[],"text":""}})));
            }
            if kind(&value) == "thinking" {
                out.push(state.event("response.reasoning_summary_part.added",json!({"item_id":item_id,"output_index":output_index,"summary_index":0,"part":{"type":"summary_text","text":""}})));
            }
        }
        "content_block_delta" => {
            let Some(block) = state.blocks.get(&index) else {
                return Ok(out);
            };
            let output_index = block.output_index;
            let Some(item) = response_item(&block.value, &state.id, output_index, state) else {
                return Ok(out);
            };
            let id = item["id"].clone();
            let delta = &event["delta"];
            let (name, value) = match kind(delta) {
                "text_delta" => (
                    "response.output_text.delta",
                    json!({"item_id":id,"output_index":output_index,"content_index":0,"delta":delta["text"],"logprobs":[]}),
                ),
                "thinking_delta" => (
                    "response.reasoning_summary_text.delta",
                    json!({"item_id":id,"output_index":output_index,"summary_index":0,"delta":delta["thinking"]}),
                ),
                "input_json_delta" => (
                    "response.function_call_arguments.delta",
                    json!({"item_id":id,"output_index":output_index,"delta":delta["partial_json"]}),
                ),
                _ => return Ok(out),
            };
            out.push(state.event(name, value));
        }
        "message_stop" => {
            if state.completed {
                return Ok(out);
            }
            state.completed = true;
            let pending: Vec<usize> = state
                .blocks
                .iter()
                .filter(|(_, b)| !state.output_items.contains_key(&b.output_index))
                .map(|(i, _)| *i)
                .collect();
            for previous in pending {
                close_response_block(previous, state, &mut out);
            }
            let message = state.message();
            let mut response = render_message("openai-response", &message, state)?;
            response["output"] = json!(state.output_items.values().collect::<Vec<_>>());
            response.as_object_mut().unwrap().remove("model");
            if response["incomplete_details"].is_null() {
                response
                    .as_object_mut()
                    .unwrap()
                    .remove("incomplete_details");
            }
            response["usage"]["output_tokens_details"]["reasoning_tokens"] = json!(0);
            let name = if response["status"] == "incomplete" {
                "response.incomplete"
            } else {
                "response.completed"
            };
            out.push(state.event(name, json!({"response":response})));
        }
        "error" => {
            out.push(state.event("error",json!({"code":event["error"]["type"],"message":event["error"]["message"],"param":null})));
        }
        _ => {}
    }
    Ok(out)
}
fn close_response_block(index: usize, state: &mut ResponseState, out: &mut Vec<Bytes>) {
    let Some(block) = state.blocks.get(&index) else {
        return;
    };
    let output_index = block.output_index;
    let value = block.value.clone();
    let Some(item) = response_item(&value, &state.id, output_index, state) else {
        return;
    };
    let id = item["id"].clone();
    match kind(&value) {
        "text" => {
            out.push(state.event("response.output_text.done",json!({"item_id":id,"output_index":output_index,"content_index":0,"text":value["text"],"logprobs":[]})));
            out.push(state.event("response.content_part.done",json!({"item_id":id,"output_index":output_index,"content_index":0,"part":item["content"][0]})));
        }
        "tool_use" => out.push(state.event(
            "response.function_call_arguments.done",
            json!({"item_id":id,"output_index":output_index,"arguments":item["arguments"]}),
        )),
        "thinking" => {
            out.push(state.event("response.reasoning_summary_text.done",json!({"item_id":id,"output_index":output_index,"summary_index":0,"text":value["thinking"]})));
            out.push(state.event("response.reasoning_summary_part.done",json!({"item_id":id,"output_index":output_index,"summary_index":0,"part":{"type":"summary_text","text":value["thinking"]}})));
        }
        _ => {}
    }
    out.push(state.event(
        "response.output_item.done",
        json!({"output_index":output_index,"item":item}),
    ));
    state.output_items.insert(output_index, item);
}
fn interaction_stop(state: &mut ResponseState, out: &mut Vec<Bytes>) {
    if let Some(index) = state.active_step.take() {
        out.push(framed(
            "step.stop",
            &json!({"index":index,"event_type":"step.stop"}),
        ));
        state.step_index += 1;
    }
}
fn interactions_stream(
    event: &Value,
    state: &mut ResponseState,
) -> Result<Vec<Bytes>, ExecutionError> {
    let mut out = Vec::new();
    let index = event["index"].as_u64().unwrap_or(0) as usize;
    match kind(event) {
        "message_start" => {
            out.push(framed("interaction.created",&json!({"interaction":{"id":state.id,"status":"in_progress","object":"interaction","model":state.model},"event_type":"interaction.created"})));
            out.push(framed("interaction.status_update",&json!({"interaction_id":state.id,"status":"in_progress","event_type":"interaction.status_update"})));
        }
        "content_block_start" => {
            interaction_stop(state, &mut out);
            let block = &event["content_block"];
            let mut step = json!({"type":match kind(block){"thinking"=>"thought","tool_use"=>"function_call",_=>"model_output"}});
            if kind(block) == "tool_use" {
                step["name"] = block["name"].clone();
                step["id"] = block["id"].clone();
                step["call_id"] = block["id"].clone();
                step["arguments"] = json!({});
            }
            state.active_step = Some(state.step_index);
            out.push(framed(
                "step.start",
                &json!({"index":state.step_index,"step":step,"event_type":"step.start"}),
            ));
        }
        "content_block_delta" => {
            let delta = &event["delta"];
            let value = match kind(delta) {
                "text_delta" => json!({"type":"text","text":delta["text"]}),
                "thinking_delta" => {
                    json!({"type":"thought_summary","content":{"type":"text","text":delta["thinking"]}})
                }
                "input_json_delta" => {
                    json!({"type":"arguments_delta","arguments":delta["partial_json"]})
                }
                _ => return Ok(out),
            };
            out.push(framed("step.delta",&json!({"index":state.active_step.unwrap_or(index),"delta":value,"event_type":"step.delta"})));
        }
        "content_block_stop" => interaction_stop(state, &mut out),
        "message_delta" | "message_stop" | "error" => {
            if state.completed || (kind(event) == "message_delta" && state.stop_reason.is_empty()) {
                return Ok(out);
            }
            interaction_stop(state, &mut out);
            state.completed = true;
            let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
            out.push(framed("interaction.completed",&json!({"interaction":{"id":state.id,"status":interaction_status(&state.stop_reason),"usage":interactions_usage(&state.usage),"created":now,"updated":now,"service_tier":"standard","object":"interaction","model":state.model},"event_type":"interaction.completed"})));
        }
        _ => {}
    }
    Ok(out)
}
