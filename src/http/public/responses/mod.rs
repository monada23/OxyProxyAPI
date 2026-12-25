mod boundary;
mod error;
pub mod http;
mod spawn_models;
pub mod websocket;
pub use error::{error_chunk, sanitize_error};

use ::http::StatusCode;
use bytes::{Bytes, BytesMut};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct StreamError {
    pub status: StatusCode,
    pub message: String,
}

#[derive(Default)]
struct SseJsonValidationState {
    pending: BytesMut,
    pending_error: Option<String>,
    previous_cr: bool,
}

impl SseJsonValidationState {
    fn add_chunk(&mut self, mut chunk: &[u8]) -> Result<Bytes, String> {
        if let Some(error) = self.pending_error.take() {
            return Err(error);
        }
        if chunk.is_empty() {
            return Ok(Bytes::new());
        }
        if self.previous_cr {
            if chunk.starts_with(b"\n") {
                chunk = &chunk[1..];
            }
            self.previous_cr = false;
        }
        if chunk.is_empty() {
            return Ok(Bytes::new());
        }
        self.previous_cr = chunk.ends_with(b"\r");
        let normalized;
        let chunk = if chunk.contains(&b'\r') {
            let mut bytes = Vec::with_capacity(chunk.len());
            let mut previous_cr = false;
            for &byte in chunk {
                if byte != b'\n' || !previous_cr {
                    bytes.push(if byte == b'\r' { b'\n' } else { byte });
                }
                previous_cr = byte == b'\r';
            }
            normalized = bytes;
            normalized.as_slice()
        } else {
            chunk
        };
        if !self.pending.is_empty() && !self.pending.ends_with(b"\n") && !chunk.starts_with(b"\n") {
            let first = trim(
                chunk
                    .split(|byte| *byte == b'\n')
                    .next()
                    .unwrap_or_default(),
            );
            if first.starts_with(b"data:") || first.starts_with(b"event:") {
                self.pending.extend_from_slice(b"\n");
            }
        }
        self.pending.extend_from_slice(chunk);
        let mut validated = 0;
        while let Some(end) = self.pending[validated..]
            .windows(2)
            .position(|bytes| bytes == b"\n\n")
        {
            let end = validated + end + 2;
            if let Err(error) = Self::validate(&self.pending[validated..end]) {
                if validated == 0 {
                    return Err(error);
                }
                self.pending.truncate(validated);
                self.pending_error = Some(error);
                return Ok(self.pending.split().freeze());
            }
            validated = end;
        }
        let tail = &self.pending[validated..];
        if trim(tail).is_empty() {
            self.pending.truncate(validated);
        } else if data_payload(tail).is_none_or(|payload| {
            let payload = trim(&payload);
            payload.is_empty()
                || payload == b"[DONE]"
                || serde_json::from_slice::<serde::de::IgnoredAny>(payload).is_ok()
        }) {
            validated = self.pending.len();
        }
        Ok(self.pending.split_to(validated).freeze())
    }

    fn finish(&mut self) -> Result<(), String> {
        self.previous_cr = false;
        let result = self
            .pending_error
            .take()
            .map_or_else(|| Self::validate(&self.pending), Err);
        self.pending.clear();
        result
    }

    fn validate(frame: &[u8]) -> Result<(), String> {
        let Some(payload) = data_payload(frame) else {
            return Ok(());
        };
        let payload = trim(&payload);
        if payload.is_empty()
            || payload == b"[DONE]"
            || serde_json::from_slice::<serde::de::IgnoredAny>(payload).is_ok()
        {
            return Ok(());
        }
        Err(format!(
            "invalid SSE data JSON (len={}): {:?}",
            payload.len(),
            String::from_utf8_lossy(&payload[..payload.len().min(512)])
        ))
    }
}

#[derive(Default)]
pub struct ResponsesFramer {
    pending: Vec<u8>,
    next_frame_prefix: Vec<u8>,
    next_field_suffix: Vec<u8>,
    synthetic_breaks: Vec<usize>,
    output_items: BTreeMap<i64, Value>,
    unindexed_items: Vec<Value>,
    pub last_event: String,
    pub terminal_event: String,
    pub terminal_error: Option<StreamError>,
    pub data_frames: usize,
    codex: bool,
    multiple_responses: bool,
}

impl ResponsesFramer {
    pub fn new(codex: bool) -> Self {
        Self {
            codex,
            ..Self::default()
        }
    }

    pub fn push(&mut self, chunk: &[u8]) -> Vec<Bytes> {
        let mut output = Vec::new();
        if chunk.is_empty() || (!self.multiple_responses && !self.terminal_event.is_empty()) {
            return output;
        }
        let mut owned;
        let mut chunk = chunk;
        if !self.next_field_suffix.is_empty() {
            let (_, complete, _) = chunk_field(trim_start(chunk));
            let last_line = trim(
                self.next_frame_prefix
                    .rsplit(|b| *b == b'\n')
                    .next()
                    .unwrap_or_default(),
            );
            if complete && !last_line.is_empty() && !last_line.starts_with(b"data:") {
                self.next_frame_prefix.append(&mut self.next_field_suffix);
            } else {
                self.next_field_suffix.extend_from_slice(chunk);
                if chunk_field(trim_start(&self.next_field_suffix)).2 {
                    return output;
                }
                owned = std::mem::take(&mut self.next_field_suffix);
                chunk = &owned;
            }
        }
        if !self.next_frame_prefix.is_empty() {
            let payload = data_payload(&self.next_frame_prefix);
            let value = payload
                .as_ref()
                .and_then(|payload| serde_json::from_slice::<Value>(payload).ok());
            if value.as_ref().is_some_and(|value| {
                value
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .is_empty()
            }) && !has_field(&self.next_frame_prefix, b"event:")
                && frame_len(&self.next_frame_prefix) == 0
            {
                let trimmed = trim_start(chunk);
                let (field, mut complete, partial) = chunk_field(trimmed);
                let last_line = trim(
                    self.next_frame_prefix
                        .rsplit(|b| *b == b'\n')
                        .next()
                        .unwrap_or_default(),
                );
                if complete && chunk_field(last_line).2 {
                    let mut joined = last_line.to_vec();
                    joined.extend_from_slice(trimmed);
                    let (joined_field, joined_complete, _) = chunk_field(&joined);
                    if joined_complete
                        && (matches!(joined_field, b"event" | b"data" | b"id" | b"retry")
                            || (!field.is_empty()
                                && !matches!(field, b"event" | b"data" | b"id" | b"retry")))
                    {
                        complete = false;
                    }
                }
                let new_prefix = last_line.starts_with(b"data:")
                    || [b"event:".as_slice(), b"data:", b"id:", b"retry:"]
                        .iter()
                        .any(|prefix| trimmed.len() < prefix.len() && prefix.starts_with(trimmed));
                if partial && new_prefix {
                    self.next_field_suffix.extend_from_slice(chunk);
                    return output;
                }
                if complete && !ends_line(&self.next_frame_prefix) && !starts_line(chunk) {
                    self.next_frame_prefix.push(b'\n');
                }
            }
            self.next_frame_prefix.extend_from_slice(chunk);
            owned = std::mem::take(&mut self.next_frame_prefix);
            chunk = &owned;
        }
        if has_empty_event_data(&self.pending) {
            let trimmed = trim_start(chunk);
            let (field, complete, partial) = chunk_field(trimmed);
            if partial {
                self.next_frame_prefix.extend_from_slice(chunk);
                return output;
            }
            let mut new_frame = complete && field != b"data";
            if complete && field == b"data" {
                let payload = data_payload(trimmed).unwrap_or_default();
                let value = serde_json::from_slice::<Value>(&payload).ok();
                if value.is_none() && payload != b"[DONE]" && frame_len(trimmed) == 0 {
                    self.next_frame_prefix.extend_from_slice(chunk);
                    return output;
                }
                let has_event = has_field(trimmed, b"event:");
                if value.is_some()
                    && has_event
                    && event_name(trimmed).is_empty()
                    && frame_len(trimmed) == 0
                {
                    self.next_frame_prefix.extend_from_slice(chunk);
                    return output;
                }
                new_frame = payload == b"[DONE]"
                    || value.as_ref().is_some_and(|value| {
                        !value
                            .get("type")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .is_empty()
                            || has_event
                    });
                if value.is_some() && !new_frame && frame_len(trimmed) == 0 {
                    self.next_frame_prefix.extend_from_slice(chunk);
                    return output;
                }
            }
            if new_frame {
                self.emit_pending(&mut output);
                if !self.multiple_responses && !self.terminal_event.is_empty() {
                    return output;
                }
            }
        }
        if !trim(&self.pending).is_empty()
            && !has_field(&self.pending, b"event:")
            && has_field(&self.pending, b"data:")
            && data_valid(&self.pending)
            && trim_start(chunk).starts_with(b"data:")
        {
            self.emit_pending(&mut output);
            if !self.multiple_responses && !self.terminal_event.is_empty() {
                return output;
            }
        }
        append_chunk(&mut self.pending, &mut self.synthetic_breaks, chunk);
        loop {
            let length = frame_len(&self.pending);
            if length == 0 {
                break;
            }
            let frame = recover_frame(&self.pending[..length], &self.synthetic_breaks);
            if let Some(frame) = self.repair(frame) {
                output.push(frame);
            }
            self.pending.drain(..length);
            self.synthetic_breaks.retain_mut(|position| {
                if *position >= length {
                    *position -= length;
                    true
                } else {
                    false
                }
            });
            if !self.multiple_responses && !self.terminal_event.is_empty() {
                self.pending.clear();
                return output;
            }
        }
        if trim(&self.pending).is_empty() {
            self.pending.clear();
            self.synthetic_breaks.clear();
            return output;
        }
        if !has_empty_event_data(&self.pending)
            && has_field(&self.pending, b"event:")
            && has_field(&self.pending, b"data:")
            && data_valid(&self.pending)
        {
            self.emit_pending(&mut output);
        }
        output
    }

    pub fn flush(&mut self) -> Vec<Bytes> {
        let mut output = Vec::new();
        if !self.next_field_suffix.is_empty() {
            if needs_line_break(&self.next_frame_prefix, &self.next_field_suffix) {
                self.next_frame_prefix.push(b'\n');
            }
            self.next_frame_prefix.append(&mut self.next_field_suffix);
        }
        if !self.next_frame_prefix.is_empty() {
            let trimmed = trim_start(&self.next_frame_prefix);
            if chunk_field(trimmed).2 && !b"data".starts_with(trimmed) {
                self.emit_pending(&mut output);
            }
            let prefix = std::mem::take(&mut self.next_frame_prefix);
            append_chunk(&mut self.pending, &mut self.synthetic_breaks, &prefix);
        }
        if self.pending.is_empty() || !self.terminal_event.is_empty() {
            return output;
        }
        if trim(&self.pending).is_empty() {
            self.pending.clear();
            return output;
        }
        let frame = recover_frame(&self.pending, &self.synthetic_breaks);
        self.pending.clear();
        self.synthetic_breaks.clear();
        if has_field(&frame, b"data:") && data_valid(&frame) {
            if let Some(frame) = self.repair(frame) {
                output.push(frame);
            }
        }
        output
    }

    pub fn finish(&mut self, failure: Option<StreamError>) -> Vec<Bytes> {
        let mut output = self.flush();
        if self.terminal_event.is_empty() {
            let failure = failure.unwrap_or_else(|| StreamError {
                status: StatusCode::BAD_GATEWAY,
                message: format!(
                    "upstream stream closed before a terminal event (last event: {})",
                    if self.last_event.is_empty() {
                        "none"
                    } else {
                        &self.last_event
                    }
                ),
            });
            let safe = sanitize_error(&failure.message);
            let value = error_chunk(failure.status, &safe, self.data_frames as i64, self.codex);
            let event = if self.codex {
                "response.failed"
            } else {
                "error"
            };
            output.push(Bytes::from(format!("\nevent: {event}\ndata: {value}\n\n")));
            self.terminal_event = event.into();
            self.terminal_error = Some(StreamError {
                status: failure.status,
                message: safe,
            });
        } else if failure.is_none() {
            output.push(Bytes::from_static(b"\n"));
        }
        output
    }

    fn emit_pending(&mut self, output: &mut Vec<Bytes>) {
        let frame = recover_frame(&self.pending, &self.synthetic_breaks);
        self.pending.clear();
        self.synthetic_breaks.clear();
        if let Some(frame) = self.repair(frame) {
            output.push(frame);
        }
    }

    fn filter(&self, event: &str) -> bool {
        let event = event.trim();
        if event.is_empty() || error_event(event) {
            return false;
        }
        event.starts_with("responsesapi.")
            || event == "response.subscription_usage"
            || if self.codex {
                event == "codex.rate_limits"
            } else {
                event.starts_with("codex.") || event == "response.metadata"
            }
    }

    fn repair(&mut self, frame: Vec<u8>) -> Option<Bytes> {
        let event = event_name(&frame);
        if self.filter(event) {
            return None;
        }
        let Some(payload) = data_payload(&frame) else {
            return (!frame.is_empty()).then(|| delimit(frame));
        };
        if payload.is_empty() {
            return Some(delimit(frame));
        }
        if payload == b"[DONE]" {
            self.data_frames += 1;
            return Some(delimit(frame));
        }
        let Some(mut value) = serde_json::from_slice::<Value>(&payload).ok() else {
            return Some(delimit(frame));
        };
        let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
        if self.filter(kind) {
            return None;
        }
        self.data_frames += 1;
        if self.multiple_responses && kind == "response.created" {
            self.terminal_event.clear();
            self.terminal_error = None;
            self.output_items.clear();
            self.unindexed_items.clear();
        }
        if error_event(kind) || payload_has_error(event, &value) {
            if !kind.is_empty() {
                self.last_event = error::sanitize_text(kind.trim(), 256);
            }
            return Some(self.repair_error(value));
        }
        let event = if terminal(event) || kind.is_empty() {
            event
        } else {
            kind
        };
        if !event.is_empty() {
            self.last_event = error::sanitize_text(event.trim(), 256);
        }
        if error_event(event) {
            return Some(self.repair_error(value));
        }
        if terminal(event) {
            self.terminal_event = event.into();
        }
        match event {
            "response.output_item.done" => {
                if let Some(item) = value.get("item").filter(|item| {
                    item.is_object()
                        && item
                            .get("type")
                            .and_then(Value::as_str)
                            .is_some_and(|kind| !kind.is_empty())
                }) {
                    if let Some(index) = value.get("output_index") {
                        let index = index
                            .as_i64()
                            .or_else(|| index.as_str().and_then(|index| index.parse().ok()))
                            .unwrap_or(0);
                        self.output_items.insert(index, item.clone());
                    } else {
                        self.unindexed_items.push(item.clone());
                    }
                }
            }
            "response.completed" => {
                if self.repair_output(&mut value) {
                    return Some(Bytes::from(frame_with_data(
                        &frame,
                        value.to_string().as_bytes(),
                    )));
                }
            }
            _ => {}
        }
        Some(delimit(frame))
    }

    fn repair_output(&self, value: &mut Value) -> bool {
        if self.output_items.is_empty() && self.unindexed_items.is_empty() {
            return false;
        }
        if value.pointer("/response/output").is_some_and(|output| {
            !output.is_array() || output.as_array().is_some_and(|array| !array.is_empty())
        }) {
            return false;
        }
        if !value.get("response").is_some_and(Value::is_object) {
            value["response"] = json!({});
        }
        value["response"]["output"] = Value::Array(
            self.output_items
                .values()
                .chain(&self.unindexed_items)
                .cloned()
                .collect(),
        );
        true
    }

    fn repair_error(&mut self, mut value: Value) -> Bytes {
        let status = error::error_status(&value);
        for path in ["/error", "/response/error"] {
            if let Some(error) = value.pointer_mut(path).filter(|error| error.is_object()) {
                let message = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if error
                    .get("type")
                    .and_then(Value::as_str)
                    .is_some_and(|kind| {
                        kind.trim()
                            .eq_ignore_ascii_case("image_generation_user_error")
                    })
                    && (error
                        .get("param")
                        .and_then(Value::as_str)
                        .is_some_and(|param| param.trim().eq_ignore_ascii_case("complexity"))
                        || message.to_lowercase().contains("complexity"))
                    && !message.contains("/v1/images/generations")
                {
                    error["message"] = Value::from(format!(
                        "{message} (Set tool_choice to {{\"type\":\"image_generation\"}}, use a compatible Responses model such as gpt-5.4-mini, or call /v1/images/generations directly.)"
                    ));
                    break;
                }
            }
        }
        let message = sanitize_error(&value.to_string());
        let failed_payload = value["type"] == "response.failed";
        let failed = failed_payload || self.codex;
        let sequence = value
            .get("sequence_number")
            .and_then(Value::as_i64)
            .unwrap_or(self.data_frames.saturating_sub(1) as i64);
        let mut chunk = error_chunk(status, &message, sequence, failed);
        if failed_payload && value.get("response").is_some_and(Value::is_object) {
            self.repair_output(&mut value);
            value["response"]["status"] = Value::from("failed");
            value["response"]["error"] = chunk["response"]["error"].take();
            chunk = json!({"type":"response.failed","sequence_number":sequence,"response":value["response"]});
        }
        let event = if failed { "response.failed" } else { "error" };
        self.terminal_event = event.into();
        self.terminal_error = Some(StreamError { status, message });
        Bytes::from(format!("event: {event}\ndata: {chunk}\n\n"))
    }
}

fn trim(bytes: &[u8]) -> &[u8] {
    bytes.trim_ascii()
}
fn trim_start(bytes: &[u8]) -> &[u8] {
    bytes.trim_ascii_start()
}
fn starts_line(bytes: &[u8]) -> bool {
    bytes
        .first()
        .is_some_and(|byte| matches!(byte, b'\n' | b'\r'))
}
fn ends_line(bytes: &[u8]) -> bool {
    bytes
        .last()
        .is_some_and(|byte| matches!(byte, b'\n' | b'\r'))
}
fn error_event(event: &str) -> bool {
    matches!(event, "response.failed" | "response.error" | "error")
}
fn terminal(event: &str) -> bool {
    matches!(
        event,
        "response.completed"
            | "response.incomplete"
            | "response.failed"
            | "response.done"
            | "response.error"
            | "error"
    )
}
fn denotes_error(event: &str) -> bool {
    let event = event.trim().to_lowercase();
    error_event(&event)
        || event == "invalid_request"
        || event.ends_with("_error")
        || event.ends_with(".error")
}
fn payload_has_error(event: &str, value: &Value) -> bool {
    if ["/error", "/response/error"]
        .iter()
        .any(|path| value.pointer(path).is_some_and(|value| !value.is_null()))
    {
        return true;
    }
    let kind = value.get("type").and_then(Value::as_str).unwrap_or("");
    if value.pointer("/body/error").is_some_and(|error| {
        !error.is_null() && !error.as_str().is_some_and(|error| error.trim().is_empty())
    }) && (event.trim().is_empty() || denotes_error(event))
        && (kind.trim().is_empty() || denotes_error(kind))
    {
        return true;
    }
    value.get("code").is_some() && value.get("message").is_some()
}
fn has_field(frame: &[u8], prefix: &[u8]) -> bool {
    frame
        .split(|byte| *byte == b'\n')
        .any(|line| trim(line).starts_with(prefix))
}
fn event_name(frame: &[u8]) -> &str {
    frame
        .split(|byte| *byte == b'\n')
        .find_map(|line| trim(line).strip_prefix(b"event:"))
        .and_then(|event| std::str::from_utf8(trim(event)).ok())
        .unwrap_or("")
}
fn data_payload(frame: &[u8]) -> Option<Vec<u8>> {
    let mut output = None;
    for line in frame.split(|byte| *byte == b'\n') {
        if let Some(data) = trim(line).strip_prefix(b"data:") {
            let had_data = output.is_some();
            let payload = output.get_or_insert_with(Vec::new);
            if had_data {
                payload.push(b'\n');
            }
            payload.extend_from_slice(trim(data));
        }
    }
    output
}
fn data_valid(frame: &[u8]) -> bool {
    data_payload(frame).is_none_or(|payload| {
        payload.is_empty()
            || payload == b"[DONE]"
            || serde_json::from_slice::<Value>(&payload).is_ok()
    })
}
fn has_empty_event_data(frame: &[u8]) -> bool {
    has_field(frame, b"event:")
        && data_payload(frame).is_some_and(|payload| trim(&payload).is_empty())
}
fn frame_len(frame: &[u8]) -> usize {
    let lf = frame
        .windows(2)
        .position(|bytes| bytes == b"\n\n")
        .map(|index| index + 2);
    let crlf = frame
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .map(|index| index + 4);
    match (lf, crlf) {
        (Some(a), Some(b)) => a.min(b),
        (Some(length), None) | (None, Some(length)) => length,
        _ => 0,
    }
}
fn chunk_field(chunk: &[u8]) -> (&[u8], bool, bool) {
    if chunk.is_empty() {
        return (b"", false, false);
    }
    for (index, byte) in chunk.iter().enumerate() {
        if matches!(byte, b':' | b'\n' | b'\r') {
            return (&chunk[..index], true, false);
        }
        if !byte.is_ascii_alphanumeric() && !matches!(byte, b'-' | b'_' | b'.') {
            return (b"", false, false);
        }
    }
    (b"", false, true)
}
fn needs_line_break(pending: &[u8], chunk: &[u8]) -> bool {
    if pending.is_empty() || chunk.is_empty() || ends_line(pending) || starts_line(chunk) {
        return false;
    }
    let trimmed = chunk.trim_ascii_start();
    if ![b"data:".as_slice(), b"event:", b"id:", b"retry:", b":"]
        .iter()
        .any(|prefix| trimmed.starts_with(prefix))
    {
        return false;
    }
    let payload = data_payload(pending).unwrap_or_default();
    let payload = trim(&payload);
    if payload
        .first()
        .is_none_or(|byte| !matches!(byte, b'{' | b'[' | b'"'))
    {
        return true;
    }
    let (mut string, mut escaped) = (false, false);
    for byte in payload {
        if escaped {
            escaped = false;
        } else if string && *byte == b'\\' {
            escaped = true;
        } else if *byte == b'"' {
            string = !string;
        }
    }
    !string
}
fn append_chunk(pending: &mut Vec<u8>, breaks: &mut Vec<usize>, chunk: &[u8]) {
    if needs_line_break(pending, chunk) {
        breaks.push(pending.len());
        pending.push(b'\n');
    }
    pending.extend_from_slice(chunk);
}
fn delimit(mut frame: Vec<u8>) -> Bytes {
    if !frame.ends_with(b"\n\n") && !frame.ends_with(b"\r\n\r\n") {
        if frame.ends_with(b"\r\n") {
            frame.extend_from_slice(b"\r\n");
        } else if frame.ends_with(b"\n") {
            frame.push(b'\n');
        } else {
            frame.extend_from_slice(b"\n\n");
        }
    }
    Bytes::from(frame)
}
fn frame_with_data(frame: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(frame.len() + payload.len());
    for line in frame.split(|byte| *byte == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if trim(line).is_empty() || trim(line).starts_with(b"data:") {
            continue;
        }
        out.extend_from_slice(line);
        out.push(b'\n');
    }
    for line in payload.split(|byte| *byte == b'\n') {
        out.extend_from_slice(b"data: ");
        out.extend_from_slice(line);
        out.push(b'\n');
    }
    out.push(b'\n');
    out
}
fn recover_frame(frame: &[u8], breaks: &[usize]) -> Vec<u8> {
    if breaks.is_empty()
        || data_payload(frame)
            .is_some_and(|payload| serde_json::from_slice::<Value>(&payload).is_ok())
    {
        return frame.to_vec();
    }
    let positions: Vec<usize> = breaks
        .iter()
        .copied()
        .filter(|position| frame.get(*position) == Some(&b'\n'))
        .collect();
    for position in positions.iter().take(8) {
        let mut candidate = Vec::with_capacity(frame.len() - 1);
        candidate.extend_from_slice(&frame[..*position]);
        candidate.extend_from_slice(&frame[*position + 1..]);
        if let Some(payload) = data_payload(&candidate)
            .filter(|payload| serde_json::from_slice::<Value>(payload).is_ok())
        {
            return frame_with_data(&candidate, &payload);
        }
    }
    if positions.len() > 1 {
        let mut candidate = Vec::with_capacity(frame.len() - positions.len());
        let mut start = 0;
        for position in positions {
            candidate.extend_from_slice(&frame[start..position]);
            start = position + 1;
        }
        candidate.extend_from_slice(&frame[start..]);
        if let Some(payload) = data_payload(&candidate)
            .filter(|payload| serde_json::from_slice::<Value>(payload).is_ok())
        {
            return frame_with_data(&candidate, &payload);
        }
    }
    frame.to_vec()
}
