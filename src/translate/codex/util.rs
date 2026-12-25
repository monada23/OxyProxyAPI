use crate::core::ExecutionError;
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE, URL_SAFE_NO_PAD},
};
use bytes::{Bytes, BytesMut};
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json, value::RawValue};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
pub fn error(message: impl Into<String>) -> ExecutionError {
    let message = message.into();
    ExecutionError {
        status: StatusCode::BAD_REQUEST,
        body: Bytes::from(message.clone()),
        message: message.into(),
        headers: HeaderMap::new(),
        retry_after: None,
        request_scoped: true,
        credential_scoped: false,
        stream_truncated: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
pub fn s(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}
pub fn field<'a>(v: &'a Value, name: &str) -> &'a Value {
    v.get(name).unwrap_or(&Value::Null)
}
pub fn arr(v: &Value) -> &[Value] {
    v.as_array().map_or(&[], Vec::as_slice)
}
pub fn raw_at<'a>(raw: &'a str, path: &[&str]) -> Option<&'a str> {
    let mut raw = raw;
    for key in path {
        let value = if raw.trim_start().starts_with('[') {
            let values: Vec<&RawValue> = serde_json::from_str(raw).ok()?;
            values.get(key.parse::<usize>().ok()?).copied()?
        } else {
            let values: BTreeMap<&str, &RawValue> = serde_json::from_str(raw).ok()?;
            *values.get(key)?
        };
        raw = value.get();
    }
    Some(raw)
}
pub fn encoded(v: &Value) -> String {
    v.as_str().map_or_else(
        || serde_json::to_string(v).unwrap_or_default(),
        str::to_owned,
    )
}
pub fn raw_string(raw: &str, path: &[&str], value: &Value) -> String {
    if let Some(s) = value.as_str() {
        s.to_owned()
    } else {
        raw_at(raw, path)
            .map(str::to_owned)
            .unwrap_or_else(|| encoded(value))
    }
}
pub fn message(role: &str, parts: Vec<Value>) -> Value {
    json!({"type":"message","role":role,"content":parts})
}
pub fn text(role: &str, value: &str) -> Value {
    json!({"type":if role=="assistant"{"output_text"}else{"input_text"},"text":value})
}
pub fn tier(v: &Value) -> Option<&'static str> {
    match s(v).trim().to_ascii_lowercase().as_str() {
        "priority" | "fast" => Some("priority"),
        "ultrafast" => Some("ultrafast"),
        _ => None,
    }
}
pub fn copy(source: &Value, target: &mut Value, from: &str, to: &str) {
    if let Some(v) = source.get(from) {
        target[to] = v.clone();
    }
}
pub fn short_name(name: &str) -> String {
    let name = name.replace(
        |c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-',
        "_",
    );
    if name.len() <= 64 {
        return name;
    }
    if let Some((_, last)) = name.rsplit_once("__").filter(|_| name.starts_with("mcp__")) {
        let n = format!("mcp__{last}");
        if n.len() <= 64 {
            return n;
        }
    }
    name[..64].to_owned()
}
pub fn short_names(names: impl IntoIterator<Item = String>) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let mut used = HashSet::new();
    for name in names {
        if map.contains_key(&name) {
            continue;
        }
        let base = short_name(&name);
        let mut candidate = base.clone();
        let mut n = 0;
        while used.contains(&candidate) {
            n += 1;
            let suffix = format!("_{n}");
            candidate = format!("{}{}", &base[..base.len().min(64 - suffix.len())], suffix)
        }
        used.insert(candidate.clone());
        map.insert(name, candidate);
    }
    map
}
pub fn call_id(id: &str) -> String {
    if id.len() <= 64 {
        return id.to_owned();
    }
    let digest = Sha256::digest(id.as_bytes());
    let suffix = digest[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    let end = id.floor_char_boundary(47);
    format!("{}_{suffix}", &id[..end])
}
pub fn normalize_schema(v: &mut Value) {
    match v {
        Value::Object(map) => {
            if let Some(Value::String(kind)) = map.get_mut("type") {
                kind.make_ascii_lowercase();
            }
            for key in ["$schema", "$id", "nullable", "example", "format"] {
                map.remove(key);
            }
            if map.get("type").and_then(Value::as_str) == Some("object")
                || map.contains_key("properties")
            {
                map.entry("additionalProperties")
                    .or_insert(Value::Bool(false));
            }
            for child in map.values_mut() {
                normalize_schema(child)
            }
        }
        Value::Array(values) => {
            for child in values {
                normalize_schema(child)
            }
        }
        _ => {}
    }
}
pub fn replay_target_model<'a>(model: &'a str, source: &'a Value) -> &'a str {
    use crate::translate::common::signature::{Provider, provider_for_model};
    if provider_for_model(model) == Provider::Unknown {
        if let Some(raw) = source.get("model").and_then(Value::as_str).map(str::trim) {
            if matches!(
                provider_for_model(raw),
                Provider::Meta | Provider::Gpt | Provider::Grok
            ) {
                return raw;
            }
        }
    }
    model
}
pub fn replay_signature(model: &str, raw: &str) -> Option<String> {
    let raw = raw.trim();
    let carrier = if raw.starts_with("Y3BhLWNvZGV4LWdlbWluaS") {
        STANDARD
            .decode(raw)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
    } else {
        None
    };
    let signature = carrier
        .as_deref()
        .and_then(|value| value.strip_prefix("cpa-codex-gemini-carrier-v1:"))
        .map_or(raw, str::trim);
    if crate::translate::common::signature::provider_for_model(model)
        == crate::translate::common::signature::Provider::Meta
    {
        return crate::translate::common::signature::normalize_meta(signature);
    }
    let native = signature.split_once('#').map_or(signature, |(_, s)| s);
    let native = native.trim();
    if native.len() > 32 * 1024 * 1024 {
        return None;
    }
    if !matches!(
        crate::translate::common::signature::provider_for_model(model),
        crate::translate::common::signature::Provider::Gpt
            | crate::translate::common::signature::Provider::Unknown
    ) {
        return None;
    }
    let token = native.split_once('.').map_or(native, |(token, _)| token);
    let bytes = URL_SAFE
        .decode(token)
        .or_else(|_| URL_SAFE_NO_PAD.decode(token))
        .ok()?;
    if !native.starts_with("gAAAA")
        || bytes.first() != Some(&0x80)
        || bytes.len() < 73
        || (bytes.len() - 57) % 16 != 0
    {
        return None;
    }
    Some(native.to_owned())
}
#[derive(Default)]
pub struct SseDecoder {
    buffer: BytesMut,
}
impl SseDecoder {
    pub fn push(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes)
    }
    pub fn buffered(&self) -> &[u8] {
        &self.buffer
    }
    pub fn next_frame(&mut self) -> Option<Bytes> {
        let mut offset = 0;
        while offset < self.buffer.len() {
            let end = self.buffer[offset..].iter().position(|b| *b == b'\n')? + offset;
            let line = &self.buffer[offset..end];
            if line.is_empty() || line == b"\r" {
                return Some(self.buffer.split_to(end + 1).freeze());
            }
            offset = end + 1;
        }
        None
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
    if !frame.starts_with(b"data:") && !frame.starts_with(b"event:") && !frame.starts_with(b":") {
        return frame.to_vec();
    }
    let mut out = Vec::new();
    for line in frame.split(|b| *b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if let Some(data) = line.strip_prefix(b"data:") {
            if !out.is_empty() {
                out.push(b'\n')
            }
            out.extend_from_slice(data.strip_prefix(b" ").unwrap_or(data));
        }
    }
    out
}
