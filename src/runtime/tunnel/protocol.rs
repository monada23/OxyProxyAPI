// CLIProxyAPI internal/wstunnel (MIT), pinned wire format and validation.
use serde_json::{Value, json};

pub(super) const MAX_PAYLOAD: usize = 64 << 20;
pub(super) const MAX_MESSAGE: usize = MAX_PAYLOAD + 512;
pub(super) const MAX_CONTROL: usize = 4096;

pub(super) fn uuid(value: &[u8]) -> bool {
    (1..=128).contains(&value.len()) && value.iter().all(|b| (0x21..=0x7e).contains(b))
}

pub(super) fn label(value: &str) -> bool {
    !value.bytes().any(|b| b < 0x20 || b == 0x7f)
        && (1..=256).contains(&value.trim().len())
}

pub(super) fn error(code: &str, message: &str, target: &str, request: &str) -> Value {
    let mut value = json!({"type":"error","code":code});
    if !target.is_empty() { value["target_uuid"] = json!(target); }
    if !request.is_empty() { value["request_id"] = json!(request); }
    value["message"] = json!(message);
    value
}

pub(super) fn control_value(raw: &[u8]) -> Result<String, &'static str> {
    if raw.len() > MAX_CONTROL { return Err("control frame exceeds maximum allowed size"); }
    let value: Value = serde_json::from_slice(raw).map_err(|_| "malformed control json")?;
    let object = value.as_object().ok_or("control frame must be a json object")?;
    let kind = object.get("type").and_then(Value::as_str).ok_or("control frame missing string type")?;
    if kind.len() > 64 { return Err("control type exceeds maximum allowed size"); }
    if kind != "list_servers" { return Err("unsupported control message type"); }
    let request = match object.get("request_id") {
        Some(value) => value.as_str().ok_or("request_id must be a string")?,
        None => "",
    };
    if request.len() > 128 || request.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return Err("invalid request_id");
    }
    Ok(request.to_owned())
}

pub(super) fn data(raw: &[u8]) -> Result<(&str, &str), (&'static str, String)> {
    let bad = |message: &str| ("invalid_data_frame", message.to_owned());
    if raw.len() < 4 { return Err(bad("binary frame shorter than 4-byte header")); }
    if raw[0] != 1 { return Err(("unsupported_version", format!("unsupported binary frame version 0x{:02x}", raw[0]))); }
    let (src, dst) = (raw[2] as usize, raw[3] as usize);
    if !(1..=128).contains(&src) || !(1..=128).contains(&dst) {
        return Err(bad("binary frame uuid length out of bounds"));
    }
    let end = 4 + src + dst;
    if raw.len() < end { return Err(bad("binary frame truncated before uuid fields")); }
    if raw.len() - end > MAX_PAYLOAD { return Err(bad("binary frame payload exceeds maximum allowed size")); }
    let (src, dst) = (&raw[4..4 + src], &raw[4 + src..end]);
    if !uuid(src) || !uuid(dst) { return Err(bad("binary frame contains invalid uuid bytes")); }
    // uuid validated printable ASCII, so conversion cannot fail.
    Ok((std::str::from_utf8(src).unwrap(), std::str::from_utf8(dst).unwrap()))
}
