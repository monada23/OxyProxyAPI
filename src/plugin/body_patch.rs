use super::{PluginError, RpcEnvelope, RpcError};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde::Deserialize;

#[derive(Deserialize)]
struct Edit {
    start: usize,
    end: usize,
    #[serde(default)]
    replacement: String,
    #[serde(default)]
    replacement_bytes: Option<String>,
}

pub fn apply_body_patch(body: Bytes, response: &[u8]) -> Result<Bytes, PluginError> {
    let envelope: RpcEnvelope = serde_json::from_slice(response)?;
    if !envelope.ok {
        return Err(envelope
            .error
            .unwrap_or_else(|| RpcError {
                code: "plugin_error".into(),
                message: "plugin returned an error".into(),
                ..RpcError::default()
            })
            .into());
    }
    #[derive(Deserialize)]
    struct Response {
        #[serde(default)]
        edits: Vec<Edit>,
    }
    let mut response: Response =
        serde_json::from_value(envelope.result.unwrap_or_else(|| serde_json::json!({})))?;
    if response.edits.is_empty() {
        return Ok(body);
    }
    response.edits.sort_by_key(|edit| (edit.start, edit.end));
    let mut edits = Vec::with_capacity(response.edits.len());
    let mut previous_end = 0;
    let mut length = body.len();
    let mut changed = false;
    for edit in response.edits {
        if edit.start > edit.end || edit.end > body.len() || edit.start < previous_end {
            return Err(PluginError::Call("invalid or overlapping body edit".into()));
        }
        let replacement = match edit.replacement_bytes {
            Some(bytes) if !bytes.is_empty() => STANDARD
                .decode(bytes)
                .map_err(|error| PluginError::Call(error.to_string()))?,
            _ => edit.replacement.into_bytes(),
        };
        changed |= body[edit.start..edit.end] != replacement;
        length = length
            .checked_sub(edit.end - edit.start)
            .and_then(|length| length.checked_add(replacement.len()))
            .ok_or_else(|| PluginError::Call("body patch size overflow".into()))?;
        previous_end = edit.end;
        edits.push((edit.start, edit.end, replacement));
    }
    if !changed {
        return Ok(body);
    }
    let mut output = Vec::with_capacity(length);
    previous_end = 0;
    for (start, end, replacement) in edits {
        output.extend_from_slice(&body[previous_end..start]);
        output.extend_from_slice(&replacement);
        previous_end = end;
    }
    output.extend_from_slice(&body[previous_end..]);
    serde_json::from_slice::<serde_json::Value>(&output)?;
    Ok(output.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ranges_are_atomic_and_bytes_override_text() {
        let input = Bytes::from_static(br#"{"x":1}"#);
        let output = apply_body_patch(input.clone(), br#"{"ok":true,"result":{"edits":[{"start":5,"end":6,"replacement":"2","replacement_bytes":"Mw=="}]}}"#).unwrap();
        assert_eq!(output, br#"{"x":3}"#.as_slice());
        assert!(apply_body_patch(input, br#"{"ok":true,"result":{"edits":[{"start":5,"end":6,"replacement":"2"},{"start":4,"end":6}]}}"#).is_err());
    }
}
