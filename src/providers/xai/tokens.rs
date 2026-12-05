use super::*;
use serde_json::{Value, json, value::RawValue};
fn object(raw: &RawValue) -> BTreeMap<&str, &RawValue> {
    serde_json::from_str(raw.get()).unwrap_or_default()
}
fn array(raw: &RawValue) -> Vec<&RawValue> {
    serde_json::from_str(raw.get()).unwrap_or_default()
}
fn text(raw: &RawValue) -> String {
    serde_json::from_str::<String>(raw.get()).unwrap_or_else(|_| raw.get().to_owned())
}
fn push(segments: &mut Vec<String>, raw: Option<&&RawValue>) {
    if let Some(raw) = raw {
        let text = text(raw);
        let text = text.trim();
        if !text.is_empty() {
            segments.push(text.into());
        }
    }
}
fn content(segments: &mut Vec<String>, raw: &RawValue) {
    if raw.get().starts_with('"') {
        push(segments, Some(&raw));
        return;
    }
    for part in array(raw) {
        let part = object(part);
        let ty = part.get("type").map(|v| text(v)).unwrap_or_default();
        let keys: &[&str] = match ty.as_str() {
            "text" | "input_text" | "output_text" => &["text"],
            "refusal" => &["refusal"],
            "input_image" => &["image_url", "file_id"],
            "input_file" => &["file_data", "file_url", "file_id", "filename"],
            "input_audio" => &["data"],
            _ => &[],
        };
        for key in keys {
            push(segments, part.get(*key));
        }
        if ty == "input_audio" {
            if let Some(audio) = part.get("input_audio") {
                push(segments, object(audio).get("data"));
            }
        }
    }
}
pub fn count_input_tokens(body: &[u8]) -> Result<i64, ExecutionError> {
    if body.is_empty() {
        return Ok(0);
    }
    let root: BTreeMap<&str, &RawValue> =
        serde_json::from_slice(body).map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut segments = Vec::with_capacity(32);
    push(&mut segments, root.get("instructions"));
    if let Some(input) = root.get("input") {
        if input.get().starts_with('"') {
            push(&mut segments, Some(input));
        } else {
            for raw in array(input) {
                let item = object(raw);
                match item
                    .get("type")
                    .map(|v| text(v))
                    .unwrap_or_default()
                    .as_str()
                {
                    "message" => {
                        if let Some(content_value) = item.get("content") {
                            content(&mut segments, content_value);
                        }
                    }
                    "function_call" => {
                        push(&mut segments, item.get("name"));
                        push(&mut segments, item.get("arguments"));
                    }
                    "function_call_output" => push(&mut segments, item.get("output")),
                    "reasoning" => {
                        if let Some(summary) = item.get("summary") {
                            for part in array(summary) {
                                push(&mut segments, object(part).get("text"));
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
    }
    if let Some(tools) = root.get("tools") {
        for raw in array(tools) {
            let tool = object(raw);
            if tool.get("type").map(|v| text(v)).as_deref() == Some("function") {
                for key in ["name", "description", "parameters"] {
                    push(&mut segments, tool.get(key));
                }
            }
        }
    }
    if let Some(text) = root.get("text") {
        if let Some(format) = object(text).get("format") {
            let format = object(format);
            push(&mut segments, format.get("name"));
            push(&mut segments, format.get("schema"));
        }
    }
    if segments.is_empty() {
        return Ok(0);
    }
    i64::try_from(tiktoken_rs::o200k_base_singleton().count_ordinary(&segments.join("\n")))
        .map_err(|_| error(StatusCode::BAD_REQUEST, "xAI token count overflow"))
}
pub(super) fn execute(
    prepared: PreparedExecution,
    state: &PreparedState,
) -> Result<ExecutionResponse, ExecutionError> {
    let count = count_input_tokens(&prepared.translated_payload)?;
    let body = if matches!(state.response_format.as_ref(), "codex" | "openai-response") {
        Bytes::from(json!({"response":{"usage":{"input_tokens":count,"output_tokens":0,"total_tokens":count}}}).to_string())
    } else {
        crate::translate::codex::token_count_response(&state.response_format, count)?
    };
    Ok(ExecutionResponse {
        status: StatusCode::OK,
        headers: HeaderMap::new(),
        body: Body::from(body),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn structural_metadata_does_not_count() {
        let plain=br#"{"instructions":"Follow instructions","input":[{"type":"message","content":[{"type":"input_text","text":"hello"}]}]}"#;
        let structured=br#"{"model":"grok-4.6","metadata":{"ignored":"large wrapper"},"reasoning":{"effort":"high"},"instructions":"Follow instructions","input":[{"type":"message","content":[{"type":"input_text","text":"hello"}]}]}"#;
        assert_eq!(
            count_input_tokens(plain).unwrap(),
            count_input_tokens(structured).unwrap()
        );
    }
}
