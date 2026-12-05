use super::*;
use crate::translate::codex;
use serde_json::value::RawValue;
fn string(raw: &RawValue) -> String {
    serde_json::from_str::<Value>(raw.get())
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| {
            if raw.get() == "null" {
                String::new()
            } else {
                raw.get().to_owned()
            }
        })
}
fn object(raw: &RawValue) -> BTreeMap<&str, &RawValue> {
    serde_json::from_str(raw.get()).unwrap_or_default()
}
fn array(raw: &RawValue) -> Vec<&RawValue> {
    serde_json::from_str(raw.get()).unwrap_or_default()
}
fn push(segments: &mut Vec<String>, raw: Option<&&RawValue>) {
    if let Some(raw) = raw {
        let text = string(raw);
        let text = text.trim();
        if !text.is_empty() {
            segments.push(text.to_owned())
        }
    }
}
pub fn count_input_tokens(model: &str, body: &[u8]) -> Result<i64, ExecutionError> {
    if body.is_empty() {
        return Ok(0);
    }
    let root: BTreeMap<&str, &RawValue> = serde_json::from_slice(body)
        .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut segments = Vec::new();
    push(&mut segments, root.get("instructions"));
    if let Some(input) = root.get("input") {
        if input.get().starts_with('"') {
            push(&mut segments, Some(input));
        } else {
            for item in array(input) {
                let item = object(item);
                let ty = item.get("type").map(|v| string(v)).unwrap_or_default();
                let ty =
                    if ty.is_empty() && item.contains_key("role") && item.contains_key("content") {
                        "message"
                    } else {
                        &ty
                    };
                match ty {
                    "message" => {
                        if let Some(content) = item.get("content") {
                            if content.get().starts_with('"') {
                                push(&mut segments, Some(content))
                            } else {
                                for part in array(content) {
                                    push(&mut segments, object(part).get("text"));
                                }
                            }
                        }
                    }
                    "function_call" => {
                        push(&mut segments, item.get("name"));
                        push(&mut segments, item.get("arguments"));
                    }
                    "function_call_output" => push(&mut segments, item.get("output")),
                    _ => push(&mut segments, item.get("text")),
                }
            }
        }
    }
    if let Some(tools) = root.get("tools") {
        for tool in array(tools) {
            let tool = object(tool);
            for field in ["name", "description", "parameters"] {
                push(&mut segments, tool.get(field));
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
    let text = segments.join("\n");
    let model = model.trim().to_ascii_lowercase();
    let encoder = if model.starts_with("gpt-5")
        || model.starts_with("gpt-4.1")
        || model.starts_with("gpt-4o")
    {
        tiktoken_rs::o200k_base_singleton()
    } else {
        tiktoken_rs::cl100k_base_singleton()
    };
    i64::try_from(encoder.count_ordinary(&text))
        .map_err(|_| request_error(StatusCode::BAD_REQUEST, "token count overflow"))
}
pub(super) fn execute(prepared: PreparedExecution) -> Result<ExecutionResponse, ExecutionError> {
    let count = count_input_tokens(&prepared.upstream_model, &prepared.translated_payload)?;
    let format = prepared
        .metadata
        .get("codex.response_format")
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
        .unwrap_or(&prepared.source_format);
    let body = codex::token_count_response(format, count)?;
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    Ok(ExecutionResponse {
        status: StatusCode::OK,
        headers,
        body: Body::from(body),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}
