//! Exact Claude-source input estimate used only for translated message_start usage.
use super::*;
use serde_json::value::RawValue;
type Object<'a> = BTreeMap<&'a str, &'a RawValue>;
fn text(value: &RawValue) -> String {
    serde_json::from_str::<Value>(value.get())
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default()
}
fn append(segments: &mut Vec<String>, value: Option<&&RawValue>, json_value: bool) {
    if let Some(value) = value {
        let value = if json_value && !value.get().starts_with('"') {
            compact(value.get())
        } else {
            text(value)
        };
        if !value.trim().is_empty() {
            segments.push(value.trim().into());
        }
    }
}
fn compact(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut string = false;
    let mut escape = false;
    for c in raw.chars() {
        if string {
            out.push(c);
            if escape {
                escape = false;
            } else if c == '\\' {
                escape = true;
            } else if c == '"' {
                string = false;
            }
        } else if c == '"' {
            string = true;
            out.push(c);
        } else if !c.is_ascii_whitespace() {
            out.push(c);
        }
    }
    out
}
fn content(raw: &RawValue, segments: &mut Vec<String>) {
    match raw.get().as_bytes().first() {
        Some(b'"') => append(segments, Some(&raw), false),
        Some(b'[') => {
            if let Ok(values) = serde_json::from_str::<Vec<&RawValue>>(raw.get()) {
                for value in values {
                    content(value, segments);
                }
            }
        }
        Some(b'{') => {
            let value: Object<'_> = serde_json::from_str(raw.get()).unwrap_or_default();
            let kind = value.get("type").map(|v| text(v)).unwrap_or_default();
            match kind.as_str() {
                "text" => append(segments, value.get("text"), false),
                "thinking" => append(segments, value.get("thinking"), false),
                "document" => {
                    let source: Object<'_> = value
                        .get("source")
                        .and_then(|v| serde_json::from_str(v.get()).ok())
                        .unwrap_or_default();
                    if source.get("type").is_some_and(|v| text(v) == "text") {
                        for key in ["title", "context"] {
                            append(segments, value.get(key), false);
                        }
                        for key in ["data", "content"] {
                            append(segments, source.get(key), false);
                        }
                    }
                }
                "tool_use" | "server_tool_use" | "mcp_tool_use" => {
                    for key in ["id", "name"] {
                        append(segments, value.get(key), false);
                    }
                    append(segments, value.get("input"), true);
                }
                "tool_result"
                | "mcp_tool_result"
                | "web_search_tool_result"
                | "web_fetch_tool_result"
                | "code_execution_tool_result"
                | "bash_code_execution_tool_result"
                | "text_editor_code_execution_tool_result" => {
                    for key in ["tool_use_id", "tool_call_id"] {
                        append(segments, value.get(key), false);
                    }
                    if let Some(raw) = value.get("content") {
                        content(raw, segments);
                    }
                }
                "web_search_result" | "search_result" => {
                    for key in ["source", "title", "url", "page_age"] {
                        append(segments, value.get(key), false);
                    }
                    if let Some(raw) = value.get("content") {
                        content(raw, segments);
                    }
                }
                "web_fetch_result" => {
                    for key in ["url", "retrieved_at"] {
                        append(segments, value.get(key), false);
                    }
                    if let Some(raw) = value.get("content") {
                        content(raw, segments);
                    }
                }
                "code_execution_result"
                | "bash_code_execution_result"
                | "text_editor_code_execution_result" => {
                    for key in ["stdout", "stderr", "return_code"] {
                        if let Some(raw) = value.get(key) {
                            let string = if raw.get().starts_with('"') {
                                text(raw)
                            } else {
                                raw.get().into()
                            };
                            if !string.trim().is_empty() {
                                segments.push(string.trim().into());
                            }
                        }
                    }
                    for key in ["content", "output"] {
                        if let Some(raw) = value.get(key) {
                            content(raw, segments);
                        }
                    }
                }
                "tool_reference" => append(segments, value.get("tool_name"), false),
                "image" | "input_audio" | "audio" | "video" | "redacted_thinking" => {}
                "" => append(segments, Some(&raw), true),
                _ => append(segments, value.get("text"), false),
            }
        }
        _ => {}
    }
}
pub(crate) fn count_claude_input(payload: &[u8]) -> Result<i64, ExecutionError> {
    if payload.trim_ascii().is_empty() {
        return Ok(0);
    }
    let root: Object<'_> = serde_json::from_slice(payload)
        .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut segments = vec![];
    if let Some(system) = root.get("system") {
        if system.get().starts_with('[') {
            let parts: Vec<&RawValue> = serde_json::from_str(system.get()).unwrap_or_default();
            for part in parts {
                if part.get().starts_with('"') {
                    append(&mut segments, Some(&part), false);
                } else {
                    content(part, &mut segments);
                }
            }
        } else {
            append(&mut segments, Some(system), false);
        }
    }
    if let Some(messages) = root.get("messages") {
        for message in serde_json::from_str::<Vec<Object<'_>>>(messages.get()).unwrap_or_default() {
            append(&mut segments, message.get("role"), false);
            if let Some(value) = message.get("content") {
                content(value, &mut segments);
            }
        }
    }
    if let Some(tools) = root.get("tools") {
        for tool in serde_json::from_str::<Vec<Object<'_>>>(tools.get()).unwrap_or_default() {
            for key in ["type", "name", "description"] {
                append(&mut segments, tool.get(key), false);
            }
            append(&mut segments, tool.get("input_schema"), true);
        }
    }
    if let Some(choice) = root.get("tool_choice") {
        if choice.get().starts_with('"') {
            append(&mut segments, Some(choice), false);
        } else if let Ok(choice) = serde_json::from_str::<Object<'_>>(choice.get()) {
            for key in ["type", "name"] {
                append(&mut segments, choice.get(key), false);
            }
        }
    }
    if let Some(config) = root.get("output_config") {
        if let Ok(config) = serde_json::from_str::<Object<'_>>(config.get()) {
            if let Some(format) = config.get("format") {
                if let Ok(format) = serde_json::from_str::<Object<'_>>(format.get()) {
                    append(&mut segments, format.get("type"), false);
                    append(&mut segments, format.get("schema"), true);
                }
            }
        }
    }
    if segments.is_empty() {
        return Ok(0);
    }
    i64::try_from(tiktoken_rs::o200k_base_singleton().count_ordinary(&segments.join("\n")))
        .map_err(|_| error(StatusCode::BAD_REQUEST, "token count overflow"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn text_roles_and_raw_schema_are_counted_but_media_is_not() {
        let source=br#"{"messages":[{"role":"user","content":[{"type":"text","text":"hello"},{"type":"input_audio","data":"not-text"}]}]}"#;
        assert_eq!(count_claude_input(source).unwrap(), 3);
        assert_eq!(
            count_claude_input(br#"{"messages":[{"role":"user","content":"hello"}]}"#).unwrap(),
            3
        );
    }
}
