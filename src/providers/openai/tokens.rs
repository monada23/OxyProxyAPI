use super::failure;
use crate::core::ExecutionError;
use http::StatusCode;
use serde_json::{Value, value::RawValue};
use std::collections::BTreeMap;

type Object<'a> = BTreeMap<&'a str, &'a RawValue>;
fn object(raw: &RawValue) -> Object<'_> {
    serde_json::from_str(raw.get()).unwrap_or_default()
}
fn list(raw: &RawValue) -> Vec<&RawValue> {
    serde_json::from_str(raw.get()).unwrap_or_default()
}
fn string(raw: &RawValue) -> String {
    serde_json::from_str::<Value>(raw.get())
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_else(|| {
            if raw.get() == "null" {
                String::new()
            } else {
                raw.get().into()
            }
        })
}
fn push(out: &mut Vec<String>, raw: Option<&&RawValue>, verbatim: bool) {
    if let Some(raw) = raw {
        let s = if verbatim {
            raw.get().to_owned()
        } else {
            string(raw)
        };
        if !s.trim().is_empty() {
            out.push(s.trim().into());
        }
    }
}
fn content(raw: &RawValue, out: &mut Vec<String>) {
    if raw.get().starts_with('"') {
        push(out, Some(&raw), false);
        return;
    }
    if raw.get().starts_with('[') {
        for part in list(raw) {
            let p = object(part);
            let ty = p.get("type").map(|r| string(r)).unwrap_or_default();
            match ty.as_str() {
                "text" | "input_text" | "output_text" => push(out, p.get("text"), false),
                "image_url" => {
                    if let Some(image) = p.get("image_url") {
                        push(out, object(image).get("url"), false);
                    }
                }
                "input_audio" | "output_audio" | "audio" => push(out, p.get("id"), false),
                "tool_result" => {
                    push(out, p.get("name"), false);
                    if let Some(c) = p.get("content") {
                        content(c, out);
                    }
                }
                _ => {
                    if part.get().starts_with('[') {
                        content(part, out);
                    } else {
                        push(out, Some(&part), part.get().starts_with('{'));
                    }
                }
            }
        }
    } else if raw.get().starts_with('{') {
        push(out, Some(&raw), true);
    }
}
fn function(raw: &RawValue, out: &mut Vec<String>, description: bool, parameters: bool) {
    let f = object(raw);
    push(out, f.get("name"), false);
    if description {
        push(out, f.get("description"), false);
    }
    push(out, f.get("arguments"), false);
    if parameters {
        push(out, f.get("parameters"), true);
    }
}
pub fn count_chat_tokens(model: &str, payload: &[u8]) -> Result<i64, ExecutionError> {
    if payload.is_empty() {
        return Ok(0);
    }
    let root: Object<'_> = serde_json::from_slice(payload)
        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut out = Vec::new();
    if let Some(messages) = root.get("messages") {
        for raw in list(messages) {
            let m = object(raw);
            push(&mut out, m.get("role"), false);
            push(&mut out, m.get("name"), false);
            if let Some(c) = m.get("content") {
                content(c, &mut out);
            }
            if let Some(calls) = m.get("tool_calls") {
                for raw in list(calls) {
                    let c = object(raw);
                    push(&mut out, c.get("id"), false);
                    push(&mut out, c.get("type"), false);
                    if let Some(f) = c.get("function") {
                        function(f, &mut out, true, true);
                    }
                }
            }
            if let Some(f) = m.get("function_call") {
                function(f, &mut out, false, false);
            }
        }
    }
    if let Some(tools) = root.get("tools") {
        let single;
        let tools = if tools.get().starts_with('[') {
            list(tools)
        } else {
            single = vec![*tools];
            single
        };
        for raw in tools {
            let t = object(raw);
            for k in ["type", "name", "description"] {
                push(&mut out, t.get(k), false);
            }
            if let Some(f) = t.get("function") {
                let f = object(f);
                for k in ["name", "description"] {
                    push(&mut out, f.get(k), false);
                }
                push(&mut out, f.get("parameters"), true);
            }
        }
    }
    if let Some(functions) = root.get("functions") {
        for f in list(functions) {
            let f = object(f);
            for k in ["name", "description"] {
                push(&mut out, f.get(k), false);
            }
            push(&mut out, f.get("parameters"), true);
        }
    }
    push(
        &mut out,
        root.get("tool_choice"),
        root.get("tool_choice")
            .is_some_and(|v| !v.get().starts_with('"')),
    );
    if let Some(format) = root.get("response_format") {
        let f = object(format);
        for k in ["type", "name"] {
            push(&mut out, f.get(k), false);
        }
        for k in ["json_schema", "schema"] {
            push(&mut out, f.get(k), true);
        }
    }
    for k in ["input", "prompt"] {
        push(&mut out, root.get(k), false);
    }
    if out.is_empty() {
        return Ok(0);
    }
    let joined = out.join("\n");
    let model = model.trim().to_lowercase();
    let encoder = if model.is_empty()
        || model.starts_with("gpt-4")
            && !model.starts_with("gpt-4o")
            && !model.starts_with("gpt-4.1")
        || model.starts_with("gpt-3")
    {
        tiktoken_rs::cl100k_base_singleton()
    } else {
        tiktoken_rs::o200k_base_singleton()
    };
    i64::try_from(encoder.count_ordinary(joined.trim()))
        .map_err(|_| failure(StatusCode::BAD_REQUEST, "token count overflow"))
}
