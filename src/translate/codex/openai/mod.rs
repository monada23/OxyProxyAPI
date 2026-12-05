use super::util::*;
use crate::core::ExecutionError;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
pub fn request(
    model: &str,
    source: &Value,
    _raw: &[u8],
    stream: bool,
) -> Result<Value, ExecutionError> {
    let tools = arr(field(source, "tools"));
    let messages = arr(field(source, "messages"));
    let names = tools
        .iter()
        .map(|t| {
            s(field(
                if s(field(t, "type")) == "function" {
                    field(t, "function")
                } else {
                    t
                },
                "name",
            ))
            .to_owned()
        })
        .chain(
            messages
                .iter()
                .flat_map(|m| arr(field(m, "tool_calls")))
                .map(|t| {
                    s(field(
                        if s(field(t, "type")) == "custom" {
                            field(t, "custom")
                        } else {
                            field(t, "function")
                        },
                        "name",
                    ))
                    .to_owned()
                }),
        );
    let names = short_names(names);
    let short = |name: &str| names.get(name).cloned().unwrap_or_else(|| short_name(name));
    let function_names: HashSet<&str> = tools
        .iter()
        .filter(|t| s(field(t, "type")) == "function")
        .map(|t| s(field(field(t, "function"), "name")))
        .collect();
    let custom_names: HashSet<&str> = tools
        .iter()
        .filter(|t| s(field(t, "type")) == "custom")
        .map(|t| s(field(custom_definition(t), "name")))
        .filter(|n| !function_names.contains(n))
        .collect();
    let mut out = json!({"instructions":"","stream":stream,"model":model,"reasoning":{"effort":source.get("reasoning_effort").and_then(Value::as_str).map(str::trim).filter(|s|!s.is_empty()).unwrap_or("medium")},"parallel_tool_calls":source.get("parallel_tool_calls")!=Some(&Value::Bool(false)),"include":["reasoning.encrypted_content"],"store":false});
    for key in ["max_completion_tokens", "max_tokens", "max_output_tokens"] {
        if let Some(v) = source.get(key).filter(|v| v.is_number()) {
            out["max_output_tokens"] = v.clone();
            break;
        }
    }
    if let Some(t) = tier(field(source, "service_tier")) {
        out["service_tier"] = json!(t)
    }
    let mut input = Vec::new();
    let mut pending: Vec<(String, String, bool, bool)> = Vec::new();
    let mut ambiguous = HashSet::new();
    for (mi, m) in messages.iter().enumerate() {
        let role = s(field(m, "role"));
        if role == "tool" {
            let id = s(field(m, "tool_call_id"));
            if ambiguous.contains(id) {
                continue;
            }
            if let Some(p) = pending
                .iter_mut()
                .find(|p| !p.3 && (id.is_empty() || p.0 == id || p.1 == id))
            {
                p.3 = true;
                input.push(json!({"type":if p.2{"custom_tool_call_output"}else{"function_call_output"},"call_id":p.0,"output":tool_output(field(m,"content"))}));
            }
            continue;
        }
        pending.clear();
        ambiguous.clear();
        let mut parts = Vec::new();
        let mut dropped = false;
        if let Some(content) = m
            .get("content")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
        {
            parts.push(text(role, content));
        } else {
            for part in arr(field(m, "content")) {
                match s(field(part, "type")) {
                    "text" => parts.push(text(role, s(field(part, "text")))),
                    "image_url" if role == "user" => {
                        let mut p = json!({"type":"input_image"});
                        if let Some(url) = part.pointer("/image_url/url") {
                            p["image_url"] = url.clone();
                        }
                        parts.push(p)
                    }
                    "file" if role == "user" => {
                        let file = field(part, "file");
                        if let Some(id) = file.get("file_id").filter(|v| !s(v).is_empty()) {
                            parts.push(json!({"type":"input_file","file_id":id}));
                        } else if let Some(data) =
                            file.get("file_data").filter(|v| !s(v).is_empty())
                        {
                            let mut p = json!({"type":"input_file","file_data":data});
                            copy(file, &mut p, "filename", "filename");
                            parts.push(p)
                        } else {
                            dropped = true
                        }
                    }
                    "input_audio" if role == "user" => {
                        if !s(field(field(part, "input_audio"), "data")).is_empty() {
                            parts.push(part.clone())
                        } else {
                            dropped = true
                        }
                    }
                    _ => {}
                }
            }
        }
        if role == "user"
            && dropped
            && !parts
                .iter()
                .any(|v| s(field(v, "type")) != "input_text" || !s(field(v, "text")).is_empty())
        {
            return Err(error(
                "unsupported content: user turn contains no supported content",
            ));
        }
        if role != "assistant" || !parts.is_empty() {
            input.push(message(
                if role == "system" { "developer" } else { role },
                parts,
            ));
        }
        if role != "assistant" {
            continue;
        }
        let calls = arr(field(m, "tool_calls"));
        let mut counts = HashMap::new();
        let mut used: HashSet<String> = calls
            .iter()
            .filter_map(|t| t.get("id").and_then(Value::as_str))
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .collect();
        for call in calls {
            let id = s(field(call, "id"));
            if !id.is_empty() {
                *counts.entry(id).or_insert(0) += 1
            }
        }
        for (id, n) in counts {
            if n > 1 {
                ambiguous.insert(id.to_owned());
            }
        }
        for (ci, call) in calls.iter().enumerate() {
            let ty = s(field(call, "type"));
            if !matches!(ty, "function" | "custom") {
                continue;
            }
            let definition = field(call, if ty == "custom" { "custom" } else { "function" });
            let name = s(field(definition, "name"));
            let custom = ty == "custom" || custom_names.contains(name);
            let source_id = s(field(call, "id"));
            if ambiguous.contains(source_id) {
                continue;
            }
            let mut id = if source_id.is_empty() {
                format!("call_missing_{mi}_{ci}")
            } else {
                source_id.to_owned()
            };
            if source_id.is_empty() {
                let base = id.clone();
                let mut n = 0;
                while used.contains(&id) {
                    n += 1;
                    id = format!("{base}_{n}")
                }
            }
            let shortened = call_id(&id);
            if shortened != id {
                let mut candidate = shortened;
                let mut n = 0;
                while used.contains(&candidate) {
                    n += 1;
                    candidate = call_id(&format!("{id}_{n}"))
                }
                id = candidate
            }
            used.insert(id.clone());
            pending.push((id.clone(), source_id.to_owned(), custom, false));
            let mut call_input = s(field(
                definition,
                if ty == "custom" { "input" } else { "arguments" },
            ))
            .to_owned();
            if custom && ty == "function" && name == "apply_patch" {
                if let Ok(v) = serde_json::from_str::<Value>(&call_input) {
                    if let Some(s) = v.get("input").and_then(Value::as_str) {
                        call_input = s.to_owned();
                    }
                }
            }
            let mut item = json!({"type":if custom{"custom_tool_call"}else{"function_call"},"call_id":id,"name":short(name)});
            item[if custom { "input" } else { "arguments" }] = json!(call_input);
            input.push(item);
        }
    }
    out["input"] = Value::Array(input);
    if let Some(rf) = source.get("response_format") {
        out["text"] = json!({});
        match s(field(rf, "type")) {
            "text" => out["text"]["format"] = json!({"type":"text"}),
            "json_schema" => {
                if let Some(schema) = rf.get("json_schema") {
                    let mut format = json!({"type":"json_schema"});
                    for key in ["name", "strict", "schema"] {
                        copy(schema, &mut format, key, key)
                    }
                    out["text"]["format"] = format
                }
            }
            _ => {}
        }
    }
    if let Some(v) = source.pointer("/text/verbosity") {
        if out.get("text").is_none() {
            out["text"] = json!({})
        }
        out["text"]["verbosity"] = v.clone()
    }
    if !tools.is_empty() {
        let mut converted = Vec::new();
        for tool in tools {
            let ty = s(field(tool, "type"));
            if ty == "function" {
                let definition = field(tool, "function");
                let mut t = json!({"type":"function"});
                if let Some(name) = definition.get("name") {
                    t["name"] = json!(short(s(name)))
                }
                for key in ["description", "parameters"] {
                    copy(definition, &mut t, key, key)
                }
                t["strict"] = definition.get("strict").cloned().unwrap_or(json!(false));
                converted.push(t)
            } else if ty == "custom" {
                let mut t = custom_definition(tool).clone();
                t["type"] = json!("custom");
                t["name"] = json!(short(s(field(&t, "name"))));
                if s(t.pointer("/format/type").unwrap_or(&Value::Null)) == "grammar" {
                    if let Some(grammar) = t.pointer("/format/grammar").cloned() {
                        t["format"] = grammar;
                        t["format"]["type"] = json!("grammar")
                    }
                }
                converted.push(t)
            } else if !ty.is_empty() && tool.is_object() {
                converted.push(tool.clone())
            }
        }
        out["tools"] = Value::Array(converted)
    }
    if let Some(choice) = source.get("tool_choice") {
        if choice.is_string() {
            out["tool_choice"] = choice.clone()
        } else {
            let mut ty = s(field(choice, "type"));
            if matches!(ty, "function" | "custom") {
                let name = s(field(
                    if ty == "function" {
                        field(choice, "function")
                    } else {
                        custom_definition(choice)
                    },
                    "name",
                ));
                if custom_names.contains(name) {
                    ty = "custom"
                }
                let mut converted = json!({"type":ty});
                if !name.is_empty() {
                    converted["name"] = json!(short(name))
                }
                out["tool_choice"] = converted
            } else if !ty.is_empty() {
                out["tool_choice"] = choice.clone()
            }
        }
    }
    // Chat reasoning_effort explicitly opts into the shared summary intent.
    if source
        .get("reasoning_effort")
        .and_then(Value::as_str)
        .is_some_and(|v| !v.trim().is_empty())
    {
        out["reasoning"]["summary"] = json!("auto")
    }
    Ok(out)
}
fn custom_definition(tool: &Value) -> &Value {
    tool.get("custom").unwrap_or(tool)
}
pub(super) fn tool_output(content: &Value) -> Value {
    if let Some(value) = content.as_str() {
        if let Ok(v) = serde_json::from_str::<Value>(value) {
            if arr(&v)
                .iter()
                .any(|v| matches!(s(field(v, "type")), "image_url" | "input_image"))
            {
                return tool_output(&v);
            }
        }
        return json!(value);
    }
    if content.is_array() {
        return Value::Array(
            arr(content)
                .iter()
                .map(|v| match s(field(v, "type")) {
                    "text" | "input_text" | "output_text" => text("user", s(field(v, "text"))),
                    "image_url" => {
                        let mut p = json!({"type":"input_image"});
                        if let Some(url) = v.pointer("/image_url/url") {
                            p["image_url"] = url.clone()
                        }
                        p
                    }
                    _ => v.clone(),
                })
                .collect(),
        );
    }
    json!(if content.is_null() {
        String::new()
    } else {
        encoded(content)
    })
}
