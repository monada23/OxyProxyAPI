use super::{gemini::budget_level, util::*};
use crate::core::ExecutionError;
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
pub fn request(
    model: &str,
    source: &Value,
    raw: &[u8],
    stream: bool,
) -> Result<Value, ExecutionError> {
    request_with_compat(model, source, raw, stream, false)
}

pub fn request_with_compat(
    model: &str,
    source: &Value,
    raw: &[u8],
    stream: bool,
    is_compat: bool,
) -> Result<Value, ExecutionError> {
    request_with_options(model, source, raw, stream, is_compat, false)
}

pub fn request_with_options(
    model: &str,
    source: &Value,
    raw: &[u8],
    _stream: bool,
    is_compat: bool,
    visible_commentary: bool,
) -> Result<Value, ExecutionError> {
    let raw = std::str::from_utf8(raw).map_err(|e| error(e.to_string()))?;
    let mut out = json!({"model":model,"instructions":"","input":[],"parallel_tool_calls":source.pointer("/tool_choice/disable_parallel_tool_use")!=Some(&Value::Bool(true)),"reasoning":{"effort":"medium"},"stream":true,"store":false,"include":["reasoning.encrypted_content"]});
    for key in ["max_tokens", "max_output_tokens"] {
        if let Some(v) = source.get(key).filter(|v| v.is_number()) {
            out["max_output_tokens"] = v.clone();
            break;
        }
    }
    let tools = arr(field(source, "tools"));
    let names = short_names(tools.iter().map(|t| s(field(t, "name")).to_owned()));
    let short = |name: &str| names.get(name).cloned().unwrap_or_else(|| short_name(name));
    let mut input = Vec::new();
    let systems = field(source, "system");
    let system: Vec<Value> = if let Some(v) = systems.as_str() {
        vec![text("user", v)]
    } else {
        arr(systems)
            .iter()
            .filter(|v| s(field(v, "type")) == "text")
            .filter_map(|v| {
                v.get("text")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty() && !s.starts_with("x-anthropic-billing-header:"))
                    .map(|v| text("user", v))
            })
            .collect()
    };
    if !system.is_empty() {
        input.push(message("developer", system))
    }
    let known: HashMap<&str, &Value> = tools.iter().map(|t| (s(field(t, "name")), t)).collect();
    let mut emitted: HashSet<String> = tools
        .iter()
        .filter(|t| field(t, "defer_loading") != &Value::Bool(true))
        .map(|t| s(field(t, "name")).to_owned())
        .collect();
    let mut pending_ids: Vec<String> = Vec::new();
    let mut last_assistant: Option<usize> = None;
    for (mi, m) in arr(field(source, "messages")).iter().enumerate() {
        let role = s(field(m, "role"));
        if role != "assistant" {
            if let Some(i) = last_assistant.take() {
                input[i]["phase"] = json!("final_answer")
            }
        }
        if role == "system" {
            continue;
        }
        let mut parts = Vec::new();
        let single;
        if let Some(v) = m.get("content").and_then(Value::as_str) {
            single = vec![json!({"type":"text","text":v})]
        } else {
            single = arr(field(m, "content")).to_vec()
        }
        let mut ordered: Vec<(usize, &Value)> = single.iter().enumerate().collect();
        if role == "user" && !pending_ids.is_empty() {
            ordered.sort_by_key(|(_, p)| {
                if s(field(p, "type")) == "tool_result" {
                    pending_ids
                        .iter()
                        .position(|id| id == s(field(p, "tool_use_id")))
                        .unwrap_or(pending_ids.len())
                } else {
                    pending_ids.len() + 1
                }
            });
        }
        pending_ids.clear();
        let mut dropped = false;
        let mut sendable = false;
        let mut commentary_mirror = None;
        for (pi, part) in ordered {
            let ty = s(field(part, "type"));
            if !matches!(ty, "text" | "thinking") {
                commentary_mirror = None;
            }
            if !matches!(ty, "text" | "image" | "document" | "container_upload") {
                flush(&mut input, &mut parts, role, &mut last_assistant);
            }
            match ty {
                "text" => {
                    let value = s(field(part, "text"));
                    if commentary_mirror.take() == Some(value) {
                        continue;
                    }
                    sendable |= !value.is_empty();
                    parts.push(text(role, value));
                }
                "image" => {
                    if let Some(p) = image(field(part, "source")) {
                        parts.push(p);
                        sendable = true
                    } else {
                        dropped = true
                    }
                }
                "document" | "container_upload" => {
                    if let Some(p) = document(part) {
                        parts.push(p);
                        sendable = true
                    } else {
                        dropped = true
                    }
                }
                "thinking" if role == "assistant" => {
                    commentary_mirror = None;
                    let sig = s(field(part, "signature"));
                    if sig == "cli-proxy-api:codex-commentary" {
                        let mut m = message(
                            "assistant",
                            vec![text("assistant", s(field(part, "thinking")))],
                        );
                        m["phase"] = json!("commentary");
                        if let Some(i) = last_assistant.take() {
                            input[i]["phase"] = json!("commentary");
                        }
                        input.push(m);
                        if visible_commentary {
                            commentary_mirror = part.get("thinking").and_then(Value::as_str);
                        }
                    } else if let Some(signature) =
                        replay_signature(replay_target_model(model, source), sig)
                    {
                        if let Some(i) = last_assistant.take() {
                            input[i]["phase"] = json!("commentary")
                        }
                        input.push(json!({"type":"reasoning","summary":[],"content":null,"encrypted_content":signature}));
                    } else if is_compat
                        && (sig.trim().is_empty()
                            || (part.get("signature").is_some_and(Value::is_string)
                                && crate::translate::common::signature::detect(sig)
                                    == crate::translate::common::signature::Provider::Unknown))
                    {
                        if let Some(i) = last_assistant.take() {
                            input[i]["phase"] = json!("commentary")
                        }
                        input.push(json!({"type":"reasoning","summary":[],"content":null,"encrypted_content":sig}));
                    }
                }
                "tool_use" => {
                    if let Some(i) = last_assistant.take() {
                        input[i]["phase"] = json!("commentary")
                    }
                    let id = s(field(part, "id"));
                    pending_ids.push(id.to_owned());
                    let args = raw_at(
                        raw,
                        &[
                            "messages",
                            &mi.to_string(),
                            "content",
                            &pi.to_string(),
                            "input",
                        ],
                    )
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("{}");
                    input.push(json!({"type":"function_call","call_id":call_id(id),"name":short(s(field(part,"name"))),"arguments":args}));
                    sendable = true;
                }
                "tool_result" => {
                    let content = field(part, "content");
                    let result = if content.is_array() {
                        let mapped: Vec<_> = arr(content)
                            .iter()
                            .filter_map(|p| match s(field(p, "type")) {
                                "text" => Some(text("user", s(field(p, "text")))),
                                "image" => image(field(p, "source")),
                                "document" => document(p),
                                _ => None,
                            })
                            .collect();
                        if mapped.is_empty() {
                            json!(encoded(content))
                        } else {
                            Value::Array(mapped)
                        }
                    } else if let Some(p) = image(field(content, "source"))
                        .filter(|_| s(field(content, "type")) == "image")
                    {
                        json!([p])
                    } else {
                        json!(encoded(content))
                    };
                    input.push(json!({"type":"function_call_output","call_id":call_id(s(field(part,"tool_use_id"))),"output":result}));
                    sendable = true;
                }
                "tool_reference" => {
                    let name = part
                        .get("tool_name")
                        .or_else(|| part.get("name"))
                        .map(s)
                        .unwrap_or("");
                    if emitted.insert(name.to_owned()) {
                        if let Some(tool) = known.get(name) {
                            input.push(json!({"type":"additional_tools","role":"developer","tools":[function_tool(tool,&short)]}));
                            sendable = true;
                        }
                    }
                }
                _ => {}
            }
        }
        flush(&mut input, &mut parts, role, &mut last_assistant);
        if role == "user" && dropped && !sendable {
            return Err(error(
                "unsupported content: user turn contains no supported content",
            ));
        }
    }
    if let Some(i) = last_assistant {
        input[i]["phase"] = json!("final_answer")
    }
    out["input"] = Value::Array(input);
    if source.get("tools").is_some_and(Value::is_array) {
        let choice = field(source, "tool_choice");
        out["tool_choice"] = match s(field(choice, "type")) {
            "any" => json!("required"),
            "none" => json!("none"),
            "tool" => json!({"type":"function","name":short(s(field(choice,"name")))}),
            _ => json!("auto"),
        };
        let mut mapped = Vec::new();
        let mut web = false;
        for tool in tools {
            let ty = s(field(tool, "type"));
            if ty.starts_with("web_search") {
                let mut t = json!({"type":"web_search"});
                if let Some(domains) = tool.get("allowed_domains") {
                    t["filters"] = json!({"allowed_domains":domains});
                }
                if let Some(location) = tool.get("user_location") {
                    t["user_location"] = location.clone();
                }
                mapped.push(t);
                web = true;
            } else if field(tool, "defer_loading") != &Value::Bool(true)
                || s(field(choice, "name")) == s(field(tool, "name"))
            {
                mapped.push(function_tool(tool, &short));
            }
        }
        out["tools"] = Value::Array(mapped);
        if web {
            out["include"] = json!([
                "reasoning.encrypted_content",
                "web_search_call.action.sources"
            ]);
        }
    }
    let thinking = field(source, "thinking");
    let effort = source
        .pointer("/output_config/effort")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let level = match s(field(thinking, "type")) {
        "enabled" => thinking
            .get("budget_tokens")
            .and_then(Value::as_i64)
            .map(budget_level)
            .unwrap_or("medium"),
        "disabled" => "none",
        "adaptive" | "auto" => {
            if effort.is_empty() {
                "xhigh"
            } else {
                &effort
            }
        }
        _ => {
            if effort.is_empty() {
                "medium"
            } else {
                &effort
            }
        }
    };
    out["reasoning"]["effort"] = json!(level);
    if let Some(t) = tier(field(source, "service_tier")).filter(|v| *v != "ultrafast") {
        out["service_tier"] = json!(t)
    }
    if s(field(source, "speed")) == "fast" {
        out["service_tier"] = json!("priority")
    }
    if let Some(format) = source
        .pointer("/output_config/format")
        .filter(|f| s(field(f, "type")) == "json_schema" && field(f, "schema").is_object())
    {
        let schema = field(format, "schema");
        out["text"] = json!({"format":{"type":"json_schema","name":format.get("name").and_then(Value::as_str).filter(|s|!s.is_empty()).unwrap_or("cli_proxy_structured_output"),"strict":field(format,"strict")!=&Value::Bool(false)&&!misses_required(schema),"schema":schema}});
    }
    Ok(out)
}
fn flush(input: &mut Vec<Value>, parts: &mut Vec<Value>, role: &str, last: &mut Option<usize>) {
    if parts.is_empty() {
        return;
    }
    if role == "assistant" {
        if let Some(i) = last.take() {
            input[i]["phase"] = json!("commentary")
        }
        *last = Some(input.len());
    }
    input.push(message(role, std::mem::take(parts)));
}
fn function_tool(tool: &Value, short: &impl Fn(&str) -> String) -> Value {
    let mut t = tool.clone();
    if let Some(map) = t.as_object_mut() {
        for key in [
            "cache_control",
            "defer_loading",
            "input_examples",
            "allowed_callers",
            "input_schema",
        ] {
            map.remove(key);
        }
    }
    t["type"] = json!("function");
    t["name"] = json!(short(s(field(tool, "name"))));
    t["parameters"] = tool
        .get("input_schema")
        .cloned()
        .unwrap_or(json!({"type":"object","properties":{}}));
    t["strict"] = json!(false);
    t
}
pub(super) fn image(source: &Value) -> Option<Value> {
    match s(field(source, "type")) {
        "base64" => {
            let data = s(field(source, "data"));
            let mime = s(field(source, "media_type"));
            if data.is_empty() || mime.is_empty() {
                None
            } else {
                Some(json!({"type":"input_image","image_url":format!("data:{mime};base64,{data}")}))
            }
        }
        "url" => source
            .get("url")
            .filter(|v| !s(v).is_empty())
            .map(|url| json!({"type":"input_image","image_url":url})),
        _ => None,
    }
}
fn document(part: &Value) -> Option<Value> {
    if s(field(part, "type")) == "container_upload" {
        return part
            .get("file_id")
            .map(|id| json!({"type":"input_file","file_id":id}));
    }
    let source = field(part, "source");
    match s(field(source, "type")) {
        "text" => Some(text("user", s(field(source, "data")))),
        "base64" => {
            let mime = s(field(source, "media_type"));
            let data = s(field(source, "data"));
            if data.is_empty() {
                None
            } else {
                Some(
                    json!({"type":"input_file","filename":part.get("title").and_then(Value::as_str).unwrap_or("document.pdf"),"file_data":format!("data:{mime};base64,{data}")}),
                )
            }
        }
        "url" => Some(json!({"type":"input_file","file_url":field(source,"url")})),
        "file" => Some(json!({"type":"input_file","file_id":field(source,"file_id")})),
        _ => None,
    }
}
fn misses_required(v: &Value) -> bool {
    match v {
        Value::Object(map) => {
            if let Some(properties) = map.get("properties").and_then(Value::as_object) {
                let required = arr(map.get("required").unwrap_or(&Value::Null));
                if properties
                    .keys()
                    .any(|key| !required.iter().any(|v| s(v) == key))
                {
                    return true;
                }
            }
            map.values().any(misses_required)
        }
        Value::Array(a) => a.iter().any(misses_required),
        _ => false,
    }
}
