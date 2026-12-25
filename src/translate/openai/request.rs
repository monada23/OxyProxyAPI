use super::{array, copy, error, first, kind, text};
use crate::core::ExecutionError;
use crate::translate::common::thinking;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
fn value_text(v: &Value) -> String {
    if let Some(s) = v.as_str() {
        s.to_owned()
    } else if v.is_null() {
        String::new()
    } else {
        v.to_string()
    }
}
pub(crate) fn valid_gpt_signature(raw: &str) -> bool {
    use base64::engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD};
    let raw = raw.trim();
    if !raw.starts_with("gAAAA") || raw.len() > 32 * 1024 * 1024 {
        return false;
    }
    let (native, suffix) = raw
        .split_once('.')
        .map_or((raw, None), |(a, b)| (a, Some(b)));
    if suffix.is_some_and(|s| {
        s.is_empty() || s.len() > 128 || !s.bytes().all(|c| c.is_ascii_alphanumeric())
    }) {
        return false;
    }
    let Ok(decoded) = URL_SAFE_NO_PAD
        .decode(native)
        .or_else(|_| URL_SAFE.decode(native))
    else {
        return false;
    };
    decoded.len() >= 73 && decoded[0] == 0x80 && (decoded.len() - 57) % 16 == 0
}
fn attribution(s: &str) -> bool {
    s.trim_start().starts_with("x-anthropic-billing-header:")
}
pub(crate) fn claude_system_reminder(content: &Value) -> Option<String> {
    let value = if let Some(value) = content.as_str() {
        if attribution(value) {
            return None;
        }
        value.to_owned()
    } else {
        array(content)
            .iter()
            .filter(|part| kind(part) == "text")
            .filter_map(|part| part["text"].as_str())
            .filter(|value| !value.is_empty() && !attribution(value))
            .collect::<Vec<_>>()
            .join("\n")
    };
    (!value.trim().is_empty()).then(|| format!("<system-reminder>\n{value}\n</system-reminder>"))
}
fn content_part(part: &Value) -> Vec<Value> {
    match kind(part) {
        "text" if !text(&part["text"]).trim().is_empty() && !attribution(text(&part["text"])) => {
            vec![json!({"type":"text","text":part["text"]})]
        }
        "image" => {
            let source = &part["source"];
            let url = match text(&source["type"]) {
                "base64" if !text(&source["data"]).is_empty() => format!(
                    "data:{};base64,{}",
                    source["media_type"]
                        .as_str()
                        .unwrap_or("application/octet-stream"),
                    text(&source["data"])
                ),
                "url" => text(&source["url"]).to_owned(),
                _ => text(&part["url"]).to_owned(),
            };
            if url.is_empty() {
                Vec::new()
            } else {
                vec![json!({"type":"image_url","image_url":{"url":url}})]
            }
        }
        "document" => {
            let source = &part["source"];
            if source["type"] == "text" {
                let mut s = String::new();
                if let Some(title) = part["title"].as_str().filter(|s| !s.is_empty()) {
                    s.push_str(title);
                    s.push_str("\n\n");
                }
                if let Some(context) = part["context"].as_str().filter(|s| !s.is_empty()) {
                    s.push_str(context);
                    s.push_str("\n\n");
                }
                s.push_str(text(&source["data"]));
                return vec![json!({"type":"text","text":s})];
            }
            if source["type"] == "content" {
                let mut out = Vec::new();
                for p in array(&source["content"]) {
                    out.extend(content_part(p));
                }
                return out;
            }
            file_part(part)
        }
        "container_upload" => file_part(part),
        _ => Vec::new(),
    }
}
fn file_part(part: &Value) -> Vec<Value> {
    let source = &part["source"];
    if source["type"] != "base64" {
        return Vec::new();
    }
    let data = text(&source["data"]).trim();
    if STANDARD.decode(data).is_err() || data.is_empty() {
        return Vec::new();
    }
    vec![
        json!({"type":"file","file":{"filename":first(part,&["filename","title"]).as_str().unwrap_or(""),"file_data":format!("data:{};base64,{data}",source["media_type"].as_str().unwrap_or("application/octet-stream"))}}),
    ]
}
fn media_kind(parts: &[Value]) -> &'static str {
    let image = parts.iter().any(|p| kind(p) == "image_url");
    let file = parts.iter().any(|p| kind(p) != "image_url");
    match (image, file) {
        (true, true) => "media",
        (false, true) => "document",
        _ => "image",
    }
}
fn tool_result(content: &Value, inline_tool_media: bool) -> (String, Vec<Value>) {
    if let Some(s) = content.as_str() {
        return (s.to_owned(), Vec::new());
    }
    let single;
    let parts = if let Some(parts) = content.as_array() {
        parts.as_slice()
    } else {
        single = [content.clone()];
        &single
    };
    let mut strings = Vec::new();
    let mut media = Vec::new();
    for part in parts {
        if let Some(s) = part.as_str() {
            strings.push(s.to_owned());
            continue;
        }
        if matches!(kind(part), "document" | "image") {
            let converted = content_part(part);
            if converted.is_empty() {
                strings.push(if kind(part) == "document" {
                    "[Unsupported document content]".into()
                } else {
                    value_text(part)
                });
            }
            for mut p in converted {
                if inline_tool_media && kind(&p) == "image_url" {
                    if let Some(description) = part["description"].as_str() {
                        p["description"] = json!(description);
                    }
                }
                if kind(&p) == "text" {
                    strings.push(text(&p["text"]).to_owned());
                } else {
                    media.push(p);
                }
            }
        } else if let Some(s) = part["text"].as_str() {
            strings.push(s.to_owned());
        } else if !part.is_null() {
            strings.push(value_text(part));
        }
    }
    let mut joined = strings.join("\n\n");
    if joined.trim().is_empty() && !media.is_empty() && !inline_tool_media {
        joined = match media_kind(&media) {
            "document" => {
                "[Tool returned document content; the documents follow in the next user message.]"
            }
            "media" => {
                "[Tool returned media content; the attachments follow in the next user message.]"
            }
            _ => "[Tool returned image content; the images follow in the next user message.]",
        }
        .into();
    } else if joined.trim().is_empty() && content.is_array() && media.is_empty() {
        joined = value_text(content);
    }
    (joined, media)
}
pub(super) fn normalize_schema(schema: &mut Value) {
    if schema == &Value::Bool(true) {
        *schema = json!({});
        return;
    }
    let Some(map) = schema.as_object_mut() else {
        return;
    };
    if map.get("type").and_then(Value::as_str) == Some("object") && !map.contains_key("properties")
    {
        map.insert("properties".into(), json!({}));
    }
    if map
        .get("pattern")
        .and_then(Value::as_str)
        .is_some_and(|s| s.contains("\\p{") || s.contains("\\P{"))
    {
        map.remove("pattern");
    }
    for key in [
        "properties",
        "patternProperties",
        "$defs",
        "definitions",
        "dependentSchemas",
    ] {
        if let Some(children) = map.get_mut(key).and_then(Value::as_object_mut) {
            if key == "patternProperties" {
                children.retain(|key, _| !key.contains("\\p{") && !key.contains("\\P{"));
            }
            for child in children.values_mut() {
                normalize_schema(child);
            }
        }
    }
    for key in [
        "items",
        "additionalItems",
        "additionalProperties",
        "contains",
        "propertyNames",
        "not",
        "if",
        "then",
        "else",
        "unevaluatedItems",
        "unevaluatedProperties",
    ] {
        if let Some(child) = map.get_mut(key) {
            if key != "additionalProperties" || !child.is_boolean() {
                normalize_schema(child);
            }
        }
    }
    for key in ["allOf", "anyOf", "oneOf", "prefixItems"] {
        if let Some(children) = map.get_mut(key).and_then(Value::as_array_mut) {
            for child in children {
                normalize_schema(child);
            }
        }
    }
}
fn align_tools(messages: &mut Vec<Value>, call_order: bool) {
    // Reorder only complete, unambiguous batches; never invent a missing tool result.
    let mut i = 0;
    while i < messages.len() {
        let ids: HashSet<String> = array(&messages[i]["tool_calls"])
            .iter()
            .map(|c| text(&c["id"]).to_owned())
            .filter(|s| !s.is_empty())
            .collect();
        if ids.is_empty() {
            i += 1;
            continue;
        }
        let end = (i + 1..messages.len())
            .find(|j| !array(&messages[*j]["tool_calls"]).is_empty())
            .unwrap_or(messages.len());
        let mut found = HashSet::new();
        let matches: Vec<usize> = (i + 1..end)
            .filter(|j| {
                messages[*j]["role"] == "tool"
                    && ids.contains(text(&messages[*j]["tool_call_id"]))
                    && found.insert(text(&messages[*j]["tool_call_id"]).to_owned())
            })
            .collect();
        if matches.len() == ids.len() {
            let mut results = Vec::with_capacity(matches.len());
            for j in matches.into_iter().rev() {
                results.push(messages.remove(j));
            }
            if call_order {
                results.sort_by_key(|result| {
                    array(&messages[i]["tool_calls"])
                        .iter()
                        .position(|call| call["id"] == result["tool_call_id"])
                });
                results.reverse();
            }
            for result in results {
                messages.insert(i + 1, result);
            }
        }
        i += 1;
    }
}
pub(super) fn claude(
    input: &Value,
    model: &str,
    stream: bool,
    preserve_thinking: bool,
    inline_tool_media: bool,
) -> Result<Value, ExecutionError> {
    let mut out = json!({"model":model,"messages":[],"stream":stream});
    copy(input, &mut out, "max_tokens", "max_tokens");
    if input.get("temperature").is_some() {
        copy(input, &mut out, "temperature", "temperature");
    } else {
        copy(input, &mut out, "top_p", "top_p");
    }
    if !array(&input["stop_sequences"]).is_empty() {
        out["stop"] = input["stop_sequences"].clone();
    }
    let explicit = text(&input["output_config"]["effort"])
        .trim()
        .to_lowercase();
    let effort = match text(&input["thinking"]["type"]) {
        "disabled" => Some("none".to_owned()),
        "adaptive" | "auto" => Some(if explicit.is_empty() {
            "xhigh".into()
        } else {
            explicit.clone()
        }),
        "enabled" => input["thinking"]["budget_tokens"]
            .as_i64()
            .and_then(thinking::budget_to_level)
            .map(str::to_owned)
            .or_else(|| {
                Some(if explicit.is_empty() {
                    "auto".into()
                } else {
                    explicit.clone()
                })
            }),
        _ => (!explicit.is_empty()).then_some(explicit),
    };
    if let Some(effort) = effort {
        out["reasoning_effort"] = json!(effort);
    }
    let reasoning_active = preserve_thinking
        && [model, text(&input["model"])]
            .into_iter()
            .find_map(|model| {
                let suffix = thinking::parse_suffix(model.trim()).value?;
                if suffix.eq_ignore_ascii_case("none") {
                    Some(false)
                } else if suffix.eq_ignore_ascii_case("auto")
                    || suffix == "-1"
                    || thinking::LEVELS
                        .iter()
                        .any(|level| suffix.eq_ignore_ascii_case(level))
                {
                    Some(true)
                } else {
                    suffix
                        .parse::<i64>()
                        .ok()
                        .filter(|budget| *budget >= 0)
                        .map(|budget| budget > 0)
                }
            })
            .unwrap_or_else(|| {
                out["reasoning_effort"].as_str().is_some_and(|effort| {
                    let effort = effort.trim();
                    !effort.is_empty()
                        && !["none", "0", "false"]
                            .iter()
                            .any(|value| effort.eq_ignore_ascii_case(value))
                })
            });
    let mut messages = Vec::new();
    let mut system = Vec::new();
    if let Some(s) = input["system"].as_str() {
        if !s.is_empty() && !attribution(s) {
            system.push(json!({"type":"text","text":s}));
        }
    } else {
        for p in array(&input["system"]) {
            system.extend(content_part(p));
        }
    }
    if !system.is_empty() {
        messages.push(json!({"role":"system","content":system}));
    }
    let mut names = HashMap::new();
    let mut reminders = Vec::new();
    let mut mid_tools = Vec::new();
    for message in array(&input["messages"]) {
        let role = text(&message["role"]);
        if role == "system" {
            if let Some(reminder) = claude_system_reminder(&message["content"]) {
                reminders.push(json!({"role":"user","content":[{"type":"text","text":reminder}]}));
            }
            for part in array(&message["content"]) {
                if kind(part) == "tool_addition" && part["tool"]["definition"].is_object() {
                    mid_tools.push(part["tool"]["definition"].clone());
                }
            }
            continue;
        }
        if let Some(s) = message["content"].as_str() {
            messages.append(&mut reminders);
            messages.push(json!({"role":role,"content":s}));
            continue;
        }
        let mut content = Vec::new();
        let mut reasoning = Vec::new();
        let mut calls = Vec::new();
        let mut results = Vec::new();
        let mut media = Vec::new();
        let mut dropped = None;
        for part in array(&message["content"]) {
            match kind(part) {
                "thinking" if role == "assistant" => {
                    if preserve_thinking || valid_gpt_signature(text(&part["signature"])) {
                        let s = first(part, &["thinking", "text"]).as_str().unwrap_or("");
                        if !s.trim().is_empty() {
                            reasoning.push(s.to_owned());
                        }
                    }
                }
                "text" | "image" | "document" | "container_upload" => {
                    let parts = content_part(part);
                    if role == "user" && parts.is_empty() && kind(part) != "text" {
                        dropped.get_or_insert(kind(part));
                    }
                    content.extend(parts);
                }
                "tool_use" if role == "assistant" => {
                    let id = text(&part["id"]);
                    names.insert(id.to_owned(), text(&part["name"]).to_owned());
                    calls.push(json!({"id":id,"type":"function","function":{"name":text(&part["name"]),"arguments":part.get("input").map_or_else(||"{}".into(),Value::to_string)}}));
                }
                "tool_result" => {
                    let (s, mut attachments) = tool_result(&part["content"], inline_tool_media);
                    let id = text(&part["tool_use_id"]);
                    let content = if inline_tool_media && !attachments.is_empty() {
                        if !s.is_empty() {
                            attachments.insert(0, json!({"type":"text","text":s}));
                        }
                        json!(attachments)
                    } else {
                        media.append(&mut attachments);
                        json!(s)
                    };
                    let mut result = json!({"role":"tool","tool_call_id":id,"content":content});
                    if let Some(name) = names.get(id).filter(|s| !s.is_empty()) {
                        result["name"] = json!(name);
                    }
                    results.push(result);
                }
                _ => {}
            }
        }
        if role == "user"
            && content.is_empty()
            && results.is_empty()
            && let Some(dropped) = dropped
        {
            return Err(error(format!("unsupported content part: {dropped}")));
        }
        messages.append(&mut results);
        messages.append(&mut reminders);
        if !media.is_empty() {
            let label = match media_kind(&media) {
                "document" => "Documents",
                "media" => "Media",
                _ => "Images",
            };
            let mut relay = vec![
                json!({"type":"text","text":format!("{label} returned by the preceding tool call(s):")}),
            ];
            relay.append(&mut media);
            if role == "user" && !content.is_empty() {
                relay.append(&mut content);
                content = relay;
            } else {
                messages.push(json!({"role":"user","content":relay}));
            }
        }
        if role == "assistant"
            && (!content.is_empty() || !reasoning.is_empty() || !calls.is_empty())
        {
            let mut m =
                json!({"role":role,"content":if content.is_empty(){json!("")}else{json!(content)}});
            if !reasoning.is_empty() {
                m["reasoning_content"] = json!(reasoning.join("\n\n"));
            } else if !calls.is_empty() && preserve_thinking && reasoning_active {
                m["reasoning_content"] = json!(" ");
            }
            if !calls.is_empty() {
                m["tool_calls"] = json!(calls);
            }
            messages.push(m);
        } else if !content.is_empty() {
            messages.push(json!({"role":role,"content":content}));
        }
    }
    messages.append(&mut reminders);
    align_tools(&mut messages, inline_tool_media);
    out["messages"] = json!(messages);
    let mut tools = Vec::new();
    let mut indices = HashMap::new();
    for tool in array(&input["tools"]).iter().chain(mid_tools.iter()) {
        let mut schema = tool
            .get("input_schema")
            .filter(|v| !v.is_null())
            .cloned()
            .unwrap_or_else(|| json!({"type":"object","properties":{}}));
        normalize_schema(&mut schema);
        let name = text(&tool["name"]).to_owned();
        let t = json!({"type":"function","function":{"name":name,"description":text(&tool["description"]),"parameters":schema}});
        if let Some(i) = indices.get(&name) {
            tools[*i] = t;
        } else {
            indices.insert(name, tools.len());
            tools.push(t);
        }
    }
    if !tools.is_empty() {
        out["tools"] = json!(tools);
    }
    if let Some(choice) = input.get("tool_choice").filter(|v| !v.is_null()) {
        let ty = choice["type"]
            .as_str()
            .or_else(|| choice.as_str())
            .unwrap_or("");
        out["tool_choice"] = match ty {
            "auto" => json!("auto"),
            "any" => json!("required"),
            "tool" if !text(&choice["name"]).is_empty() => {
                json!({"type":"function","function":{"name":choice["name"]}})
            }
            _ => json!("none"),
        };
        if choice["disable_parallel_tool_use"] == true {
            out["parallel_tool_calls"] = json!(false);
        }
    }
    copy(input, &mut out, "user", "user");
    Ok(out)
}

fn gemini_media(part: &Value) -> Option<Value> {
    let inline = first(part, &["inlineData", "inline_data"]);
    let file = first(part, &["fileData", "file_data"]);
    let data = text(&inline["data"]);
    let mime = first(
        if inline.is_null() { file } else { inline },
        &["mimeType", "mime_type"],
    )
    .as_str()
    .unwrap_or("application/octet-stream");
    let uri = first(file, &["fileUri", "file_uri"]).as_str().unwrap_or("");
    let url = if !data.is_empty() {
        format!("data:{mime};base64,{data}")
    } else {
        uri.to_owned()
    };
    if url.is_empty() {
        return None;
    }
    let lower = mime.to_lowercase();
    if lower.starts_with("image/") {
        Some(json!({"type":"image_url","image_url":{"url":url}}))
    } else if lower.starts_with("video/") {
        Some(json!({"type":"video_url","video_url":{"url":url}}))
    } else if lower.starts_with("audio/") && !data.is_empty() {
        Some(json!({"type":"input_audio","input_audio":{"data":data,"format":audio_format(mime)}}))
    } else if !data.is_empty() {
        Some(
            json!({"type":"file","file":{"filename":file_name(mime),"file_data":if data.to_lowercase().starts_with("data:"){data.to_owned()}else{url}}}),
        )
    } else if lower.starts_with("application/") || lower.starts_with("text/") {
        Some(json!({"type":"file","file":{"filename":file_name(mime),"file_url":url}}))
    } else {
        Some(json!({"type":"text","text":format!("File: {url} (Type: {mime})")}))
    }
}
fn audio_format(mime: &str) -> &'static str {
    match mime.trim().to_lowercase().as_str() {
        "audio/wav" | "audio/wave" | "audio/x-wav" => "wav",
        "audio/flac" => "flac",
        "audio/opus" | "audio/ogg" => "opus",
        "audio/pcm" | "audio/l16" => "pcm16",
        _ => "mp3",
    }
}
fn file_name(mime: &str) -> &'static str {
    match mime.trim().to_lowercase().as_str() {
        "application/pdf" => "document.pdf",
        "text/plain" => "document.txt",
        "text/csv" => "document.csv",
        "application/json" => "document.json",
        "application/xml" | "text/xml" => "document.xml",
        v if v.starts_with("video/") => "video",
        _ => "document",
    }
}
fn call_id(node: &Value) -> &str {
    for key in ["call_id", "tool_call_id", "callId", "id"] {
        if let Some(s) = node[key].as_str().filter(|s| !s.trim().is_empty()) {
            return s;
        }
    }
    ""
}
fn deterministic_id(ty: &str, m: usize, p: usize, name: &str, args: &str) -> String {
    let hash = Sha256::digest(format!("{ty}|{m}|{p}|{name}|{args}").as_bytes());
    format!(
        "call_{}",
        hash[..12]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    )
}
pub(super) fn gemini(input: &Value, model: &str, stream: bool) -> Result<Value, ExecutionError> {
    let mut out = json!({"model":model,"messages":[],"stream":stream});
    let generation = first(input, &["generationConfig", "generation_config"]);
    for (keys, to) in [
        (&["temperature"][..], "temperature"),
        (&["maxOutputTokens", "max_output_tokens"][..], "max_tokens"),
        (&["topP", "top_p"][..], "top_p"),
        (&["topK", "top_k"][..], "top_k"),
        (&["candidateCount", "candidate_count"][..], "n"),
    ] {
        let v = first(generation, keys);
        if v.is_number() && (!matches!(to, "max_tokens" | "n") || v.as_i64().unwrap_or(0) > 0) {
            out[to] = v.clone();
        }
    }
    let stops: Vec<_> = array(first(generation, &["stopSequences", "stop_sequences"]))
        .iter()
        .filter(|v| v.is_string())
        .cloned()
        .collect();
    if !stops.is_empty() {
        out["stop"] = json!(stops);
    }
    let modalities: Vec<_> = array(first(
        generation,
        &["responseModalities", "response_modalities"],
    ))
    .iter()
    .filter_map(|v| v.as_str())
    .map(|v| v.trim().to_lowercase())
    .filter(|s| matches!(s.as_str(), "text" | "image" | "audio"))
    .collect();
    if !modalities.is_empty() {
        out["modalities"] = json!(modalities);
    }
    let think = first(generation, &["thinkingConfig", "thinking_config"]);
    let level = first(think, &["thinkingLevel", "thinking_level"])
        .as_str()
        .unwrap_or("")
        .trim()
        .to_lowercase();
    if !level.is_empty() {
        out["reasoning_effort"] = json!(level);
    } else if let Some(effort) = first(think, &["thinkingBudget", "thinking_budget"])
        .as_i64()
        .and_then(thinking::budget_to_level)
    {
        out["reasoning_effort"] = json!(effort);
    }
    copy(input, &mut out, "service_tier", "service_tier");
    let mut messages = Vec::new();
    let mut system = Vec::new();
    for p in array(&first(input, &["systemInstruction", "system_instruction"])["parts"]) {
        if p["thought"] == true {
            continue;
        }
        if let Some(t) = p.get("text") {
            system.push(json!({"type":"text","text":t}));
        }
        if let Some(p) = gemini_media(p) {
            system.push(p);
        }
    }
    if !system.is_empty() {
        messages.push(json!({"role":"system","content":system}));
    }
    let mut queues: HashMap<String, Vec<String>> = HashMap::new();
    let mut relay = Vec::new();
    let mut previous = "";
    for (mi, c) in array(&input["contents"]).iter().enumerate() {
        let parts = array(&c["parts"]);
        let explicit = text(&c["role"]);
        let has_response = parts
            .iter()
            .any(|p| !first(p, &["functionResponse", "function_response"]).is_null());
        let role = match explicit {
            "model" | "assistant" => "assistant",
            "user" => "user",
            _ if has_response => "user",
            _ if parts
                .iter()
                .any(|p| !first(p, &["functionCall", "function_call"]).is_null()) =>
            {
                "assistant"
            }
            _ if previous == "assistant" => "user",
            _ => "user",
        };
        previous = role;
        let mut content = Vec::new();
        let mut calls = Vec::new();
        let mut thought = false;
        for (pi, p) in parts.iter().enumerate() {
            if p["thought"] == true {
                thought = true;
                continue;
            }
            if let Some(t) = p.get("text") {
                content.push(json!({"type":"text","text":t}));
            }
            if let Some(p) = gemini_media(p) {
                content.push(p);
            }
            let call = first(p, &["functionCall", "function_call"]);
            if call.is_object() {
                let name = text(&call["name"]);
                let args = call
                    .get("args")
                    .filter(|v| v.is_object())
                    .map_or_else(|| "{}".into(), Value::to_string);
                let id = if call_id(call).is_empty() {
                    deterministic_id(
                        "call",
                        mi,
                        pi,
                        name,
                        if args == "{}" && call.get("args").is_none() {
                            ""
                        } else {
                            &args
                        },
                    )
                } else {
                    call_id(call).to_owned()
                };
                queues.entry(name.to_owned()).or_default().push(id.clone());
                let mut tc =
                    json!({"id":id,"type":"function","function":{"name":name,"arguments":args}});
                for sig in [
                    p.get("thoughtSignature"),
                    p.get("thought_signature"),
                    call.get("thoughtSignature"),
                    call.get("thought_signature"),
                    p.pointer("/extra_content/google/thought_signature"),
                ]
                .into_iter()
                .flatten()
                {
                    if sig.as_str().is_some_and(|s| !s.is_empty()) {
                        tc["extra_content"] = json!({"google":{"thought_signature":sig}});
                        break;
                    }
                }
                calls.push(tc);
            }
            let response = first(p, &["functionResponse", "function_response"]);
            if response.is_object() {
                let name = text(&response["name"]);
                let raw = response
                    .get("response")
                    .map(|r| r.get("content").unwrap_or(r));
                let args = raw.map_or_else(String::new, Value::to_string);
                let id = if !call_id(response).is_empty() {
                    let id = call_id(response).to_owned();
                    if let Some(q) = queues.get_mut(name) {
                        q.retain(|v| v != &id);
                    }
                    id
                } else if let Some(q) = queues.get_mut(name).filter(|q| !q.is_empty()) {
                    q.remove(0)
                } else {
                    deterministic_id("response", mi, pi, name, &args)
                };
                let mut texts = Vec::new();
                let mut media = Vec::new();
                for p in array(&response["parts"]) {
                    if let Some(t) = p["text"].as_str().filter(|s| !s.trim().is_empty()) {
                        texts.push(t.to_owned());
                    } else if let Some(p) = gemini_media(p) {
                        media.push(p);
                    }
                }
                let s = if texts.is_empty() && media.is_empty() {
                    args
                } else {
                    let mut t = Vec::new();
                    if raw.is_some_and(|v| !v.is_object() || !v.as_object().unwrap().is_empty()) {
                        t.push(args);
                    }
                    t.extend(texts);
                    if t.is_empty() {
                        format!(
                            "[Tool returned {} content; the {} follow in the next user message.]",
                            media_kind(&media),
                            if media_kind(&media) == "image" {
                                "images"
                            } else {
                                "documents"
                            }
                        )
                    } else {
                        t.join("\n\n")
                    }
                };
                messages.push(json!({"role":"tool","tool_call_id":id,"content":s}));
                if !media.is_empty() {
                    let label = match media_kind(&media) {
                        "document" => "Documents",
                        "media" => "Media",
                        _ => "Images",
                    };
                    relay.push(json!({"type":"text","text":format!("{label} returned by tool {name} ({id}):")}));
                    relay.extend(media);
                }
            }
        }
        let pending = queues.values().any(|q| !q.is_empty());
        if !relay.is_empty() && !pending {
            if role == "user" && !content.is_empty() {
                let mut all = std::mem::take(&mut relay);
                all.append(&mut content);
                content = all;
            } else {
                messages.push(json!({"role":"user","content":std::mem::take(&mut relay)}));
            }
        }
        if (thought || has_response) && content.is_empty() && calls.is_empty() {
            continue;
        }
        let only_text = content.iter().all(|p| kind(p) == "text");
        let s = content
            .iter()
            .filter_map(|p| p["text"].as_str())
            .collect::<String>();
        let mut m = json!({"role":role,"content":if only_text{json!(s)}else{json!(content)}});
        if !calls.is_empty() {
            m["tool_calls"] = json!(calls);
        }
        messages.push(m);
    }
    if !relay.is_empty() {
        messages.push(json!({"role":"user","content":relay}));
    }
    out["messages"] = json!(messages);
    let mut tools = Vec::new();
    for group in array(&input["tools"]) {
        for t in array(first(
            group,
            &["functionDeclarations", "function_declarations"],
        )) {
            let mut f = json!({"name":text(&t["name"]),"description":text(&t["description"])});
            let schema = first(
                t,
                &[
                    "parameters",
                    "parametersJsonSchema",
                    "parameters_json_schema",
                ],
            );
            if schema.is_object() {
                f["parameters"] = schema.clone();
            }
            tools.push(json!({"type":"function","function":f}));
        }
    }
    let cfg = first(input, &["toolConfig", "tool_config"]);
    let cfg = first(cfg, &["functionCallingConfig", "function_calling_config"]);
    let mode = text(&cfg["mode"]).trim().to_uppercase();
    let allowed: HashSet<_> = array(first(
        cfg,
        &["allowedFunctionNames", "allowed_function_names"],
    ))
    .iter()
    .filter_map(Value::as_str)
    .map(str::trim)
    .filter(|s| !s.is_empty())
    .collect();
    let had_tools = !tools.is_empty();
    if mode == "ANY" && allowed.len() > 1 {
        tools.retain(|t| allowed.contains(text(&t["function"]["name"])));
    }
    if !tools.is_empty() {
        out["tools"] = json!(tools);
    }
    match mode.as_str() {
        "NONE" => out["tool_choice"] = json!("none"),
        "AUTO" => out["tool_choice"] = json!("auto"),
        "ANY" if allowed.len() == 1 => {
            out["tool_choice"] =
                json!({"type":"function","function":{"name":allowed.iter().next().unwrap()}})
        }
        "ANY" if !(allowed.len() > 1 && had_tools && tools.is_empty()) => {
            out["tool_choice"] = json!("required")
        }
        _ => {}
    }
    Ok(out)
}

pub(super) fn qualified_tool_name(namespace: &str, name: &str) -> String {
    let name = name.trim();
    if name.is_empty()
        || namespace.is_empty()
        || name.starts_with("mcp__")
        || name == namespace
        || name
            .strip_prefix(namespace)
            .is_some_and(|suffix| suffix.starts_with("__"))
    {
        name.to_owned()
    } else if namespace.ends_with("__") {
        format!("{namespace}{name}")
    } else {
        format!("{namespace}__{name}")
    }
}
pub(super) fn cap_tool_name(name: &str) -> String {
    if name.len() <= 64 {
        return name.to_owned();
    }
    let tail = String::from_utf8_lossy(&name.as_bytes()[name.len() - 64..]);
    let trimmed = tail.trim_start_matches(['_', '-']);
    if trimmed.is_empty() {
        tail.into_owned()
    } else {
        trimmed.to_owned()
    }
}
#[derive(Clone, Debug)]
pub(super) struct ToolDeclaration {
    pub name: String,
    pub namespace: String,
    pub chat_name: String,
    pub custom: bool,
    pub tool: Value,
}
pub(super) fn declarations(input: &Value) -> Vec<ToolDeclaration> {
    fn walk(tools: &[Value], namespace: &str, out: &mut Vec<ToolDeclaration>) {
        for t in tools {
            if kind(t).trim() == "namespace" {
                walk(array(&t["tools"]), text(&t["name"]).trim(), out);
                continue;
            }
            let ty = kind(t).trim();
            let name = match ty {
                "shell" if namespace.is_empty() && t["environment"]["type"] == "local" => {
                    "__cpa_local_shell"
                }
                "tool_search"
                    if namespace.is_empty() && text(&t["execution"]).trim() == "client" =>
                {
                    "tool_search"
                }
                "" | "function" | "custom" => {
                    let name = text(&t["name"]).trim();
                    if name.is_empty() {
                        text(&t["function"]["name"]).trim()
                    } else {
                        name
                    }
                }
                _ => continue,
            };
            if name.is_empty() {
                continue;
            }
            let qualified = qualified_tool_name(namespace, name);
            out.push(ToolDeclaration {
                name: name.into(),
                namespace: namespace.into(),
                chat_name: qualified,
                custom: ty == "custom",
                tool: t.clone(),
            });
        }
    }
    let mut out = Vec::new();
    walk(array(&input["tools"]), "", &mut out);
    for item in array(&input["input"]) {
        if kind(item) == "additional_tools"
            || (kind(item) == "tool_search_output"
                && matches!(text(&item["execution"]).trim(), "" | "client"))
        {
            walk(array(&item["tools"]), "", &mut out);
        }
    }
    let reserved: HashSet<_> = out
        .iter()
        .filter(|d| !matches!(kind(&d.tool).trim(), "shell" | "tool_search"))
        .flat_map(|d| [&d.name, &d.chat_name])
        .cloned()
        .collect();
    for ty in ["shell", "tool_search"] {
        let base = if ty == "shell" {
            "__cpa_local_shell"
        } else {
            "tool_search"
        };
        let mut name = base.to_owned();
        let mut suffix = 1;
        while reserved.contains(&name) {
            name = format!("{base}_{suffix}");
            suffix += 1;
        }
        for d in out.iter_mut().filter(|d| kind(&d.tool).trim() == ty) {
            d.name = name.clone();
            d.chat_name = name.clone();
        }
    }
    let mut claimed: HashMap<String, String> = out
        .iter()
        .filter(|t| t.chat_name.len() <= 64)
        .map(|t| (t.chat_name.clone(), t.chat_name.clone()))
        .collect();
    let mut local_owners = HashMap::<String, String>::new();
    for t in &out {
        if t.name == t.chat_name || t.name.len() > 64 {
            continue;
        }
        local_owners
            .entry(t.name.clone())
            .and_modify(|owner| {
                if *owner != t.chat_name {
                    owner.clear();
                }
            })
            .or_insert_with(|| t.chat_name.clone());
    }
    let ambiguous: HashSet<_> = local_owners
        .iter()
        .filter(|(_, owner)| owner.is_empty())
        .map(|(name, _)| name.clone())
        .collect();
    for (name, owner) in local_owners {
        claimed.entry(name).or_insert(owner);
    }
    for t in &mut out {
        if t.chat_name.len() <= 64 {
            continue;
        }
        let raw = t.chat_name.clone();
        let base = cap_tool_name(&raw);
        let mut candidate = base.clone();
        let mut suffix = 0;
        while ambiguous.contains(&candidate)
            || claimed.get(&candidate).is_some_and(|owner| owner != &raw)
        {
            suffix += 1;
            candidate = cap_tool_name(&format!("{base}_{suffix}"));
        }
        claimed.insert(candidate.clone(), raw);
        t.chat_name = candidate;
    }
    let mut seen = HashSet::new();
    out.retain(|d| seen.insert(d.chat_name.clone()));
    out
}
fn resolve_name(decls: &[ToolDeclaration], name: &str, namespace: &str) -> String {
    if !namespace.is_empty() {
        if let Some(d) = decls
            .iter()
            .find(|d| d.name == name && d.namespace == namespace)
        {
            return d.chat_name.clone();
        }
        return qualified_tool_name(namespace, name);
    }
    if let Some(d) = decls.iter().find(|d| d.chat_name == name) {
        return d.chat_name.clone();
    }
    let matching: Vec<_> = decls.iter().filter(|d| d.name == name).collect();
    if matching.len() == 1 {
        matching[0].chat_name.clone()
    } else {
        name.to_owned()
    }
}
fn combine_reasoning(old: &mut String, new: &str) {
    if new.trim().is_empty() {
        return;
    }
    if old.trim().is_empty() || old.trim() == "[reasoning unavailable]" {
        *old = new.into();
    } else if new.trim() != "[reasoning unavailable]" && old.trim() != new.trim() {
        old.push_str("\n\n");
        old.push_str(new);
    }
}
fn responses_part(p: &Value) -> Option<Value> {
    match kind(p) {
        "input_text" | "output_text" | "" => Some(json!({"type":"text","text":text(&p["text"])})),
        "input_image" => {
            let detail = text(&p["detail"]).trim().to_ascii_lowercase();
            let mut p = json!({"type":"image_url","image_url":{"url":text(&p["image_url"])}});
            if matches!(detail.as_str(), "auto" | "low" | "high" | "original") {
                p["image_url"]["detail"] = json!(if detail == "original" {
                    "high"
                } else {
                    &detail
                });
            }
            Some(p)
        }
        "input_video" | "video_url" => {
            let mut v = if p["video_url"].is_object() {
                p["video_url"].clone()
            } else if let Some(url) = p.get("video_url") {
                json!({"url":url})
            } else {
                json!({})
            };
            if let Some(processing) = p.get("processing") {
                v["processing"] = processing.clone();
            }
            Some(json!({"type":"video_url","video_url":v}))
        }
        "input_file" => {
            if text(&p["file_id"]).is_empty() && text(&p["file_data"]).is_empty() {
                return None;
            }
            let mut f = json!({});
            for key in ["file_id", "file_data", "filename"] {
                if !text(&p[key]).is_empty() {
                    f[key] = p[key].clone();
                }
            }
            Some(json!({"type":"file","file":f}))
        }
        "input_audio" => {
            let audio = &p["input_audio"];
            let data = audio["data"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| text(&p["data"]));
            if data.is_empty() {
                return None;
            }
            let mut a = json!({"data":data});
            let format = audio["format"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| text(&p["format"]));
            if !format.is_empty() {
                a["format"] = json!(format);
            }
            Some(json!({"type":"input_audio","input_audio":a}))
        }
        _ => None,
    }
}
fn output_content(output: &Value, standalone: bool) -> Result<(Value, Vec<Value>), ExecutionError> {
    let parsed;
    if let Some(s) = output.as_str() {
        parsed = serde_json::from_str::<Value>(s).ok();
    } else {
        parsed = None;
    }
    let value = parsed.as_ref().unwrap_or(output);
    let one;
    let items = if let Some(a) = value.as_array() {
        a.as_slice()
    } else if value.is_object() {
        one = [value.clone()];
        &one
    } else {
        return Ok((json!(value_text(output)), Vec::new()));
    };
    let mut parts = Vec::new();
    let mut files = false;
    let mut images = false;
    let mut invalid = false;
    let mut bad_image = None;
    for p in items {
        match kind(p) {
            "audio" | "input_audio" | "input_video" | "video" => {
                return Err(error(format!("unsupported content part: {}", kind(p))));
            }
            "input_file" | "file" => {
                let file = if kind(p) == "file" && p["file"].is_object() {
                    &p["file"]
                } else {
                    p
                };
                let mut file = file.clone();
                file["type"] = json!("input_file");
                let Some(file) = responses_part(&file) else {
                    return Err(error(format!("unsupported content part: {}", kind(p))));
                };
                parts.push(file);
                files = true;
            }
            "input_image" | "image_url" => {
                let (url, detail) = if kind(p) == "input_image" {
                    (&p["image_url"], p.get("detail"))
                } else {
                    (&p["image_url"]["url"], p["image_url"].get("detail"))
                };
                if !url.is_string()
                    || text(url).trim().is_empty()
                    || detail.is_some_and(|detail| !detail.is_string())
                {
                    invalid = true;
                    bad_image.get_or_insert(kind(p));
                    parts.push(json!({"type":"text","text":value_text(p)}));
                    continue;
                }
                let mut image = json!({"type":"image_url","image_url":{"url":text(url).trim()}});
                let detail = detail
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase();
                if matches!(detail.as_str(), "auto" | "low" | "high" | "original") {
                    image["image_url"]["detail"] = json!(if detail == "original" {
                        "high"
                    } else {
                        &detail
                    });
                }
                parts.push(image);
                images = true;
            }
            "text" | "input_text" | "output_text" => {
                invalid |= !p["text"].is_string();
                parts.push(json!({"type":"text","text":p["text"].as_str().map_or_else(|| value_text(p), str::to_owned)}));
            }
            _ => parts.push(json!({"type":"text","text":value_text(p)})),
        }
    }
    if (files || value.is_object())
        && let Some(kind) = bad_image
    {
        return Err(error(format!("unsupported content part: {kind}")));
    }
    if files || value.is_object() && images {
        if standalone {
            return Ok((json!(parts), Vec::new()));
        }
        let mut texts = Vec::new();
        let mut attachments = Vec::new();
        for part in parts {
            if kind(&part) == "text" {
                texts.push(text(&part["text"]).to_owned());
            } else {
                attachments.push(part);
            }
        }
        return Ok((
            json!(if texts.is_empty() {
                "Attached media from tool output follows in the user message.".into()
            } else {
                texts.join("\n")
            }),
            attachments,
        ));
    }
    if images && !invalid {
        return Ok((json!(parts), Vec::new()));
    }
    Ok((json!(value_text(output)), Vec::new()))
}
pub(super) fn responses(
    input: &Value,
    model: &str,
    stream: bool,
    inline_tool_media: bool,
) -> Result<Value, ExecutionError> {
    let mut normalized = input.clone();
    crate::providers::meta::patch::normalize_request(&mut normalized, input)?;
    let input = &normalized;
    let mut out = json!({"model":model,"messages":[],"stream":stream});
    copy(input, &mut out, "max_output_tokens", "max_tokens");
    let fmt = &input["text"]["format"];
    match kind(fmt) {
        "text" | "json_object" => out["response_format"] = json!({"type":fmt["type"]}),
        "json_schema" => {
            let mut schema = json!({});
            for field in ["name", "description", "strict", "schema"] {
                copy(fmt, &mut schema, field, field);
            }
            out["response_format"] = json!({"type":"json_schema","json_schema":schema});
        }
        _ => {}
    }
    let decls = declarations(input);
    let mut history_names = HashMap::new();
    for (ty, base) in [
        ("shell", "__cpa_local_shell"),
        ("tool_search", "tool_search"),
    ] {
        if !array(&input["input"]).iter().any(|i| {
            if ty == "shell" {
                matches!(kind(i), "shell_call" | "shell_call_output")
            } else {
                matches!(kind(i), "tool_search_call" | "tool_search_output")
                    && matches!(text(&i["execution"]).trim(), "" | "client")
            }
        }) {
            continue;
        }
        let name = if let Some(d) = decls.iter().find(|d| kind(&d.tool).trim() == ty) {
            d.chat_name.clone()
        } else {
            let mut reserved: HashSet<_> = decls
                .iter()
                .flat_map(|d| [&d.name, &d.chat_name])
                .cloned()
                .collect();
            for item in array(&input["input"])
                .iter()
                .filter(|i| matches!(kind(i), "function_call" | "custom_tool_call"))
            {
                reserved.insert(resolve_name(&decls, text(&item["name"]), ""));
            }
            let mut name = base.to_owned();
            let mut suffix = 1;
            while reserved.contains(&name) {
                name = format!("{base}_{suffix}");
                suffix += 1;
            }
            name
        };
        history_names.insert(ty, name);
    }
    let mut messages = Vec::new();
    if let Some(instructions) = input.get("instructions") {
        messages.push(json!({"role":"system","content":value_text(instructions)}));
    }
    if let Some(s) = input["input"].as_str() {
        messages.push(json!({"role":"user","content":s}));
    }
    let mut reasoning = String::new();
    let mut latest = String::new();
    let mut awaiting = HashSet::new();
    let mut relay = Vec::new();
    let active = input["reasoning"]["effort"]
        .as_str()
        .is_some_and(|s| !matches!(s, "" | "none" | "0" | "false"))
        || array(&input["input"])
            .iter()
            .any(|i| kind(i) == "reasoning");
    for item in array(&input["input"]) {
        let converted;
        let item = match kind(item) {
            "shell_call" if item["environment"].get("type").is_none_or(|v| v == "local") => {
                converted = json!({"type":"function_call","call_id":call_id(item),"name":history_names["shell"],"arguments":item.get("action").map_or_else(String::new, Value::to_string)});
                &converted
            }
            "shell_call_output" => {
                converted = json!({"type":"function_call_output","call_id":call_id(item),"output":item.to_string()});
                &converted
            }
            "tool_search_call" if matches!(text(&item["execution"]).trim(), "" | "client") => {
                let args = &item["arguments"];
                let args = if args.is_object() {
                    args.to_string()
                } else {
                    args.as_str()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or("{}")
                        .to_owned()
                };
                converted = json!({"type":"function_call","call_id":call_id(item),"name":history_names["tool_search"],"arguments":args});
                &converted
            }
            "tool_search_output" if matches!(text(&item["execution"]).trim(), "" | "client") => {
                let mut names = Vec::new();
                for tool in array(&item["tools"]) {
                    let (namespace, tools) = if kind(tool).trim() == "namespace" {
                        (text(&tool["name"]).trim(), array(&tool["tools"]))
                    } else {
                        ("", std::slice::from_ref(tool))
                    };
                    for tool in tools {
                        let name = text(&tool["name"]).trim();
                        let name = if name.is_empty() {
                            text(&tool["function"]["name"]).trim()
                        } else {
                            name
                        };
                        if !name.is_empty() {
                            let name = resolve_name(&decls, name, namespace);
                            if !names.contains(&name) {
                                names.push(name);
                            }
                        }
                    }
                }
                let status = text(&item["status"]).trim();
                let output = json!({"status":if status.is_empty() { "completed" } else { status },"tools":names}).to_string();
                converted =
                    json!({"type":"function_call_output","call_id":call_id(item),"output":output});
                &converted
            }
            _ => item,
        };
        let ty = kind(item);
        match ty {
            "reasoning" => {
                let s = array(&item["summary"])
                    .iter()
                    .filter(|p| kind(p) == "summary_text")
                    .filter_map(|p| p["text"].as_str())
                    .collect::<String>();
                let s = if s.is_empty() {
                    "[reasoning unavailable]".into()
                } else {
                    s
                };
                combine_reasoning(&mut reasoning, &s);
                if s != "[reasoning unavailable]" {
                    latest = s;
                }
            }
            "message" | "" if item.get("role").is_some() => {
                if !relay.is_empty() {
                    messages.push(json!({"role":"user","content":std::mem::take(&mut relay)}));
                }
                let role = text(&item["role"]);
                let mut m = json!({"role":role,"content":[]});
                if item["content"].is_string() {
                    m["content"] = item["content"].clone();
                } else {
                    let mut content = Vec::new();
                    let mut dropped = None;
                    for p in array(&item["content"]) {
                        if let Some(p) = responses_part(p) {
                            content.push(p);
                        } else if matches!(kind(p), "input_file" | "input_audio") {
                            dropped.get_or_insert(kind(p));
                        }
                    }
                    if role == "user"
                        && content
                            .iter()
                            .all(|p| kind(p) == "text" && text(&p["text"]).is_empty())
                        && let Some(d) = dropped
                    {
                        return Err(error(format!("unsupported content part: {d}")));
                    }
                    m["content"] = json!(content);
                }
                if role == "assistant" {
                    combine_reasoning(&mut reasoning, text(&item["reasoning_content"]));
                    if !reasoning.is_empty() {
                        m["reasoning_content"] = json!(std::mem::take(&mut reasoning));
                    }
                } else {
                    if !reasoning.is_empty() {
                        messages.push(json!({"role":"assistant","content":"","reasoning_content":std::mem::take(&mut reasoning)}));
                    }
                    latest.clear();
                }
                messages.push(m);
            }
            "function_call" | "custom_tool_call" => {
                combine_reasoning(&mut reasoning, text(&item["reasoning_content"]));
                let id = call_id(item).to_owned();
                awaiting.insert(id.clone());
                let name = resolve_name(&decls, text(&item["name"]), text(&item["namespace"]));
                let args = if ty == "custom_tool_call" {
                    json!({"input":text(&item["input"])}).to_string()
                } else {
                    item["arguments"]
                        .as_str()
                        .filter(|s| !s.trim().is_empty())
                        .unwrap_or("{}")
                        .to_owned()
                };
                let tc =
                    json!({"id":id,"type":"function","function":{"name":name,"arguments":args}});
                if let Some(last) = messages.last_mut().filter(|m| m["role"] == "assistant") {
                    if !last["tool_calls"].is_array() {
                        last["tool_calls"] = json!([]);
                    }
                    last["tool_calls"].as_array_mut().unwrap().push(tc);
                    if !reasoning.is_empty() {
                        last["reasoning_content"] = json!(std::mem::take(&mut reasoning));
                    }
                } else {
                    let mut m = json!({"role":"assistant","tool_calls":[tc]});
                    if !reasoning.is_empty() {
                        m["reasoning_content"] = json!(std::mem::take(&mut reasoning));
                    } else if !latest.is_empty() || active {
                        m["reasoning_content"] = json!(if latest.is_empty() {
                            "[reasoning unavailable]"
                        } else {
                            &latest
                        });
                    }
                    messages.push(m);
                }
            }
            "function_call_output" | "custom_tool_call_output" => {
                let id = call_id(item);
                let matched = awaiting.remove(id);
                let (content, mut attachments) =
                    output_content(&item["output"], !matched || inline_tool_media)?;
                if matched {
                    messages.push(json!({"role":"tool","tool_call_id":id,"content":content}));
                    relay.append(&mut attachments);
                    if awaiting.is_empty() && !relay.is_empty() {
                        messages.push(json!({"role":"user","content":std::mem::take(&mut relay)}));
                    }
                } else if !content.as_str().is_some_and(|s| s.trim().is_empty()) {
                    messages.push(json!({"role":"user","content":content}));
                }
            }
            _ => {}
        }
    }
    if !relay.is_empty() {
        messages.push(json!({"role":"user","content":relay}));
    }
    if !reasoning.is_empty() {
        messages.push(json!({"role":"assistant","content":"","reasoning_content":reasoning}));
    }
    align_tools(&mut messages, inline_tool_media);
    out["messages"] = json!(messages);
    let tools: Vec<_> = decls.iter().map(|d| {
        let ty = kind(&d.tool).trim();
        let mut f = json!({"name":d.chat_name,"description":"","parameters":{}});
        let description = d.tool["description"].as_str().filter(|s| !s.is_empty())
            .unwrap_or_else(|| text(&d.tool["function"]["description"]));
        f["description"] = json!(description);
        let parameters = ["/parameters", "/parametersJsonSchema", "/input_schema", "/function/parameters", "/function/parametersJsonSchema"]
            .into_iter().find_map(|path| d.tool.pointer(path));
        if let Some(parameters) = parameters {
            f["parameters"] = parameters.clone();
        }
        if d.custom {
            f["parameters"] = json!({"type":"object","properties":{"input":{"type":"string"}},"required":["input"]});
        } else if ty == "shell" {
            f["description"] = json!("Request commands to execute in the client-provided local shell environment. Each commands entry is a complete shell command, not an argv element.");
            f["parameters"] = json!({"type":"object","properties":{"commands":{"type":"array","items":{"type":"string"},"minItems":1},"timeout_ms":{"type":"integer","minimum":1},"max_output_length":{"type":"integer","minimum":1}},"required":["commands"],"additionalProperties":false});
        } else if ty == "tool_search" {
            if description.is_empty() {
                f["description"] = json!("Search for deferred tools and load the matching tools.");
            }
            if parameters.is_none_or(|p| !p.is_object()) {
                f["parameters"] = json!({"type":"object","properties":{"query":{"type":"string"}},"required":["query"]});
            }
        }
        json!({"type":"function","function":f})
    }).collect();
    if !tools.is_empty() {
        out["tools"] = json!(tools);
        copy(
            input,
            &mut out,
            "parallel_tool_calls",
            "parallel_tool_calls",
        );
        if let Some(choice) = input.get("tool_choice") {
            let ty = kind(choice);
            let bridged = matches!(ty, "shell" | "tool_search")
                .then(|| decls.iter().find(|d| kind(&d.tool).trim() == ty))
                .flatten();
            let name = ["/function/name", "/custom/name", "/name"]
                .into_iter()
                .find_map(|path| {
                    choice
                        .pointer(path)
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                });
            out["tool_choice"] = if let Some(d) = bridged {
                json!({"type":"function","function":{"name":d.chat_name}})
            } else if matches!(ty, "function" | "custom")
                && let Some(name) = name
            {
                let namespace = ["/namespace", "/function/namespace", "/custom/namespace"]
                    .into_iter()
                    .find_map(|path| {
                        choice
                            .pointer(path)
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                    })
                    .unwrap_or("");
                json!({"type":"function","function":{"name":resolve_name(&decls,name,namespace)}})
            } else {
                choice.clone()
            };
        }
    }
    if let Some(effort) = input["reasoning"]["effort"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        out["reasoning_effort"] = json!(effort.to_lowercase());
    }
    Ok(out)
}

fn interaction_text(v: &Value) -> String {
    if let Some(s) = v.as_str() {
        return s.into();
    }
    if let Some(s) = v["text"].as_str() {
        return s.into();
    }
    array(first(v, &["content", "parts"]))
        .iter()
        .filter_map(|p| p["text"].as_str().or_else(|| p["content"]["text"].as_str()))
        .collect()
}
pub(super) fn interactions(
    input: &Value,
    model: &str,
    stream: bool,
) -> Result<Value, ExecutionError> {
    let mut out = json!({"model":model,"messages":[]});
    if stream || input["stream"] == true {
        out["stream"] = json!(true);
    }
    let mut messages = Vec::new();
    let system = interaction_text(&input["system_instruction"]);
    if !system.is_empty() {
        messages.push(json!({"role":"system","content":system}));
    }
    let one;
    let items = if let Some(s) = input["input"].as_str() {
        messages.push(json!({"role":"user","content":s}));
        &[][..]
    } else if let Some(a) = input["input"].as_array() {
        a.as_slice()
    } else {
        one = [input["input"].clone()];
        &one
    };
    for item in items {
        match kind(item){"user_input"|"model_output"=>{let role=if kind(item)=="model_output"{"assistant"}else{"user"};let mut content=Vec::new();if item["content"].is_string(){messages.push(json!({"role":role,"content":item["content"]}));continue;}let single;let parts=if let Some(a)=item["content"].as_array(){a.as_slice()}else{single=[item["content"].clone()];&single};for p in parts{let mime=p["mime_type"].as_str().unwrap_or("application/octet-stream");let data=text(&p["data"]);let url=first(p,&["image_url","file_data","url"]).as_str().filter(|s|!s.is_empty()).map(str::to_owned).unwrap_or_else(||if data.is_empty(){String::new()}else{format!("data:{mime};base64,{data}")});match kind(p){"text"|"" if p["text"].is_string()=>content.push(json!({"type":"text","text":p["text"]})),"image"=>content.push(json!({"type":"image_url","image_url":{"url":url}})),"video"=>content.push(json!({"type":"video_url","video_url":{"url":url}})),"audio"=>content.push(json!({"type":"input_audio","input_audio":{"data":data,"format":audio_format(mime)}})),"file"|"document"=>{let mut f=json!({"filename":p["filename"].as_str().unwrap_or(file_name(mime)),"file_data":data});if let Some(url)=first(p,&["file_url","url"]).as_str().filter(|s|!s.is_empty()){f.as_object_mut().unwrap().remove("file_data");f["file_url"]=json!(url);}content.push(json!({"type":"file","file":f}));},_=>{}}}let content=if content.iter().all(|p|kind(p)=="text"){json!(content.iter().filter_map(|p|p["text"].as_str()).collect::<String>())}else{json!(content)};messages.push(json!({"role":role,"content":content}));},"thought"=>messages.push(json!({"role":"assistant","content":"","reasoning_content":interaction_text(&item["content"])})),"function_call"=>messages.push(json!({"role":"assistant","content":"","tool_calls":[{"id":if call_id(item).is_empty(){"call_0"}else{call_id(item)},"type":"function","function":{"name":text(&item["name"]),"arguments":item.get("arguments").map_or_else(||"{}".into(),value_text)}}]})),"function_result"=>messages.push(json!({"role":"tool","tool_call_id":call_id(item),"content":value_text(first(item,&["result","output"]))})),_=>{if item.is_string(){messages.push(json!({"role":"user","content":item}));}}}
    }
    out["messages"] = json!(messages);
    let mut tools = Vec::new();
    for group in array(&input["tools"]) {
        let mut candidates = vec![group];
        candidates.extend(
            array(first(
                group,
                &["function_declarations", "functionDeclarations"],
            ))
            .iter(),
        );
        for t in candidates {
            let f = if t["function"].is_object() {
                &t["function"]
            } else {
                t
            };
            if text(&f["name"]).is_empty() {
                continue;
            }
            let mut function = json!({"name":f["name"]});
            for key in ["description", "parameters"] {
                copy(f, &mut function, key, key);
            }
            if function.get("parameters").is_none() {
                copy(f, &mut function, "parametersJsonSchema", "parameters");
            }
            tools.push(json!({"type":"function","function":function}));
        }
    }
    if !tools.is_empty() {
        out["tools"] = json!(tools);
    }
    let generation = first(input, &["generation_config", "generationConfig"]);
    for (keys, to) in [
        (&["temperature"][..], "temperature"),
        (&["max_output_tokens", "maxOutputTokens"][..], "max_tokens"),
        (&["top_p", "topP"][..], "top_p"),
        (&["top_k", "topK"][..], "top_k"),
        (&["candidate_count", "candidateCount"][..], "n"),
        (&["stop_sequences", "stopSequences"][..], "stop"),
        (&["tool_choice"][..], "tool_choice"),
    ] {
        let v = first(generation, keys);
        if !v.is_null() {
            out[to] = v.clone();
        } else {
            copy(input, &mut out, to, to);
        }
    }
    for path in [
        "/reasoning_effort",
        "/thinking_level",
        "/thinkingLevel",
        "/thinking_config/thinking_level",
        "/thinkingConfig/thinkingLevel",
    ] {
        if let Some(v) = generation.pointer(path).and_then(Value::as_str) {
            out["reasoning_effort"] = json!(v.trim().to_lowercase());
            break;
        }
    }
    if out.get("reasoning_effort").is_none() {
        copy(input, &mut out, "reasoning_effort", "reasoning_effort");
    }
    for key in [
        "response_format",
        "service_tier",
        "agent_config",
        "parallel_tool_calls",
        "seed",
        "user",
    ] {
        copy(input, &mut out, key, key);
    }
    copy(input, &mut out, "response_modalities", "modalities");
    let previous = first(input, &["previous_interaction_id", "previous_response_id"]);
    if !previous.is_null() {
        out["previous_response_id"] = previous.clone();
    }
    let environment = first(input, &["environment_id"]);
    if !environment.is_null() {
        out["environment_id"] = environment.clone();
    } else if let Some(id) = input.pointer("/environment/id") {
        out["environment_id"] = id.clone();
    }
    Ok(out)
}
