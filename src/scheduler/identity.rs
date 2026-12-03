use serde::Serialize;
use serde_json::Value;

#[derive(Serialize)]
struct Part {
    kind: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    mime: String,
    value: String,
}
#[derive(Serialize)]
struct Root<'a> {
    version: &'static str,
    format: &'a str,
    caller_scope: &'a str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    instructions: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    user: Vec<Part>,
    #[serde(skip_serializing_if = "String::is_empty")]
    resource: String,
}
fn clean_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut sorted: Vec<_> = map
                .iter()
                .filter(|(key, _)| !key.trim().eq_ignore_ascii_case("cache_control"))
                .collect();
            sorted.sort_by(|a, b| a.0.cmp(b.0));
            let mut out = serde_json::Map::new();
            for (key, value) in sorted {
                out.insert(key.clone(), clean_json(value));
            }
            Value::Object(out)
        }
        Value::Array(values) => Value::Array(values.iter().map(clean_json).collect()),
        _ => value.clone(),
    }
}
fn parts(value: &Value, out: &mut Vec<Part>) {
    match value {
        Value::Null => {}
        Value::String(text) => {
            if !text.is_empty() {
                out.push(Part {
                    kind: "text".into(),
                    mime: String::new(),
                    value: text.clone(),
                });
            }
        }
        Value::Array(values) => {
            for value in values {
                parts(value, out)
            }
        }
        Value::Object(map) => {
            if let Some(text) = map
                .get("text")
                .filter(|v| v.is_string())
                .or_else(|| map.get("content"))
                .or_else(|| map.get("parts"))
            {
                parts(text, out);
                return;
            }
            for (keys, kind) in [
                (&["image_url"][..], "image"),
                (&["inlineData", "inline_data"][..], "inline_data"),
                (&["fileData", "file_data"][..], "file"),
                (
                    &["source"][..],
                    map.get("type").and_then(Value::as_str).unwrap_or("media"),
                ),
            ] {
                if let Some(value) = keys.iter().find_map(|key| map.get(*key)) {
                    let fallback = map
                        .get("media_type")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    if let Some(text) = value.as_str().filter(|s| !s.is_empty()) {
                        out.push(Part {
                            kind: kind.trim().to_owned(),
                            mime: fallback.into(),
                            value: text.into(),
                        });
                    } else if let Some(map) = value.as_object() {
                        let mime = ["mimeType", "mime_type", "media_type"]
                            .iter()
                            .find_map(|key| {
                                map.get(*key)
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                            })
                            .unwrap_or(fallback);
                        if let Some(text) = ["url", "uri", "fileUri", "file_uri", "data"]
                            .iter()
                            .find_map(|key| {
                                map.get(*key)
                                    .and_then(Value::as_str)
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                            })
                        {
                            out.push(Part {
                                kind: kind.trim().to_owned(),
                                mime: mime.into(),
                                value: text.into(),
                            });
                        }
                    } else {
                        parts(value, out);
                    }
                    return;
                }
            }
            out.push(Part {
                kind: "json".into(),
                mime: String::new(),
                value: serde_json::to_string(&clean_json(value)).unwrap_or_default(),
            });
        }
        _ => out.push(Part {
            kind: "json".into(),
            mime: String::new(),
            value: value.to_string(),
        }),
    }
}
fn content(value: &Value) -> &Value {
    value
        .get("content")
        .or_else(|| value.get("parts"))
        .or_else(|| value.get("text"))
        .unwrap_or(value)
}
fn instruction(value: &Value, instructions: &mut Vec<String>) {
    let mut extracted = Vec::new();
    parts(value, &mut extracted);
    let text = extracted
        .iter()
        .filter(|p| p.kind == "text" && !p.value.is_empty())
        .map(|p| p.value.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    if !text.is_empty() {
        instructions.push(text.chars().take(50).collect());
    }
}
fn interaction_entries<'a>(value: &'a Value, entries: &mut Vec<&'a Value>) {
    if let Some(values) = value.as_array() {
        for value in values {
            interaction_entries(value, entries);
        }
    } else if let Some(steps) = value.get("steps") {
        interaction_entries(steps, entries);
    } else {
        entries.push(value);
    }
}
pub fn derive_session_id(format: &str, body: &Value, scope: &str) -> Option<String> {
    let mut root = Root {
        version: "cpa-session-root-v1",
        format,
        caller_scope: scope.trim(),
        instructions: Vec::new(),
        user: Vec::new(),
        resource: String::new(),
    };
    match format {
        "gemini" | "antigravity" => {
            let body = body.get("request").unwrap_or(body);
            if let Some(resource) = body
                .get("cachedContent")
                .or_else(|| body.get("cached_content"))
                .and_then(Value::as_str)
            {
                root.resource = resource.trim().into();
            }
            if let Some(system) = body
                .get("systemInstruction")
                .or_else(|| body.get("system_instruction"))
            {
                instruction(content(system), &mut root.instructions);
            }
            if let Some(contents) = body.get("contents").and_then(Value::as_array) {
                for value in contents {
                    if value["role"].as_str().map(str::trim) == Some("user") {
                        parts(content(value), &mut root.user);
                        if !root.user.is_empty() {
                            break;
                        }
                    }
                }
            }
        }
        "interactions" | "gemini-interactions" => {
            if let Some(system) = body
                .get("system_instruction")
                .or_else(|| body.get("systemInstruction"))
            {
                instruction(content(system), &mut root.instructions);
            }
            if let Some(input) = body.get("input") {
                let mut entries = Vec::new();
                interaction_entries(input, &mut entries);
                for entry in entries {
                    if entry.is_string() {
                        parts(entry, &mut root.user);
                        break;
                    }
                    let role = entry["role"].as_str().unwrap_or("").trim();
                    let typ = entry["type"].as_str().unwrap_or("").trim();
                    if matches!(role, "system" | "developer")
                        || matches!(typ, "system_instruction" | "developer_instruction")
                    {
                        instruction(content(entry), &mut root.instructions);
                    } else if role == "user"
                        || typ == "user_input"
                        || ((typ == "message" || typ.is_empty()) && role.is_empty())
                    {
                        parts(content(entry), &mut root.user);
                        break;
                    }
                }
            }
        }
        "openai-response" | "openai-responses" | "codex" => {
            if let Some(system) = body.get("instructions") {
                instruction(system, &mut root.instructions);
            }
            if let Some(input) = body.get("input") {
                if input.is_string() {
                    parts(input, &mut root.user);
                } else if let Some(values) = input.as_array() {
                    for value in values {
                        match value["role"].as_str().unwrap_or("").trim() {
                            "system" | "developer" => {
                                instruction(&value["content"], &mut root.instructions)
                            }
                            "user" => {
                                parts(&value["content"], &mut root.user);
                                if !root.user.is_empty() {
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
        _ => {
            if format == "claude"
                && let Some(system) = body.get("system")
            {
                instruction(system, &mut root.instructions);
            }
            if let Some(messages) = body.get("messages").and_then(Value::as_array) {
                for value in messages {
                    match value["role"].as_str().unwrap_or("").trim() {
                        "system" | "developer" => {
                            instruction(&value["content"], &mut root.instructions)
                        }
                        "user" => {
                            parts(&value["content"], &mut root.user);
                            if !root.user.is_empty() {
                                break;
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    if root.user.is_empty() {
        return None;
    }
    let encoded = serde_json::to_string(&root)
        .ok()?
        .replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    Some(format!(
        "ctx:v1:{}",
        super::session::hex_digest(encoded.as_bytes())
    ))
}
