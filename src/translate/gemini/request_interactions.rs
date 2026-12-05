use super::{error, text, values};
use crate::core::ExecutionError;
use serde_json::{Value, json};

pub(super) fn convert(
    input: &Value,
    model: &str,
    antigravity: bool,
) -> Result<Value, ExecutionError> {
    let mut out = json!({"model":if input.get("model").is_some(){model}else{""},"contents":[]});
    if let Some(system) = input.get("system_instruction") {
        out["systemInstruction"] = if system.is_string() {
            json!({"parts":[{"text":system}]})
        } else if system.get("text").is_some() && system.get("parts").is_none() {
            json!({"parts":[{"text":system["text"]}]})
        } else {
            system.clone()
        };
    }
    if let Some(config) = input
        .get("generation_config")
        .or_else(|| input.get("generationConfig"))
    {
        let mut config = config.clone();
        camel(&mut config);
        if let Some(map) = config.as_object_mut() {
            map.remove("toolChoice");
            for key in ["thinkingLevel", "thinkingBudget", "includeThoughts"] {
                if let Some(value) = map.remove(key) {
                    map.entry("thinkingConfig").or_insert_with(|| json!({}))[key] = value;
                }
            }
        }
        out["generationConfig"] = config;
    }
    if let Some(tier) = input.get("service_tier") {
        out["service_tier"] = tier.clone();
    }
    let mut contents = Vec::new();
    let mut names = std::collections::BTreeMap::new();
    let detached = antigravity
        && crate::translate::common::signature::provider_for_model(model)
            != crate::translate::common::signature::Provider::Claude;
    let mut pending_signature = None::<Value>;
    let input_steps = if let Some(text) = input["input"].as_str() {
        vec![json!({"type":"user_input","content":[{"type":"text","text":text}]})]
    } else {
        values(&input["input"]).to_vec()
    };
    for step in input_steps {
        if detached && !matches!(text(&step["type"]), "thought" | "function_call") {
            flush_signature(&mut contents, &mut pending_signature);
        }
        match text(&step["type"]) {
            "user_input" | "model_output" | "message" => {
                let role = if step["type"] == "model_output"
                    || step["role"] == "assistant"
                    || step["role"] == "model"
                {
                    "model"
                } else {
                    "user"
                };
                let mut parts = Vec::new();
                if let Some(content) = step["content"].as_str() {
                    parts.push(json!({"text":content}));
                } else {
                    for part in values(&step["content"]) {
                        if let Some(converted) = content(part) {
                            parts.push(converted);
                        }
                    }
                }
                append(&mut contents, role, parts, antigravity);
            }
            "function_call" => {
                let id = step
                    .get("id")
                    .or_else(|| step.get("call_id"))
                    .cloned()
                    .unwrap_or(Value::Null);
                let name = text(&step["name"]);
                if let Some(id) = id.as_str() {
                    names.insert(id.to_owned(), name.to_owned());
                }
                let args = if let Some(raw) = step["arguments"].as_str() {
                    serde_json::from_str::<Value>(raw)
                        .map_err(|e| error(format!("invalid Interactions tool arguments: {e}")))?
                } else {
                    step.get("arguments").cloned().unwrap_or_else(|| json!({}))
                };
                let mut part = json!({"functionCall":{"name":name,"args":args}});
                if !id.is_null() {
                    part["functionCall"]["id"] = id;
                }
                let signature = ["signature", "thought_signature", "thoughtSignature"]
                    .iter()
                    .filter_map(|key| step.get(*key))
                    .find(|value| value.as_str().is_some_and(|raw| !raw.is_empty()));
                if detached {
                    if signature.is_some() && pending_signature.as_ref() != signature {
                        flush_signature(&mut contents, &mut pending_signature);
                    }
                    if let Some(signature) = signature.cloned().or_else(|| pending_signature.take())
                    {
                        part["thoughtSignature"] = signature;
                    }
                    pending_signature = None;
                } else if let Some(signature) = signature {
                    part["thoughtSignature"] = signature.clone();
                }
                append(&mut contents, "model", vec![part], antigravity);
            }
            "function_result" => {
                let id = text(&step["call_id"]);
                let name = step
                    .get("name")
                    .and_then(Value::as_str)
                    .or_else(|| names.get(id).map(String::as_str))
                    .unwrap_or(id);
                let result = step
                    .get("result")
                    .or_else(|| step.get("output"))
                    .cloned()
                    .unwrap_or(Value::Null);
                append(
                    &mut contents,
                    "user",
                    vec![
                        json!({"functionResponse":{"id":id,"name":name,"response":if antigravity {result} else if step["is_error"]==true{json!({"error":result})}else{json!({"result":result})}}}),
                    ],
                    antigravity,
                );
            }
            "thought" => {
                if detached
                    && let Some(signature) = ["signature", "thought_signature", "thoughtSignature"]
                        .iter()
                        .filter_map(|key| step.get(*key))
                        .find(|value| value.as_str().is_some_and(|raw| !raw.is_empty()))
                {
                    if pending_signature
                        .as_ref()
                        .is_some_and(|pending| pending != signature)
                    {
                        flush_signature(&mut contents, &mut pending_signature);
                    }
                    pending_signature = Some(signature.clone());
                }
                let summary = step
                    .get("summary")
                    .or_else(|| step.get("content"))
                    .unwrap_or(&Value::Null);
                let mut parts = Vec::new();
                for piece in values(summary) {
                    if let Some(fragment) = piece.get("text") {
                        let mut thought = json!({"text":fragment,"thought":true});
                        if !detached && let Some(signature) = step.get("signature") {
                            thought["thoughtSignature"] = signature.clone();
                        }
                        parts.push(thought);
                    }
                }
                append(&mut contents, "model", parts, antigravity);
            }
            "text" | "image" | "audio" | "video" | "document" => {
                if let Some(part) = content(&step) {
                    append(&mut contents, "user", vec![part], antigravity);
                }
            }
            _ => {
                if step.get("parts").is_some() {
                    append(
                        &mut contents,
                        if step["role"] == "model" {
                            "model"
                        } else {
                            "user"
                        },
                        values(&step["parts"]).to_vec(),
                        antigravity,
                    );
                }
            }
        }
    }
    flush_signature(&mut contents, &mut pending_signature);
    out["contents"] = json!(contents);
    if let Some(tools) = input.get("tools") {
        if let Some(items) = tools.as_array() {
            let mut converted = Vec::new();
            for tool in items {
                let kind = text(&tool["type"]);
                if let Some(name) = tool.get("name") {
                    let mut declaration = json!({"name":name});
                    for field in ["description", "parameters"] {
                        if let Some(value) = tool.get(field) {
                            declaration[field] = value.clone();
                        }
                    }
                    converted.push(json!({"functionDeclarations":[declaration]}));
                } else if matches!(
                    kind,
                    "google_search" | "web_search" | "code_execution" | "url_context"
                ) {
                    let key = match kind {
                        "google_search" | "web_search" => "googleSearch",
                        "code_execution" => "codeExecution",
                        _ => "urlContext",
                    };
                    converted.push(json!({key:tool.get(kind).or_else(||tool.get(key)).cloned().unwrap_or_else(||json!({}))}));
                } else {
                    let mut raw = tool.clone();
                    super::rename(&mut raw, "function_declarations", "functionDeclarations");
                    converted.push(raw);
                }
            }
            out["tools"] = json!(converted);
        } else {
            out["tools"] = tools.clone();
        }
    }
    Ok(out)
}
fn flush_signature(contents: &mut Vec<Value>, pending: &mut Option<Value>) {
    if let Some(signature) = pending.take() {
        append(
            contents,
            "model",
            vec![json!({"text":"","thoughtSignature":signature})],
            true,
        );
    }
}
fn append(contents: &mut Vec<Value>, role: &str, parts: Vec<Value>, merge_model: bool) {
    if parts.is_empty() {
        return;
    }
    if role == "user" || merge_model {
        if let Some(last) = contents.last_mut().filter(|turn| turn["role"] == role) {
            if let Some(existing) = last["parts"].as_array_mut() {
                existing.extend(parts);
                return;
            }
        }
    }
    contents.push(json!({"role":role,"parts":parts}));
}
fn content(part: &Value) -> Option<Value> {
    match text(&part["type"]) {
        "text" | "input_text" => part.get("text").map(|text| json!({"text":text})),
        "image" | "audio" | "video" | "document" => {
            let mime = part
                .get("mime_type")
                .or_else(|| part.get("mimeType"))
                .cloned()
                .unwrap_or(json!(match text(&part["type"]) {
                    "image" => "image/png",
                    "audio" => "audio/wav",
                    "video" => "video/mp4",
                    _ => "application/pdf",
                }));
            if let Some(data) = part.get("data") {
                Some(json!({"inlineData":{"mimeType":mime,"data":data}}))
            } else {
                part.get("uri")
                    .or_else(|| part.get("url"))
                    .map(|uri| json!({"fileData":{"mimeType":mime,"fileUri":uri}}))
            }
        }
        _ => None,
    }
}
fn camel(value: &mut Value) {
    match value {
        Value::Object(object) => {
            let old = std::mem::take(object);
            for (key, mut value) in old {
                camel(&mut value);
                let mut upper = false;
                let key = key
                    .chars()
                    .filter_map(|c| {
                        if c == '_' {
                            upper = true;
                            None
                        } else if upper {
                            upper = false;
                            Some(c.to_ascii_uppercase())
                        } else {
                            Some(c)
                        }
                    })
                    .collect();
                object.insert(key, value);
            }
        }
        Value::Array(items) => {
            for item in items {
                camel(item)
            }
        }
        _ => {}
    }
}
