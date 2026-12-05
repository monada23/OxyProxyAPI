use super::{
    gemini::{budget_level, content_part},
    util::*,
};
use crate::core::ExecutionError;
use serde_json::{Value, json};
use std::collections::HashSet;
pub fn request(
    model: &str,
    source: &Value,
    raw: &[u8],
    stream: bool,
) -> Result<Value, ExecutionError> {
    let raw = std::str::from_utf8(raw).map_err(|e| error(e.to_string()))?;
    let mut out = json!({"model":model,"instructions":"","store":false,"input":[]});
    if stream || field(source, "stream") == &Value::Bool(true) {
        out["stream"] = json!(true)
    }
    let config = source
        .get("generation_config")
        .or_else(|| source.get("generationConfig"))
        .unwrap_or(&Value::Null);
    if let Some(reasoning) = config.get("reasoning").or_else(|| source.get("reasoning")) {
        out["reasoning"] = reasoning.clone()
    }
    for (from, to) in [
        ("max_output_tokens", "max_output_tokens"),
        ("maxOutputTokens", "max_output_tokens"),
        ("max_completion_tokens", "max_output_tokens"),
        ("maxCompletionTokens", "max_output_tokens"),
        ("max_tokens", "max_output_tokens"),
        ("temperature", "temperature"),
        ("top_p", "top_p"),
        ("topP", "top_p"),
        ("presence_penalty", "presence_penalty"),
        ("presencePenalty", "presence_penalty"),
        ("frequency_penalty", "frequency_penalty"),
        ("frequencyPenalty", "frequency_penalty"),
        ("parallel_tool_calls", "parallel_tool_calls"),
        ("parallelToolCalls", "parallel_tool_calls"),
        ("response_format", "response_format"),
        ("responseFormat", "response_format"),
        ("text", "text"),
        ("truncation", "truncation"),
        ("tool_choice", "tool_choice"),
        ("toolChoice", "tool_choice"),
        ("service_tier", "service_tier"),
        ("serviceTier", "service_tier"),
    ] {
        if out.get(to).is_none() {
            copy(config, &mut out, from, to)
        }
    }
    let thinking = config
        .get("thinking_config")
        .or_else(|| config.get("thinkingConfig"))
        .unwrap_or(config);
    if let Some(effort) = config
        .get("thinking_level")
        .or_else(|| config.get("thinkingLevel"))
        .or_else(|| thinking.get("thinking_level"))
        .or_else(|| thinking.get("thinkingLevel"))
        .and_then(Value::as_str)
    {
        if out.get("reasoning").is_none() {
            out["reasoning"] = json!({})
        }
        out["reasoning"]["effort"] = json!(effort.trim().to_lowercase())
    } else if let Some(budget) = thinking
        .get("thinking_budget")
        .or_else(|| thinking.get("thinkingBudget"))
        .and_then(Value::as_i64)
    {
        if out.get("reasoning").is_none() {
            out["reasoning"] = json!({})
        }
        out["reasoning"]["effort"] = json!(budget_level(budget))
    }
    let mut input = Vec::new();
    let system = source
        .get("system_instruction")
        .or_else(|| source.get("systemInstruction"))
        .unwrap_or(&Value::Null);
    let system = if system.is_string() {
        s(system).to_owned()
    } else if system.get("text").is_some() {
        s(field(system, "text")).to_owned()
    } else {
        arr(field(system, "parts"))
            .iter()
            .filter_map(|p| p.get("text").and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join("\n")
    };
    if !system.is_empty() {
        input.push(message("developer", vec![text("developer", &system)]))
    }
    let mut signatures = HashSet::new();
    let mut path = vec!["input".to_owned()];
    append(
        &mut input,
        field(source, "input"),
        "user",
        replay_target_model(model, source),
        raw,
        &mut path,
        &mut signatures,
    )?;
    out["input"] = Value::Array(input);
    for key in [
        "service_tier",
        "prompt_cache_key",
        "text",
        "parallel_tool_calls",
        "tool_choice",
        "include",
        "metadata",
        "max_output_tokens",
    ] {
        if out.get(key).is_none() {
            copy(source, &mut out, key, key)
        }
    }
    if let Some(tools) = source.get("tools") {
        if tools.is_array() {
            let mut converted = Vec::new();
            for tool in arr(tools) {
                let decls = tool
                    .get("function_declarations")
                    .or_else(|| tool.get("functionDeclarations"));
                if let Some(decls) = decls {
                    for f in arr(decls) {
                        converted.push(function_tool(f))
                    }
                } else if s(field(tool, "type")) == "function" || tool.get("name").is_some() {
                    converted.push(function_tool(tool.get("function").unwrap_or(tool)))
                } else {
                    converted.push(tool.clone())
                }
            }
            out["tools"] = Value::Array(converted);
            if out.get("tool_choice").is_none() {
                out["tool_choice"] = json!("auto")
            }
        } else {
            out["tools"] = tools.clone()
        }
    }
    if out.get("include").is_none() {
        out["include"] = json!(["reasoning.encrypted_content"])
    } else if let Some(values) = out.get_mut("include").and_then(Value::as_array_mut) {
        if !values.iter().any(|v| s(v) == "reasoning.encrypted_content") {
            values.push(json!("reasoning.encrypted_content"))
        }
    }
    Ok(out)
}
fn append(
    items: &mut Vec<Value>,
    step: &Value,
    default_role: &str,
    model: &str,
    raw: &str,
    path: &mut Vec<String>,
    signatures: &mut HashSet<String>,
) -> Result<(), ExecutionError> {
    if step.is_null() {
        return Ok(());
    }
    if let Some(a) = step.as_array() {
        for (i, part) in a.iter().enumerate() {
            path.push(i.to_string());
            append(items, part, default_role, model, raw, path, signatures)?;
            path.pop();
        }
        return Ok(());
    }
    if let Some(text_value) = step.as_str() {
        items.push(message(default_role, vec![text(default_role, text_value)]));
        return Ok(());
    }
    let role = match s(field(step, "role")) {
        "model" | "assistant" => "assistant",
        "system" | "developer" => "developer",
        "user" => "user",
        _ => default_role,
    };
    if let Some(steps) = step.get("steps") {
        path.push("steps".into());
        append(items, steps, role, model, raw, path, signatures)?;
        path.pop();
        return Ok(());
    }
    match s(field(step, "type")) {
        "function_call" => {
            let mut item = json!({"type":"function_call"});
            if let Some(name) = step.get("name") {
                item["name"] = json!(short_name(s(name)))
            }
            if let Some(id) = step.get("call_id").or_else(|| step.get("id")) {
                item["call_id"] = id.clone()
            }
            for key in ["arguments", "args"] {
                if let Some(value) = step.get(key) {
                    let mut path: Vec<&str> = path.iter().map(String::as_str).collect();
                    path.push(key);
                    item["arguments"] = json!(raw_string(raw, &path, value));
                    break;
                }
            }
            items.push(item)
        }
        "function_result" | "function_call_output" => {
            let mut item = json!({"type":"function_call_output"});
            if let Some(id) = step.get("call_id").or_else(|| step.get("id")) {
                item["call_id"] = id.clone()
            }
            for key in ["result", "output"] {
                if let Some(value) = step.get(key) {
                    let mut path: Vec<&str> = path.iter().map(String::as_str).collect();
                    path.push(key);
                    item["output"] = json!(raw_string(raw, &path, value));
                    break;
                }
            }
            items.push(item)
        }
        "thought" | "reasoning" => {
            let signature = step
                .get("signature")
                .or_else(|| step.get("thought_signature"))
                .or_else(|| step.get("thoughtSignature"))
                .map(s)
                .unwrap_or("");
            if let Some(signature) = replay_signature(model, signature) {
                if signatures.insert(signature.clone()) {
                    let content = step
                        .get("text")
                        .or_else(|| step.get("content"))
                        .map(s)
                        .unwrap_or("");
                    let summary = if content.is_empty() {
                        vec![]
                    } else {
                        vec![json!({"type":"summary_text","text":content})]
                    };
                    items.push(
                        json!({"type":"reasoning","encrypted_content":signature,"summary":summary}),
                    );
                }
            }
        }
        _ => {
            let role = if matches!(s(field(step, "type")), "model_output" | "assistant") {
                "assistant"
            } else {
                role
            };
            if let Some(content) = step.get("content") {
                if let Some(value) = content.as_str() {
                    items.push(message(role, vec![text(role, value)]))
                } else {
                    let parts: Vec<&Value> = if content.is_array() {
                        arr(content).iter().collect()
                    } else {
                        vec![content]
                    };
                    let mut dropped = false;
                    let before = items.len();
                    for part in parts {
                        if let Some(p) = part.get("text") {
                            items.push(message(role, vec![text(role, s(p))]));
                        } else if let Some(p) = content_part(part).or_else(|| media(part)) {
                            items.push(message(role, vec![p]));
                        } else if matches!(
                            s(field(part, "type")),
                            "image" | "video" | "audio" | "document" | "file"
                        ) {
                            dropped = true
                        }
                    }
                    if role == "user" && dropped && before == items.len() {
                        return Err(error(
                            "unsupported content: user turn contains no supported content",
                        ));
                    }
                }
            } else if let Some(value) = step.get("text") {
                items.push(message(role, vec![text(role, s(value))]));
            }
        }
    }
    Ok(())
}
fn function_tool(f: &Value) -> Value {
    let mut t = f.clone();
    if let Some(map) = t.as_object_mut() {
        map.remove("input_schema");
        map.remove("parametersJsonSchema");
        map.remove("parameters_json_schema");
    }
    t["type"] = json!("function");
    t["name"] = json!(short_name(s(field(f, "name"))));
    let mut schema = f
        .get("parameters")
        .or_else(|| f.get("parametersJsonSchema"))
        .or_else(|| f.get("parameters_json_schema"))
        .or_else(|| f.get("input_schema"))
        .cloned()
        .unwrap_or(json!({"type":"object","properties":{}}));
    normalize_schema(&mut schema);
    t["parameters"] = schema;
    t["strict"] = json!(false);
    t
}
fn media(part: &Value) -> Option<Value> {
    let ty = s(field(part, "type"));
    if ty == "image_url" {
        return Some(
            json!({"type":"input_image","image_url":part.pointer("/image_url/url").unwrap_or(&Value::Null)}),
        );
    }
    if ty == "input_audio" {
        return Some(part.clone());
    }
    let url = ["url", "file_uri", "fileUri", "uri"]
        .iter()
        .find_map(|key| {
            part.get(key)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        });
    let mime = s(part
        .get("mime_type")
        .or_else(|| part.get("mimeType"))
        .unwrap_or(&Value::Null));
    let data = s(field(part, "data"));
    match ty{"image"=>url.map(|url|json!({"type":"input_image","image_url":url})).or_else(||if !mime.is_empty()&&!data.is_empty(){Some(json!({"type":"input_image","image_url":format!("data:{mime};base64,{data}")}))}else{None}),"audio"=>if !data.is_empty(){Some(json!({"type":"input_audio","input_audio":{"data":data,"format":mime.strip_prefix("audio/").unwrap_or(mime)}}))}else{None},"file"|"document"|"video"=>url.map(|url|json!({"type":"input_file","file_url":url})).or_else(||if !data.is_empty(){Some(json!({"type":"input_file","file_data":format!("data:{mime};base64,{data}")}))}else{None}),_=>None}
}
