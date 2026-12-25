use super::{Pair, array, copy, error, first, kind, sanitize_id, sanitize_name, text};
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
    translate::common::summary,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};

pub fn convert(
    pair: Pair,
    model: &str,
    input: &Value,
    stream: bool,
    _context: &RequestContext,
    info: Option<&ModelInfo>,
    tool_search: bool,
) -> Result<Value, ExecutionError> {
    let max = if model.to_ascii_lowercase().contains("fable") {
        64000
    } else {
        32000
    };
    let max = match info
        .and_then(|info| info.metadata.get("max_completion_tokens"))
        .and_then(Value::as_i64)
    {
        Some(limit) if limit > 0 => {
            if model.to_ascii_lowercase().contains("fable") {
                limit.min(max)
            } else {
                limit
            }
        }
        _ => max,
    };
    let mut out = json!({"model":model,"max_tokens":max,"messages":[]});
    if pair != Pair::Interactions {
        out["metadata"] = json!({"user_id":user_id(input)});
    }
    match pair {
        Pair::OpenAiChat => chat(input, &mut out)?,
        Pair::OpenAiResponses => responses(input, &mut out, tool_search)?,
        Pair::Gemini => gemini(input, &mut out)?,
        Pair::Interactions => interactions(input, &mut out)?,
        Pair::Claude => return Ok(input.clone()),
    }
    if pair != Pair::Interactions || stream || input["stream"] == true {
        out["stream"] = json!(stream || (pair == Pair::Interactions && input["stream"] == true));
    }
    let source = match pair {
        Pair::OpenAiChat => "openai",
        Pair::OpenAiResponses => "openai-response",
        Pair::Gemini => "gemini",
        Pair::Interactions => "interactions",
        Pair::Claude => "claude",
    };
    let effort = match pair {
        Pair::OpenAiChat => input.get("reasoning_effort"),
        Pair::OpenAiResponses => input.pointer("/reasoning/effort"),
        Pair::Gemini => input
            .pointer("/generationConfig/thinkingConfig/thinkingLevel")
            .or_else(|| input.pointer("/generation_config/thinking_config/thinking_level")),
        Pair::Interactions => input
            .pointer("/reasoning/effort")
            .or_else(|| input.pointer("/generation_config/thinking_level")),
        Pair::Claude => None,
    };
    if let Some(level) = effort
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let adaptive = info
            .and_then(|m| m.thinking.as_ref())
            .is_some_and(|t| !t.levels.is_empty());
        if matches!(level, "none" | "off" | "disabled" | "false") {
            out["thinking"] = json!({"type":"disabled"});
        } else if adaptive || (pair == Pair::Interactions && matches!(level, "auto" | "adaptive")) {
            out["thinking"] = json!({"type":"adaptive"});
            if !matches!(level, "auto" | "adaptive") {
                out["output_config"]["effort"] = json!(match level {
                    "minimal" => "low",
                    "xhigh" => "high",
                    _ => level,
                });
            }
        } else if let Some(budget) = match level {
            "minimal" => Some(512),
            "low" => Some(1024),
            "medium" => Some(8192),
            "high" => Some(24576),
            "xhigh" => Some(32768),
            "auto" => Some(-1),
            _ => None,
        } {
            out["thinking"] = json!({"type":"enabled"});
            if budget > 0 {
                out["thinking"]["budget_tokens"] = json!(budget);
            }
        }
    }
    let visibility = summary::translated(input, source, "claude");
    summary::apply(&mut out, "claude", "claude", info, &visibility);
    Ok(out)
}

fn append(messages: &mut Vec<Value>, role: &str, content: Value, merge: bool) {
    if merge
        && messages
            .last()
            .is_some_and(|m| m["role"] == role && m["content"].is_array())
        && content.is_array()
    {
        messages.last_mut().unwrap()["content"]
            .as_array_mut()
            .unwrap()
            .extend(content.as_array().unwrap().iter().cloned());
    } else {
        messages.push(json!({"role":role,"content":content}));
    }
}
fn with_cache(mut target: Value, original: &Value) -> Value {
    if let Some(cache) = original.get("cache_control") {
        target["cache_control"] = cache.clone();
    }
    target
}
fn schema(value: Option<&Value>) -> Value {
    let mut value = value
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or_else(|| json!({"type":"object","properties":{}}));
    if value.get("type").is_none() {
        value["type"] = json!("object");
    }
    if value["type"] == "object" && value.get("properties").is_none() {
        value["properties"] = json!({});
    }
    value
}
fn tool(function: &Value, wrapper: &Value) -> Value {
    let mut out = json!({"name":sanitize_name(text(&function["name"])),"description":text(&function["description"]),"input_schema":schema(first(function,&["parameters","parametersJsonSchema","parameters_json_schema","input_schema"]))});
    if let Some(strict) = function
        .get("strict")
        .or_else(|| wrapper.get("strict"))
        .filter(|v| v.is_boolean())
    {
        out["strict"] = strict.clone();
    }
    if let Some(cache) = wrapper
        .get("cache_control")
        .or_else(|| function.get("cache_control"))
    {
        out["cache_control"] = cache.clone();
    }
    out
}
fn arguments(value: &Value) -> Value {
    if value.is_object() {
        value.clone()
    } else {
        value
            .as_str()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}))
    }
}
fn image(url: &str) -> Option<Value> {
    if let Some(data) = url.strip_prefix("data:") {
        let (mime, data) = data.split_once(";base64,")?;
        return Some(
            json!({"type":"image","source":{"type":"base64","media_type":mime,"data":data}}),
        );
    }
    if url.starts_with("https://") || url.starts_with("http://") {
        return Some(json!({"type":"image","source":{"type":"url","url":url}}));
    }
    None
}
fn openai_part(part: &Value) -> Option<Value> {
    let result = match kind(part) {
        "text" | "input_text" | "output_text" => {
            let s = text(&part["text"]);
            if s.trim().is_empty() {
                return None;
            }
            json!({"type":"text","text":s})
        }
        "image_url" => image(
            part["image_url"]
                .as_str()
                .unwrap_or_else(|| text(&part["image_url"]["url"])),
        )?,
        "input_image" => image(text(&part["image_url"]))?,
        "input_file" => {
            let data = text(&part["file_data"]);
            let (mime, data) = data.strip_prefix("data:")?.split_once(";base64,")?;
            json!({"type":"document","source":{"type":"base64","media_type":mime,"data":data}})
        }
        _ => return None,
    };
    Some(with_cache(result, part))
}
fn content(value: &Value) -> (Vec<Value>, bool) {
    if let Some(s) = value.as_str() {
        return (
            if s.trim().is_empty() {
                vec![]
            } else {
                vec![json!({"type":"text","text":s})]
            },
            false,
        );
    }
    let mut output = Vec::new();
    let mut dropped = false;
    for part in array(value) {
        if let Some(part) = openai_part(part) {
            output.push(part);
        } else if matches!(
            kind(part),
            "file" | "input_audio" | "input_image" | "input_file"
        ) {
            dropped = true;
        } else if let Some(cache) = part.get("cache_control") {
            if let Some(previous) = output.last_mut() {
                if previous.get("cache_control").is_none() {
                    previous["cache_control"] = cache.clone();
                }
            }
        }
    }
    (output, dropped)
}
fn chat(input: &Value, out: &mut Value) -> Result<(), ExecutionError> {
    if let Some(max) = first(input, &["max_tokens", "max_completion_tokens"])
        .filter(|v| v.as_i64().is_some_and(|v| v > 0))
    {
        out["max_tokens"] = max.clone();
    }
    copy(input, out, "top_p", "top_p");
    if let Some(stop) = input.get("stop") {
        let stops = if let Some(s) = stop.as_str() {
            vec![json!(s)]
        } else {
            array(stop)
                .iter()
                .filter(|v| v.as_str().is_some_and(|s| !s.is_empty()))
                .cloned()
                .collect()
        };
        if !stops.is_empty() {
            out["stop_sequences"] = json!(stops);
        }
    }
    let mut system = Vec::new();
    let mut messages = Vec::new();
    let mut emitted = HashSet::new();
    let latest: HashMap<&str, &Value> = array(&input["messages"])
        .iter()
        .filter(|m| m["role"] == "tool")
        .map(|m| (text(&m["tool_call_id"]), m))
        .collect();
    for message in array(&input["messages"]) {
        let role = text(&message["role"]);
        match role {
            "system" | "developer" => {
                let (mut blocks, _) = content(&message["content"]);
                if let Some(last) = blocks.last_mut() {
                    if last.get("cache_control").is_none() {
                        if let Some(cache) = message.get("cache_control") {
                            last["cache_control"] = cache.clone();
                        }
                    }
                }
                system.extend(blocks);
            }
            "user" | "assistant" => {
                let (mut blocks, dropped) = content(&message["content"]);
                if role == "user" && dropped && blocks.is_empty() {
                    return Err(error("user turn contains only unsupported attachments"));
                }
                if role == "assistant" {
                    for call in array(&message["tool_calls"]) {
                        if kind(call) == "function" {
                            blocks.push(json!({"type":"tool_use","id":sanitize_id(text(&call["id"])),"name":sanitize_name(text(&call["function"]["name"])),"input":arguments(&call["function"]["arguments"])}));
                        }
                    }
                }
                if let Some(last) = blocks.last_mut() {
                    if last.get("cache_control").is_none() {
                        if let Some(cache) = message.get("cache_control") {
                            last["cache_control"] = cache.clone();
                        }
                    }
                }
                append(&mut messages, role, json!(blocks), true);
            }
            "tool" => {
                let id = text(&message["tool_call_id"]);
                if !id.is_empty() && !emitted.insert(id) {
                    continue;
                }
                let message = latest.get(id).copied().unwrap_or(message);
                let value = &message["content"];
                let result = if value.is_array() {
                    let (mut blocks, _) = content(value);
                    for block in &mut blocks {
                        block.as_object_mut().unwrap().remove("cache_control");
                    }
                    json!(blocks)
                } else {
                    json!(text(value))
                };
                let result = with_cache(
                    json!({"type":"tool_result","tool_use_id":sanitize_id(id),"content":result}),
                    message,
                );
                append(&mut messages, "user", json!([result]), true);
            }
            _ => {}
        }
    }
    if messages.is_empty() && !system.is_empty() {
        messages.push(json!({"role":"user","content":[{"type":"text","text":""}]}));
    }
    out["messages"] = json!(messages);
    if !system.is_empty() {
        out["system"] = json!(system);
    }
    let tools: Vec<Value> = array(&input["tools"])
        .iter()
        .filter(|t| kind(t) == "function")
        .map(|t| tool(&t["function"], t))
        .collect();
    if !tools.is_empty() {
        out["tools"] = json!(tools);
    }
    choice(input, out);
    Ok(())
}
fn choice(input: &Value, out: &mut Value) {
    if let Some(choice) = input.get("tool_choice") {
        let ty = choice.as_str().unwrap_or_else(|| kind(choice));
        match ty {
            "none" | "auto" => out["tool_choice"] = json!({"type":ty}),
            "required" | "any" => out["tool_choice"] = json!({"type":"any"}),
            "function" | "tool" => {
                let name = choice
                    .get("function")
                    .and_then(|v| v.get("name"))
                    .unwrap_or(&choice["name"]);
                out["tool_choice"] = json!({"type":"tool","name":sanitize_name(text(name))});
            }
            "allowed_tools" => {
                let allowed = choice.get("allowed_tools").unwrap_or(choice);
                let names: HashSet<String> = array(&allowed["tools"])
                    .iter()
                    .map(|t| {
                        sanitize_name(
                            t.pointer("/function/name")
                                .and_then(Value::as_str)
                                .unwrap_or_else(|| text(&t["name"])),
                        )
                    })
                    .collect();
                if let Some(tools) = out["tools"].as_array_mut() {
                    tools.retain(|t| names.contains(text(&t["name"])));
                }
                out["tool_choice"] = json!({"type":if array(&out["tools"]).is_empty(){"none"}else if allowed["mode"]=="required"{"any"}else{"auto"}});
            }
            _ => {}
        }
    }
    if input["parallel_tool_calls"] == false && out.get("tools").is_some() {
        if out.get("tool_choice").is_none() {
            out["tool_choice"] = json!({"type":"auto"});
        }
        if out["tool_choice"]["type"] != "none" {
            out["tool_choice"]["disable_parallel_tool_use"] = json!(true);
        }
    }
}
fn responses(input: &Value, out: &mut Value, tool_search: bool) -> Result<(), ExecutionError> {
    copy(input, out, "max_output_tokens", "max_tokens");
    if input["service_tier"] == "priority" {
        out["speed"] = json!("fast");
    }
    super::responses_tools::translate(input, out, tool_search);
    Ok(())
}
fn gemini(input: &Value, out: &mut Value) -> Result<(), ExecutionError> {
    let config = first(input, &["generationConfig", "generation_config"]).unwrap_or(&Value::Null);
    for (names, target) in [
        (["maxOutputTokens", "max_output_tokens"], "max_tokens"),
        (["topP", "top_p"], "top_p"),
        (["topK", "top_k"], "top_k"),
        (["stopSequences", "stop_sequences"], "stop_sequences"),
    ] {
        if let Some(value) = first(config, &names) {
            out[target] = value.clone();
        }
    }
    copy(input, out, "service_tier", "service_tier");
    if let Some(config) = first(config, &["thinkingConfig", "thinking_config"]) {
        if let Some(budget) =
            first(config, &["thinkingBudget", "thinking_budget"]).and_then(Value::as_i64)
        {
            out["thinking"] = if budget == 0 {
                json!({"type":"disabled"})
            } else if budget < 0 {
                json!({"type":"enabled"})
            } else {
                json!({"type":"enabled","budget_tokens":budget})
            };
        }
    }
    let mut messages = Vec::new();
    let mut pending = VecDeque::new();
    let mut counter = 0;
    if let Some(system) = first(input, &["systemInstruction", "system_instruction"]) {
        let texts: Vec<&str> = array(&system["parts"])
            .iter()
            .filter(|p| p["thought"] != true)
            .filter_map(|p| p["text"].as_str())
            .collect();
        if !texts.is_empty() {
            append(
                &mut messages,
                "user",
                json!([{"type":"text","text":texts.join("\n")}]),
                false,
            );
        }
    }
    let boundary = messages.len();
    for turn in array(&input["contents"]) {
        let mut role = if turn["role"] == "model" || turn["role"] == "assistant" {
            "assistant"
        } else {
            "user"
        };
        let mut parts = Vec::new();
        let mut dropped = false;
        for part in array(&turn["parts"]) {
            if part["thought"] == true {
                continue;
            }
            if let Some(s) = part.get("text") {
                parts.push(json!({"type":"text","text":s}));
                continue;
            }
            if let Some(call) = first(part, &["functionCall", "function_call"]) {
                if role != "assistant" && !parts.is_empty() {
                    let merge = messages.len() > boundary;
                    append(&mut messages, role, json!(parts), merge);
                    parts = Vec::new();
                }
                role = "assistant";
                counter += 1;
                let id = first(call, &["id", "call_id"])
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("toolu_gemini_{counter:016}"));
                pending.push_back(id.clone());
                parts.push(json!({"type":"tool_use","id":id,"name":sanitize_name(text(&call["name"])),"input":arguments(&call["args"])}));
                continue;
            }
            if let Some(result) = first(part, &["functionResponse", "function_response"]) {
                if role != "user" && !parts.is_empty() {
                    let merge = messages.len() > boundary;
                    append(&mut messages, role, json!(parts), merge);
                    parts = Vec::new();
                }
                role = "user";
                let explicit = first(result, &["id", "call_id"])
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                let id = if let Some(id) = explicit {
                    pending.retain(|v| v != id);
                    id.to_owned()
                } else {
                    pending.pop_front().unwrap_or_else(|| {
                        counter += 1;
                        format!("toolu_gemini_{counter:016}")
                    })
                };
                let result = &result["response"];
                let value = result
                    .get("result")
                    .or_else(|| result.get("output"))
                    .unwrap_or(result);
                parts.push(json!({"type":"tool_result","tool_use_id":id,"content":if value.is_string(){text(value).to_owned()}else{value.to_string()}}));
                continue;
            }
            if let Some(data) = first(part, &["inlineData", "inline_data"]) {
                let mime = first(data, &["mimeType", "mime_type"])
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if mime.starts_with("image/") || mime == "application/pdf" {
                    parts.push(json!({"type":if mime.starts_with("image/"){"image"}else{"document"},"source":{"type":"base64","media_type":mime,"data":data["data"]}}));
                } else {
                    dropped = true;
                }
            }
            if let Some(data) = first(part, &["fileData", "file_data"]) {
                let url = first(data, &["fileUri", "file_uri"])
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if url.starts_with("http://") || url.starts_with("https://") {
                    parts.push(json!({"type":if text(&data["mimeType"]).starts_with("image/"){"image"}else{"document"},"source":{"type":"url","url":url}}));
                } else {
                    dropped = true;
                }
            }
        }
        if dropped && parts.is_empty() && role == "user" {
            return Err(error("user turn contains only unsupported attachments"));
        }
        if !parts.is_empty() {
            let merge = messages.len() > boundary;
            append(&mut messages, role, json!(parts), merge);
        }
    }
    for m in &mut messages {
        if m["role"] == "user" {
            if let Some(parts) = m["content"].as_array_mut() {
                parts.sort_by_key(|p| kind(p) != "tool_result");
            }
        }
    }
    out["messages"] = json!(messages);
    let mut tools = Vec::new();
    for group in array(&input["tools"]) {
        for decl in
            first(group, &["functionDeclarations", "function_declarations"]).map_or(&[][..], array)
        {
            let mut t = tool(decl, decl);
            normalize_schema(&mut t["input_schema"]);
            t["input_schema"]["$schema"] = json!("http://json-schema.org/draft-07/schema#");
            t["input_schema"]["additionalProperties"] = json!(false);
            tools.push(t);
        }
    }
    if !tools.is_empty() {
        out["tools"] = json!(tools);
    }
    if let Some(cfg) = first(input, &["toolConfig", "tool_config"])
        .and_then(|v| first(v, &["functionCallingConfig", "function_calling_config"]))
    {
        match text(&cfg["mode"]) {
            "AUTO" => out["tool_choice"] = json!({"type":"auto"}),
            "NONE" => out["tool_choice"] = json!({"type":"none"}),
            "ANY" => {
                let names = first(cfg, &["allowedFunctionNames", "allowed_function_names"])
                    .map_or(&[][..], array);
                out["tool_choice"] = if names.len() == 1 {
                    json!({"type":"tool","name":sanitize_name(text(&names[0]))})
                } else {
                    json!({"type":"any"})
                };
            }
            _ => {}
        }
    }
    Ok(())
}
fn normalize_schema(value: &mut Value) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(ty)) = map.get_mut("type") {
                *ty = ty.to_lowercase();
            }
            for v in map.values_mut() {
                normalize_schema(v);
            }
        }
        Value::Array(values) => {
            for v in values {
                normalize_schema(v);
            }
        }
        _ => {}
    }
}
fn interactions(input: &Value, out: &mut Value) -> Result<(), ExecutionError> {
    if let Some(system) = first(input, &["system_instruction", "systemInstruction"]) {
        let value = extract_text(system);
        if !value.is_empty() {
            out["system"] = json!(value);
        }
    }
    if let Some(config) = first(input, &["generation_config", "generationConfig"]) {
        for (names, target) in [
            (["max_output_tokens", "maxOutputTokens"], "max_tokens"),
            (["top_p", "topP"], "top_p"),
            (["temperature", "temperature"], "temperature"),
            (["stop_sequences", "stopSequences"], "stop_sequences"),
        ] {
            if let Some(value) = first(config, &names) {
                out[target] = value.clone();
            }
        }
        choice(config, out);
    }
    let mut messages = Vec::new();
    let steps = if input["input"].is_array() {
        array(&input["input"]).to_vec()
    } else {
        vec![input["input"].clone()]
    };
    for step in &steps {
        interaction_step(step, &mut messages)?;
    }
    out["messages"] = json!(messages);
    let mut tools = Vec::new();
    for t in array(&input["tools"]) {
        if matches!(kind(t), "function" | "") {
            let function = t.get("function").unwrap_or(t);
            let mut converted = tool(function, t);
            if function.get("description").is_none() {
                converted.as_object_mut().unwrap().remove("description");
            }
            tools.push(converted);
        }
    }
    if !tools.is_empty() {
        out["tools"] = json!(tools);
    }
    choice(input, out);
    Ok(())
}
fn interaction_step(step: &Value, messages: &mut Vec<Value>) -> Result<(), ExecutionError> {
    if let Some(steps) = step["steps"].as_array() {
        for nested in steps {
            interaction_step(nested, messages)?;
        }
        return Ok(());
    }
    let ty = kind(step);
    let role = if matches!(ty, "model_output" | "thought")
        || step["role"] == "assistant"
        || step["role"] == "model"
    {
        "assistant"
    } else {
        "user"
    };
    if ty == "function_call" {
        let id = first(step, &["call_id", "id", "tool_use_id"])
            .and_then(Value::as_str)
            .unwrap_or("toolu_interactions");
        append(
            messages,
            "assistant",
            json!([{"type":"tool_use","id":sanitize_id(id),"name":sanitize_name(text(&step["name"])),"input":arguments(&step["arguments"])}]),
            true,
        );
        return Ok(());
    }
    if ty == "function_result" {
        let id = first(step, &["call_id", "id", "tool_use_id"])
            .and_then(Value::as_str)
            .unwrap_or("toolu_interactions");
        let result = first(step, &["result", "output", "content"]).unwrap_or(&Value::Null);
        append(
            messages,
            "user",
            json!([{"type":"tool_result","tool_use_id":sanitize_id(id),"content":result.to_string()}]),
            true,
        );
        return Ok(());
    }
    let content = if step.is_string() {
        step
    } else {
        first(step, &["content", "parts", "text"]).unwrap_or(step)
    };
    let parts = if content.is_array() {
        array(content).to_vec()
    } else {
        vec![content.clone()]
    };
    let mut output = Vec::new();
    let mut dropped = false;
    for part in parts {
        if part.is_string() {
            output.push(json!({"type":"text","text":part}));
            continue;
        }
        match kind(&part) {
            "text" | "" => {
                if let Some(t) = part.get("text") {
                    output.push(json!({"type":"text","text":t}));
                }
            }
            "thinking" | "reasoning" if role == "assistant" => {
                output.push(json!({"type":"thinking","thinking":extract_text(&part)}))
            }
            "image" | "document" | "file" => {
                let mime = first(&part, &["mime_type", "mimeType", "media_type"])
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if let Some(data) = first(&part, &["data", "file_data"])
                    .and_then(Value::as_str)
                    .filter(|_| !mime.is_empty())
                {
                    output.push(json!({"type":if kind(&part)=="image"{"image"}else{"document"},"source":{"type":"base64","media_type":mime,"data":data}}));
                } else if let Some(url) = first(&part, &["uri", "file_uri", "url"])
                    .and_then(Value::as_str)
                    .filter(|s| s.starts_with("http://") || s.starts_with("https://"))
                {
                    output.push(json!({"type":if kind(&part)=="image"{"image"}else{"document"},"source":{"type":"url","url":url}}));
                } else {
                    dropped = true;
                }
            }
            "audio" | "video" => dropped = true,
            _ => {}
        }
    }
    if dropped && output.is_empty() && role == "user" {
        return Err(error("user turn contains only unsupported attachments"));
    }
    if !output.is_empty() {
        append(messages, role, json!(output), true);
    }
    Ok(())
}
fn extract_text(value: &Value) -> String {
    if let Some(text) = value.as_str() {
        return text.to_owned();
    }
    if let Some(text) = value
        .get("text")
        .or_else(|| value.get("thinking"))
        .and_then(Value::as_str)
    {
        return text.to_owned();
    }
    if let Some(v) = value.get("content") {
        return extract_text(v);
    }
    array(&value["parts"])
        .iter()
        .map(extract_text)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}
fn user_id(input: &Value) -> String {
    if let Some(value) = input
        .pointer("/metadata/user_id")
        .or_else(|| input.get("user"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        return value.to_owned();
    }
    let mut seed = String::new();
    for (keys, prefix) in [
        (&["prompt_cache_key"][..], "prompt_cache_key:"),
        (&["session_id", "sessionId"][..], "session_id:"),
        (&["conversation_id"][..], "conversation_id:"),
    ] {
        if let Some(value) = first(input, keys)
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            seed = format!("{prefix}{}", value.trim());
            break;
        }
    }
    if seed.is_empty() {
        let conversation = &input["conversation"];
        if let Some(id) = conversation
            .get("id")
            .or_else(|| conversation.as_str().map(|_| conversation))
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            seed = format!("conversation_id:{}", id.trim());
        }
    }
    if seed.is_empty() {
        let mut content = String::new();
        for m in array(&input["messages"]) {
            if m["role"] == "user" {
                content = if m["content"].is_string() {
                    text(&m["content"]).trim().to_owned()
                } else {
                    array(&m["content"])
                        .iter()
                        .filter(|p| kind(p) == "text")
                        .map(|p| text(&p["text"]).trim())
                        .filter(|s| !s.is_empty())
                        .collect::<Vec<_>>()
                        .join("\n")
                };
                if !content.is_empty() {
                    break;
                }
            }
        }
        if content.is_empty() {
            if let Some(s) = input["input"].as_str() {
                content = s.trim().to_owned();
            } else {
                for m in array(&input["input"]) {
                    if m["role"] == "user" || kind(m) == "message" {
                        content = extract_text(&json!({"parts":m["content"]}));
                        if !content.is_empty() {
                            break;
                        }
                    }
                }
            }
        }
        if content.is_empty() {
            for m in array(&input["contents"]) {
                if m["role"] != "model" {
                    content = extract_text(m);
                    if !content.is_empty() {
                        break;
                    }
                }
            }
        }
        if !content.is_empty() {
            seed = format!("content:{content}");
        }
    }
    if seed.is_empty() {
        if let Some(model) = input["model"].as_str() {
            seed = format!("model:{}", model.trim());
        }
        for name in [
            "instructions",
            "system",
            "systemInstruction",
            "system_instruction",
        ] {
            if let Some(value) = input.get(name) {
                seed.push_str(&format!(
                    ";{name}:{}",
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string())
                ));
            }
        }
    }
    if seed.is_empty() {
        "unknown".into()
    } else {
        format!("{:x}", Sha256::digest(seed.as_bytes()))
    }
}
