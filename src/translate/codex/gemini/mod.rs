use super::util::*;
use crate::core::ExecutionError;
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};
pub fn request(model: &str, source: &Value, raw: &[u8]) -> Result<Value, ExecutionError> {
    let raw = std::str::from_utf8(raw).map_err(|e| error(e.to_string()))?;
    let mut out = json!({"model":model,"instructions":"","input":[],"parallel_tool_calls":true,"reasoning":{"effort":"medium"},"stream":true,"store":false,"include":["reasoning.encrypted_content"]});
    let mut input = Vec::new();
    if let Some(t) = tier(field(source, "service_tier")) {
        out["service_tier"] = json!(t)
    }
    let system = source
        .get("system_instruction")
        .or_else(|| source.get("systemInstruction"))
        .unwrap_or(&Value::Null);
    let parts: Vec<_> = arr(field(system, "parts"))
        .iter()
        .filter(|p| field(p, "thought") != &Value::Bool(true))
        .filter_map(|p| p.get("text").map(|t| text("user", s(t))))
        .collect();
    if !parts.is_empty() {
        input.push(message("developer", parts))
    }
    let declarations: Vec<&Value> = arr(field(source, "tools"))
        .iter()
        .flat_map(|t| {
            arr(t
                .get("functionDeclarations")
                .or_else(|| t.get("function_declarations"))
                .unwrap_or(&Value::Null))
        })
        .collect();
    let names = short_names(declarations.iter().map(|t| s(field(t, "name")).to_owned()));
    let mut pending = VecDeque::new();
    let mut seq = 0;
    let mut signatures = HashSet::new();
    let mut previous_role = "user";
    for (ti, turn) in arr(field(source, "contents")).iter().enumerate() {
        let mut role = match s(field(turn, "role")) {
            "model" | "assistant" => "assistant",
            "user" => "user",
            _ => previous_role,
        };
        let parts = arr(field(turn, "parts"));
        if parts.iter().any(|p| {
            p.get("functionResponse")
                .or_else(|| p.get("function_response"))
                .is_some()
        }) {
            role = "user"
        }
        previous_role = role;
        for (pi, part) in parts.iter().enumerate() {
            let thought = field(part, "thought") == &Value::Bool(true);
            if role == "assistant" {
                let signature = part
                    .get("thoughtSignature")
                    .or_else(|| part.get("thought_signature"))
                    .map(s)
                    .unwrap_or("");
                if let Some(signature) =
                    replay_signature(replay_target_model(model, source), signature)
                {
                    if signatures.insert(signature.clone()) {
                        let summary = if thought && !s(field(part, "text")).is_empty() {
                            vec![json!({"type":"summary_text","text":field(part,"text")})]
                        } else {
                            vec![]
                        };
                        input.push(json!({"type":"reasoning","encrypted_content":signature,"summary":summary}));
                    }
                }
            }
            if thought {
                continue;
            }
            if let Some(t) = part.get("text") {
                input.push(message(role, vec![text(role, s(t))]));
                continue;
            }
            if let Some(p) = content_part(part) {
                input.push(message(role, vec![p]));
                continue;
            }
            if let Some(call) = part
                .get("functionCall")
                .or_else(|| part.get("function_call"))
            {
                let id = call
                    .get("id")
                    .or_else(|| call.get("call_id"))
                    .map(s)
                    .unwrap_or("");
                let id = if id.trim().is_empty() {
                    seq += 1;
                    format!("call_gemini_{seq:016}")
                } else {
                    id.trim().to_owned()
                };
                pending.push_back(id.clone());
                let name = s(field(call, "name"));
                let arg = call.get("args").filter(|v| v.is_object());
                let args = arg
                    .map(|v| {
                        raw_string(
                            raw,
                            &[
                                "contents",
                                &ti.to_string(),
                                "parts",
                                &pi.to_string(),
                                if part.get("functionCall").is_some() {
                                    "functionCall"
                                } else {
                                    "function_call"
                                },
                                "args",
                            ],
                            v,
                        )
                    })
                    .unwrap_or_else(|| "{}".into());
                input.push(json!({"type":"function_call","name":names.get(name).cloned().unwrap_or_else(||short_name(name)),"arguments":args,"call_id":id}));
                continue;
            }
            if let Some(result) = part
                .get("functionResponse")
                .or_else(|| part.get("function_response"))
            {
                let id = result
                    .get("id")
                    .or_else(|| result.get("call_id"))
                    .map(s)
                    .unwrap_or("");
                let id = if id.trim().is_empty() {
                    pending.pop_front().unwrap_or_else(|| {
                        seq += 1;
                        format!("call_gemini_{seq:016}")
                    })
                } else {
                    pending.retain(|p| p != id);
                    id.to_owned()
                };
                let response = result.get("response").unwrap_or(&Value::Null);
                let output = raw_string(
                    raw,
                    &[
                        "contents",
                        &ti.to_string(),
                        "parts",
                        &pi.to_string(),
                        if part.get("functionResponse").is_some() {
                            "functionResponse"
                        } else {
                            "function_response"
                        },
                        "response",
                    ],
                    response,
                );
                input.push(json!({"type":"function_call_output","output":output,"call_id":id}));
            }
        }
    }
    out["input"] = Value::Array(input);
    if source.get("tools").is_some_and(Value::is_array) {
        out["tool_choice"] = json!("auto");
        let mut tools = Vec::new();
        for f in declarations {
            let mut tool = json!({"type":"function","strict":false});
            if let Some(name) = f.get("name") {
                tool["name"] = json!(
                    names
                        .get(s(name))
                        .cloned()
                        .unwrap_or_else(|| short_name(s(name)))
                )
            }
            copy(f, &mut tool, "description", "description");
            if let Some(schema) = f
                .get("parameters")
                .or_else(|| f.get("parametersJsonSchema"))
                .or_else(|| f.get("parameters_json_schema"))
                .filter(|v| v.is_object())
            {
                let mut schema = schema.clone();
                normalize_schema(&mut schema);
                tool["parameters"] = schema;
            }
            tools.push(tool)
        }
        out["tools"] = Value::Array(tools);
    }
    let config = source
        .get("generationConfig")
        .or_else(|| source.get("generation_config"))
        .unwrap_or(&Value::Null);
    for key in ["maxOutputTokens", "max_output_tokens"] {
        if let Some(v) = config.get(key).filter(|v| v.is_number()) {
            out["max_output_tokens"] = v.clone();
            break;
        }
    }
    if out.get("max_output_tokens").is_none() {
        for key in ["maxOutputTokens", "max_output_tokens", "max_tokens"] {
            if let Some(v) = source.get(key).filter(|v| v.is_number()) {
                out["max_output_tokens"] = v.clone();
                break;
            }
        }
    }
    let thinking = config
        .get("thinkingConfig")
        .or_else(|| config.get("thinking_config"))
        .unwrap_or(config);
    let effort = config
        .get("thinkingLevel")
        .or_else(|| config.get("thinking_level"))
        .or_else(|| thinking.get("thinkingLevel"))
        .or_else(|| thinking.get("thinking_level"));
    if let Some(e) = effort
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        out["reasoning"]["effort"] = json!(e.trim().to_lowercase())
    } else if let Some(budget) = thinking
        .get("thinkingBudget")
        .or_else(|| thinking.get("thinking_budget"))
        .and_then(Value::as_i64)
    {
        out["reasoning"]["effort"] = json!(budget_level(budget));
    }
    let tool_config = source
        .get("toolConfig")
        .or_else(|| source.get("tool_config"))
        .unwrap_or(&Value::Null);
    let config = tool_config
        .get("functionCallingConfig")
        .or_else(|| tool_config.get("function_calling_config"))
        .unwrap_or(&Value::Null);
    match s(field(config, "mode")).to_ascii_uppercase().as_str() {
        "NONE" => out["tool_choice"] = json!("none"),
        "ANY" => {
            let names = arr(config
                .get("allowedFunctionNames")
                .or_else(|| config.get("allowed_function_names"))
                .unwrap_or(&Value::Null));
            out["tool_choice"] = if names.len() == 1 {
                json!({"type":"function","name":short_name(s(&names[0]))})
            } else {
                json!("required")
            }
        }
        _ => {}
    }
    Ok(out)
}
pub(super) fn budget_level(budget: i64) -> &'static str {
    match budget {
        0 => "none",
        -1 => "auto",
        1..=1024 => "low",
        1025..=8192 => "medium",
        8193..=24576 => "high",
        _ => "xhigh",
    }
}
pub(super) fn content_part(part: &Value) -> Option<Value> {
    if let Some(data) = part.get("inlineData").or_else(|| part.get("inline_data")) {
        let mime = s(data
            .get("mimeType")
            .or_else(|| data.get("mime_type"))
            .unwrap_or(&Value::Null));
        let bytes = s(field(data, "data"));
        if bytes.is_empty() {
            return None;
        }
        return if mime.starts_with("image/") {
            Some(json!({"type":"input_image","image_url":format!("data:{mime};base64,{bytes}")}))
        } else if mime.starts_with("audio/") {
            let format = mime.strip_prefix("audio/").unwrap_or(mime);
            Some(json!({"type":"input_audio","input_audio":{"data":bytes,"format":format}}))
        } else {
            Some(
                json!({"type":"input_file","file_data":format!("data:{mime};base64,{bytes}"),"filename":"file"}),
            )
        };
    }
    if let Some(data) = part.get("fileData").or_else(|| part.get("file_data")) {
        let mime = s(data
            .get("mimeType")
            .or_else(|| data.get("mime_type"))
            .unwrap_or(&Value::Null));
        let url = s(data
            .get("fileUri")
            .or_else(|| data.get("file_uri"))
            .unwrap_or(&Value::Null));
        if !url.is_empty() {
            return Some(if mime.starts_with("image/") {
                json!({"type":"input_image","image_url":url})
            } else {
                json!({"type":"input_file","file_url":url})
            });
        }
    }
    None
}
