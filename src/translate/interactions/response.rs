// MIT: Interactions response mappings from CLIProxyAPI 1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd.
use super::{arr, encode, gemini, text};
use crate::core::{ExecutionError, RequestContext};
use crate::registry::ModelInfo;
use bytes::Bytes;
use serde_json::{Value, json};

pub(super) struct ToolIdentity {
    name: String,
    namespace: String,
    pub custom: bool,
}

pub(super) fn tool_identities(
    original: &[u8],
    model: &str,
) -> std::collections::BTreeMap<String, ToolIdentity> {
    let Ok(request) = serde_json::from_slice::<Value>(original) else {
        return Default::default();
    };
    gemini::response_tool_identities(&request)
        .into_iter()
        .map(|(name, (local, namespace, custom))| {
            (
                super::antigravity_tool_name(model, &name, true),
                ToolIdentity {
                    name: local.into(),
                    namespace: namespace.into(),
                    custom,
                },
            )
        })
        .collect()
}

pub(super) fn custom_input(arguments: &str) -> String {
    serde_json::from_str::<Value>(arguments)
        .ok()
        .and_then(|value| {
            value
                .get("input")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| arguments.into())
}

pub(super) fn restore_item(
    item: &mut Value,
    model: &str,
    tools: &std::collections::BTreeMap<String, ToolIdentity>,
) {
    if item["type"] != "function_call" {
        return;
    }
    let raw_name = text(&item["name"]);
    if let Some(identity) = tools.get(raw_name) {
        item["name"] = json!(identity.name);
        if !identity.namespace.is_empty() {
            item["namespace"] = json!(identity.namespace);
        }
        if identity.custom {
            item["type"] = json!("custom_tool_call");
            let input = custom_input(text(&item["arguments"]));
            item.as_object_mut().unwrap().remove("arguments");
            item["input"] = json!(input);
        }
    } else {
        item["name"] = json!(super::antigravity_tool_name(model, raw_name, false));
    }
}

pub(super) fn usage(root: &Value) -> &Value {
    [
        "/interaction/usage",
        "/usage",
        "/metadata/total_usage",
        "/metadata/usage",
        "/interaction/metadata/total_usage",
        "/interaction/metadata/usage",
    ]
    .iter()
    .find_map(|path| root.pointer(path))
    .unwrap_or(&Value::Null)
}
pub(super) fn number(value: &Value, names: &[&str]) -> Option<i64> {
    names.iter().find_map(|name| value.get(*name)).map(|v| {
        v.as_i64()
            .or_else(|| v.as_str().and_then(|v| v.parse().ok()))
            .unwrap_or(0)
    })
}
pub(super) fn signature(step: &Value) -> &str {
    [
        "/signature",
        "/thought_signature",
        "/thoughtSignature",
        "/extra_content/google/thought_signature",
    ]
    .iter()
    .find_map(|path| {
        step.pointer(path)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    })
    .unwrap_or("")
}
pub(super) fn reasoning_signature(step: &Value) -> &str {
    let valid = |raw: &str| {
        raw.starts_with("sealed.v1.")
            || crate::translate::openai::valid_gpt_signature(raw)
            || crate::translate::common::signature::detect(raw)
                != crate::translate::common::signature::Provider::Unknown
    };
    for key in [
        "encrypted_content",
        "signature",
        "thought_signature",
        "thoughtSignature",
    ] {
        if let Some(raw) = step.get(key).and_then(Value::as_str) {
            if valid(raw.trim())
                || (key == "signature"
                    && step["signature_type"] == "openai"
                    && devin_openai_signature(raw))
            {
                return raw.trim();
            }
        }
    }
    for part in arr(&step["content"]) {
        let raw = signature(part);
        if valid(raw.trim()) {
            return raw.trim();
        }
    }
    ""
}
pub(crate) fn devin_openai_signature(raw: &str) -> bool {
    raw.len() <= 32 * 1024 * 1024
        && serde_json::from_str::<Value>(raw).ok().is_some_and(|v| {
            v.as_array().is_some_and(|items| {
                !items.is_empty()
                    && items.iter().all(|item| {
                        item.is_object()
                            && item["type"] == "reasoning"
                            && item["encrypted_content"]
                                .as_str()
                                .is_some_and(crate::translate::openai::valid_gpt_signature)
                    })
            })
        })
}
pub(super) fn texts(content: &Value) -> Vec<&str> {
    if let Some(s) = content.as_str() {
        return vec![s];
    }
    arr(content)
        .iter()
        .filter_map(|p| {
            p.get("text")
                .or_else(|| p.pointer("/content/text"))
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
        .collect()
}
pub(super) fn args(step: &Value) -> String {
    step.get("arguments")
        .or_else(|| step.get("args"))
        .map(|v| {
            v.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string())
        })
        .unwrap_or_else(|| "{}".into())
}
pub(super) fn tool_id(step: &Value) -> &str {
    step.get("call_id")
        .or_else(|| step.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("")
}
pub(super) fn finish(interaction: &Value) -> &str {
    match text(&interaction["finish_reason"]) {
        "content_filter" => "content_filter",
        "length" | "max_tokens" => "length",
        _ if interaction["status"] == "incomplete" => "length",
        _ => "stop",
    }
}
pub(super) fn chat_usage(usage: &Value) -> Option<Value> {
    if usage.is_null() {
        return None;
    }
    let mut out = json!({});
    for (names, path) in [
        (&["input_tokens", "total_input_tokens"][..], "prompt_tokens"),
        (
            &["output_tokens", "total_output_tokens"][..],
            "completion_tokens",
        ),
        (&["total_tokens"][..], "total_tokens"),
    ] {
        if let Some(n) = number(usage, names) {
            out[path] = json!(n);
        }
    }
    if let Some(n) = number(usage, &["cached_tokens", "total_cached_tokens"]) {
        out["prompt_tokens_details"] = json!({"cached_tokens":n});
    }
    if let Some(n) = number(usage, &["reasoning_tokens", "total_thought_tokens"]) {
        out["completion_tokens_details"] = json!({"reasoning_tokens":n});
    }
    Some(out)
}
pub(super) fn responses_usage(usage: &Value) -> Value {
    let input = number(usage, &["input_tokens", "total_input_tokens"]).unwrap_or(0);
    let output = number(usage, &["output_tokens", "total_output_tokens"]).unwrap_or(0);
    let mut out = json!({"input_tokens":input,"output_tokens":output,"total_tokens":number(usage,&["total_tokens"]).unwrap_or(input+output)});
    if let Some(n) = number(usage, &["cached_tokens", "total_cached_tokens"]) {
        out["input_tokens_details"] = json!({"cached_tokens":n});
    }
    if let Some(n) = number(usage, &["reasoning_tokens", "total_thought_tokens"]) {
        out["output_tokens_details"] = json!({"reasoning_tokens":n});
    }
    out
}
pub(super) fn claude_usage(usage: &Value) -> Value {
    let mut out = json!({"input_tokens":0,"output_tokens":0});
    let output = number(usage, &["output_tokens", "total_output_tokens"]);
    let mut total_output = output.unwrap_or(0);
    if let Some(thought) =
        number(usage, &["reasoning_tokens", "total_thought_tokens"]).filter(|v| *v > 0)
    {
        let separate = output.is_none()
            || if let Some(total) = number(usage, &["total_tokens"]).filter(|v| *v > 0) {
                number(
                    usage,
                    &["total_input_tokens", "input_tokens", "prompt_tokens"],
                )
                .is_none_or(|input| input + total_output != total)
            } else {
                usage.get("output_tokens").is_none()
            };
        if separate {
            total_output += thought;
        }
    }
    out["output_tokens"] = json!(total_output);
    let read = number(
        usage,
        &[
            "cache_read_input_tokens",
            "cache_read_tokens",
            "cached_tokens",
            "total_cached_tokens",
        ],
    )
    .unwrap_or(0);
    let write = number(
        usage,
        &[
            "cache_creation_input_tokens",
            "cache_creation_tokens",
            "cache_write_tokens",
        ],
    )
    .unwrap_or(0);
    out["input_tokens"] = json!(number(usage, &["input_tokens"]).unwrap_or_else(|| {
        (number(usage, &["total_input_tokens", "prompt_tokens"]).unwrap_or(0)
            - read.max(0)
            - write.max(0))
        .max(0)
    }));
    if read > 0 {
        out["cache_read_input_tokens"] = json!(read);
    }
    if write > 0 {
        out["cache_creation_input_tokens"] = json!(write);
    }
    out
}
pub(super) fn gemini_usage(usage: &Value) -> Option<Value> {
    if usage.is_null() {
        return None;
    }
    let mut out = json!({});
    let input = number(usage, &["input_tokens", "total_input_tokens"]);
    let output = number(usage, &["output_tokens", "total_output_tokens"]);
    let thought = number(usage, &["reasoning_tokens", "total_thought_tokens"]);
    if let Some(n) = input {
        out["promptTokenCount"] = json!(n);
        out["promptTokensDetails"] = json!([{"modality":"TEXT","tokenCount":n}]);
    }
    if let Some(n) = output {
        out["candidatesTokenCount"] = json!(n);
    }
    if let Some(n) = thought {
        out["thoughtsTokenCount"] = json!(n);
    }
    if let Some(n) = number(usage, &["total_tokens"]).or_else(|| {
        (input.is_some() || output.is_some() || thought.is_some())
            .then(|| input.unwrap_or(0) + output.unwrap_or(0) + thought.unwrap_or(0))
    }) {
        out["totalTokenCount"] = json!(n);
    }
    if let Some(n) = number(usage, &["cached_tokens", "total_cached_tokens"]) {
        out["cachedContentTokenCount"] = json!(n);
    }
    Some(out)
}
fn media_url(part: &Value) -> String {
    if let Some(uri) = part
        .get("uri")
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
    {
        return uri.into();
    }
    if let Some(data) = part
        .get("data")
        .and_then(Value::as_str)
        .filter(|v| !v.is_empty())
    {
        return format!(
            "data:{};base64,{data}",
            part["mime_type"]
                .as_str()
                .unwrap_or("application/octet-stream")
        );
    }
    String::new()
}
pub(super) fn response_item(step: &Value) -> Option<Value> {
    match text(&step["type"]) {
        "model_output" => {
            let content = if let Some(text) = step["content"].as_str() {
                vec![json!({"type":"output_text","text":text})]
            } else {
                arr(&step["content"]).iter().filter_map(|part| {
                    match text(&part["type"]) {
                        "text" | "" if part.get("text").is_some() => Some(json!({"type":"output_text","text":part["text"]})),
                        "image" => { let mut p=json!({"type":"output_image"});let uri=media_url(part);if !uri.is_empty(){p["image_url"]=json!(uri);}Some(p) },
                        "audio" => Some(json!({"type":"output_text","text":format!("Audio content: inline data (Format: {})", text(&part["mime_type"]).split('/').next_back().unwrap_or(""))})),
                        "video"|"document" => {let mut p=json!({"type":"output_file"});let uri=media_url(part);if !uri.is_empty(){p["file_data"]=json!(uri);}if let Some(name)=part.get("filename"){p["filename"]=name.clone();}Some(p)},
                        _ => None,
                    }
                }).collect()
            };
            let mut item = json!({"type":"message","role":"assistant","content":content});
            if let Some(id) = step.get("id").or_else(|| step.get("step_id")) {
                item["id"] = id.clone();
            }
            Some(item)
        }
        "thought" => {
            let mut item = json!({"type":"reasoning","summary":texts(&step["content"]).iter().map(|s|json!({"type":"summary_text","text":s})).collect::<Vec<_>>()});
            let sig = reasoning_signature(step);
            if !sig.is_empty() {
                item["encrypted_content"] = json!(sig);
            }
            Some(item)
        }
        "function_call" => Some(
            json!({"type":"function_call","call_id":tool_id(step),"name":step["name"],"arguments":args(step),"status":"completed"}),
        ),
        _ => None,
    }
}
pub(super) fn gemini_parts(step: &Value) -> Vec<Value> {
    match text(&step["type"]) {
        "function_call" => {
            let raw = args(step);
            let args = serde_json::from_str::<Value>(&raw)
                .ok()
                .filter(Value::is_object)
                .unwrap_or_else(|| json!({}));
            let mut p = json!({"functionCall":{"name":step["name"],"args":args}});
            if !tool_id(step).is_empty() {
                p["functionCall"]["id"] = json!(tool_id(step));
            }
            if !signature(step).is_empty() {
                p["thoughtSignature"] = json!(signature(step));
            }
            vec![p]
        }
        "function_result" => {
            let result = step
                .get("result")
                .or_else(|| step.get("response"))
                .cloned()
                .unwrap_or_else(|| json!({}));
            let mut p = json!({"functionResponse":{"name":step["name"],"response":if result.is_object(){result}else{json!({"result":result})}}});
            if !tool_id(step).is_empty() {
                p["functionResponse"]["id"] = json!(tool_id(step));
            }
            vec![p]
        }
        _ => {
            let thought = step["type"] == "thought";
            let content = step
                .get("content")
                .or_else(|| step.get("summary"))
                .unwrap_or(&Value::Null);
            let mut parts = if let Some(s) = content.as_str() {
                vec![json!({"text":s})]
            } else {
                arr(content)
                    .iter()
                    .filter_map(|p| {
                        if let Some(s) = p.get("text") {
                            Some(json!({"text":s}))
                        } else if let Some(data) = p.get("data") {
                            Some(json!({"inlineData":{"mimeType":p["mime_type"],"data":data}}))
                        } else {
                            p.get("uri").map(
                                |uri| json!({"fileData":{"mimeType":p["mime_type"],"fileUri":uri}}),
                            )
                        }
                    })
                    .collect::<Vec<_>>()
            };
            if thought {
                for p in &mut parts {
                    p["thought"] = json!(true);
                }
                let sig = signature(step);
                if !sig.is_empty() {
                    if parts.is_empty() {
                        parts.push(json!({"text":"","thought":true}));
                    }
                    parts.last_mut().unwrap()["thoughtSignature"] = json!(sig);
                }
            }
            parts
        }
    }
}
pub(super) fn gemini_finish(interaction: &Value) -> &str {
    match text(&interaction["finish_reason"]) {
        "safety" | "content_filter" => "SAFETY",
        "recitation" => "RECITATION",
        "max_tokens" | "max_output_tokens" | "length" => "MAX_TOKENS",
        _ if interaction["status"] == "incomplete" => "MAX_TOKENS",
        _ => "STOP",
    }
}
pub(super) fn gemini_chunk(
    id: &str,
    model: &str,
    parts: Vec<Value>,
    finish: &str,
    usage: &Value,
) -> Value {
    let mut out = json!({"candidates":[{"index":0,"content":{"role":"model","parts":parts}}]});
    if !id.is_empty() {
        out["responseId"] = json!(id);
    }
    if !model.is_empty() {
        out["modelVersion"] = json!(model);
    }
    if !finish.is_empty() {
        out["candidates"][0]["finishReason"] = json!(finish);
    }
    if let Some(usage) = gemini_usage(usage) {
        out["usageMetadata"] = usage;
    }
    out
}
pub fn translate_nonstream(
    source: &str,
    model: &str,
    original: Bytes,
    translated: Bytes,
    raw: Bytes,
    _context: &RequestContext,
    _info: Option<&ModelInfo>,
) -> Result<Bytes, ExecutionError> {
    if source == super::INTERACTIONS {
        return Ok(raw);
    }
    let root: Value = serde_json::from_slice(&raw).map_err(|e| gemini::error(e.to_string()))?;
    let interaction = root.get("interaction").unwrap_or(&root);
    let mut output = render(source, model, interaction, usage(&root))?;
    if matches!(source, "openai-response" | "openai-responses" | "codex") {
        let request = if original.is_empty() {
            &translated
        } else {
            &original
        };
        let identities = tool_identities(request, model);
        if let Some(items) = output.get_mut("output").and_then(Value::as_array_mut) {
            for item in items {
                restore_item(item, model, &identities);
            }
        }
    }
    Ok(encode(&output))
}
pub(super) fn render(
    source: &str,
    model: &str,
    interaction: &Value,
    usage: &Value,
) -> Result<Value, ExecutionError> {
    let id = interaction
        .get("id")
        .cloned()
        .unwrap_or_else(|| json!(uuid::Uuid::new_v4().to_string()));
    let model = interaction["model"]
        .as_str()
        .filter(|v| !v.is_empty())
        .unwrap_or(model);
    let steps = arr(&interaction["steps"]);
    let has_tool = steps.iter().any(|s| s["type"] == "function_call");
    let mut out = match source {
        "gemini" => gemini_chunk(
            text(&id),
            model,
            steps.iter().flat_map(gemini_parts).collect(),
            gemini_finish(interaction),
            usage,
        ),
        "openai" => {
            let visible = steps
                .iter()
                .filter(|s| s["type"] == "model_output")
                .flat_map(|s| texts(&s["content"]))
                .collect::<String>();
            let reasoning = steps
                .iter()
                .filter(|s| s["type"] == "thought")
                .flat_map(|s| texts(&s["content"]))
                .collect::<String>();
            let mut message = json!({"role":"assistant","content":if has_tool && visible.is_empty(){Value::Null}else{json!(visible)}});
            if !reasoning.is_empty() {
                message["reasoning_content"] = json!(reasoning);
            }
            if has_tool {
                message["tool_calls"]=json!(steps.iter().filter(|s|s["type"]=="function_call").map(|s|json!({"id":if tool_id(s).is_empty(){"call_0"}else{tool_id(s)},"type":"function","function":{"name":super::antigravity_tool_name(model, text(&s["name"]), false),"arguments":args(s)}})).collect::<Vec<_>>());
            }
            let mut out = json!({"id":id,"object":"chat.completion","created":chrono::Utc::now().timestamp(),"model":model,"choices":[{"index":0,"message":message,"finish_reason":if finish(interaction)=="stop" && has_tool{"tool_calls"}else{finish(interaction)}}]});
            if let Some(usage) = chat_usage(usage) {
                out["usage"] = usage;
            }
            out
        }
        "claude" => {
            let mut content = Vec::new();
            for step in steps {
                match text(&step["type"]) {
                    "thought" => {
                        let texts = texts(&step["content"]);
                        let texts = if texts.is_empty() && !signature(step).is_empty() {
                            vec![""]
                        } else {
                            texts
                        };
                        for t in texts {
                            let mut block = json!({"type":"thinking","thinking":t});
                            if !signature(step).is_empty() {
                                block["signature"] = json!(signature(step));
                            }
                            content.push(block);
                        }
                    }
                    "function_call" => {
                        let raw = args(step);
                        let mut block = json!({"type":"tool_use","id":tool_id(step),"name":step["name"],"input":serde_json::from_str::<Value>(&raw).ok().filter(Value::is_object).unwrap_or_else(||json!({}))});
                        if !signature(step).is_empty() {
                            block["signature"] = json!(signature(step));
                        }
                        content.push(block);
                    }
                    _ => content.extend(
                        texts(&step["content"])
                            .into_iter()
                            .map(|t| json!({"type":"text","text":t})),
                    ),
                }
            }
            json!({"id":id,"type":"message","role":"assistant","model":model,"content":content,"stop_reason":if finish(interaction)=="length"{"max_tokens"}else if has_tool{"tool_use"}else{"end_turn"},"stop_sequence":null,"usage":claude_usage(usage)})
        }
        "openai-response" | "openai-responses" | "codex" => {
            let mut out = json!({"id":id,"object":"response","model":model,"status":"completed","output":steps.iter().filter_map(response_item).collect::<Vec<_>>(),"usage":responses_usage(usage)});
            if finish(interaction) != "stop" {
                out["status"] = json!("incomplete");
                out["incomplete_details"] = json!({"reason":if finish(interaction)=="content_filter"{"content_filter"}else{"max_output_tokens"}});
            }
            out
        }
        _ => {
            return Err(gemini::error(format!(
                "unsupported Interactions response format: {source}"
            )));
        }
    };
    if source != "gemini" {
        if let Some(env) = interaction
            .get("environment_id")
            .or_else(|| interaction.pointer("/environment/id"))
        {
            out["environment_id"] = env.clone();
        }
    }
    Ok(out)
}
