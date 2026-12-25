use super::{encode, error, text, values};
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
};
use bytes::Bytes;
use serde_json::{Value, json};

pub(super) fn usage(root: &Value) -> &Value {
    root.get("usageMetadata")
        .or_else(|| root.get("cpaUsageMetadata"))
        .unwrap_or(&Value::Null)
}
pub(super) fn n(value: &Value, key: &str) -> i64 {
    value.get(key).and_then(Value::as_i64).unwrap_or_default()
}
pub(super) fn chat_usage(value: &Value) -> Value {
    let input = n(value, "promptTokenCount");
    let reasoning = n(value, "thoughtsTokenCount");
    let output = n(value, "candidatesTokenCount") + reasoning;
    let mut out = json!({"prompt_tokens":input,"completion_tokens":output,"total_tokens":n(value,"totalTokenCount")});
    if value.get("cachedContentTokenCount").is_some() {
        out["prompt_tokens_details"] = json!({"cached_tokens":n(value,"cachedContentTokenCount")});
    }
    if value.get("thoughtsTokenCount").is_some() {
        out["completion_tokens_details"] = json!({"reasoning_tokens":reasoning});
    }
    out
}
pub(super) fn responses_usage(value: &Value) -> Value {
    json!({"input_tokens":n(value,"promptTokenCount"),"input_tokens_details":{"cached_tokens":n(value,"cachedContentTokenCount")},"output_tokens":n(value,"candidatesTokenCount")+n(value,"thoughtsTokenCount"),"output_tokens_details":{"reasoning_tokens":n(value,"thoughtsTokenCount")},"total_tokens":n(value,"totalTokenCount")})
}
pub(super) fn claude_usage(value: &Value) -> Value {
    let cached = n(value, "cachedContentTokenCount");
    let mut out = json!({"input_tokens":(n(value,"promptTokenCount")-cached).max(0),"output_tokens":n(value,"candidatesTokenCount")+n(value,"thoughtsTokenCount")});
    if value.get("cachedContentTokenCount").is_some() {
        out["cache_read_input_tokens"] = json!(cached);
    }
    out
}
pub(super) fn finish(reason: &str, tool: bool) -> &'static str {
    if tool {
        return "tool_calls";
    }
    match reason {
        "MAX_TOKENS" => "length",
        "SAFETY" | "RECITATION" | "BLOCKLIST" | "PROHIBITED_CONTENT" | "SPII" | "IMAGE_SAFETY"
        | "MALFORMED_RESPONSE" => "content_filter",
        _ => "stop",
    }
}
pub(super) fn stop(reason: &str, tool: bool) -> &'static str {
    if tool {
        return "tool_use";
    }
    match finish(reason, false) {
        "length" => "max_tokens",
        "content_filter" => "refusal",
        _ => "end_turn",
    }
}
pub(super) fn status(reason: &str) -> (&'static str, Value) {
    match finish(reason, false) {
        "length" => ("incomplete", json!({"reason":"max_output_tokens"})),
        "content_filter" => ("incomplete", json!({"reason":"content_filter"})),
        _ => ("completed", Value::Null),
    }
}
pub(super) fn id(root: &Value) -> String {
    root.get("responseId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
}
pub(super) fn created(root: &Value) -> i64 {
    root.get("createTime")
        .and_then(Value::as_str)
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map_or(0, |date| date.timestamp())
}
pub(super) fn restored_name(name: &str, original: &Value) -> String {
    if original.get("input").is_some() {
        let tools = super::response_tool_winners(original);
        let names = super::response_tool_names(&tools);
        for tool in tools {
            let identity = if tool.search {
                "\0client_tool_search"
            } else {
                tool.name.as_ref()
            };
            if names.get(identity).is_some_and(|mapped| mapped == name) {
                return tool.name.into_owned();
            }
        }
    }
    for tool in values(&original["tools"]) {
        let raw = tool
            .pointer("/function/name")
            .and_then(Value::as_str)
            .unwrap_or_else(|| text(&tool["name"]));
        if super::sanitize_name(raw) == name {
            return raw.to_owned();
        }
    }
    name.to_owned()
}
pub(super) fn call_id(call: &Value) -> String {
    call.get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("call_{}", uuid::Uuid::new_v4().simple()))
}
pub(super) fn echo(out: &mut Value, original: &Value) {
    for key in [
        "instructions",
        "max_output_tokens",
        "model",
        "parallel_tool_calls",
        "previous_response_id",
        "prompt",
        "reasoning",
        "service_tier",
        "store",
        "temperature",
        "text",
        "tool_choice",
        "tools",
        "top_logprobs",
        "top_p",
        "truncation",
        "user",
        "metadata",
    ] {
        if let Some(value) = original.get(key) {
            out[key] = value.clone();
        }
    }
}

pub fn translate_nonstream(
    source: &str,
    model: &str,
    original: Bytes,
    _translated: Bytes,
    raw: Bytes,
    _context: &RequestContext,
    _info: Option<&ModelInfo>,
) -> Result<Bytes, ExecutionError> {
    if source == "gemini" {
        return Ok(raw);
    }
    let value: Value = serde_json::from_slice(super::event_data(&raw))
        .map_err(|e| error(format!("invalid Gemini response: {e}")))?;
    let request = serde_json::from_slice(&original).unwrap_or(Value::Null);
    render(source, model, &request, &value, false).map(|value| encode(&value))
}

pub(crate) fn render(
    source: &str,
    model: &str,
    original: &Value,
    value: &Value,
    antigravity: bool,
) -> Result<Value, ExecutionError> {
    let root = value
        .get("response")
        .filter(|v| v.is_object())
        .unwrap_or(value);
    if source == "gemini" {
        return Ok(root.clone());
    }
    if source == "antigravity" {
        return Ok(value.clone());
    }
    if root.get("error").is_some() {
        return Ok(root.clone());
    }
    let response_id = id(root);
    let actual_model = root
        .get("modelVersion")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(model);
    let usage = usage(root);
    if source == "openai" {
        let mut choices = Vec::new();
        for (index, candidate) in values(&root["candidates"]).iter().enumerate() {
            let mut content = String::new();
            let mut reasoning = String::new();
            let mut calls = Vec::new();
            let mut images = Vec::new();
            let mut audio = None;
            for part in values(&candidate["content"]["parts"]) {
                if let Some(fragment) = part.get("text").and_then(Value::as_str) {
                    if part["thought"] == true {
                        reasoning.push_str(fragment);
                    } else {
                        content.push_str(fragment);
                    }
                }
                if let Some(call) = part.get("functionCall") {
                    calls.push(json!({"id":call_id(call),"type":"function","function":{"name":restored_name(text(&call["name"]),original),"arguments":call.get("args").cloned().unwrap_or_else(||json!({})).to_string()}}));
                }
                if let Some(inline) = part.get("inlineData").or_else(|| part.get("inline_data")) {
                    let mime = inline
                        .get("mimeType")
                        .or_else(|| inline.get("mime_type"))
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if mime.starts_with("image/") {
                        images.push(json!({"type":"image_url","image_url":{"url":format!("data:{mime};base64,{}",text(&inline["data"]))}}));
                    } else if mime.starts_with("audio/") {
                        audio = Some(
                            json!({"id":response_id,"data":inline["data"],"expires_at":0,"transcript":content}),
                        );
                    }
                }
            }
            let reason = finish(text(&candidate["finishReason"]), !calls.is_empty());
            let mut message = json!({"role":"assistant","content":if content.is_empty(){Value::Null}else{json!(content)},"reasoning_content":if reasoning.is_empty(){Value::Null}else{json!(reasoning)},"tool_calls":if calls.is_empty(){Value::Null}else{json!(calls)}});
            if !images.is_empty() {
                message["images"] = json!(images);
            }
            if let Some(audio) = audio {
                message["audio"] = audio;
            }
            choices.push(json!({"index":candidate.get("index").cloned().unwrap_or(json!(index)),"message":message,"finish_reason":reason,"native_finish_reason":reason}));
        }
        let mut out = json!({"id":response_id,"object":"chat.completion","created":created(root),"model":actual_model,"choices":choices});
        if usage.is_object() {
            out["usage"] = chat_usage(usage);
        }
        return Ok(out);
    }
    let candidate = values(&root["candidates"])
        .first()
        .cloned()
        .unwrap_or(Value::Null);
    let reason = text(&candidate["finishReason"]);
    let mut content = Vec::new();
    let mut items = Vec::new();
    let mut steps = Vec::new();
    let mut has_tool = false;
    let mut visible = String::new();
    let mut thinking = String::new();
    let mut thinking_signature = String::new();
    for (index, part) in values(&candidate["content"]["parts"]).iter().enumerate() {
        if let Some(fragment) = part.get("text").and_then(Value::as_str) {
            if part["thought"] == true {
                thinking.push_str(fragment);
                let mut block = json!({"type":"thinking","thinking":fragment});
                if let Some(signature) = part.get("thoughtSignature") {
                    block["signature"] = signature.clone();
                    thinking_signature = text(signature).to_owned();
                }
                content.push(block);
                let mut item = json!({"text":fragment});
                if antigravity {
                    item["type"] = json!("text");
                }
                steps.push(json!({"type":"thought","summary":[item]}));
            } else {
                visible.push_str(fragment);
                content.push(json!({"type":"text","text":fragment}));
                let mut item = json!({"text":fragment});
                if antigravity {
                    item["type"] = json!("text");
                }
                steps.push(json!({"type":"model_output","content":[item]}));
            }
        }
        if let Some(call) = part.get("functionCall") {
            has_tool = true;
            let id = call_id(call);
            let name = restored_name(text(&call["name"]), original);
            let args = call.get("args").cloned().unwrap_or_else(|| json!({}));
            content.push(json!({"type":"tool_use","id":id,"name":name,"input":args}));
            items.push(json!({"id":format!("fc_{id}"),"type":"function_call","status":"completed","call_id":id,"name":name,"arguments":args.to_string()}));
            let mut step = json!({"type":"function_call","id":id,"name":name,"arguments":args});
            if let Some(signature) = part.get("thoughtSignature") {
                step["signature"] = signature.clone();
            }
            steps.push(step);
        }
        if let Some(inline) = part.get("inlineData").or_else(|| part.get("inline_data")) {
            let mime = inline
                .get("mimeType")
                .or_else(|| inline.get("mime_type"))
                .and_then(Value::as_str)
                .unwrap_or("image/png");
            if mime.starts_with("image/") {
                content.push(json!({"type":"image","source":{"type":"base64","media_type":mime,"data":inline["data"]}}));
                items.push(json!({"id":format!("ig_{response_id}_{index}"),"type":"image_generation_call","status":"completed","result":inline["data"],"output_format":mime.trim_start_matches("image/")}));
                steps.push(json!({"type":"model_output","content":[{"type":"image","mime_type":mime,"data":inline["data"]}]}));
            } else {
                steps.push(json!({"type":"model_output","content":[{"type":if mime.starts_with("audio/"){ "audio" }else{ "video" },"mime_type":mime,"data":inline["data"]}]}));
            }
        }
    }
    match source {
        "claude" => Ok(
            json!({"id":response_id,"type":"message","role":"assistant","model":actual_model,"content":content,"stop_reason":stop(reason,has_tool),"stop_sequence":null,"usage":claude_usage(usage)}),
        ),
        "openai-response" | "openai-responses" | "codex" => {
            let (state, incomplete) = status(reason);
            let mut output = Vec::new();
            if !thinking.is_empty() || !thinking_signature.is_empty() {
                output.push(json!({"id":format!("rs_{response_id}_0"),"type":"reasoning","summary":if thinking.is_empty(){json!([])}else{json!([{"type":"summary_text","text":thinking}])},"encrypted_content":thinking_signature}));
            }
            if !visible.is_empty() {
                output.push(json!({"id":format!("msg_{response_id}_0"),"type":"message","status":state,"role":"assistant","content":[{"type":"output_text","text":visible,"annotations":[],"logprobs":[]}]}));
            }
            output.extend(items);
            let created = root
                .get("createTime")
                .and_then(Value::as_str)
                .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                .map_or_else(|| chrono::Utc::now().timestamp(), |date| date.timestamp());
            let mut out = json!({"id":format!("resp_{response_id}"),"object":"response","created_at":created,"status":state,"background":false,"error":null,"incomplete_details":incomplete,"model":actual_model,"output":output,"usage":responses_usage(usage)});
            echo(&mut out, original);
            Ok(out)
        }
        "interactions" => {
            let mut out = json!({"id":response_id,"object":"interaction","status":if has_tool{"requires_action"}else{status(reason).0},"model":actual_model,"steps":steps});
            if usage.is_object() {
                let mut counts = json!({"input_tokens":n(usage,"promptTokenCount"),"output_tokens":n(usage,"candidatesTokenCount")+n(usage,"thoughtsTokenCount"),"total_tokens":n(usage,"totalTokenCount")});
                if usage.get("cachedContentTokenCount").is_some() {
                    counts["cached_tokens"] = json!(n(usage, "cachedContentTokenCount"));
                }
                if usage.get("thoughtsTokenCount").is_some() {
                    counts["reasoning_tokens"] = json!(n(usage, "thoughtsTokenCount"));
                }
                out["usage"] = counts;
            }
            Ok(out)
        }
        _ => Err(error(format!(
            "unsupported Gemini response format: {source}"
        ))),
    }
}
