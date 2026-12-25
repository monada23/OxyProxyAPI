// Gemini Interactions translation. Native envelopes remain open JSON objects.
use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
    translate::{
        TranslatedRequest,
        common::signature::{self, BlockKind},
        gemini,
    },
};
use bytes::Bytes;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn antigravity_tool_name(model: &str, name: &str, outbound: bool) -> String {
    if !model.to_ascii_lowercase().contains("antigravity") {
        return name.into();
    }
    let mut base = name;
    while let Some(suffix) = base.strip_prefix("external_") {
        base = suffix;
    }
    if !matches!(base, "read_file" | "write_file" | "execute_code") {
        return name.into();
    }
    if outbound {
        format!("external_{name}")
    } else {
        name.strip_prefix("external_").unwrap_or(name).into()
    }
}

mod response;
mod stream;
pub(crate) use response::devin_openai_signature;
pub use response::translate_nonstream;
pub use stream::{ResponseState, translate_response};

pub const INTERACTIONS: &str = "interactions";
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pair {
    Claude,
    Gemini,
    Interactions,
    OpenAiChat,
    OpenAiResponses,
}
impl Pair {
    pub fn from_format(source: &str, target: &str) -> Option<Self> {
        if target != INTERACTIONS {
            return None;
        }
        match source {
            "claude" => Some(Self::Claude),
            "gemini" => Some(Self::Gemini),
            "interactions" => Some(Self::Interactions),
            "openai" => Some(Self::OpenAiChat),
            "codex" | "openai-response" | "openai-responses" => Some(Self::OpenAiResponses),
            _ => None,
        }
    }
}

pub fn translate_request(
    source: &str,
    model: &str,
    payload: Bytes,
    stream: bool,
    _context: &RequestContext,
    _info: Option<&ModelInfo>,
) -> Result<TranslatedRequest, ExecutionError> {
    let pair = Pair::from_format(source, INTERACTIONS).ok_or_else(|| {
        gemini::error(format!("unsupported Interactions source format: {source}"))
    })?;
    let input: Value =
        serde_json::from_slice(&payload).map_err(|e| gemini::error(e.to_string()))?;
    if !input.is_object() {
        return Err(gemini::error("request must be an object"));
    }
    if pair == Pair::Interactions {
        return Ok(TranslatedRequest {
            body: payload,
            configuration_updates_changed: false,
        });
    }

    let mut out = if pair == Pair::Claude {
        claude_request(&input, model, stream)
    } else {
        let converted = if pair == Pair::Gemini {
            input.clone()
        } else if pair == Pair::OpenAiResponses {
            gemini::responses_request(&input, model, false, true)?
        } else {
            gemini::chat_request(&input, model, false, true)?
        };
        gemini_request(&converted, model, stream)
    };
    if matches!(pair, Pair::OpenAiChat | Pair::OpenAiResponses) {
        if let Some(id) = input
            .get("previous_response_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .or_else(|| {
                input
                    .get("previous_interaction_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
            })
        {
            out["previous_interaction_id"] = json!(id);
        }
        if let Some(id) = input
            .get("environment_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
            .or_else(|| {
                input
                    .pointer("/environment/id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
            })
        {
            out["environment_id"] = json!(id);
        }
        if let Some(config) = input.get("agent_config") {
            out["agent_config"] = config.clone();
        }
    }
    if matches!(pair, Pair::OpenAiChat | Pair::OpenAiResponses)
        && model.to_ascii_lowercase().contains("antigravity")
    {
        if let Some(tools) = out.get_mut("tools").and_then(Value::as_array_mut) {
            for tool in tools {
                if let Some(name) = tool.get("name").and_then(Value::as_str) {
                    tool["name"] = json!(antigravity_tool_name(model, name, true));
                }
            }
        }
        if let Some(steps) = out.get_mut("input").and_then(Value::as_array_mut) {
            for step in steps {
                if matches!(text(&step["type"]), "function_call" | "function_result") {
                    if let Some(name) = step.get("name").and_then(Value::as_str) {
                        step["name"] = json!(antigravity_tool_name(model, name, true));
                    }
                }
            }
        }
    }
    if pair != Pair::Gemini && !stream && input.get("stream").is_none() {
        out.as_object_mut().unwrap().remove("stream");
    }
    Ok(TranslatedRequest {
        body: encode(&out),
        configuration_updates_changed: false,
    })
}

fn claude_request(input: &Value, model: &str, stream: bool) -> Value {
    let mut out = json!({"model":model,"input":[]});
    let mut steps = Vec::new();
    let mut names = BTreeMap::new();
    if let Some(system) = input.get("system") {
        let system = text_content(system);
        if !system.is_empty() {
            out["system_instruction"] = json!(system);
        }
    }
    if stream || input.get("stream").is_some() {
        out["stream"] = input.get("stream").cloned().unwrap_or(json!(stream));
    }
    for message in arr(&input["messages"]) {
        let role = if message["role"] == "assistant" {
            "model_output"
        } else {
            "user_input"
        };
        let blocks = if let Some(text) = message["content"].as_str() {
            vec![json!({"type":"text","text":text})]
        } else {
            arr(&message["content"]).to_vec()
        };
        let mut content = Vec::new();
        for block in blocks {
            let kind = text(&block["type"]);
            if matches!(kind, "tool_use" | "tool_result" | "thinking") {
                flush(&mut steps, role, &mut content);
            }
            match kind {
                "text" => content.push(json!({"type":"text","text":block["text"]})),
                "thinking" => {
                    let mut thought = json!({"type":"thought"});
                    if let Some(s) = block.get("signature") {
                        thought["signature"] = s.clone();
                    }
                    if !text(&block["thinking"]).is_empty() {
                        thought["summary"] = json!([{"type":"text","text":block["thinking"]}]);
                    }
                    steps.push(thought);
                }
                "tool_use" => {
                    let id = text(&block["id"]);
                    let name = text(&block["name"]);
                    names.insert(id.to_owned(), name.to_owned());
                    steps.push(json!({"type":"function_call","id":id,"name":name,"arguments":block.get("input").cloned().unwrap_or_else(||json!({}))}));
                }
                "tool_result" => {
                    let id = text(&block["tool_use_id"]);
                    let mut step = json!({"type":"function_result","call_id":id,"name":names.get(id).map(String::as_str).unwrap_or(id),"result":block.get("content").cloned().unwrap_or(Value::Null)});
                    if block["is_error"] == true {
                        step["is_error"] = json!(true);
                    }
                    steps.push(step);
                }
                "image" | "document" => {
                    let source = &block["source"];
                    let mime = source.get("media_type").and_then(Value::as_str).unwrap_or(
                        if kind == "document" {
                            "application/pdf"
                        } else {
                            "image/png"
                        },
                    );
                    let mut part = json!({"type":if kind=="document"{"document"}else{"image"},"mime_type":mime});
                    if let Some(data) = source.get("data") {
                        part["data"] = data.clone();
                    } else if let Some(url) = source.get("url") {
                        part["uri"] = url.clone();
                    }
                    content.push(part);
                }
                _ => {}
            }
        }
        flush(&mut steps, role, &mut content);
    }
    out["input"] = json!(steps);
    for (from, to) in [
        ("max_tokens", "max_output_tokens"),
        ("temperature", "temperature"),
        ("top_p", "top_p"),
        ("top_k", "top_k"),
        ("stop_sequences", "stop_sequences"),
    ] {
        if let Some(value) = input.get(from) {
            out["generation_config"][to] = value.clone();
        }
    }
    if let Some(thinking) = input.get("thinking") {
        match text(&thinking["type"]) {
            "disabled" => out["generation_config"]["thinking_level"] = json!("none"),
            "adaptive" => out["generation_config"]["thinking_level"] = json!("auto"),
            "enabled" => {
                if let Some(budget) = thinking.get("budget_tokens") {
                    out["generation_config"]["thinking_config"]["thinking_budget"] = budget.clone();
                } else {
                    out["generation_config"]["thinking_level"] = json!("high");
                }
            }
            _ => {}
        }
    }
    if let Some(effort) = input.pointer("/output_config/effort") {
        out["generation_config"]["thinking_level"] = effort.clone();
        if let Some(generation) = out["generation_config"].as_object_mut() {
            generation.remove("thinking_config");
        }
    }
    if let Some(format) = input
        .pointer("/output_config/format")
        .filter(|format| format["type"] == "json_schema")
    {
        out["response_format"] =
            json!({"type":"text","mime_type":"application/json","schema":format["schema"]});
    }
    if let Some(choice) = input.get("tool_choice") {
        out["generation_config"]["tool_choice"] = match text(choice).trim() {
            "none" => json!("none"),
            "any" | "required" => json!("required"),
            _ => match text(&choice["type"]) {
                "none" => json!("none"),
                "any" | "required" => json!("required"),
                "tool" => json!({"type":"function","name":choice["name"]}),
                _ => json!("auto"),
            },
        };
    }
    let tools = arr(&input["tools"])
        .iter()
        .filter_map(|tool| {
            let name = tool.get("name")?;
            let mut out = json!({"type":"function","name":name});
            if let Some(description) = tool.get("description") {
                out["description"] = description.clone();
            }
            if let Some(parameters) = tool.get("input_schema") {
                out["parameters"] = parameters.clone();
            }
            Some(out)
        })
        .collect::<Vec<_>>();
    if !tools.is_empty() {
        out["tools"] = json!(tools);
    }
    out
}

fn gemini_request(input: &Value, model: &str, stream: bool) -> Value {
    let mut out = json!({"model":model,"input":[],"stream":stream});
    let mut steps = Vec::new();
    if let Some(system) = input
        .get("systemInstruction")
        .or_else(|| input.get("system_instruction"))
    {
        let content = if system.is_string() {
            text(system).to_owned()
        } else {
            text_content(&system["parts"])
        };
        if !content.is_empty() {
            out["system_instruction"] = json!(content);
        }
    }
    for turn in arr(&input["contents"]) {
        let role = if turn["role"] == "model" {
            "model_output"
        } else {
            "user_input"
        };
        let mut content = Vec::new();
        for part in arr(&turn["parts"]) {
            if part.get("functionCall").is_some()
                || part.get("functionResponse").is_some()
                || part["thought"] == true
            {
                flush(&mut steps, role, &mut content);
            }
            if let Some(call) = part
                .get("functionCall")
                .or_else(|| part.get("function_call"))
            {
                let mut step = json!({"type":"function_call","name":call["name"],"arguments":call.get("args").cloned().unwrap_or_else(||json!({}))});
                if let Some(id) = call.get("id") {
                    step["id"] = id.clone();
                }
                steps.push(step);
            } else if let Some(response) = part
                .get("functionResponse")
                .or_else(|| part.get("function_response"))
            {
                let mut step = json!({"type":"function_result","call_id":response.get("id").or_else(||response.get("name")).cloned().unwrap_or(Value::Null),"name":response["name"],"result":response.pointer("/response/result").or_else(||response.get("response")).cloned().unwrap_or(Value::Null)});
                if response.pointer("/response/error").is_some() {
                    step["is_error"] = json!(true);
                }
                steps.push(step);
            } else if part["thought"] == true {
                let mut thought = json!({"type":"thought"});
                if let Some(signature) = part
                    .get("thoughtSignature")
                    .or_else(|| part.get("thought_signature"))
                {
                    thought["signature"] = signature.clone();
                }
                if let Some(kind) = part.get("signature_type") {
                    thought["signature_type"] = kind.clone();
                }
                if let Some(text) = part.get("text") {
                    thought["summary"] = json!([{"type":"text","text":text}]);
                    if model.to_ascii_lowercase().contains("devin") {
                        thought["content"] = json!([{"type":"text","text":text}]);
                    }
                }
                steps.push(thought);
            } else if let Some(text) = part.get("text") {
                content.push(json!({"type":"text","text":text}));
            } else if let Some(inline) = part.get("inlineData").or_else(|| part.get("inline_data"))
            {
                let mime = inline
                    .get("mimeType")
                    .or_else(|| inline.get("mime_type"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                content
                    .push(json!({"type":media_type(mime),"mime_type":mime,"data":inline["data"]}));
            } else if let Some(file) = part.get("fileData").or_else(|| part.get("file_data")) {
                let mime = file
                    .get("mimeType")
                    .or_else(|| file.get("mime_type"))
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                content.push(json!({"type":media_type(mime),"mime_type":mime,"uri":file.get("fileUri").or_else(||file.get("file_uri")).cloned().unwrap_or(Value::Null)}));
            }
            if model.to_ascii_lowercase().contains("devin")
                && matches!(
                    text(&part["type"]),
                    "input_audio" | "audio" | "file" | "input_file"
                )
            {
                content.push(part.clone());
            }
        }
        flush(&mut steps, role, &mut content);
    }
    out["input"] = json!(steps);
    if let Some(config) = input
        .get("generationConfig")
        .or_else(|| input.get("generation_config"))
    {
        let mut config = config.clone();
        for (from, to) in [
            ("maxOutputTokens", "max_output_tokens"),
            ("topP", "top_p"),
            ("topK", "top_k"),
            ("stopSequences", "stop_sequences"),
            ("thinkingConfig", "thinking_config"),
        ] {
            rename(&mut config, from, to);
        }
        if let Some(thinking) = config.get_mut("thinking_config") {
            rename(thinking, "thinkingBudget", "thinking_budget");
            rename(thinking, "thinkingLevel", "thinking_level");
            rename(thinking, "includeThoughts", "include_thoughts");
        }
        out["generation_config"] = config;
    }
    let mut tools = Vec::new();
    for tool in arr(&input["tools"]) {
        if let Some(declarations) = tool
            .get("functionDeclarations")
            .or_else(|| tool.get("function_declarations"))
        {
            for declaration in arr(declarations) {
                let mut function = declaration.clone();
                function["type"] = json!("function");
                rename(&mut function, "parametersJsonSchema", "parameters");
                tools.push(function);
            }
        } else {
            for (key, kind) in [
                ("googleSearch", "google_search"),
                ("googleSearchRetrieval", "google_search"),
                ("codeExecution", "code_execution"),
                ("urlContext", "url_context"),
            ] {
                if let Some(config) = tool.get(key) {
                    let mut item = config.clone();
                    if !item.is_object() {
                        item = json!({});
                    }
                    item["type"] = json!(kind);
                    tools.push(item);
                }
            }
        }
    }
    if !tools.is_empty() {
        out["tools"] = json!(tools);
    }
    out
}

pub fn sanitize_input(body: &mut Value, vertex: bool) {
    fn item(value: &mut Value, vertex: bool) -> bool {
        let kind = text(&value["type"]);
        if kind == "thought" {
            let raw = value
                .get("signature")
                .or_else(|| value.get("thought_signature"))
                .or_else(|| value.get("thoughtSignature"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let Some(signature) = signature::normalize_gemini(raw, vertex, BlockKind::ModelPart)
            else {
                return false;
            };
            value["signature"] = json!(signature);
            if let Some(map) = value.as_object_mut() {
                for key in [
                    "id",
                    "content",
                    "text",
                    "thought_signature",
                    "thoughtSignature",
                ] {
                    map.remove(key);
                }
            }
            return true;
        }
        if kind == "function_call" {
            if text(&value["id"]).trim().is_empty() {
                if let Some(id) = value.get("call_id").cloned() {
                    value["id"] = id;
                }
            }
            if let Some(map) = value.as_object_mut() {
                map.remove("call_id");
            }
        } else if let Some(map) = value.as_object_mut() {
            map.remove("id");
        }
        true
    }
    if let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) {
        input.retain_mut(|step| {
            if !item(step, vertex) {
                return false;
            }
            if let Some(content) = step.get_mut("content").and_then(Value::as_array_mut) {
                content.retain_mut(|part| item(part, vertex));
            }
            true
        });
    }
}

pub fn translate_count(_source: &str, _count: i64, raw: Bytes) -> Bytes {
    raw
}
fn flush(steps: &mut Vec<Value>, kind: &str, content: &mut Vec<Value>) {
    if !content.is_empty() {
        steps.push(json!({"type":kind,"content":std::mem::take(content)}));
    }
}
fn arr(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}
fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}
fn text_content(value: &Value) -> String {
    if let Some(text) = value.as_str() {
        return text.to_owned();
    }
    arr(value)
        .iter()
        .filter_map(|part| part.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n\n")
}
fn media_type(mime: &str) -> &str {
    if mime.starts_with("image/") {
        "image"
    } else if mime.starts_with("audio/") {
        "audio"
    } else if mime.starts_with("video/") {
        "video"
    } else {
        "document"
    }
}
fn rename(value: &mut Value, from: &str, to: &str) {
    if let Some(map) = value.as_object_mut() {
        if let Some(value) = map.remove(from) {
            map.entry(to.to_owned()).or_insert(value);
        }
    }
}
fn encode(value: &Value) -> Bytes {
    Bytes::from(serde_json::to_vec(value).expect("JSON value serializes"))
}
fn framed(event: &str, value: &Value) -> Bytes {
    Bytes::from(format!("event: {event}\ndata: {value}\n\n"))
}
