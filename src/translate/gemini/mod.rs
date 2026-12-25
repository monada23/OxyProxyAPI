// Gemini wire-format translation, ported from the pinned CLIProxyAPI translator registrations.
use std::collections::BTreeMap;

use bytes::Bytes;
use serde_json::{Map, Value, json};

use crate::{
    core::{ExecutionError, RequestContext},
    registry::ModelInfo,
    translate::{
        TranslatedRequest,
        common::signature::{self, BlockKind},
    },
};

pub const GEMINI: &str = "gemini";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pair {
    Claude,
    Codex,
    Gemini,
    Interactions,
    OpenAiChat,
    OpenAiResponses,
    Antigravity,
}

impl Pair {
    pub fn from_format(source: &str, target: &str) -> Option<Self> {
        if target != GEMINI {
            return None;
        }
        match source {
            "claude" => Some(Self::Claude),
            "codex" | "openai-response" => Some(Self::Codex),
            "gemini" => Some(Self::Gemini),
            "interactions" => Some(Self::Interactions),
            "openai" => Some(Self::OpenAiChat),
            "openai-responses" => Some(Self::OpenAiResponses),
            "antigravity" => Some(Self::Antigravity),
            _ => None,
        }
    }
}

pub fn translate_request(
    source: &str,
    model: &str,
    payload: Bytes,
    _stream: bool,
    context: &RequestContext,
    _model_info: Option<&ModelInfo>,
) -> Result<TranslatedRequest, ExecutionError> {
    let pair = Pair::from_format(source, GEMINI)
        .ok_or_else(|| error(format!("unsupported Gemini source format: {source}")))?;
    let input: Value = serde_json::from_slice(&payload)
        .map_err(|e| error(format!("invalid request JSON: {e}")))?;
    if !input.is_object() {
        return Err(error("request must be a JSON object"));
    }
    let mut output = match pair {
        Pair::Gemini => input.clone(),
        Pair::Antigravity => input
            .get("request")
            .filter(|v| v.is_object())
            .cloned()
            .unwrap_or_else(|| input.clone()),
        Pair::Claude => claude_request(
            &input,
            model,
            context.target_format.as_ref() == "antigravity",
        )?,
        Pair::Codex | Pair::OpenAiResponses => responses_request(
            &input,
            model,
            context.target_format.as_ref() == "antigravity",
            false,
        )?,
        Pair::OpenAiChat => chat_request(
            &input,
            model,
            context.target_format.as_ref() == "antigravity",
            false,
        )?,
        Pair::Interactions => request_interactions::convert(
            &input,
            model,
            context.target_format.as_ref() == "antigravity",
        )?,
    };
    if pair != Pair::Codex && pair != Pair::OpenAiResponses && output.get("model").is_none() {
        output["model"] = json!(model);
    }
    if !matches!(pair, Pair::Interactions | Pair::Antigravity) {
        attach_safety(&mut output);
    }
    if pair == Pair::Gemini {
        normalize_request(&mut output);
    }
    let body = serde_json::to_vec(&output)
        .map(Bytes::from)
        .map_err(|e| error(e.to_string()))?;
    Ok(TranslatedRequest {
        body,
        configuration_updates_changed: false,
    })
}

fn claude_request(input: &Value, model: &str, antigravity: bool) -> Result<Value, ExecutionError> {
    let mut output = json!({});
    output["model"] = json!(model);
    if let Some(system) = input.get("system") {
        let parts = if let Some(text) = system.as_str() {
            vec![json!({"text": text})]
        } else {
            values(system)
                .iter()
                .filter(|part| part["type"] == "text")
                .filter_map(|part| part.get("text").cloned())
                .map(|text| json!({"text":text}))
                .collect()
        };
        if !parts.is_empty() {
            output["systemInstruction"] = json!({"parts":parts});
        }
    }
    let messages = values(&input["messages"]);
    let mut contents = Vec::with_capacity(messages.len());
    let mut tool_names = BTreeMap::<String, String>::new();
    for message in messages {
        let role = match text(&message["role"]) {
            "assistant" => "model",
            "user" | "system" | "developer" => "user",
            _ => continue,
        };
        let content = message.get("content").cloned().unwrap_or(Value::Null);
        let blocks = if content.is_array() {
            values(&content).to_vec()
        } else if content.is_string() {
            vec![json!({"type":"text","text":content})]
        } else {
            Vec::new()
        };
        let mut parts = Vec::new();
        let carrier_signatures = claude_carrier_signatures(&blocks);
        for (block_index, block) in blocks.into_iter().enumerate() {
            match text(&block["type"]) {
                "text" => {
                    if let Some(value) = block.get("text") {
                        parts.push(json!({"text":value}));
                        if let Some(signature) = carrier_signatures.get(&block_index) {
                            parts.last_mut().unwrap()["thoughtSignature"] = json!(signature);
                        }
                    }
                }
                "thinking" => {
                    if let Some(value) = block.get("thinking") {
                        if value == "" && !carrier_signatures.contains_key(&block_index) {
                            continue;
                        }
                        let signature = carrier_signatures
                            .get(&block_index)
                            .map(String::as_str)
                            .or_else(|| {
                                block["signature"].as_str().filter(|raw| {
                                    signature::normalize_gemini(raw, false, BlockKind::Thinking)
                                        .is_some()
                                })
                            })
                            .unwrap_or("");
                        let mut part = json!({"text":value,"thought":true});
                        if !signature.is_empty() {
                            part["thoughtSignature"] = json!(signature);
                        }
                        parts.push(part);
                    }
                }
                "tool_use" => {
                    let name = text(&block["name"]);
                    let id = text(&block["id"]);
                    if !id.is_empty() && !name.is_empty() {
                        tool_names.insert(id.to_owned(), name.to_owned());
                    }
                    let mut call = json!({"name":sanitize_name(name),"args":block.get("input").filter(|v|v.is_object()).cloned().unwrap_or_else(||json!({}))});
                    if !id.is_empty() {
                        call["id"] = json!(id);
                    }
                    let signature = carrier_signatures
                        .get(&block_index)
                        .map(String::as_str)
                        .unwrap_or(signature::GEMINI_BYPASS);
                    let mut part = json!({"functionCall":call});
                    if !antigravity || carrier_signatures.contains_key(&block_index) {
                        part["thoughtSignature"] = json!(signature);
                    }
                    parts.push(part);
                }
                "tool_result" => {
                    let id = text(&block["tool_use_id"]);
                    if id.is_empty() {
                        continue;
                    }
                    let name = tool_names.get(id).map(String::as_str).unwrap_or(id);
                    let result = block.get("content").cloned().unwrap_or(Value::Null);
                    let result = if block["is_error"] == true {
                        json!({"error":result})
                    } else {
                        json!({"result":result})
                    };
                    parts.push(json!({"functionResponse":{"id":id,"name":sanitize_name(name),"response":result}}));
                }
                "image" => {
                    let source = &block["source"];
                    if text(&source["type"]) == "base64" && !text(&source["data"]).is_empty() {
                        parts.push(json!({"inlineData":{"mimeType":text(&source["media_type"]),"data":text(&source["data"])}}));
                    } else if !text(&source["url"]).is_empty() {
                        parts.push(json!({"fileData":{"fileUri":text(&source["url"]),"mimeType":text(&source["media_type"])}}));
                    }
                }
                "document" => {
                    if let Some(source) = block.get("source") {
                        if !text(&source["data"]).is_empty() {
                            parts.push(json!({"inlineData":{"mimeType":text(&source["media_type"]),"data":text(&source["data"])}}));
                        }
                    }
                }
                _ => {}
            }
        }
        if !parts.is_empty() {
            contents.push(json!({"role":role,"parts":parts}));
        }
    }
    output["contents"] = json!(contents);
    copy_generation(
        input,
        &mut output,
        &[
            ("max_tokens", "maxOutputTokens"),
            ("temperature", "temperature"),
            ("top_p", "topP"),
            ("stop_sequences", "stopSequences"),
        ],
    );
    if input.get("tools").is_some() {
        output["tools"] = json!(claude_tools(&input["tools"]));
    }
    if let Some(choice) = input.get("tool_choice") {
        output["toolConfig"] = json!({"functionCallingConfig":{"mode":match text(&choice["type"]){"any"|"tool"=>"ANY","none"=>"NONE",_=>"AUTO"}}});
    }
    if output.get("generationConfig").is_some_and(Value::is_object)
        && output["generationConfig"]
            .as_object()
            .is_some_and(Map::is_empty)
    {
        output.as_object_mut().unwrap().remove("generationConfig");
    }
    Ok(output)
}
fn claude_carrier_signatures(blocks: &[Value]) -> BTreeMap<usize, String> {
    use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
    let kinds: Vec<_> = blocks
        .iter()
        .map(|block| match text(&block["type"]) {
            "text" if !text(&block["text"]).is_empty() => "text",
            "thinking" if !text(&block["thinking"]).is_empty() => "text",
            "tool_use" if block["input"].is_object() => "function",
            _ => "",
        })
        .collect();
    let transparent: Vec<_> = blocks
        .iter()
        .map(|block| {
            (block["type"] == "text" && block["text"] == "")
                || (block["type"] == "thinking" && block["thinking"] == "")
        })
        .collect();
    let mut previous = vec![None; blocks.len()];
    let mut next = previous.clone();
    let mut adjacent = None;
    for index in 0..blocks.len() {
        previous[index] = adjacent;
        if !kinds[index].is_empty() {
            adjacent = Some(index);
        } else if !transparent[index] {
            adjacent = None;
        }
    }
    adjacent = None;
    for index in (0..blocks.len()).rev() {
        next[index] = adjacent;
        if !kinds[index].is_empty() {
            adjacent = Some(index);
        } else if !transparent[index] {
            adjacent = None;
        }
    }
    let mut signatures = BTreeMap::<usize, String>::new();
    let mut sources = BTreeMap::new();
    for (index, block) in blocks.iter().enumerate() {
        if block["type"] != "thinking" || text(&block["thinking"]) != "" {
            continue;
        }
        let raw = text(&block["signature"]).trim();
        let (raw, mut target) = if let Some(carrier) = raw.strip_prefix("cpa-gemini-carrier-v1:") {
            if raw.len() > signature::MAX_SIGNATURE_LEN * 4 / 3 + 1024 {
                continue;
            }
            let mut fields = carrier.splitn(3, ':');
            let (Some(direction), Some(kind), Some(encoded)) =
                (fields.next(), fields.next(), fields.next())
            else {
                continue;
            };
            if !matches!(kind, "text" | "function" | "any") {
                continue;
            }
            let target = match direction {
                "previous" => previous[index],
                "next" => next[index],
                "standalone" => Some(index),
                _ => None,
            };
            let Some(target) = target else {
                continue;
            };
            if target != index && kind != "any" && kind != kinds[target] {
                continue;
            }
            let Ok(decoded) = STANDARD_NO_PAD.decode(encoded) else {
                continue;
            };
            let Ok(decoded) = String::from_utf8(decoded) else {
                continue;
            };
            if decoded.is_empty() || decoded.starts_with("cpa-gemini-carrier-v1:") {
                continue;
            }
            (decoded, target)
        } else {
            (
                raw.to_owned(),
                next[index].or(previous[index]).unwrap_or(index),
            )
        };
        let kind = if kinds[target] == "function" {
            BlockKind::FunctionCall
        } else {
            BlockKind::Thinking
        };
        let Some(normalized) = signature::normalize_gemini(&raw, true, kind)
            .filter(|value| value != signature::GEMINI_BYPASS)
        else {
            continue;
        };
        if target != index
            && blocks[target]["type"] == "thinking"
            && signature::normalize_gemini(
                text(&blocks[target]["signature"]),
                true,
                BlockKind::Thinking,
            )
            .is_some()
        {
            target = index;
        }
        if let Some(old) = signatures.get(&target) {
            if old != &normalized {
                signatures.insert(sources[&target], old.clone());
            }
        }
        signatures.insert(target, normalized);
        sources.insert(target, index);
    }
    signatures
}

pub(crate) fn chat_request(
    input: &Value,
    model: &str,
    antigravity: bool,
    interactions: bool,
) -> Result<Value, ExecutionError> {
    let mut output = json!({});
    output["model"] = json!(model);
    let replay_devin = interactions && model.to_ascii_lowercase().contains("devin");
    let mut contents = Vec::new();
    let mut system = Vec::new();
    let mut pending = Vec::<(String, String)>::new();
    let call_names: BTreeMap<_, _> = values(&input["messages"])
        .iter()
        .filter(|message| message["role"] == "assistant")
        .flat_map(|message| values(&message["tool_calls"]))
        .map(|call| {
            (
                text(&call["id"]).to_owned(),
                sanitize_name(text(&call["function"]["name"])),
            )
        })
        .collect();
    let returned: std::collections::HashSet<_> = values(&input["messages"])
        .iter()
        .filter(|message| message["role"] == "tool")
        .map(|message| text(&message["tool_call_id"]))
        .collect();
    for message in values(&input["messages"]) {
        let role = text(&message["role"]);
        if matches!(role, "system" | "developer") {
            let content = message_content(&message["content"]);
            if !content.is_empty() {
                system.push(json!({"text":content}));
            }
            continue;
        }
        if role == "tool" {
            let id = text(&message["tool_call_id"]);
            let name = call_names
                .get(id)
                .map(String::as_str)
                .unwrap_or_else(|| text(&message["name"]));
            contents.push(json!({"role":"user","parts":[{"functionResponse":{"id":id,"name":name,"response":{"result":message_content(&message["content"])}}}]}));
            continue;
        }
        let target_role = if role == "assistant" { "model" } else { "user" };
        let mut parts = Vec::new();
        if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
            for call in calls {
                let function = &call["function"];
                let args = parse_json_or_string(text(&function["arguments"]));
                let signature = call
                    .pointer("/extra_content/google/thought_signature")
                    .and_then(Value::as_str)
                    .and_then(|raw| signature::normalize_gemini(raw, true, BlockKind::FunctionCall))
                    .unwrap_or_else(|| signature::GEMINI_BYPASS.into());
                parts.push(json!({"functionCall":{"id":text(&call["id"]),"name":sanitize_name(text(&function["name"])),"args":args},"thoughtSignature":signature}));
                if !returned.contains(text(&call["id"])) {
                    pending.push((
                        text(&call["id"]).into(),
                        sanitize_name(text(&function["name"])),
                    ));
                }
            }
        }
        let content = &message["content"];
        if let Some(s) = content.as_str() {
            if !s.is_empty() {
                parts.push(json!({"text":s}));
            }
        } else {
            let preserve_attachments = replay_devin
                && role == "user"
                && !values(content).iter().any(|part| {
                    matches!(text(&part["type"]), "image_url" | "input_image")
                        || (matches!(text(&part["type"]), "text" | "input_text")
                            && !text(&part["text"]).is_empty())
                });
            for piece in values(content) {
                match text(&piece["type"]) {
                    "text" | "input_text" => {
                        if piece["text"].is_string() {
                            parts.push(json!({"text":piece["text"]}));
                        }
                    }
                    "image_url" | "input_image" => {
                        let url = if piece["image_url"].is_string() {
                            text(&piece["image_url"])
                        } else {
                            text(&piece["image_url"]["url"])
                        };
                        if let Some((mime, data)) = data_url(url) {
                            parts.push(json!({"inlineData":{"mimeType":mime,"data":data}}));
                        } else if !url.is_empty() {
                            parts.push(json!({"fileData":{"fileUri":url}}));
                        }
                    }
                    "input_audio" | "audio" | "file" | "input_file" if preserve_attachments => {
                        parts.push(piece.clone())
                    }
                    _ => {}
                }
            }
        }
        if role == "user" && !pending.is_empty() {
            let mut results: Vec<_> = pending.drain(..).map(|(id,name)| json!({"functionResponse":{"id":id,"name":name,"response":if antigravity {json!({"output":"{}"})} else {json!({"result":"{}"})}}})).collect();
            if antigravity {
                results.append(&mut parts);
                parts = results;
            } else {
                parts.append(&mut results);
            }
        }
        if !parts.is_empty() {
            contents.push(json!({"role":target_role,"parts":parts}));
        }
    }
    if !system.is_empty() {
        output["systemInstruction"] = json!({"parts":system,"role":"user"});
    }
    output["contents"] = json!(contents);
    copy_generation(
        input,
        &mut output,
        &[
            ("max_tokens", "maxOutputTokens"),
            ("max_completion_tokens", "maxOutputTokens"),
            ("temperature", "temperature"),
            ("top_p", "topP"),
            ("stop", "stopSequences"),
        ],
    );
    if let Some(tools) = input.get("tools") {
        output["tools"] = json!(chat_tools(tools));
    }
    if let Some(choice) = input.get("tool_choice") {
        output["toolConfig"] = json!({"functionCallingConfig":{"mode":if choice=="none"{"NONE"}else if choice=="required"{"ANY"}else{"AUTO"}}});
    }
    Ok(output)
}

pub(crate) fn responses_request(
    input: &Value,
    model: &str,
    antigravity: bool,
    interactions: bool,
) -> Result<Value, ExecutionError> {
    let mut output = json!({});
    let replay_devin = interactions && model.to_ascii_lowercase().contains("devin");
    let tool_names = responses_tools(input, &mut output);
    let instructions = input
        .get("instructions")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !instructions.is_empty() {
        output["systemInstruction"] = json!({"parts":[{"text":instructions}]});
    }
    let mut contents = Vec::new();
    let mut user_parts = Vec::new();
    let mut assistant_parts = Vec::new();
    let mut entries = match &input["input"] {
        Value::String(s) => vec![json!({"type":"message","role":"user","content":s})],
        Value::Array(a) => a.clone(),
        _ => Vec::new(),
    };
    for entry in &mut entries {
        if text(&entry["type"]).is_empty() && !text(&entry["role"]).is_empty() {
            entry["type"] = json!("message");
        }
    }
    let call_names: BTreeMap<_, _> = entries
        .iter()
        .filter(|entry| entry["type"] == "function_call")
        .map(|entry| {
            let name = response_qualified_name(text(&entry["namespace"]), text(&entry["name"]));
            (
                text(&entry["call_id"]).to_owned(),
                tool_names
                    .get(name.as_ref())
                    .cloned()
                    .unwrap_or_else(|| sanitize_name(&name)),
            )
        })
        .collect();
    let carrier_blocks: Vec<_> = entries.iter().map(|entry| match text(&entry["type"]) {
        "function_call" => json!({"type":"tool_use","input":{},"signature":""}),
        "reasoning" => json!({"type":"thinking","thinking":values(&entry["summary"]).iter().filter_map(|summary| summary["text"].as_str()).collect::<String>(),"signature":text(&entry["encrypted_content"]).replacen("cpa-gemini-responses-carrier-v1:","cpa-gemini-carrier-v1:",1)}),
        "message" if entry["role"] == "assistant" => json!({"type":"text","text":message_content(&entry["content"])}),
        _ => Value::Null,
    }).collect();
    let carrier_signatures = claude_carrier_signatures(&carrier_blocks);
    let returned: std::collections::HashSet<_> = entries
        .iter()
        .filter(|entry| entry["type"] == "function_call_output")
        .map(|entry| text(&entry["call_id"]).to_owned())
        .collect();
    let mut pending = Vec::<Value>::new();
    for (entry_index, entry) in entries.into_iter().enumerate() {
        if entry["type"] == "message" && entry["role"] != "assistant" && !assistant_parts.is_empty()
        {
            contents.push(json!({"role":"model","parts":std::mem::take(&mut assistant_parts)}));
            if !pending.is_empty() {
                contents.push(json!({"role":"user","parts":std::mem::take(&mut pending)}));
            }
        }
        match text(&entry["type"]) {
        "message"=>{let role=text(&entry["role"]);let target=if role=="assistant"{"model"}else{"user"};let mut parts=Vec::new();let c=&entry["content"];if let Some(s)=c.as_str(){if !s.is_empty(){parts.push(json!({"text":s}));}}else{for item in values(c){match text(&item["type"]){"input_text"|"output_text"|"text"=>parts.push(json!({"text":item["text"]})),"input_image"=>{let url=text(&item["image_url"]);if let Some((mime,data))=data_url(url){parts.push(json!({"inlineData":{"mimeType":mime,"data":data}}));}else if !url.is_empty(){parts.push(json!({"fileData":{"fileUri":url}}));}},_=>{}}}}if !parts.is_empty(){contents.push(json!({"role":target,"parts":parts}));}},
        "function_call"=>{
            let args=parse_json_or_string(text(&entry["arguments"]));
            let name = call_names.get(text(&entry["call_id"])).cloned().unwrap_or_else(|| sanitize_name(text(&entry["name"])));
            let mut part=json!({"functionCall":{"id":text(&entry["call_id"]),"name":name,"args":args}});
            if let Some(signature)=carrier_signatures.get(&entry_index){part["thoughtSignature"]=json!(signature);}else if carrier_signatures.is_empty(){part["thoughtSignature"]=json!(signature::GEMINI_BYPASS);}
            assistant_parts.push(part);
            if !returned.contains(text(&entry["call_id"])) { pending.push(json!({"functionResponse":{"id":text(&entry["call_id"]),"name":name,"response":if antigravity {json!({"output":"call interrupted, no output"})} else {json!({"result":"call interrupted, no output"})}}})); }
        },
        "reasoning" => {
            let raw = text(&entry["encrypted_content"]);
            let openai = replay_devin && super::interactions::devin_openai_signature(raw);
            let bare_tink = replay_devin && !raw.contains('#') && matches!(signature::inspect_gemini(raw.trim(), false), Ok(signature::GeminiEnvelope::BareTink));
            let replay = interactions && (openai || bare_tink || raw.trim().starts_with("sealed.v1."));
            let texts = values(&entry["summary"]).iter().filter_map(|summary| summary["text"].as_str());
            let summary = if replay { texts.collect::<Vec<_>>().join("\n\n") } else { texts.collect::<String>() };
            if replay || !summary.is_empty() || carrier_signatures.contains_key(&entry_index) {
                let mut part = json!({"text":summary,"thought":true});
                if replay {
                    part["thoughtSignature"] = json!(if openai { raw } else { raw.trim() });
                    if openai || bare_tink { part["signature_type"] = json!(if openai { "openai" } else { "gemini" }); }
                } else if let Some(signature) = carrier_signatures.get(&entry_index) {
                    part["thoughtSignature"] = json!(signature);
                }
                assistant_parts.push(part);
            }
        },
        "function_call_output"=>user_parts.push(json!({"functionResponse":{"id":text(&entry["call_id"]),"name":call_names.get(text(&entry["call_id"])).map(String::as_str).unwrap_or_else(||text(&entry["call_id"])),"response":{"result":entry.get("output").cloned().unwrap_or(Value::Null)}}})),
        _=>{}
    }
    }
    if !assistant_parts.is_empty() {
        contents.push(json!({"role":"model","parts":assistant_parts}));
    }
    if !user_parts.is_empty() {
        contents.push(json!({"role":"user","parts":user_parts}));
    }
    output["contents"] = json!(contents);
    copy_generation(
        input,
        &mut output,
        &[
            ("max_output_tokens", "maxOutputTokens"),
            ("temperature", "temperature"),
            ("top_p", "topP"),
        ],
    );
    Ok(output)
}

mod request_interactions;

fn normalize_request(body: &mut Value) {
    if let Some(contents) = body.get_mut("contents").and_then(Value::as_array_mut) {
        let mut previous = "";
        for content in contents {
            let response = values(&content["parts"]).iter().any(|part| {
                part.get("functionResponse").is_some() || part.get("function_response").is_some()
            });
            let role = text(&content["role"]);
            if role != "user" && role != "model" {
                content["role"] = json!(if response {
                    "user"
                } else if previous == "user" {
                    "model"
                } else {
                    "user"
                });
            }
            previous = if content["role"] == "user" {
                "user"
            } else {
                "model"
            };
        }
    }
    if let Some(tools) = body.get_mut("tools").and_then(Value::as_array_mut) {
        for tool in tools {
            rename(tool, "functionDeclarations", "function_declarations");
            if let Some(declarations) = tool
                .get_mut("function_declarations")
                .and_then(Value::as_array_mut)
            {
                for declaration in declarations {
                    if declaration.get("parameters").is_some() {
                        rename(declaration, "parameters", "parametersJsonSchema");
                    }
                }
            }
        }
    }
    for key in ["generationConfig", "generation_config"] {
        if let Some(config) = body.get_mut(key) {
            for (from, to) in [
                ("max_output_tokens", "maxOutputTokens"),
                ("top_p", "topP"),
                ("top_k", "topK"),
                ("stop_sequences", "stopSequences"),
                ("response_mime_type", "responseMimeType"),
                ("response_json_schema", "responseJsonSchema"),
            ] {
                rename(config, from, to);
            }
        }
    }
    if let Some(contents) = body.get_mut("contents").and_then(Value::as_array_mut) {
        for content in contents {
            if let Some(parts) = content.get_mut("parts").and_then(Value::as_array_mut) {
                for part in parts {
                    for (from, to) in [
                        ("function_call", "functionCall"),
                        ("function_response", "functionResponse"),
                        ("inline_data", "inlineData"),
                        ("file_data", "fileData"),
                        ("thought_signature", "thoughtSignature"),
                    ] {
                        rename(part, from, to);
                    }
                    if let Some(raw) = part.get("thoughtSignature").and_then(Value::as_str) {
                        let block = if part.get("functionCall").is_some() {
                            BlockKind::FunctionCall
                        } else {
                            BlockKind::Thinking
                        };
                        if let Some(valid) = signature::normalize_gemini(raw, false, block) {
                            part["thoughtSignature"] = json!(valid);
                        } else {
                            if let Some(object) = part.as_object_mut() {
                                object.remove("thoughtSignature");
                            }
                        }
                    }
                }
            }
        }
    }
}

fn values(value: &Value) -> &[Value] {
    value.as_array().map_or(&[], Vec::as_slice)
}
fn text(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}
fn message_content(value: &Value) -> String {
    if let Some(s) = value.as_str() {
        return s.to_owned();
    }
    values(value)
        .iter()
        .filter_map(|p| p.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("")
}
pub(crate) fn sanitize_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .take(64)
        .collect()
}
fn parse_json_or_string(raw: &str) -> Value {
    serde_json::from_str(raw).unwrap_or_else(|_| json!({}))
}
fn rename(value: &mut Value, from: &str, to: &str) {
    if let Some(object) = value.as_object_mut() {
        if let Some(v) = object.remove(from) {
            object.entry(to.to_owned()).or_insert(v);
        }
    }
}
fn copy_generation(input: &Value, output: &mut Value, fields: &[(&str, &str)]) {
    let mut generation = output
        .get("generationConfig")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for (from, to) in fields {
        if let Some(value) = input.get(*from) {
            generation.insert((*to).to_owned(), value.clone());
        }
    }
    if !generation.is_empty() {
        output["generationConfig"] = Value::Object(generation);
    }
}
#[derive(Clone)]
struct ResponseTool<'a> {
    source: &'a Value,
    name: std::borrow::Cow<'a, str>,
    local: &'a str,
    namespace: &'a str,
    kind: &'a str,
    priority: u8,
    direct: bool,
    search: bool,
}

fn response_qualified_name<'a>(namespace: &str, name: &'a str) -> std::borrow::Cow<'a, str> {
    let namespace = namespace.trim();
    let name = name.trim();
    if namespace.is_empty()
        || name.is_empty()
        || name.starts_with("mcp__")
        || name == namespace
        || name
            .strip_prefix(namespace)
            .is_some_and(|suffix| suffix.starts_with("__"))
    {
        name.into()
    } else if namespace.ends_with("__") {
        format!("{namespace}{name}").into()
    } else {
        format!("{namespace}__{name}").into()
    }
}

fn collect_response_tools<'a>(tools: &'a Value, priority: u8, out: &mut Vec<ResponseTool<'a>>) {
    for tool in values(tools) {
        let kind = text(&tool["type"]).trim();
        if kind == "namespace" {
            let namespace = text(&tool["name"]).trim();
            for child in values(
                tool.get("tools")
                    .filter(|tools| tools.is_array())
                    .unwrap_or(&tool["children"]),
            ) {
                let kind = text(&child["type"]).trim();
                let name = text(&child["name"]).trim();
                let name = if name.is_empty() {
                    text(&child["function"]["name"]).trim()
                } else {
                    name
                };
                if !name.is_empty() && matches!(kind, "" | "function" | "custom") {
                    out.push(ResponseTool {
                        source: child,
                        name: response_qualified_name(namespace, name),
                        local: name,
                        namespace,
                        kind: if kind == "custom" {
                            "custom"
                        } else {
                            "function"
                        },
                        priority,
                        direct: false,
                        search: false,
                    });
                }
            }
        } else {
            let search = kind == "tool_search"
                && text(&tool["execution"]).trim() == "client"
                && priority < 2;
            if !matches!(kind, "" | "function" | "custom") && !search {
                continue;
            }
            let name = if search {
                "tool_search"
            } else {
                let name = text(&tool["name"]).trim();
                if name.is_empty() {
                    text(&tool["function"]["name"]).trim()
                } else {
                    name
                }
            };
            if !name.is_empty() {
                out.push(ResponseTool {
                    source: tool,
                    name: name.into(),
                    local: name,
                    namespace: "",
                    kind: if kind.is_empty() { "function" } else { kind },
                    priority,
                    direct: true,
                    search,
                });
            }
        }
    }
}

fn response_tool_winners(input: &Value) -> Vec<ResponseTool<'_>> {
    let mut tools = Vec::new();
    collect_response_tools(&input["tools"], 0, &mut tools);
    for item in values(&input["input"])
        .iter()
        .filter(|item| item["type"] == "additional_tools")
    {
        collect_response_tools(&item["tools"], 1, &mut tools);
    }
    collect_response_tools(&input["additional_tools"], 1, &mut tools);
    for item in values(&input["input"]).iter().filter(|item| {
        item["type"] == "tool_search_output"
            && matches!(text(&item["execution"]).trim(), "" | "client")
    }) {
        collect_response_tools(&item["tools"], 2, &mut tools);
    }
    if tools.iter().any(|tool| tool.search) {
        tools.retain(|tool| {
            tool.search || tool.priority == 2 || tool.source["defer_loading"] != true
        });
    }
    let mut winners = std::collections::HashMap::new();
    for (index, tool) in tools.iter().enumerate() {
        let winner = winners
            .entry((tool.name.as_ref(), tool.search))
            .or_insert(index);
        let previous = &tools[*winner];
        if (tool.priority, !tool.direct) < (previous.priority, !previous.direct) {
            *winner = index;
        }
    }
    let retained: std::collections::HashSet<_> = winners.into_values().collect();
    tools
        .into_iter()
        .enumerate()
        .filter_map(|(index, tool)| retained.contains(&index).then_some(tool))
        .collect()
}

fn disambiguate_response_name(
    base: &str,
    original: &str,
    used: &std::collections::HashSet<String>,
) -> String {
    use sha2::{Digest, Sha256};
    for attempt in 0u64.. {
        let digest = Sha256::digest(format!("{original}\0{attempt}").as_bytes());
        let mut candidate = base[..base.len().min(51)].to_owned();
        candidate.push('_');
        for byte in &digest[..6] {
            use std::fmt::Write;
            write!(&mut candidate, "{byte:02x}").expect("write to string");
        }
        if !used.contains(&candidate) {
            return candidate;
        }
    }
    unreachable!()
}

fn response_tool_names(tools: &[ResponseTool<'_>]) -> BTreeMap<String, String> {
    let mut names = BTreeMap::new();
    let mut counts = std::collections::HashMap::<String, usize>::new();
    for tool in tools.iter().filter(|tool| !tool.search) {
        *counts.entry(sanitize_name(&tool.name)).or_default() += 1;
        names.insert(tool.name.to_string(), String::new());
    }
    let mut used = std::collections::HashSet::new();
    for (identity, name) in &mut names {
        let base = sanitize_name(identity);
        *name = if counts[&base] > 1 || used.contains(&base) {
            disambiguate_response_name(&base, identity, &used)
        } else {
            base
        };
        used.insert(name.clone());
    }
    if tools.iter().any(|tool| tool.search) {
        let user_owns = tools
            .iter()
            .any(|tool| !tool.search && tool.name == "tool_search");
        let search = if user_owns {
            disambiguate_response_name("tool_search", "\0client_tool_search", &used)
        } else {
            if let Some((identity, name)) = names
                .iter_mut()
                .find(|(_, mapped)| mapped.as_str() == "tool_search")
            {
                *name = disambiguate_response_name("tool_search", identity, &used);
            }
            "tool_search".into()
        };
        names.insert("\0client_tool_search".into(), search);
    }
    names
}

pub(crate) fn response_tool_identities(input: &Value) -> BTreeMap<String, (&str, &str, bool)> {
    let tools = response_tool_winners(input);
    let names = response_tool_names(&tools);
    tools
        .iter()
        .filter_map(|tool| {
            names.get(tool.name.as_ref()).map(|name| {
                (
                    name.clone(),
                    (tool.local, tool.namespace, tool.kind == "custom"),
                )
            })
        })
        .collect()
}

fn response_choice_matches(choice: &Value, tool: &ResponseTool<'_>) -> bool {
    let kind = text(&choice["type"]).trim().to_ascii_lowercase();
    if kind == "tool_search" {
        return tool.search;
    }
    if kind == "namespace" {
        let namespace = text(&choice["name"]).trim();
        let namespace = if namespace.is_empty() {
            text(&choice["namespace"]).trim()
        } else {
            namespace
        };
        return !namespace.is_empty() && tool.namespace == namespace;
    }
    if tool.search || !matches!(kind.as_str(), "" | "function" | "custom" | "tool") {
        return false;
    }
    let wrapper = match kind.as_str() {
        "function" => &choice["function"],
        "custom" => &choice["custom"],
        "" | "tool" if choice["function"].is_object() && !choice["custom"].is_object() => {
            &choice["function"]
        }
        "" | "tool" if choice["custom"].is_object() && !choice["function"].is_object() => {
            &choice["custom"]
        }
        _ => &Value::Null,
    };
    let custom = kind == "custom"
        || (matches!(kind.as_str(), "" | "tool")
            && !choice["function"].is_object()
            && choice["custom"].is_object());
    let name = text(&choice["name"]).trim();
    let name = if name.is_empty() {
        text(&wrapper["name"]).trim()
    } else {
        name
    };
    let namespace = text(&choice["namespace"]).trim();
    let namespace = if namespace.is_empty() {
        text(&wrapper["namespace"]).trim()
    } else {
        namespace
    };
    custom == (tool.kind == "custom") && name == tool.local && namespace == tool.namespace
}

fn responses_tools(input: &Value, output: &mut Value) -> BTreeMap<String, String> {
    let tools = response_tool_winners(input);
    let mut names = response_tool_names(&tools);
    let choice = &input["tool_choice"];
    let kind = if choice.is_string() {
        text(choice)
    } else {
        text(&choice["type"])
    }
    .trim()
    .to_ascii_lowercase();
    let allowed = kind == "allowed_tools" && choice.is_object() && !tools.is_empty();
    let mode = text(&choice["mode"]).trim();
    let mode = if mode.is_empty() {
        text(&choice["allowed_tools"]["mode"]).trim()
    } else {
        mode
    }
    .to_ascii_lowercase();
    let entries = choice
        .get("tools")
        .filter(|tools| tools.is_array())
        .unwrap_or(&choice["allowed_tools"]["tools"]);
    let retained: Vec<_> = tools
        .iter()
        .filter(|tool| {
            !allowed
                || mode == "none"
                || (matches!(mode.as_str(), "" | "auto" | "required" | "any")
                    && values(entries)
                        .iter()
                        .any(|choice| response_choice_matches(choice, tool)))
        })
        .collect();
    let mut declarations = Vec::with_capacity(retained.len());
    for tool in &retained {
        let name = &names[if tool.search {
            "\0client_tool_search"
        } else {
            &*tool.name
        }];
        let function = tool.source.get("function").unwrap_or(tool.source);
        let description = tool
            .source
            .get("description")
            .filter(|value| value.as_str().is_some_and(|text| !text.is_empty()))
            .unwrap_or(&function["description"]);
        let parameters = [
            "parameters",
            "parametersJsonSchema",
            "input_schema",
            "function.parameters",
            "function.parametersJsonSchema",
        ]
        .iter()
        .find_map(|path| {
            if let Some((head, tail)) = path.split_once('.') {
                tool.source.get(head)?.get(tail)
            } else {
                tool.source.get(*path)
            }
        })
        .cloned()
        .unwrap_or_else(|| json!({}));
        let parameters = if tool.kind == "custom" {
            json!({"type":"object","properties":{"input":{"type":"string"}},"required":["input"]})
        } else if tool.search
            && !parameters
                .as_object()
                .is_some_and(|schema| !schema.is_empty())
        {
            json!({"type":"object","properties":{"query":{"type":"string","description":"Search query for deferred tools."},"limit":{"type":"number","description":"Maximum number of tools to return."}},"required":["query"],"additionalProperties":false})
        } else {
            parameters
        };
        declarations.push(
            json!({"name":name,"description":text(description),"parametersJsonSchema":parameters}),
        );
    }
    if !declarations.is_empty() {
        output["tools"] = json!([{"functionDeclarations":declarations}]);
    }
    if allowed {
        let mode = if retained.is_empty()
            || mode == "none"
            || !matches!(mode.as_str(), "" | "auto" | "required" | "any")
        {
            "NONE"
        } else if matches!(mode.as_str(), "required" | "any") {
            "ANY"
        } else {
            "AUTO"
        };
        output["toolConfig"] = json!({"functionCallingConfig":{"mode":mode}});
        if mode == "ANY" {
            output["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"] = json!(
                declarations
                    .iter()
                    .map(|decl| &decl["name"])
                    .collect::<Vec<_>>()
            );
        }
    } else if !tools.is_empty() {
        let mode = match kind.as_str() {
            "none" => "NONE",
            "auto" => "AUTO",
            "required" | "any" | "function" | "custom" | "tool" | "tool_search" => "ANY",
            "" if choice.is_object() => "ANY",
            _ => "",
        };
        if !mode.is_empty() {
            output["toolConfig"] = json!({"functionCallingConfig":{"mode":mode}});
            if mode == "ANY"
                && matches!(
                    kind.as_str(),
                    "function" | "custom" | "tool" | "tool_search" | ""
                )
            {
                let selected: Vec<_> = tools
                    .iter()
                    .filter(|tool| response_choice_matches(choice, tool))
                    .map(|tool| {
                        &names[if tool.search {
                            "\0client_tool_search"
                        } else {
                            &*tool.name
                        }]
                    })
                    .collect();
                if !selected.is_empty() {
                    output["toolConfig"]["functionCallingConfig"]["allowedFunctionNames"] =
                        json!(selected);
                }
            }
        }
    }
    for tool in &tools {
        if !tool.search && tool.local != tool.name.as_ref() && !names.contains_key(tool.local) {
            names.insert(tool.local.into(), names[tool.name.as_ref()].clone());
        }
    }
    names
}

fn chat_tools(tools: &Value) -> Vec<Value> {
    values(tools)
        .iter()
        .filter_map(|tool| {
            let function = tool.get("function").unwrap_or(tool);
            let name = function.get("name")?;
            let mut declaration = json!({"name":sanitize_name(text(name))});
            for key in ["description", "parameters"] {
                if let Some(v) = function.get(key) {
                    let target = if key == "parameters" {
                        "parametersJsonSchema"
                    } else {
                        key
                    };
                    declaration[target] = v.clone();
                }
            }
            Some(json!({"functionDeclarations":[declaration]}))
        })
        .collect()
}
fn claude_tools(tools: &Value) -> Vec<Value> {
    values(tools)
        .iter()
        .filter_map(|tool| {
            let mut declaration = Map::new();
            for key in ["name", "description", "input_schema"] {
                if let Some(v) = tool.get(key) {
                    let target = if key == "input_schema" {
                        "parametersJsonSchema"
                    } else {
                        key
                    };
                    declaration.insert(target.to_owned(), v.clone());
                }
            }
            (!declaration.is_empty())
                .then_some(json!({"functionDeclarations":[Value::Object(declaration)]}))
        })
        .collect()
}
fn data_url(url: &str) -> Option<(&str, &str)> {
    let rest = url.strip_prefix("data:")?;
    let (mime, data) = rest.split_once(",")?;
    Some((mime.strip_suffix(";base64")?, data))
}

mod response;
mod response_stream;
pub(crate) use response::render as render_response;
pub use response::translate_nonstream;
pub use response_stream::{ResponseState, translate_response};

pub fn translate_count(source: &str, count: i64, raw: Bytes) -> Bytes {
    match source {
        "gemini" => encode(
            &json!({"totalTokens":count,"promptTokensDetails":[{"modality":"TEXT","tokenCount":count}]}),
        ),
        "claude" => encode(&json!({"input_tokens":count})),
        _ => raw,
    }
}
pub(crate) fn attach_safety(output: &mut Value) {
    if output.get("safetySettings").is_none() {
        output["safetySettings"] = json!([{"category":"HARM_CATEGORY_HARASSMENT","threshold":"OFF"},{"category":"HARM_CATEGORY_HATE_SPEECH","threshold":"OFF"},{"category":"HARM_CATEGORY_SEXUALLY_EXPLICIT","threshold":"OFF"},{"category":"HARM_CATEGORY_DANGEROUS_CONTENT","threshold":"OFF"},{"category":"HARM_CATEGORY_CIVIC_INTEGRITY","threshold":"BLOCK_NONE"}]);
    }
}

pub fn event_data(frame: &[u8]) -> &[u8] {
    for line in frame.split(|b| *b == b'\n') {
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        if let Some(data) = line.strip_prefix(b"data:") {
            return data.strip_prefix(b" ").unwrap_or(data);
        }
    }
    frame
}
fn encode(value: &Value) -> Bytes {
    Bytes::from(serde_json::to_vec(value).expect("JSON value serialization"))
}
pub(crate) fn error(message: impl Into<String>) -> ExecutionError {
    let message = message.into();
    ExecutionError {
        status: http::StatusCode::BAD_REQUEST,
        body: Bytes::from(message.clone()),
        message: message.into(),
        headers: http::HeaderMap::new(),
        retry_after: None,
        request_scoped: true,
        credential_scoped: false,
        stream_truncated: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
