// Interactions -> Responses request pair from CLIProxyAPI (MIT), pinned 1c0d1cd5.
use super::{array, copy, encode, kind, text};
use bytes::Bytes;
use serde_json::{Value, json};


pub(crate) fn interactions(model: &str, payload: &[u8], stream: bool) -> Bytes {
    let input: Value = serde_json::from_slice(payload).unwrap_or(Value::Null);
    let model = if model.trim().is_empty() {
        text(&input["model"])
    } else {
        model
    };
    let antigravity = model.to_lowercase().contains("antigravity");
    let mut out = json!({"model":model,"input":[]});
    if stream || input["stream"] == true {
        out["stream"] = json!(true);
    }
    let system = &input["system_instruction"];
    let instructions = if system.is_string() {
        text(system).to_owned()
    } else if let Some(value) = system.get("text") {
        text(value).to_owned()
    } else {
        array(&system["parts"])
            .iter()
            .filter_map(|p| p["text"].as_str())
            .collect()
    };
    if !instructions.is_empty() {
        out["instructions"] = json!(instructions);
    }
    for (paths, to) in [
        (
            &["/previous_interaction_id", "/previous_response_id"][..],
            "previous_response_id",
        ),
        (
            &["/environment_id", "/environment/id"][..],
            "environment_id",
        ),
    ] {
        if let Some(value) = paths.iter().find_map(|path| {
            input
                .pointer(path)
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        }) {
            out[to] = json!(value);
        }
    }
    copy(&input, &mut out, "agent_config", "agent_config");
    let items = if input["input"].is_array() {
        array(&input["input"])
    } else {
        std::slice::from_ref(&input["input"])
    };
    out["input"] = json!(
        items
            .iter()
            .filter_map(|item| input_item(item, antigravity))
            .collect::<Vec<_>>()
    );
    let mut tools = Vec::new();
    for tool in array(&input["tools"]) {
        for tool in std::iter::once(tool).chain(array(&tool["function_declarations"])) {
            let name = text(&tool["name"]);
            let name = if name.is_empty() {
                text(&tool["function"]["name"])
            } else {
                name
            };
            if name.is_empty() {
                continue;
            }
            let mut converted = json!({"type":"function","name":client_name(name, antigravity)});
            if let Some(description) = tool
                .get("description")
                .or_else(|| tool["function"].get("description"))
            {
                converted["description"] = json!(text(description));
            }
            if let Some(parameters) = tool
                .get("parameters")
                .or_else(|| tool["function"].get("parameters"))
                .or_else(|| tool.get("parametersJsonSchema"))
            {
                converted["parameters"] = parameters.clone();
            }
            tools.push(converted);
        }
    }
    if !tools.is_empty() {
        out["tools"] = json!(tools);
    }
    if let Some(choice) = input
        .pointer("/generation_config/tool_choice")
        .or_else(|| input.get("tool_choice"))
    {
        out["tool_choice"] = choice.clone();
    }
    for path in [
        "/generation_config/thinking_level",
        "/generation_config/thinkingConfig/thinkingLevel",
        "/generation_config/thinkingConfig/thinking_level",
        "/generation_config/thinking_config/thinking_level",
    ] {
        if let Some(effort) = input.pointer(path).and_then(Value::as_str) {
            let effort = effort.trim().to_lowercase();
            if !effort.is_empty() {
                out["reasoning"] = json!({"effort":effort});
            }
            break;
        }
    }
    if let Some(summary) = input
        .pointer("/generation_config/thinking_summaries")
        .and_then(Value::as_str)
    {
        if out.get("reasoning").is_none() {
            out["reasoning"] = json!({});
        }
        out["reasoning"]["summary"] = json!(summary);
    }
    copy(&input, &mut out, "response_modalities", "modalities");
    if let Some(tier) = input["service_tier"].as_str() {
        out["service_tier"] = json!(tier);
    }
    if let Some(format) = input.get("response_format") {
        out["text"] = json!({"format":format});
    }
    encode(&out)
}

fn input_item(item: &Value, antigravity: bool) -> Option<Value> {
    if let Some(value) = item.as_str() {
        return Some(
            json!({"type":"message","role":"user","content":[{"type":"input_text","text":value}]}),
        );
    }
    match kind(item) {
        "user_input" | "model_output" => {
            let role = if kind(item) == "model_output" {
                "assistant"
            } else {
                "user"
            };
            let content = if let Some(value) = item["content"].as_str() {
                vec![
                    json!({"type":if role == "assistant" { "output_text" } else { "input_text" },"text":value}),
                ]
            } else {
                // ojson.ForEach also walks object values, not the object as a part.
                if let Some(values) = item["content"].as_object() {
                    values
                        .values()
                        .filter_map(|part| content_part(part, role))
                        .collect()
                } else {
                    array(&item["content"])
                        .iter()
                        .filter_map(|part| content_part(part, role))
                        .collect()
                }
            };
            Some(json!({"type":"message","role":role,"content":content}))
        }
        "thought" => {
            let content = &item["content"];
            let summary = if let Some(value) = content.as_str() {
                vec![json!({"type":"summary_text","text":value})]
            } else {
                array(content)
                    .iter()
                    .filter_map(|p| {
                        p["text"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .or_else(|| p["content"]["text"].as_str().filter(|s| !s.is_empty()))
                    })
                    .map(|s| json!({"type":"summary_text","text":s}))
                    .collect()
            };
            Some(json!({"type":"reasoning","summary":summary}))
        }
        "function_call" | "function_result" => {
            let call_id = text(&item["call_id"]);
            let call_id = if call_id.is_empty() {
                text(&item["id"])
            } else {
                call_id
            };
            let name = client_name(text(&item["name"]), antigravity);
            if kind(item) == "function_call" {
                let arguments = item.get("arguments").map_or_else(
                    || "{}".into(),
                    |v| v.as_str().map_or_else(|| v.to_string(), str::to_owned),
                );
                Some(
                    json!({"type":"function_call","call_id":call_id,"name":name,"arguments":arguments}),
                )
            } else {
                let value = item.get("result").or_else(|| item.get("output"));
                let output = value.map_or_else(String::new, |v| {
                    v.as_str().map_or_else(|| v.to_string(), str::to_owned)
                });
                let mut out =
                    json!({"type":"function_call_output","call_id":call_id,"output":output});
                if !name.is_empty() {
                    out["name"] = json!(name);
                }
                Some(out)
            }
        }
        _ => None,
    }
}

fn content_part(part: &Value, role: &str) -> Option<Value> {
    let assistant = role == "assistant";
    match kind(part) {
        "text" | "" if kind(part) == "text" || part.get("text").is_some() => Some(
            json!({"type":if assistant { "output_text" } else { "input_text" },"text":text(&part["text"])}),
        ),
        "image" | "video" | "document" => {
            let image = kind(part) == "image";
            let ty = match (image, assistant) {
                (true, true) => "output_image",
                (true, false) => "input_image",
                (false, true) => "output_file",
                (false, false) => "input_file",
            };
            let mut out = json!({"type":ty});
            let url = ["image_url", "file_data", "url"]
                .into_iter()
                .find_map(|key| part[key].as_str().filter(|s| !s.is_empty()));
            let url = url.map(str::to_owned).unwrap_or_else(|| {
                let data = text(&part["data"]);
                if data.is_empty() {
                    return String::new();
                }
                let mime = part["mime_type"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .unwrap_or("application/octet-stream");
                format!("data:{mime};base64,{data}")
            });
            if !url.is_empty() {
                out[if image { "image_url" } else { "file_data" }] = json!(url);
            }
            if !image && let Some(filename) = part["filename"].as_str().filter(|s| !s.is_empty()) {
                out["filename"] = json!(filename);
            }
            Some(out)
        }
        "audio" => {
            let mime = text(&part["mime_type"]);
            let format = if mime.is_empty() {
                "unknown"
            } else {
                mime.split_once('/')
                    .map(|(_, format)| format)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(mime)
            };
            Some(
                json!({"type":"output_text","text":format!("Audio content: inline data (Format: {format})")}),
            )
        }
        _ => None,
    }
}

fn client_name(name: &str, antigravity: bool) -> &str {
    if antigravity && let Some(base) = name.strip_prefix("external_") {
        let mut intrinsic = base;
        while let Some(next) = intrinsic.strip_prefix("external_") {
            intrinsic = next;
        }
        if matches!(intrinsic, "read_file" | "write_file" | "execute_code") {
            return base;
        }
    }
    name
}

