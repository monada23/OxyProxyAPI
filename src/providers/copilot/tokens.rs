use super::*;
fn push(parts: &mut Vec<String>, value: &Value) {
    let value = if let Some(s) = value.as_str() {
        s.to_owned()
    } else if value.is_null() {
        String::new()
    } else {
        value.to_string()
    };
    let value = value.trim();
    if !value.is_empty() {
        parts.push(value.into());
    }
}
fn content(parts: &mut Vec<String>, value: &Value) {
    if value.is_string() {
        push(parts, value);
        return;
    }
    if let Some(items) = value.as_array() {
        for item in items {
            match text(&item["type"]) {
                "text" | "input_text" | "output_text" => push(parts, &item["text"]),
                "image_url" => push(parts, &item["image_url"]["url"]),
                "input_audio" | "output_audio" | "audio" => push(parts, &item["id"]),
                "tool_result" => {
                    push(parts, &item["name"]);
                    content(parts, &item["content"]);
                }
                _ => {
                    if item.is_array() {
                        content(parts, item)
                    } else {
                        push(parts, item)
                    }
                }
            }
        }
        return;
    }
    if value.is_object() {
        push(parts, value);
    }
}
fn chat_count(model: &str, body: &Bytes) -> Result<i64, ExecutionError> {
    let root: Value = serde_json::from_slice(body)
        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut parts = Vec::new();
    for msg in array(&root["messages"]) {
        push(&mut parts, &msg["role"]);
        push(&mut parts, &msg["name"]);
        content(&mut parts, &msg["content"]);
        for call in array(&msg["tool_calls"]) {
            for key in ["id", "type"] {
                push(&mut parts, &call[key]);
            }
            for key in ["name", "description", "arguments", "parameters"] {
                push(&mut parts, &call["function"][key]);
            }
        }
        for key in ["name", "arguments"] {
            push(&mut parts, &msg["function_call"][key]);
        }
    }
    for tool in array(&root["tools"]) {
        for key in ["type", "name", "description"] {
            push(&mut parts, &tool[key]);
        }
        if let Some(function) = tool.get("function") {
            for key in ["name", "description", "parameters"] {
                push(&mut parts, &function[key]);
            }
        }
    }
    for function in array(&root["functions"]) {
        for key in ["name", "description", "parameters"] {
            push(&mut parts, &function[key]);
        }
    }
    push(&mut parts, &root["tool_choice"]);
    for key in ["type", "name", "json_schema", "schema"] {
        push(&mut parts, &root["response_format"][key]);
    }
    push(&mut parts, &root["input"]);
    push(&mut parts, &root["prompt"]);
    let model = model.trim().to_ascii_lowercase();
    let encoder = if model.is_empty()
        || model.starts_with("gpt-3")
        || model.starts_with("gpt-4")
            && !model.starts_with("gpt-4o")
            && !model.starts_with("gpt-4.1")
    {
        tiktoken_rs::cl100k_base_singleton()
    } else {
        tiktoken_rs::o200k_base_singleton()
    };
    i64::try_from(encoder.count_ordinary(parts.join("\n").trim()))
        .map_err(|_| failure(StatusCode::BAD_REQUEST, "token count overflow"))
}
pub(super) fn execute(
    prepared: PreparedExecution,
    state: &PreparedState,
) -> Result<ExecutionResponse, ExecutionError> {
    let count = match state.route.format.as_str() {
        "claude" => crate::providers::claude::count_input_tokens(&prepared.translated_payload)?,
        "openai-response" => crate::providers::codex::count_input_tokens(
            &prepared.upstream_model,
            &prepared.translated_payload,
        )?,
        _ => chat_count(&prepared.upstream_model, &prepared.translated_payload)?,
    };
    let payload = match state.response_format.as_ref() {
        "gemini" => json!({"totalTokens":count}),
        "claude" | "openai-response" => json!({"input_tokens":count}),
        _ => json!({"usage":{"prompt_tokens":count,"completion_tokens":0,"total_tokens":count}}),
    };
    if let Some(observation) = &prepared.observation {
        observation.mark_terminal();
        observation
            .replace_primary_detail(json!({"input_tokens":0,"output_tokens":0,"total_tokens":0}));
    }
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-cpa-token-count",
        http::HeaderValue::from_static("estimated"),
    );
    Ok(ExecutionResponse {
        status: StatusCode::OK,
        headers,
        body: Body::from(payload.to_string()),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}
