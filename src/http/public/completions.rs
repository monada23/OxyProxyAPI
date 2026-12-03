use serde_json::{Value, json};

pub fn completions_request(input: &Value) -> Value {
    let prompt = match input.get("prompt") {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(parts)) => parts
            .iter()
            .filter_map(Value::as_str)
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    };
    let mut result = json!({"model":input.get("model").and_then(Value::as_str).unwrap_or(""),"messages":[{"role":"user","content":if prompt.is_empty() { "Complete this:" } else { &prompt }}]});
    for name in [
        "max_tokens",
        "temperature",
        "top_p",
        "frequency_penalty",
        "presence_penalty",
    ] {
        if let Some(value) = input.get(name).filter(|v| v.is_number()) {
            result[name] = value.clone();
        }
    }
    for name in ["stream", "echo"] {
        if let Some(value) = input.get(name).filter(|v| v.is_boolean()) {
            result[name] = value.clone();
        }
    }
    if let Some(value) = input.get("stop").filter(|v| !v.is_null()) {
        result["stop"] = value.clone();
    }
    match input.get("logprobs") {
        Some(Value::Bool(v)) => result["logprobs"] = Value::Bool(*v),
        Some(Value::Number(v)) => {
            let count = v.as_i64().unwrap_or(0);
            result["logprobs"] = Value::Bool(count > 0);
            if count > 0 {
                result["top_logprobs"] = Value::from(count);
            }
        }
        _ => {}
    }
    if let Some(value) = input.get("top_logprobs").filter(|v| v.is_number()) {
        result["top_logprobs"] = value.clone();
    }
    result
}

pub fn completions_response(input: &Value) -> Value {
    let mut result = json!({"id":input.get("id").and_then(Value::as_str).unwrap_or(""),"object":"text_completion","created":input.get("created").and_then(Value::as_i64).unwrap_or(0),"model":input.get("model").and_then(Value::as_str).unwrap_or(""),"choices":[]});
    if let Some(usage) = input.get("usage").filter(|v| v.is_object()) {
        result["usage"] = usage.clone();
    }
    if let Some(choices) = input.get("choices").and_then(Value::as_array) {
        result["choices"] = Value::Array(choices.iter().map(|choice| {
            let mut mapped = json!({"index":choice.get("index").and_then(Value::as_i64).unwrap_or(0),"finish_reason":choice.get("finish_reason").and_then(Value::as_str).filter(|s| !s.is_empty())});
            if let Some(content) = choice.get("message").or_else(|| choice.get("delta")).and_then(|m| m.get("content")) {
                mapped["text"] = Value::from(content.as_str().unwrap_or(""));
            }
            if let Some(logprobs) = choice.get("logprobs") { mapped["logprobs"] = logprobs.clone(); }
            mapped
        }).collect());
    }
    result
}

pub fn completions_stream_chunk(input: &Value) -> Option<Value> {
    let choices = input.get("choices").and_then(Value::as_array);
    let has_content = choices.is_some_and(|choices| {
        choices.iter().any(|c| {
            c.pointer("/delta/content")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
                || c.get("finish_reason")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
        })
    });
    if !has_content && !input.get("usage").is_some_and(Value::is_object) {
        return None;
    }
    let mut result = json!({"id":input.get("id").and_then(Value::as_str).unwrap_or(""),"object":"text_completion","created":input.get("created").and_then(Value::as_i64).unwrap_or(0),"model":input.get("model").and_then(Value::as_str).unwrap_or(""),"choices":[]});
    if let Some(choices) = choices {
        result["choices"] = Value::Array(choices.iter().map(|choice| {
            let mut mapped = json!({"index":choice.get("index").and_then(Value::as_i64).unwrap_or(0),"text":choice.pointer("/delta/content").and_then(Value::as_str).unwrap_or(""),"finish_reason":choice.get("finish_reason").and_then(Value::as_str).filter(|s| !s.is_empty())});
            if let Some(logprobs) = choice.get("logprobs") { mapped["logprobs"] = logprobs.clone(); }
            mapped
        }).collect());
    }
    if let Some(usage) = input.get("usage").filter(|v| v.is_object()) {
        result["usage"] = usage.clone();
    }
    Some(result)
}
