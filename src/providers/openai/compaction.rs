//! Portable Responses compaction capsules from the pinned CPA helper contract.
use super::*;
use crate::providers::claude::compaction as capsule;

pub fn triggered(payload: &Bytes) -> bool {
    serde_json::from_slice::<Value>(payload)
        .ok()
        .is_some_and(|v| {
            v["input"]
                .as_array()
                .is_some_and(|items| items.iter().any(|i| i["type"] == "compaction_trigger"))
        })
}

pub fn expand(payload: &Bytes, preserve_foreign: bool) -> Result<Bytes, ExecutionError> {
    let Ok(mut value) = serde_json::from_slice::<Value>(payload) else {
        return Ok(payload.clone());
    };
    let Some(items) = value["input"].as_array_mut() else {
        return Ok(payload.clone());
    };
    let mut changed = false;
    let mut expanded = Vec::with_capacity(items.len());
    for item in items.iter() {
        if item["type"] != "compaction" {
            expanded.push(item.clone());
            continue;
        }
        let encrypted = item["encrypted_content"].as_str().unwrap_or("");
        let recognized = encrypted.trim().starts_with("cpa-ag-compact-v1:")
            || item["id"]
                .as_str()
                .is_some_and(|s| s.trim().starts_with("cmp_ag_compact_"));
        if !recognized && preserve_foreign {
            expanded.push(item.clone());
            continue;
        }
        changed = true;
        if recognized {
            let summary = capsule::unseal(encrypted)?;
            expanded.push(json!({"type":"message","role":"developer","content":[{"type":"input_text","text":format!("Context summary from previous turns:\n{summary}")}]}));
        }
    }
    if !changed {
        return Ok(payload.clone());
    }
    *items = expanded;
    Ok(Bytes::from(value.to_string()))
}

pub fn summary(payload: &Bytes) -> Result<Bytes, ExecutionError> {
    let raw = capsule::summary(payload)?;
    let mut body: Value = serde_json::from_slice(&raw)
        .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?;
    let object = body.as_object_mut().unwrap();
    object.remove("tools");
    object.remove("additional_tools");
    Ok(Bytes::from(body.to_string()))
}

pub fn response(model: &str, summary: &Bytes, stream: bool) -> Result<Bytes, ExecutionError> {
    let value: Value = serde_json::from_slice(summary)
        .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
    let status = value["status"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| value["response"]["status"].as_str())
        .unwrap_or("missing")
        .trim()
        .to_lowercase();
    if status != "completed" {
        return Err(failure(
            StatusCode::BAD_GATEWAY,
            format!("compaction summary response status is {status:?}, want \"completed\""),
        ));
    }
    let event = value["type"].as_str().unwrap_or("").trim().to_lowercase();
    if matches!(event.as_str(), "response.incomplete" | "response.failed") {
        return Err(failure(
            StatusCode::BAD_GATEWAY,
            format!("compaction summary response terminal event is {event:?}"),
        ));
    }
    for (path, pointer) in [
        ("incomplete_details", "/incomplete_details"),
        (
            "response.incomplete_details",
            "/response/incomplete_details",
        ),
        ("error", "/error"),
        ("response.error", "/response/error"),
    ] {
        if value.pointer(pointer).is_some_and(|v| !v.is_null()) {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                format!("compaction summary response contains {path}"),
            ));
        }
    }
    for item in value["output"].as_array().into_iter().flatten() {
        let status = item["status"].as_str().unwrap_or("").trim().to_lowercase();
        if !status.is_empty() && status != "completed" {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                format!("compaction summary output item status is {status:?}, want \"completed\""),
            ));
        }
    }
    let mut text = Vec::new();
    for item in value["output"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|i| i["type"] == "message")
    {
        if let Some(content) = item["content"].as_str().filter(|s| !s.is_empty()) {
            text.push(content);
        }
        for part in item["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|p| matches!(p["type"].as_str(), Some("output_text" | "text")))
        {
            if let Some(content) = part["text"].as_str().filter(|s| !s.is_empty()) {
                text.push(content);
            }
        }
    }
    if text.is_empty() {
        for part in value
            .pointer("/response/candidates/0/content/parts")
            .or_else(|| value.pointer("/candidates/0/content/parts"))
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if part["thought"] != true
                && let Some(content) = part["text"].as_str().filter(|s| !s.is_empty())
            {
                text.push(content);
            }
        }
    }
    if text.is_empty() {
        for part in value["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|p| p["type"] == "text")
        {
            if let Some(content) = part["text"].as_str().filter(|s| !s.is_empty()) {
                text.push(content);
            }
        }
    }
    if text.is_empty()
        && let Some(content) = value
            .pointer("/choices/0/message/content")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    {
        text.push(content);
    }
    if text.is_empty() {
        return Err(failure(
            StatusCode::BAD_GATEWAY,
            "extract summary: no summary text found in upstream response",
        ));
    }
    let encrypted = capsule::seal(&text.join("\n"), model)?;
    let now = chrono::Utc::now().timestamp();
    let id = format!("resp_ag_compact_{}", uuid::Uuid::new_v4());
    let item = json!({"type":"compaction","status":"completed","id":format!("cmp_ag_compact_{}",uuid::Uuid::new_v4()),"encrypted_content":encrypted});
    let usage = &value["usage"];
    let input = usage["input_tokens"]
        .as_i64()
        .or_else(|| usage["prompt_tokens"].as_i64())
        .unwrap_or(0);
    let output = usage["output_tokens"]
        .as_i64()
        .or_else(|| usage["completion_tokens"].as_i64())
        .unwrap_or(0);
    let total = usage["total_tokens"]
        .as_i64()
        .filter(|n| *n != 0)
        .unwrap_or(input + output);
    let cached = usage
        .pointer("/input_tokens_details/cached_tokens")
        .or_else(|| usage.pointer("/prompt_tokens_details/cached_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let reasoning = usage
        .pointer("/output_tokens_details/reasoning_tokens")
        .or_else(|| usage.pointer("/completion_tokens_details/reasoning_tokens"))
        .and_then(Value::as_i64)
        .unwrap_or(0);
    let mut response = json!({"object":"response.compaction","status":"completed","id":id,"created_at":now,"model":model,"output":[item],"usage":{"input_tokens_details":{"cached_tokens":cached},"output_tokens_details":{"reasoning_tokens":reasoning},"input_tokens":input,"output_tokens":output,"total_tokens":total}});
    if !stream {
        return Ok(Bytes::from(response.to_string()));
    }
    response["object"] = json!("response");
    response["background"] = json!(false);
    response["error"] = Value::Null;
    response["completed_at"] = json!(now);
    let created = json!({"object":"response","status":"in_progress","background":false,"error":null,"output":[],"id":id,"created_at":now,"model":model});
    let mut pending = item.clone();
    pending["status"] = json!("in_progress");
    let mut out = Vec::new();
    for (sequence, (name, mut data)) in [
        ("response.created", json!({"response":created})),
        ("response.in_progress", json!({"response":created})),
        (
            "response.output_item.added",
            json!({"output_index":0,"item":pending}),
        ),
        (
            "response.output_item.done",
            json!({"output_index":0,"item":item}),
        ),
        ("response.completed", json!({"response":response})),
    ]
    .into_iter()
    .enumerate()
    {
        data["type"] = json!(name);
        data["sequence_number"] = json!(sequence);
        out.extend_from_slice(format!("event: {name}\ndata: {data}\n\n").as_bytes());
    }
    Ok(Bytes::from(out))
}
