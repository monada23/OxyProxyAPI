use super::*;
use serde_json::json;
pub(super) fn triggered(source: &Value) -> bool {
    source
        .get("input")
        .and_then(Value::as_array)
        .is_some_and(|items| {
            items
                .iter()
                .any(|item| item.get("type").and_then(Value::as_str) == Some("compaction_trigger"))
        })
}
pub(super) fn events(prepared: &PreparedExecution, data: &Value) -> Vec<Value> {
    let id = data
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(|s| {
            if s.starts_with("resp_") {
                s.to_owned()
            } else {
                format!("resp_{}", s.trim_start_matches("cmp_"))
            }
        })
        .unwrap_or_else(|| {
            format!(
                "resp_xai_compaction_{}",
                chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default()
            )
        });
    let now = chrono::Utc::now().timestamp();
    let created = data
        .get("created_at")
        .and_then(Value::as_i64)
        .filter(|&n| n != 0)
        .unwrap_or(now);
    let completed = data
        .get("completed_at")
        .and_then(Value::as_i64)
        .filter(|&n| n != 0)
        .unwrap_or(now);
    let mut item = data
        .pointer("/output/0")
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or_else(|| json!({"type":"compaction"}));
    if item.get("type").is_none() {
        item["type"] = json!("compaction");
    }
    if item.get("id").is_none() {
        item["id"] = json!(format!("cmp_{}", id.strip_prefix("resp_").unwrap_or(&id)));
    }
    let request: Value =
        serde_json::from_slice(&prepared.translated_payload).unwrap_or(Value::Null);
    let mut response = json!({"id":id,"object":"response","created_at":created,"status":"in_progress","background":false,"error":null,"incomplete_details":null,"output":[],"model":data.get("model").and_then(Value::as_str).unwrap_or(&prepared.upstream_model)});
    for key in [
        "instructions",
        "max_output_tokens",
        "max_tool_calls",
        "parallel_tool_calls",
        "previous_response_id",
        "prompt_cache_key",
        "reasoning",
        "text",
        "tool_choice",
        "tools",
        "top_logprobs",
        "top_p",
        "truncation",
        "user",
        "metadata",
    ] {
        if let Some(value) = request.get(key) {
            response[key] = value.clone();
        }
    }
    let mut done = response.clone();
    done["status"] = json!("completed");
    done["completed_at"] = json!(completed);
    done["output"] = json!([item]);
    if let Some(usage) = data.get("usage") {
        done["usage"] = usage.clone();
        if done["usage"].is_object() {
            for (detail, field) in [
                ("input_tokens_details", "cached_tokens"),
                ("output_tokens_details", "reasoning_tokens"),
            ] {
                if done["usage"].get(detail).is_none_or(Value::is_null) {
                    done["usage"][detail] = json!({});
                }
                if done["usage"][detail].is_object() && done["usage"][detail].get(field).is_none() {
                    done["usage"][detail][field] = json!(0);
                }
            }
        }
    }
    let original: Value = serde_json::from_slice(&prepared.original_payload).unwrap_or(Value::Null);
    response["model"] = json!(
        original
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or(&prepared.upstream_model)
    );
    vec![
        json!({"type":"response.created","sequence_number":0,"response":response}),
        json!({"type":"response.in_progress","sequence_number":1,"response":response}),
        json!({"type":"response.output_item.added","sequence_number":2,"output_index":0,"item":item}),
        json!({"type":"keepalive","sequence_number":3}),
        json!({"type":"response.output_item.done","sequence_number":4,"output_index":0,"item":item}),
        json!({"type":"response.completed","sequence_number":5,"response":done}),
    ]
}

pub(super) fn validate(data: &Value) -> Result<(String, Value), ExecutionError> {
    if data
        .get("id")
        .and_then(Value::as_str)
        .is_none_or(|id| id.trim().is_empty())
        || data
            .get("output")
            .and_then(Value::as_array)
            .is_none_or(|items| items.is_empty())
    {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "xai websocket compaction response is missing compacted state",
        ));
    }
    let item = &data["output"][0];
    if item.get("type").and_then(Value::as_str).map(str::trim) != Some("compaction")
        || item
            .get("encrypted_content")
            .and_then(Value::as_str)
            .is_none_or(|s| s.trim().is_empty())
    {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "xai websocket compaction response is missing compacted state",
        ));
    }
    let original = data["id"].as_str().unwrap().trim();
    let id = if original.starts_with("resp_") {
        original.to_owned()
    } else {
        format!("resp_{}", original.strip_prefix("cmp_").unwrap_or(original))
    };
    let mut item = item.clone();
    if item.get("id").is_none() {
        item["id"] = json!(format!("cmp_{}", id.strip_prefix("resp_").unwrap_or(&id)));
    }
    Ok((id, item))
}
