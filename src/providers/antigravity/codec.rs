use super::failure;
use crate::core::ExecutionError;
use bytes::Bytes;
use http::StatusCode;
use serde_json::{Value, json};

// Transport framing is deliberately after payload rules; it must not resurrect removed fields.
pub fn aicode_request(
    envelope: &Value,
    business: bool,
) -> Result<(Value, http::HeaderMap), ExecutionError> {
    let request = &envelope["request"];
    let mut out = json!({});
    let mut headers = http::HeaderMap::new();
    for field in [
        "contents",
        "systemInstruction",
        "generationConfig",
        "tools",
        "toolConfig",
        "safetySettings",
        "labels",
        "sessionId",
    ] {
        if let Some(value) = request.get(field).filter(|v| !v.is_null()) {
            if field != "sessionId" || !business {
                out[field] = value.clone();
            }
        }
    }
    let experience = request
        .pointer("/aicode/experience")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let credits = request
        .get("enabledCreditTypes")
        .or_else(|| envelope.get("enabledCreditTypes"));
    let paid = credits
        .and_then(Value::as_array)
        .is_some_and(|items| items.iter().any(|v| v == "GOOGLE_ONE_AI" || v == 1));
    if !experience.is_empty() {
        out["aicode"] = request["aicode"].clone();
        out["aicode"]
            .as_object_mut()
            .unwrap()
            .remove("enabled_credits");
        if paid {
            out["aicode"]["enabledCredits"] = json!(["GOOGLE_ONE_AI"]);
        } else {
            out["aicode"]
                .as_object_mut()
                .unwrap()
                .remove("enabledCredits");
        }
    } else {
        if paid
            || request
                .get("aicode")
                .and_then(Value::as_object)
                .is_some_and(|v| !v.is_empty())
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "aicode request requires a non-empty experience",
            ));
        }
        if let Some(model) = envelope.get("model") {
            out["model"] = model.clone();
        }
    }
    if let Some(entitlement) = request.get("entitlement") {
        out["entitlement"] = entitlement.clone();
    }
    if out
        .pointer("/generationConfig/thinkingConfig/thinkingBudget")
        .is_some()
        && out
            .pointer("/generationConfig/thinkingConfig/thinkingLevel")
            .is_some()
    {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "aicode thinkingConfig cannot contain both thinkingBudget and thinkingLevel",
        ));
    }
    if business {
        if let Some(parent) = request
            .get("parent")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            out["parent"] = json!(if parent.starts_with("projects/") {
                parent.to_owned()
            } else {
                format!("projects/{parent}")
            });
        }
        if let Some(labels) = out.get_mut("labels").and_then(Value::as_object_mut) {
            for (label, header) in [
                ("prompt_id", "x-aicode-prompt-id"),
                ("request_id", "x-aicode-request-id"),
                ("trajectory_id", "x-aicode-trajectory-id"),
            ] {
                if let Some(value) = labels
                    .remove(label)
                    .and_then(|v| v.as_str().map(str::to_owned))
                {
                    headers.insert(
                        header,
                        http::HeaderValue::from_str(&value)
                            .map_err(|e| failure(StatusCode::BAD_REQUEST, e.to_string()))?,
                    );
                }
            }
            for value in labels.values_mut() {
                if let Some(text) = value.as_str() {
                    *value = json!(text.to_lowercase());
                }
            }
        }
    }
    Ok((out, headers))
}

pub(super) fn stage_credit_types(envelope: &mut Value, count: bool) {
    let chosen = [
        "/enabledCreditTypes",
        "/enabled_credit_types",
        "/request/enabledCreditTypes",
        "/request/enabled_credit_types",
    ]
    .iter()
    .find_map(|path| envelope.pointer(path).filter(|value| !value.is_null()))
    .cloned();
    if let Some(object) = envelope.as_object_mut() {
        object.remove("enabledCreditTypes");
        object.remove("enabled_credit_types");
    }
    if let Some(request) = envelope.get_mut("request").and_then(Value::as_object_mut) {
        request.remove("enabledCreditTypes");
        request.remove("enabled_credit_types");
        if !count {
            if let Some(chosen) = chosen {
                request.insert("enabledCreditTypes".into(), chosen);
            }
        }
    }
}

pub fn v1internal_request(envelope: &mut Value, count: bool) {
    for field in ["aicode", "entitlement", "parent"] {
        if let Some(object) = envelope.as_object_mut() {
            object.remove(field);
        }
        if let Some(object) = envelope.get_mut("request").and_then(Value::as_object_mut) {
            object.remove(field);
        }
    }
    let credits = envelope
        .get_mut("request")
        .and_then(Value::as_object_mut)
        .and_then(|r| r.remove("enabledCreditTypes"));
    if let Some(object) = envelope.as_object_mut() {
        object.remove("enabled_credit_types");
        if count {
            object.remove("enabledCreditTypes");
        } else if let Some(credits) = credits {
            object.insert("enabledCreditTypes".into(), credits);
        }
    }
}

pub fn response(mut value: Value) -> Value {
    if value.get("response").is_some() || value.get("error").is_some() {
        return value;
    }
    let mut root = json!({});
    for (camel, snake) in [
        ("candidates", "candidates"),
        ("usageMetadata", "usage_metadata"),
        ("modelVersion", "model_version"),
        ("promptFeedback", "prompt_feedback"),
        ("responseId", "response_id"),
        ("createTime", "create_time"),
    ] {
        if let Some(value) = value.get(camel).or_else(|| value.get(snake)) {
            root[camel] = value.clone();
        }
    }
    for candidate in root["candidates"].as_array_mut().into_iter().flatten() {
        if let Some(reason) = candidate
            .get("finishReason")
            .or_else(|| candidate.get("finish_reason"))
            .and_then(|r| r.as_i64().or_else(|| r.as_str()?.parse().ok()))
        {
            candidate["finishReason"] = json!(match reason {
                1 => "STOP",
                2 => "MAX_TOKENS",
                3 => "SAFETY",
                4 => "RECITATION",
                5 => "OTHER",
                6 => "BLOCKLIST",
                7 => "PROHIBITED_CONTENT",
                8 => "SPII",
                9 => "MALFORMED_FUNCTION_CALL",
                10 => "IMAGE_SAFETY",
                11 => "IMAGE_PROHIBITED_CONTENT",
                12 => "IMAGE_RECITATION",
                13 => "IMAGE_OTHER",
                14 => "UNEXPECTED_TOOL_CALL",
                15 => "NO_IMAGE",
                _ => "FINISH_REASON_UNSPECIFIED",
            });
        }
    }
    if root.as_object().unwrap().is_empty() {
        return value;
    }
    let mut out = json!({"response":root});
    if let Some(object) = value.as_object_mut() {
        if let Some(credits) = object.remove("creditUsageMetadata") {
            for field in ["consumedCredits", "remainingCredits"] {
                if let Some(v) = credits.get(field) {
                    out[field] = v.clone();
                }
            }
        }
        for field in ["traceId", "metadata"] {
            if let Some(v) = object.remove(field) {
                out[field] = v;
            }
        }
    }
    out
}

pub fn continuation(value: &Value) -> Result<Option<&str>, ExecutionError> {
    let root = value.get("response").unwrap_or(value);
    let Some(candidate) = root.pointer("/candidates/0") else {
        return Ok(None);
    };
    let reason = candidate
        .get("finishReason")
        .or_else(|| candidate.get("finish_reason"))
        .and_then(Value::as_str)
        .unwrap_or("");
    if !reason.trim().eq_ignore_ascii_case("CONTINUATION") {
        return Ok(None);
    }
    candidate
        .get("continuationToken")
        .or_else(|| candidate.get("continuation_token"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(Some)
        .ok_or_else(|| {
            crate::providers::gemini::semantics::error(
                "upstream returned CONTINUATION finishReason without continuationToken".into(),
            )
        })
}

pub fn continuation_request(base: &Value, token: &str) -> Value {
    let mut next = base.clone();
    let request = if next["request"].is_object() {
        &mut next["request"]
    } else {
        &mut next
    };
    request
        .as_object_mut()
        .unwrap()
        .remove("continuation_token");
    request["continuationToken"] = json!(token.trim());
    if let Some(id) = next.get_mut("requestId").filter(|v| v.is_string()) {
        *id = json!(format!("agent/{}", uuid::Uuid::new_v4()));
    }
    next
}

pub fn encode(value: &Value) -> Bytes {
    Bytes::from(serde_json::to_vec(value).expect("JSON value serialization"))
}
