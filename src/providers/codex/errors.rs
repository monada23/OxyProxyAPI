use super::*;
use serde_json::json;

pub(super) fn upstream(
    status: StatusCode,
    headers: HeaderMap,
    mut body: Bytes,
    model_level_cooling: bool,
) -> ExecutionError {
    let value: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let code = string_at(&value, &["/error/code", "/code", "/body/error/code"]);
    let kind = string_at(&value, &["/error/type", "/type", "/body/error/type"]);
    let message = string_at(
        &value,
        &["/error/message", "/message", "/body/error/message"],
    );
    let lower = String::from_utf8_lossy(&body).to_ascii_lowercase();
    let usage_limit = [&value["error"], &value, &value["body"]["error"]]
        .iter()
        .any(|v| {
            v["type"]
                .as_str()
                .is_some_and(|s| s.eq_ignore_ascii_case("usage_limit_reached"))
        });
    let billing_limit = [
        &value["error"],
        &value,
        &value["body"]["error"],
        &value["response"]["error"],
    ]
    .iter()
    .any(|v| {
        v["type"]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("insufficient_quota"))
            || v["code"].as_str().is_some_and(|s| {
                matches!(
                    s.to_ascii_lowercase().as_str(),
                    "insufficient_quota" | "credit_balance_exhausted"
                )
            })
    });
    let capacity = !usage_limit
        && !billing_limit
        && (code.is_empty()
            || matches!(
                code.to_ascii_lowercase().as_str(),
                "turn_rate_limit_exceeded" | "model_at_capacity" | "model_is_at_capacity"
            ))
        && (code.eq_ignore_ascii_case("turn_rate_limit_exceeded")
            || lower.contains("model_at_capacity")
            || lower.contains("model_is_at_capacity")
            || lower.contains("model") && lower.contains("at capacity")
            || code.is_empty()
                && kind.eq_ignore_ascii_case("rate_limit_error")
                && message.to_ascii_lowercase().contains("at capacity"));
    let status = if usage_limit || billing_limit || capacity {
        StatusCode::TOO_MANY_REQUESTS
    } else {
        status
    };
    let retry_after = if status == StatusCode::TOO_MANY_REQUESTS && usage_limit {
        [&value["error"], &value, &value["body"]["error"]]
            .iter()
            .find_map(|quota| {
                let now = chrono::Utc::now().timestamp();
                quota["resets_at"]
                    .as_i64()
                    .filter(|at| *at > now)
                    .and_then(|at| u64::try_from(at - now).ok())
                    .or_else(|| {
                        quota["resets_in_seconds"]
                            .as_u64()
                            .filter(|seconds| *seconds > 0)
                    })
                    .map(Duration::from_secs)
            })
    } else {
        None
    }
    .or_else(|| {
        if !matches!(
            status.as_u16(),
            408 | 429 | 500 | 502 | 503 | 504 | 520..=526
        ) {
            return None;
        }
        let raw = headers
            .get(http::header::RETRY_AFTER)?
            .to_str()
            .ok()?
            .trim();
        raw.parse::<u64>()
            .ok()
            .map(Duration::from_secs)
            .or_else(|| {
                chrono::DateTime::parse_from_rfc2822(raw).ok().map(|at| {
                    Duration::from_secs(
                        (at.timestamp() - chrono::Utc::now().timestamp()).max(0) as u64
                    )
                })
            })
    });
    let message_lower = message.to_ascii_lowercase();
    let classification = if status == StatusCode::PAYLOAD_TOO_LARGE
        || matches!(
            code.to_ascii_lowercase().as_str(),
            "context_length_exceeded" | "context_too_large"
        )
        || (kind.is_empty() || kind.eq_ignore_ascii_case("invalid_request_error"))
            && [
                "context length",
                "context_length",
                "maximum context",
                "too many tokens",
            ]
            .iter()
            .any(|text| message_lower.contains(text))
    {
        Some(("context_too_large", "invalid_request_error"))
    } else if lower.contains("invalid signature in thinking block")
        || lower.contains("invalid_encrypted_content")
    {
        Some(("thinking_signature_invalid", "invalid_request_error"))
    } else if code.eq_ignore_ascii_case("previous_response_not_found")
        || lower.contains("previous_response_not_found")
        || lower.contains("previous_response_id") && lower.contains("not found")
    {
        Some(("previous_response_not_found", "invalid_request_error"))
    } else if status == StatusCode::UNAUTHORIZED
        || kind.eq_ignore_ascii_case("authentication_error")
        || code.eq_ignore_ascii_case("invalid_api_key")
        || lower.contains("invalid or expired token")
        || lower.contains("refresh_token_reused")
    {
        Some(("auth_unavailable", "authentication_error"))
    } else {
        None
    };
    if let Some((code, kind)) = classification {
        let message = if message.is_empty() {
            String::from_utf8_lossy(&body).into_owned()
        } else {
            message.to_owned()
        };
        body = serde_json::to_vec(&json!({"error":{"message":message,"type":kind,"code":code}}))
            .unwrap_or_default()
            .into();
    }
    ExecutionError {
        status,
        message: String::from_utf8_lossy(&body).into_owned().into(),
        body,
        headers,
        retry_after,
        request_scoped: false,
        credential_scoped: billing_limit || (usage_limit && !model_level_cooling),
        stream_truncated: false,
        transient_rate_limit: capacity,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}

pub(super) fn terminal(value: &Value, model_level_cooling: bool) -> Option<ExecutionError> {
    if !matches!(value["type"].as_str(), Some("error" | "response.failed")) {
        return None;
    }
    let error = value
        .pointer("/response/error")
        .or_else(|| value.pointer("/error"))
        .or_else(|| value.pointer("/body/error"))
        .filter(|v| !v.is_null())
        .cloned()
        .unwrap_or_else(|| json!({"message":"upstream stream failed without error details"}));
    let mut body = json!({"error": if error.is_object() { error } else { json!({"message":error.as_str().unwrap_or("")}) }});
    if body["error"]["message"]
        .as_str()
        .is_none_or(|s| s.trim().is_empty())
    {
        let fallback = body["error"]["code"]
            .as_str()
            .or_else(|| body["error"]["type"].as_str())
            .unwrap_or("upstream stream failed without error details")
            .to_owned();
        body["error"]["message"] = json!(fallback);
    }
    let code = body["error"]["code"].as_str().unwrap_or("");
    let kind = body["error"]["type"].as_str().unwrap_or("");
    let status = [
        "/status",
        "/status_code",
        "/body/status",
        "/body/status_code",
        "/error/status",
        "/error/status_code",
        "/response/error/status",
        "/response/error/status_code",
    ]
    .iter()
    .find_map(|path| {
        value
            .pointer(path)
            .and_then(Value::as_u64)
            .filter(|n| (400..=599).contains(n))
            .and_then(|n| StatusCode::from_u16(n as u16).ok())
    })
    .unwrap_or_else(|| match (kind, code) {
        ("authentication_error", _) | (_, "invalid_api_key" | "unauthorized") => {
            StatusCode::UNAUTHORIZED
        }
        ("permission_error", _) | (_, "forbidden" | "permission_denied") => StatusCode::FORBIDDEN,
        ("not_found_error", _) | (_, "not_found" | "model_not_found") => StatusCode::NOT_FOUND,
        ("rate_limit_error" | "insufficient_quota", _)
        | (
            _,
            "rate_limit_exceeded"
            | "insufficient_quota"
            | "credit_balance_exhausted"
            | "websocket_connection_limit_reached",
        ) => StatusCode::TOO_MANY_REQUESTS,
        ("invalid_request_error" | "bad_request_error" | "image_generation_user_error", _)
        | (
            _,
            "invalid_value"
            | "invalid_request_error"
            | "context_length_exceeded"
            | "context_too_large"
            | "cyber_policy"
            | "cyber_policy_violation"
            | "bio_policy"
            | "misalignment_policy_violation"
            | "invalid_prompt"
            | "content_policy_violation"
            | "image_content_policy_violation",
        ) => StatusCode::BAD_REQUEST,
        _ => StatusCode::BAD_GATEWAY,
    });
    let mut headers = HeaderMap::new();
    let mut seen = std::collections::HashSet::new();
    for path in [
        "/headers",
        "/body/headers",
        "/error/headers",
        "/body/error/headers",
        "/response/error/headers",
    ] {
        if let Some(values) = value.pointer(path).and_then(Value::as_object) {
            for (name, value) in values {
                if !seen.insert(name.to_ascii_lowercase()) {
                    continue;
                }
                let raw = match value {
                    Value::String(s) => s.trim().to_owned(),
                    Value::Number(_) | Value::Bool(_) => value.to_string(),
                    _ => continue,
                };
                if raw.is_empty() {
                    continue;
                }
                if let (Ok(name), Ok(value)) = (
                    http::HeaderName::from_bytes(name.as_bytes()),
                    http::HeaderValue::from_str(&raw),
                ) {
                    headers.insert(name, value);
                }
            }
        }
    }
    let immediate = code == "websocket_connection_limit_reached"
        || kind == "websocket_connection_limit_reached";
    let mut error = upstream(
        status,
        headers,
        serde_json::to_vec(&body).unwrap_or_default().into(),
        model_level_cooling,
    );
    if immediate {
        error.retry_after = Some(Duration::ZERO);
    }
    Some(error)
}

fn string_at<'a>(value: &'a Value, paths: &[&str]) -> &'a str {
    paths
        .iter()
        .find_map(|path| {
            value
                .pointer(path)
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
        })
        .unwrap_or("")
        .trim()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn quota_reset_beats_header_and_capacity_is_not_generic_rate_limit() {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::RETRY_AFTER,
            http::HeaderValue::from_static("99"),
        );
        let quota = upstream(
            StatusCode::BAD_REQUEST,
            headers.clone(),
            Bytes::from_static(
                br#"{"error":{"type":"usage_limit_reached","resets_in_seconds":7}}"#,
            ),
            false,
        );
        assert_eq!(quota.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(quota.retry_after, Some(Duration::from_secs(7)));
        assert!(quota.credential_scoped);
        assert!(!quota.transient_rate_limit);
        let turn = upstream(
            StatusCode::SERVICE_UNAVAILABLE,
            headers.clone(),
            Bytes::from_static(
                br#"{"error":{"code":"turn_rate_limit_exceeded","message":"at capacity"}}"#,
            ),
            false,
        );
        assert_eq!(turn.status, StatusCode::TOO_MANY_REQUESTS);
        assert!(turn.transient_rate_limit);
        let generic = upstream(
            StatusCode::TOO_MANY_REQUESTS,
            headers,
            Bytes::from_static(
                br#"{"error":{"code":"rate_limit_exceeded","message":"model at capacity"}}"#,
            ),
            false,
        );
        assert!(!generic.transient_rate_limit);
        assert_eq!(generic.retry_after, Some(Duration::from_secs(99)));
    }
    #[test]
    fn websocket_header_shadowing_and_explicit_zero_are_preserved() {
        let value = json!({"type":"error","status":429,"headers":{"Retry-After":""},"error":{"code":"websocket_connection_limit_reached","headers":{"Retry-After":"17"}}});
        let error = terminal(&value, false).unwrap();
        assert_eq!(error.retry_after, Some(Duration::ZERO));
        assert!(!error.headers.contains_key(http::header::RETRY_AFTER));
    }
}
