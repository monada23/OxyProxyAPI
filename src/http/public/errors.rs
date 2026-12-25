use http::StatusCode;
use serde_json::{Value, json};

pub fn gemini_error(status: StatusCode, text: &str) -> Value {
    let text = if text.trim().is_empty() {
        status.canonical_reason().unwrap_or("")
    } else {
        text.trim()
    };
    let parsed = serde_json::from_str::<Value>(text).ok();
    let existing = parsed
        .as_ref()
        .map(|v| v.as_array().and_then(|a| a.first()).unwrap_or(v))
        .and_then(|v| v.get("error"));
    if let Some(existing) =
        existing.filter(|e| e.get("code").and_then(Value::as_u64).is_some_and(|v| v > 0))
    {
        let code = existing["code"].as_u64().unwrap();
        let status_code = u16::try_from(code)
            .ok()
            .and_then(|v| StatusCode::from_u16(v).ok());
        let message = existing
            .get("message")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| status_code.and_then(|s| s.canonical_reason()).unwrap_or(""));
        let rpc = existing
            .get("status")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| gemini_rpc_status(code));
        let mut error = json!({"code":code,"message":message,"status":rpc});
        if let Some(details) = existing
            .get("details")
            .filter(|v| v.as_array().is_some_and(|a| !a.is_empty()))
        {
            error["details"] = details.clone();
        }
        return json!({"error":error});
    }
    let message = parsed
        .as_ref()
        .and_then(|v| {
            v.pointer("/error/message")
                .or_else(|| v.pointer("/0/error/message"))
                .or_else(|| v.get("message"))
        })
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(text);
    json!({"error":{"code":status.as_u16(),"message":message,"status":gemini_rpc_status(u64::from(status.as_u16()))}})
}

pub fn gemini_rpc_status(status: u64) -> &'static str {
    match status {
        400 => "INVALID_ARGUMENT",
        401 => "UNAUTHENTICATED",
        403 => "PERMISSION_DENIED",
        404 => "NOT_FOUND",
        408 | 504 => "DEADLINE_EXCEEDED",
        409 => "ABORTED",
        429 => "RESOURCE_EXHAUSTED",
        499 => "CANCELLED",
        501 => "UNIMPLEMENTED",
        502 | 503 => "UNAVAILABLE",
        n if n >= 500 => "INTERNAL",
        n if n >= 400 => "INVALID_ARGUMENT",
        _ => "UNKNOWN",
    }
}

pub fn claude_error(
    status: StatusCode,
    text: &str,
    cooldown_retry_seconds: Option<i64>,
    thread_not_found: bool,
) -> Value {
    let text = if text.trim().is_empty() {
        status.canonical_reason().unwrap_or("")
    } else {
        text.trim()
    };
    let parsed = serde_json::from_str::<Value>(text).ok();
    let mut kind = match status.as_u16() {
        401 => "authentication_error",
        402 => "billing_error",
        403 => "permission_error",
        404 => "not_found_error",
        409 => "conflict_error",
        413 => "request_too_large",
        429 => "rate_limit_error",
        408 | 504 => "timeout_error",
        529 => "overloaded_error",
        n if n >= 500 => "api_error",
        _ => "invalid_request_error",
    };
    let mut message = text.to_owned();
    if let Some(parsed) = parsed.as_ref().filter(|v| v.is_object()) {
        if let Some(error) = parsed.get("error").filter(|v| v.is_object()) {
            if let Some(t) = error
                .get("type")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                kind = t;
            }
            if let Some(m) = error
                .get("message")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or_else(|| {
                    error
                        .get("code")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                })
            {
                message = m.to_owned();
            }
        } else {
            if let Some(t) = parsed
                .get("type")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty() && *s != "error")
            {
                kind = t;
            }
            if let Some(m) = parsed
                .get("message")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                message = m.to_owned();
            }
        }
    }
    if kind == "invalid_request_error" {
        let lower = message.to_lowercase();
        if !lower.starts_with("prompt is too long") {
            let mut remainder = lower.as_str();
            while let Some(index) = remainder.find("input token count") {
                remainder = &remainder[index + "input token count".len()..];
                let mut suffix = remainder.trim();
                if suffix.starts_with('(') {
                    if let Some(end) = suffix.find(')') {
                        suffix = suffix[end + 1..].trim();
                    }
                }
                if suffix.starts_with("exceeds the maximum") {
                    message = format!("prompt is too long: {message}");
                    break;
                }
            }
        }
    }
    if status == StatusCode::TOO_MANY_REQUESTS {
        if let Some(seconds) = cooldown_retry_seconds.filter(|s| *s > 0) {
            let delay = if seconds <= i64::MAX / 1_000_000_000 {
                let hours = seconds / 3600;
                let minutes = (seconds % 3600) / 60;
                let seconds = seconds % 60;
                if hours > 0 {
                    format!("{hours}h{minutes}m{seconds}s")
                } else if minutes > 0 {
                    format!("{minutes}m{seconds}s")
                } else {
                    format!("{seconds}s")
                }
            } else {
                format!("{seconds}s")
            };
            message.push_str(&format!(" (reset after {delay})"));
        }
    }
    let mut response = json!({"type":"error","error":{"type":kind,"message":message}});
    if thread_not_found {
        response["error"]["details"] = json!({"error_code":"thread_not_found"});
    }
    response
}
pub fn execution_error(
    error: &crate::core::ExecutionError,
    format: &str,
) -> axum::response::Response {
    use crate::http::common::{error_body, filtered_upstream_headers};
    use axum::response::IntoResponse;
    use bytes::Bytes;
    use http::{HeaderMap, StatusCode};
    use serde_json::Value;

    let text = std::str::from_utf8(&error.body)
        .ok()
        .filter(|text| !text.trim().is_empty())
        .unwrap_or(&error.message);
    let body = match format {
        "claude" => serde_json::to_vec(&claude_error(
            error.status,
            text,
            None,
            error.message.contains("thread_not_found"),
        ))
        .unwrap_or_default(),
        "gemini" | "interactions" => {
            serde_json::to_vec(&gemini_error(error.status, text)).unwrap_or_default()
        }
        _ => serde_json::from_slice::<Value>(&error.body)
            .ok()
            .filter(|value| !value.is_null())
            .and_then(|value| serde_json::to_vec(&value).ok())
            .unwrap_or_else(|| {
                serde_json::to_vec(&error_body(error.status, error.message.trim(), false))
                    .unwrap_or_default()
            }),
    };
    let mut response = (error.status, Bytes::from(body)).into_response();
    let headers: HeaderMap = filtered_upstream_headers(&error.headers);
    for (name, value) in headers {
        if let Some(name) = name {
            response.headers_mut().append(name, value);
        }
    }
    if !response.headers().contains_key(http::header::CONTENT_TYPE) {
        response.headers_mut().insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json; charset=utf-8"),
        );
    }
    if error.status == StatusCode::TOO_MANY_REQUESTS
        && let Some(retry) = error.retry_after
    {
        if let Ok(value) = http::HeaderValue::from_str(&retry.as_secs().to_string()) {
            response
                .headers_mut()
                .insert(http::header::RETRY_AFTER, value);
        }
    }
    response
}
