use http::StatusCode;
use regex::Regex;
use serde_json::{Value, json};
use std::sync::LazyLock;

static SENSITIVE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)((?:\"?(?:api[_-]?key|access[_-]?token|token|authorization|secret)\"?)\s*[=:]\s*\"?)([^\s\"&,;}]+)"#).unwrap()
});
static BEARER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+").unwrap());

pub fn sanitize_text(text: &str, limit: usize) -> String {
    let text = SENSITIVE.replace_all(text, "${1}[REDACTED]");
    let text = BEARER.replace_all(&text, "Bearer [REDACTED]");
    match text.char_indices().nth(limit) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.into_owned(),
    }
}

fn sensitive_key(key: &str) -> bool {
    let key = key.trim().to_lowercase().replace('-', "_");
    if ["tokens", "token_count", "token_limit", "token_usage"]
        .iter()
        .any(|part| key.contains(part))
    {
        return false;
    }
    matches!(
        key.as_str(),
        "authorization"
            | "secret"
            | "password"
            | "passwd"
            | "api_key"
            | "apikey"
            | "token"
            | "access_token"
            | "refresh_token"
            | "id_token"
            | "auth_token"
            | "session_token"
            | "api_token"
            | "client_secret"
            | "client_key"
    ) || ["_secret", "_password", "_api_key", "_token"]
        .iter()
        .any(|suffix| key.ends_with(suffix))
}

fn sanitize_node(value: &mut Value) {
    match value {
        Value::String(text) => *text = sanitize_text(text, 2048),
        Value::Array(values) => {
            for value in values {
                sanitize_node(value);
            }
        }
        Value::Object(values) => {
            for (key, value) in values {
                if sensitive_key(key) {
                    *value = Value::from("[REDACTED]");
                } else {
                    sanitize_node(value);
                }
            }
        }
        _ => {}
    }
}

pub fn sanitize_error(text: &str) -> String {
    let Ok(mut value) = serde_json::from_str::<Value>(text.trim()) else {
        return sanitize_text(text.trim(), 2048);
    };
    if !value.is_object() {
        return sanitize_text(text.trim(), 2048);
    }
    if let Some(error) = ["/error", "/response/error", "/body/error"]
        .iter()
        .find_map(|path| value.pointer(path).filter(|error| error.is_object()))
    {
        let mut result = json!({"error":error});
        if let Some(sequence) = value.get("sequence_number") {
            result["sequence_number"] = sequence.clone();
        }
        value = result;
    }
    sanitize_node(&mut value);
    value.to_string()
}

pub fn error_status(value: &Value) -> StatusCode {
    for path in [
        "/status",
        "/status_code",
        "/error/status",
        "/error/status_code",
        "/response/error/status",
        "/response/error/status_code",
        "/body/status",
        "/body/status_code",
        "/body/error/status",
        "/body/error/status_code",
    ] {
        if let Some(status) = value
            .pointer(path)
            .and_then(|value| {
                value
                    .as_u64()
                    .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
            })
            .filter(|status| (400..=599).contains(status))
        {
            return StatusCode::from_u16(status as u16).unwrap();
        }
    }
    let kind = [
        "/error/type",
        "/response/error/type",
        "/body/error/type",
        "/type",
    ]
    .iter()
    .filter_map(|path| value.pointer(path).and_then(Value::as_str))
    .map(|kind| kind.trim().to_lowercase())
    .find(|kind| {
        !kind.is_empty()
            && !matches!(
                kind.as_str(),
                "error" | "response.failed" | "response.error"
            )
    })
    .unwrap_or_default();
    let code = [
        "/error/code",
        "/response/error/code",
        "/body/error/code",
        "/code",
    ]
    .iter()
    .filter_map(|path| value.pointer(path).and_then(Value::as_str))
    .map(|code| code.trim().to_lowercase())
    .find(|code| !code.is_empty())
    .unwrap_or_default();
    let status = if matches!(
        code.as_str(),
        "cyber_policy"
            | "cyber_policy_violation"
            | "bio_policy"
            | "misalignment_policy_violation"
            | "invalid_prompt"
            | "content_policy_violation"
            | "image_content_policy_violation"
    ) {
        400
    } else if kind == "not_found_error" || matches!(code.as_str(), "not_found" | "model_not_found")
    {
        404
    } else if kind == "authentication_error"
        || matches!(code.as_str(), "invalid_api_key" | "unauthorized")
    {
        401
    } else if kind == "permission_error"
        || matches!(code.as_str(), "forbidden" | "permission_denied")
    {
        403
    } else if kind == "rate_limit_error" || code == "rate_limit_exceeded" {
        429
    } else if matches!(
        kind.as_str(),
        "invalid_request"
            | "invalid_request_error"
            | "bad_request_error"
            | "image_generation_user_error"
    ) || matches!(code.as_str(), "invalid_value" | "invalid_request_error")
    {
        400
    } else {
        502
    };
    StatusCode::from_u16(status).unwrap()
}

fn policy_message(code: &str) -> Option<&'static str> {
    match code.trim().to_lowercase().as_str() {
        "bio_policy" => Some("This content was flagged for possible biological risk."),
        "cyber_policy" | "cyber_policy_violation" => {
            Some("This request has been flagged for possible cybersecurity risk.")
        }
        "misalignment_policy_violation" => {
            Some("This request was blocked due to a misalignment policy violation.")
        }
        "invalid_prompt" => Some("Invalid request."),
        _ => None,
    }
}

pub fn error_chunk(status: StatusCode, text: &str, mut sequence: i64, failed: bool) -> Value {
    let (code, kind) = match status.as_u16() {
        401 => ("invalid_api_key", "invalid_request_error"),
        403 => ("insufficient_quota", "invalid_request_error"),
        429 => ("rate_limit_exceeded", "invalid_request_error"),
        404 => ("model_not_found", "invalid_request_error"),
        408 => ("request_timeout", "server_error"),
        status if status >= 500 => ("internal_server_error", "server_error"),
        status if status >= 400 => ("invalid_request_error", "invalid_request_error"),
        _ => ("unknown_error", "invalid_request_error"),
    };
    sequence = sequence.max(0);
    let mut code = code.to_owned();
    let mut kind = kind.to_owned();
    let mut message = if text.trim().is_empty() {
        status.canonical_reason().unwrap_or("").to_owned()
    } else {
        text.trim().to_owned()
    };
    let mut param = Value::Null;
    let mut nested = None;
    if let Ok(root) = serde_json::from_str::<Value>(text.trim()) {
        if let Some(object) = root.as_object() {
            if let Some(value) = object
                .get("sequence_number")
                .filter(|value| value.is_number())
            {
                sequence = value
                    .as_i64()
                    .or_else(|| value.as_f64().map(|v| v as i64))
                    .unwrap_or(0);
            }
            let mut scalar = false;
            for path in ["/error", "/response/error", "/body/error"] {
                if let Some(value) = root.pointer(path).filter(|value| !value.is_null()) {
                    if value.is_object() {
                        nested = Some(value.clone());
                        break;
                    }
                    if let Some(value) = value.as_str().filter(|_| !scalar) {
                        message = if value.trim().is_empty() {
                            status.canonical_reason().unwrap_or("").into()
                        } else {
                            value.trim().into()
                        };
                        scalar = true;
                    }
                }
            }
            if nested.is_none() {
                let top_message = object
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|v| !v.is_empty());
                if let Some(value) = top_message {
                    message = value.into();
                }
                if let Some(value) = object
                    .get("code")
                    .filter(|value| !value.is_null())
                    .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
                    .filter(|value| !value.trim().is_empty())
                {
                    code = value.trim().to_owned();
                    if !scalar && top_message.is_none() {
                        message = policy_message(&code).unwrap_or(&code).into();
                    }
                }
                if let Some(value) = object
                    .get("type")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| {
                        !value.is_empty()
                            && !matches!(*value, "error" | "response.failed" | "response.error")
                    })
                {
                    kind = value.into();
                }
                if let Some(value) = object.get("param") {
                    param = value.clone();
                }
            }
        }
    }
    let error = if let Some(mut error) = nested {
        let code = error
            .get("code")
            .filter(|value| !value.is_null())
            .map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
            .unwrap_or_default();
        if !code.trim().is_empty() {
            if error
                .get("message")
                .and_then(Value::as_str)
                .is_none_or(|v| v.trim().is_empty())
            {
                error["message"] = Value::from(policy_message(&code).unwrap_or(&code));
            }
        } else if error["type"] == "invalid_request_error"
            && error["message"]
                .as_str()
                .is_some_and(|v| v.starts_with("prompt is too long"))
        {
            error["code"] = Value::from("context_length_exceeded");
        }
        error
    } else {
        json!({"type":kind,"code":code,"message":message,"param":param})
    };
    if failed {
        json!({"type":"response.failed","sequence_number":sequence,"response":{"status":"failed","error":error}})
    } else {
        json!({"type":"error","error":error,"sequence_number":sequence})
    }
}
