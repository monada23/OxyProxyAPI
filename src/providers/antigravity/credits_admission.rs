//! Antigravity paid fallback admission from CPA's conductor_home.go (MIT).
use super::*;
use regex::Regex;
use std::sync::LazyLock;

pub(crate) fn anthropic_model(model: &str) -> bool {
    let model = model.trim().to_ascii_lowercase();
    let name = model.rsplit('/').next().unwrap_or(&model);
    model.contains("claude")
        || model.starts_with("anthropic/")
        || model.contains("/anthropic/")
        || ["fable-", "opus-", "sonnet-", "haiku-"]
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

const QUOTA_REASONS: &[&str] = &[
    "QUOTA_EXHAUSTED",
    "QUOTA_ENDPOINT_EXHAUSTED",
    "QUOTA_PRODUCT_EXHAUSTED",
    "QUOTA_RECIPE_EXHAUSTED",
    "MONETIZATION_DENIED",
    "USER_SPEND_CAP_EXCEEDED",
    "PREPAID_BALANCE_EXHAUSTED",
    "PROJECT_SPEND_CAP_EXCEEDED",
    "PROJECT_SPEND_CAP_EXHAUSTED",
    "INSUFFICIENT_G1_CREDITS_BALANCE",
    "BILLING_ACCOUNT_SPEND_LIMIT_EXCEEDED",
    "BILLING_ACCOUNT_SPEND_LIMIT_EXHAUSTED",
    "GEMINI_ENTERPRISE_USER_QUOTA_EXHAUSTED",
];
const HARD_QUOTA: &[&str] = &[
    "per day",
    "billing account",
    "individual quota reached",
    "generate_content_tokens_per_model_per_user",
    "https://one.google.com/ai",
    "https://aistudio.google.com/docs/billing#project-spend-caps",
    "https://aistudio.google.com/docs/billing#tier-spend-caps",
    "https://aistudio.google.com/docs/billing#prepay",
    "https://ai.google.dev/gemini-api/docs/billing#project-spend-caps",
    "https://ai.google.dev/gemini-api/docs/billing#tier-spend-caps",
    "https://ai.google.dev/gemini-api/docs/billing#prepay",
    "https://ai.studio/spend",
    "https://ai.studio/billing",
    "https://ai.studio/projects",
];
static DAILY_HOST: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)[a-z0-9.-]*daily[a-z0-9.-]*\.googleapis\.com|\bdaily-cloudcode-pa\b").unwrap()
});
static DAILY_CAMEL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|[^A-Za-z0-9])Daily[A-Z]|[A-Za-z0-9]Daily(?:[A-Z]|$|[^a-z0-9])").unwrap()
});
static DAILY_SNAKE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)(?:^|[^a-z0-9])daily_|_daily(?:$|[^a-z0-9])").unwrap());
static RETRY_TEXT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:retry(?:\s+again)?|try\s+again|wait|resets?|reset)\s+(?:in|after)\s+((?:\d+(?:\.\d+)?\s*(?:milliseconds?|msecs?|ms|seconds?|secs?|sec|s|minutes?|mins?|min|m|hours?|hrs?|hr|h)\s*)+)").unwrap()
});
static DURATION_PART: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(\d+(?:\.\d+)?)\s*(milliseconds?|msecs?|ms|seconds?|secs?|sec|s|minutes?|mins?|min|m|hours?|hrs?|hr|h)").unwrap()
});
static RATE_TOKEN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\b(?:rpm|tpm)\b").unwrap());

fn daily_token(text: &str, structured: bool) -> bool {
    let bytes = text.as_bytes();
    for (i, token) in bytes.windows(5).enumerate() {
        if !token.eq_ignore_ascii_case(b"daily") {
            continue;
        }
        let before = i.checked_sub(1).map(|i| bytes[i]);
        let after = bytes.get(i + 5).copied();
        let valid_before = before.is_none_or(|prev| {
            if structured && prev.is_ascii_alphanumeric() {
                prev.is_ascii_lowercase() && token[0].is_ascii_uppercase()
                    || (prev.is_ascii_uppercase() || prev.is_ascii_digit())
                        && token[0].is_ascii_uppercase()
                        && token[1].is_ascii_lowercase()
            } else {
                !prev.is_ascii_alphanumeric() && !matches!(prev, b'.' | b'_' | b'-' | b'/')
            }
        });
        let valid_after = after.is_none_or(|next| {
            if structured && next.is_ascii_alphanumeric() {
                token[4].is_ascii_lowercase() && next.is_ascii_uppercase()
            } else {
                !next.is_ascii_alphanumeric()
                    && !matches!(next, b'_' | b'-')
                    && !(next == b'.' && bytes.get(i + 6).is_some_and(u8::is_ascii_alphabetic))
            }
        });
        if valid_before && valid_after {
            return true;
        }
    }
    false
}
fn hard_quota(text: &str, structured: bool) -> bool {
    let cleaned = DAILY_HOST.replace_all(text, " ");
    let lower = cleaned.to_ascii_lowercase();
    daily_token(&cleaned, structured)
        || !structured && (DAILY_CAMEL.is_match(&cleaned) || DAILY_SNAKE.is_match(&cleaned))
        || HARD_QUOTA.iter().any(|marker| lower.contains(marker))
}
fn explicit_quota(text: &str) -> bool {
    hard_quota(text, false)
        || text.contains("resource has been exhausted") && text.contains("quota")
        || QUOTA_REASONS
            .iter()
            .any(|reason| text.contains(&reason.to_ascii_lowercase()))
        || [
            "quota exceeded",
            "quota_exceeded",
            "exhausted your quota",
            "exceeded your quota",
            "quota has been exhausted",
            "out of quota",
            "quota limit",
            "insufficient quota",
            "insufficient_quota",
            "usage limit reached",
            "usage_limit_reached",
            "credit balance too low",
            "credit_balance_too_low",
            "quota exhausted",
        ]
        .iter()
        .any(|marker| text.contains(marker))
}
fn rate_limited(text: &str) -> bool {
    RATE_TOKEN.is_match(text)
        || [
            "per-minute",
            "per minute",
            "per-second",
            "per second",
            "requests per",
            "tokens per",
            "rate limit",
            "rate_limit",
            "rate-limit",
            "throttl",
        ]
        .iter()
        .any(|marker| text.contains(marker))
}
fn short_hint(hint: Option<Duration>, text: &str) -> bool {
    if hint.is_some_and(|hint| hint < Duration::from_secs(300)) {
        return true;
    }
    let Some(capture) = RETRY_TEXT.captures(text) else {
        return false;
    };
    let seconds = DURATION_PART
        .captures_iter(&capture[1])
        .fold(0.0, |total, part| {
            let number = part[1].parse::<f64>().unwrap_or_default();
            total
                + number
                    * match part[2].to_ascii_lowercase().as_str() {
                        "ms" | "msec" | "msecs" | "millisecond" | "milliseconds" => 0.001,
                        "m" | "min" | "mins" | "minute" | "minutes" => 60.0,
                        "h" | "hr" | "hrs" | "hour" | "hours" => 3600.0,
                        _ => 1.0,
                    }
        });
    seconds < 300.0
}
fn rate_code(code: &str) -> bool {
    matches!(
        code.trim().to_ascii_lowercase().as_str(),
        "rate_limit_exceeded" | "rate_limited" | "rate_limit" | "too_many_requests" | "throttled"
    )
}

pub(crate) fn eligible_error(error: &ExecutionError) -> bool {
    if error.transient_rate_limit || error.stream_truncated || error.accepted {
        return false;
    }
    let body = if error.body.is_empty() {
        error.message.as_bytes()
    } else {
        &error.body
    };
    eligible_status(
        error.status.as_u16(),
        body,
        error.retry_after,
        error.credential_scoped,
    )
}

pub(crate) fn eligible_status(
    status: u16,
    body: &[u8],
    hint: Option<Duration>,
    credential_scoped: bool,
) -> bool {
    if status == 402 {
        return true;
    }
    let raw = String::from_utf8_lossy(body);
    let lower = raw.trim().to_ascii_lowercase();
    if lower.contains("<html")
        || lower.contains("<!doctype")
        || lower.contains("cloudflare")
        || lower.contains("tos_violation")
    {
        return false;
    }
    let parsed = serde_json::from_slice::<Value>(body).ok();
    let value = parsed.as_ref().map(|value| {
        value
            .as_array()
            .and_then(|items| items.first())
            .unwrap_or(value)
    });
    if value.is_some_and(|value| {
        let policy = policy::classify(value);
        policy.request_terminal || policy.credential_terminal
    }) {
        return false;
    }
    let code_paths = [
        "/error/code",
        "/error/type",
        "/code",
        "/type",
        "/response/error/code",
        "/response/error/type",
    ];
    if status == 503 {
        if value.is_some_and(|value| {
            code_paths
                .iter()
                .filter_map(|path| value.pointer(path).and_then(Value::as_str))
                .any(|code| {
                    matches!(
                        code,
                        "home_kv_unavailable"
                            | "home_unavailable"
                            | "home_fallback_unsupported"
                            | "thread_auth_unavailable"
                            | "manager_unavailable"
                            | "session_auth_retry"
                            | "antigravity_tos_pool_paused"
                    )
                })
        }) {
            return false;
        }
        return [
            "model_capacity_exhausted",
            "no capacity available",
            "capacity exhausted",
            "capacity_exhausted",
            "quota exhausted",
            "quota_exhausted",
            "resource_exhausted",
        ]
        .iter()
        .any(|marker| lower.contains(marker));
    }
    if status != 429 {
        return false;
    }
    let Some(value) = value else {
        if hard_quota(&raw, false) {
            return true;
        }
        return !short_hint(hint, &lower)
            && !rate_limited(&lower)
            && (credential_scoped || explicit_quota(&lower));
    };
    let mut quota = false;
    let mut typed_rate = false;
    let mut untyped_rate = false;
    for detail in ["/error/details", "/details", "/response/error/details"]
        .iter()
        .filter_map(|path| value.pointer(path).and_then(Value::as_array))
        .flatten()
    {
        let kind = detail["@type"].as_str().unwrap_or("").trim();
        let reason = detail["reason"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_ascii_uppercase();
        match kind {
            "type.googleapis.com/google.rpc.ErrorInfo" => {
                if reason == "MODEL_CAPACITY_EXHAUSTED" {
                    return false;
                }
                quota |= QUOTA_REASONS.contains(&reason.as_str());
                typed_rate |= reason == "RATE_LIMIT_EXCEEDED";
                quota |= ["/reason", "/metadata/quota_metric", "/metadata/quota_limit"]
                    .iter()
                    .filter_map(|path| detail.pointer(path).and_then(Value::as_str))
                    .any(|text| hard_quota(text, true));
                quota |= detail
                    .pointer("/metadata/description")
                    .and_then(Value::as_str)
                    .is_some_and(|text| hard_quota(text, false));
            }
            "type.googleapis.com/google.rpc.QuotaFailure" => {
                for violation in detail["violations"].as_array().into_iter().flatten() {
                    quota |= [
                        "quotaId",
                        "quota_id",
                        "quotaMetric",
                        "quota_metric",
                        "subject",
                    ]
                    .iter()
                    .filter_map(|field| violation.get(field).and_then(Value::as_str))
                    .any(|text| hard_quota(text, true));
                    quota |= violation["description"]
                        .as_str()
                        .is_some_and(|text| hard_quota(text, false));
                }
            }
            "type.googleapis.com/google.rpc.Help" => {
                quota |= detail["links"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|link| {
                        ["url", "description"]
                            .iter()
                            .filter_map(|field| link.get(field).and_then(Value::as_str))
                            .any(|text| hard_quota(text, false))
                    })
            }
            "type.googleapis.com/google.rpc.LocalizedMessage" => {
                quota |= detail["message"]
                    .as_str()
                    .is_some_and(|text| hard_quota(text, false))
            }
            "" => untyped_rate |= reason == "RATE_LIMIT_EXCEEDED",
            _ => {}
        }
    }
    if quota {
        return true;
    }
    let messages = ["/error/message", "/message", "/response/error/message"]
        .iter()
        .filter_map(|path| value.pointer(path).and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n");
    if hard_quota(&messages, false) {
        return true;
    }
    let long_hint = hint.is_some_and(|hint| hint >= Duration::from_secs(300));
    if typed_rate {
        return long_hint;
    }
    if untyped_rate && !long_hint {
        return false;
    }
    let codes = || {
        code_paths
            .iter()
            .filter_map(|path| value.pointer(path).and_then(Value::as_str))
    };
    if codes().any(rate_code) {
        return long_hint;
    }
    let lower = messages.to_ascii_lowercase();
    if short_hint(hint, &lower) || rate_limited(&lower) {
        return false;
    }
    if codes().any(|code| {
        QUOTA_REASONS
            .iter()
            .any(|known| code.eq_ignore_ascii_case(known))
            || [
                "quota_exceeded",
                "usage_limit_reached",
                "insufficient_quota",
                "resource_exhausted",
                "credit_balance_too_low",
                "model_cooldown",
            ]
            .contains(&code)
    }) || credential_scoped
    {
        return true;
    }
    if value.pointer("/error/status").and_then(Value::as_str) == Some("RESOURCE_EXHAUSTED")
        && hint.is_some()
    {
        return long_hint;
    }
    explicit_quota(&lower)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fallback_requires_positive_quota_or_capacity_evidence() {
        for (status, body, hint, expected) in [
            (
                429,
                json!({"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXHAUSTED"}]}}),
                Some(Duration::from_secs(1)),
                true,
            ),
            (
                429,
                json!({"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"MODEL_CAPACITY_EXHAUSTED"}]}}),
                None,
                false,
            ),
            (
                429,
                json!({"error":{"details":[{"reason":"QUOTA_EXHAUSTED"}]}}),
                None,
                false,
            ),
            (
                429,
                json!({"error":{"message":"rate limit exceeded"}}),
                None,
                false,
            ),
            (
                429,
                json!({"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"RATE_LIMIT_EXCEEDED"}]}}),
                Some(Duration::from_secs(300)),
                true,
            ),
            (
                429,
                json!({"error":{"message":"100 requests per day"}}),
                None,
                true,
            ),
            (
                503,
                json!({"error":{"message":"MODEL_CAPACITY_EXHAUSTED"}}),
                None,
                true,
            ),
            (
                503,
                json!({"error":{"code":"home_unavailable"}}),
                None,
                false,
            ),
        ] {
            assert_eq!(
                eligible_status(status, &serde_json::to_vec(&body).unwrap(), hint, false),
                expected,
                "{body}"
            );
        }
        assert!(anthropic_model("models/fable-5"));
        assert!(!anthropic_model("gemini-3-pro"));
    }
}
