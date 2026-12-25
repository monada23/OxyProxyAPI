//! Codex websocket quota metadata, ported from CLIProxyAPI helps/codex_quota.go (MIT).
use http::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;

// HeaderName has already normalized the name to lowercase.
pub(crate) fn is_quota_header(name: &str) -> bool {
    name == "retry-after"
        || name.starts_with("x-ratelimit-")
        || (name.starts_with("x-codex-")
            && (matches!(name, "x-codex-active-limit" | "x-codex-plan-type")
                || name.starts_with("x-codex-credits-")
                || [
                    "-allowed",
                    "-limit-reached",
                    "-limit-name",
                    "-used-percent",
                    "-window-minutes",
                    "-reset-after-seconds",
                    "-reset-at",
                    "-over-secondary-limit-percent",
                ]
                .iter()
                .any(|marker| name.contains(marker))))
}

fn field<'a>(object: &'a Value, names: &[&str]) -> &'a Value {
    names
        .iter()
        .find_map(|name| object.get(name).filter(|v| !v.is_null()))
        .unwrap_or(&Value::Null)
}

fn scalar(value: &Value) -> Option<&str> {
    match value {
        Value::String(text) => Some(text.trim()).filter(|s| !s.is_empty()),
        Value::Bool(true) => Some("true"),
        Value::Bool(false) => Some("false"),
        Value::Number(number) => Some(number.as_str()),
        _ => None,
    }
}

fn text<'a>(object: &'a Value, names: &[&str]) -> Option<&'a str> {
    names.iter().find_map(|name| scalar(&object[*name]))
}

fn set(headers: &mut HeaderMap, name: &str, raw: &str) -> bool {
    let (Ok(key), Ok(value)) = (
        HeaderName::from_bytes(name.as_bytes()),
        HeaderValue::from_bytes(raw.as_bytes()),
    ) else {
        return false;
    };
    headers.try_insert(key, value).is_ok()
}

fn limits(headers: &mut HeaderMap, prefix: &str, info: &Value) -> bool {
    let mut changed = false;
    for (suffix, value) in [
        ("allowed", &info["allowed"]),
        (
            "limit-reached",
            field(info, &["limit_reached", "limitReached"]),
        ),
    ] {
        if let Some(raw) = scalar(value) {
            changed |= set(headers, &format!("{prefix}{suffix}"), raw);
        }
    }
    for window in ["primary", "secondary"] {
        let info = &info[window];
        let Some(used) = scalar(field(info, &["used_percent", "usedPercent"]))
            .filter(|v| v.parse::<f64>().is_ok_and(|n| (0.0..=100.0).contains(&n)))
        else {
            continue;
        };
        let Some(minutes) = scalar(field(info, &["window_minutes", "windowMinutes"]))
            .filter(|v| v.parse::<i64>().is_ok_and(|n| n > 0))
        else {
            continue;
        };
        let after = scalar(field(info, &["reset_after_seconds", "resetAfterSeconds"]))
            .filter(|v| v.parse::<i64>().is_ok_and(|n| n >= 0));
        let at = scalar(field(info, &["reset_at", "resetAt"]))
            .filter(|v| v.parse::<i64>().is_ok_and(|n| n > 0));
        if after.is_none() && at.is_none() {
            continue;
        }
        for (suffix, raw) in [
            ("used-percent", Some(used)),
            ("window-minutes", Some(minutes)),
            ("reset-after-seconds", after),
            ("reset-at", at),
        ] {
            if let Some(raw) = raw {
                changed |= set(headers, &format!("{prefix}{window}-{suffix}"), raw);
            }
        }
    }
    changed
}

fn identifier_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')
}

fn additional_limit(headers: &mut HeaderMap, name: &str, item: &Value) -> bool {
    let name = name.trim();
    if name.is_empty() || name.len() > 128 {
        return false;
    }
    let mut identifier = String::with_capacity(name.len());
    let mut in_separator = false;
    for c in name.chars() {
        if identifier_char(c) {
            identifier.push(c);
            in_separator = false;
        } else if !in_separator {
            identifier.push('-');
            in_separator = true;
        }
    }
    let identifier = identifier.trim_matches(['-', '_', '.']);
    if identifier.is_empty() {
        return false;
    }
    let prefix = format!("x-codex-additional-{identifier}-");
    let info = field(item, &["rate_limit", "rateLimit"]);
    if !limits(headers, &prefix, if info.is_null() { item } else { info }) {
        return false;
    }
    set(headers, &format!("{prefix}limit-name"), name);
    true
}

pub(super) fn event_headers(event: &Value) -> HeaderMap {
    let mut headers = HeaderMap::new();
    match event["type"].as_str() {
        Some("error") => {
            if let Some(values) = event["headers"].as_object() {
                for (name, value) in values {
                    if let Ok(key) = HeaderName::from_bytes(name.trim().as_bytes())
                        && is_quota_header(key.as_str())
                        && let Some(raw) = scalar(value)
                        && let Ok(value) = HeaderValue::from_bytes(raw.as_bytes())
                    {
                        let _ = headers.try_insert(key, value);
                    }
                }
            }
            return headers;
        }
        Some("codex.rate_limits") => (),
        _ => return headers,
    }
    limits(
        &mut headers,
        "x-codex-",
        field(event, &["rate_limits", "rateLimit"]),
    );
    let mut count = 0;
    match field(event, &["additional_rate_limits", "additionalRateLimits"]) {
        Value::Object(items) => {
            for (name, item) in items {
                count += usize::from(additional_limit(&mut headers, name, item));
                if count == 8 {
                    break;
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                if let Some(name) = text(item, &["limit_name", "limitName", "name"]) {
                    count += usize::from(additional_limit(&mut headers, name, item));
                    if count == 8 {
                        break;
                    }
                }
            }
        }
        _ => (),
    }
    limits(
        &mut headers,
        "x-codex-code-review-",
        field(event, &["code_review_rate_limits", "codeReviewRateLimits"]),
    );
    let credits = &event["credits"];
    for (name, value) in [
        (
            "x-codex-credits-has-credits",
            field(credits, &["has_credits", "hasCredits"]),
        ),
        ("x-codex-credits-unlimited", &credits["unlimited"]),
        ("x-codex-credits-balance", &credits["balance"]),
    ] {
        if let Some(raw) = scalar(value) {
            set(&mut headers, name, raw);
        }
    }
    if !headers.is_empty() {
        if let Some(active) = text(
            event,
            &[
                "metered_limit_name",
                "meteredLimitName",
                "limit_name",
                "limitName",
            ],
        ) && active.len() <= 256
            && active.chars().all(identifier_char)
        {
            set(&mut headers, "x-codex-active-limit", active);
        }
        if let Some(plan) = text(event, &["plan_type", "planType"])
            && plan.len() <= 256
        {
            set(&mut headers, "x-codex-plan-type", plan);
        }
    }
    headers
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn additional_windows_are_bounded_and_invalid_fields_do_not_discard_good_windows() {
        let mut extra = vec![
            json!({"name":"skipped","primary":{"usedPercent":101,"windowMinutes":20,"resetAt":1}}),
        ];
        extra.extend((1..=9).map(|n| json!({"limitName":format!("Spark / {n}"),"rateLimit":{"primary":{"usedPercent":0,"windowMinutes":20,"resetAfterSeconds":0}}})));
        let headers = event_headers(
            &json!({"type":"codex.rate_limits", "meteredLimitName":"bad limit", "additionalRateLimits":extra,
            "rateLimit":{"secondary":{"usedPercent":1,"windowMinutes":20}}, "codeReviewRateLimits":{"allowed":true}}),
        );
        assert_eq!(
            headers["x-codex-additional-spark-8-primary-reset-after-seconds"],
            "0"
        );
        assert_eq!(headers["x-codex-code-review-allowed"], "true");
        assert!(!headers.contains_key("x-codex-additional-spark-9-limit-name"));
        assert!(!headers.contains_key("x-codex-secondary-used-percent"));
        assert!(!headers.contains_key("x-codex-active-limit"));
    }
}
