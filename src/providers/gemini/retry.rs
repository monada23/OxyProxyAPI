use http::{HeaderMap, StatusCode};
use serde_json::Value;
use std::{
    sync::LazyLock,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const MAX_DELAY: Duration = Duration::from_nanos(i64::MAX as u64);

// Go time.ParseDuration units, including compound fractional delays from Google RPC details.
fn duration(raw: &str) -> Option<Duration> {
    crate::runtime::cli::parse_duration(&raw.trim().to_lowercase())
        .filter(|nanos| *nanos > 0)
        .map(|nanos| Duration::from_nanos(nanos as u64))
}
fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .map(str::trim)
        .find(|s| !s.is_empty())
}
fn header_delay(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    if let Some(millis) = header(headers, "retry-after-ms")
        .and_then(|v| v.parse::<i64>().ok())
        .filter(|v| *v > 0)
    {
        return Some(Duration::from_millis(millis as u64).min(MAX_DELAY));
    }
    let raw = header(headers, "retry-after")?;
    if let Ok(seconds) = raw.parse::<i64>() {
        return (seconds > 0).then(|| Duration::from_secs(seconds as u64).min(MAX_DELAY));
    }
    let date = chrono::DateTime::parse_from_rfc2822(raw)
        .map(|date| date.timestamp())
        .ok()
        .or_else(|| {
            ["%A, %d-%b-%y %H:%M:%S GMT", "%a %b %e %H:%M:%S %Y"]
                .iter()
                .find_map(|format| {
                    chrono::NaiveDateTime::parse_from_str(raw, format)
                        .ok()
                        .map(|date| date.and_utc().timestamp())
                })
        })?;
    let deadline = if date >= 0 {
        UNIX_EPOCH.checked_add(Duration::from_secs(date as u64))?
    } else {
        UNIX_EPOCH.checked_sub(Duration::from_secs(date.unsigned_abs()))?
    };
    deadline
        .duration_since(now)
        .ok()
        .filter(|delay| !delay.is_zero())
        .map(|delay| delay.min(MAX_DELAY))
}
pub(super) fn google_retry_after(
    status: StatusCode,
    headers: &HeaderMap,
    body: &[u8],
    now: SystemTime,
) -> Option<Duration> {
    if status != StatusCode::TOO_MANY_REQUESTS {
        return None;
    }
    let value = serde_json::from_slice::<Value>(body).ok();
    if let Some(details) = value.as_ref().and_then(|value| {
        [
            "/error/details",
            "/0/error/details",
            "/response/error/details",
            "/0/response/error/details",
        ]
        .iter()
        .find_map(|path| value.pointer(path).and_then(Value::as_array))
    }) {
        for (kind, path) in [
            ("type.googleapis.com/google.rpc.RetryInfo", "/retryDelay"),
            (
                "type.googleapis.com/google.rpc.ErrorInfo",
                "/metadata/quotaResetDelay",
            ),
        ] {
            for detail in details {
                if detail["@type"] == kind
                    && let Some(delay) = detail
                        .pointer(path)
                        .and_then(Value::as_str)
                        .and_then(duration)
                {
                    return Some(delay);
                }
            }
        }
    }
    if let Some(delay) = header_delay(headers, now) {
        return Some(delay);
    }
    static MESSAGE: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(r"(?i)\b(?:after|retry\s+in)\s+(\d+(?:\.\d+)?(?:h|ms|m|s)(?:\d+(?:\.\d+)?(?:ms|m|s))*)\b").unwrap()
    });
    let message = value.as_ref().and_then(|value| {
        [
            "/error/message",
            "/0/error/message",
            "/response/error/message",
            "/0/response/error/message",
        ]
        .iter()
        .find_map(|path| {
            value
                .pointer(path)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
    })?;
    MESSAGE
        .captures_iter(message)
        .find_map(|capture| duration(&capture[1]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn google_retry_precedence_and_positive_status_contract() {
        let now = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", "7".parse().unwrap());
        headers.insert("retry-after-ms", "250".parse().unwrap());
        let body = json!({"error":{"message":"retry in 9s", "details":[
            {"@type":"type.googleapis.com/google.rpc.ErrorInfo","metadata":{"quotaResetDelay":"3s"}},
            {"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"1.5s"}]}}).to_string();
        assert_eq!(
            google_retry_after(
                StatusCode::TOO_MANY_REQUESTS,
                &headers,
                body.as_bytes(),
                now
            ),
            Some(Duration::from_millis(1500))
        );
        assert_eq!(
            google_retry_after(StatusCode::BAD_GATEWAY, &headers, body.as_bytes(), now),
            None
        );
        let message = br#"{"response":{"error":{"message":"try after 1m2.5s"}}}"#;
        assert_eq!(
            google_retry_after(StatusCode::TOO_MANY_REQUESTS, &headers, message, now),
            Some(Duration::from_millis(250))
        );
        headers.insert("retry-after-ms", "0".parse().unwrap());
        headers.insert("retry-after", "0".parse().unwrap());
        assert_eq!(
            google_retry_after(StatusCode::TOO_MANY_REQUESTS, &headers, message, now),
            Some(Duration::from_millis(62_500))
        );
        assert_eq!(
            google_retry_after(StatusCode::TOO_MANY_REQUESTS, &headers, b"{}", now),
            None
        );
        headers.insert(
            "retry-after",
            "Tue, 14 Nov 2023 22:13:27 GMT".parse().unwrap(),
        );
        assert_eq!(
            google_retry_after(StatusCode::TOO_MANY_REQUESTS, &headers, b"{}", now),
            Some(Duration::from_secs(7))
        );
    }
}
