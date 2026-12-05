use chrono::{DateTime, Local};
use std::time::Duration;

pub const CPA_TRACE_ID_HEADER: &str = "X-CPA-TRACE-ID";

pub fn format_cpa_trace_id(
    selected_at: DateTime<Local>,
    auth_index: &str,
    request_id: &str,
) -> String {
    let auth_index = auth_index.trim();
    let request_id = request_id.trim();
    if auth_index.is_empty() || request_id.is_empty() {
        return String::new();
    }
    format!(
        "{}-{auth_index}-{request_id}",
        selected_at.format("%Y%m%d%H%M%S")
    )
}
pub fn is_ai_api_path(path: &str) -> bool {
    [
        "/v1",
        "/v1beta",
        "/openai/v1",
        "/backend-api/codex",
        "/muse-code",
    ]
    .iter()
    .any(|prefix| {
        path == *prefix
            || path
                .strip_prefix(prefix)
                .is_some_and(|rest| rest.starts_with('/'))
    })
}

pub struct AccessLog<'a> {
    pub url: &'a str,
    pub method: &'a str,
    pub status: u16,
    pub elapsed: Duration,
    pub client_ip: &'a str,
    pub credits_used: bool,
    pub private_errors: &'a str,
    pub skip: bool,
}
pub struct FormattedAccessLog {
    pub level: &'static str,
    pub message: String,
}
pub fn format_access_log(entry: &AccessLog<'_>) -> Option<FormattedAccessLog> {
    let path = entry.url.split('?').next().unwrap_or(entry.url);
    if entry.skip
        || path == "/healthz"
            && matches!(entry.method, "GET" | "HEAD")
            && (200..300).contains(&entry.status)
    {
        return None;
    }
    let url = if path.starts_with("/v8/management/oauth/") {
        path.to_owned()
    } else {
        super::mask_query(entry.url)
    };
    let elapsed = if entry.elapsed > Duration::from_secs(60) {
        let seconds = entry.elapsed.as_secs();
        if seconds >= 3600 {
            format!(
                "{}h{}m{}s",
                seconds / 3600,
                seconds % 3600 / 60,
                seconds % 60
            )
        } else {
            format!("{}m{}s", seconds / 60, seconds % 60)
        }
    } else {
        let milliseconds = entry.elapsed.as_millis();
        if milliseconds == 0 {
            "0s".into()
        } else if milliseconds < 1000 {
            format!("{milliseconds}ms")
        } else if milliseconds % 1000 == 0 {
            format!("{}s", milliseconds / 1000)
        } else {
            format!("{}.{:03}s", milliseconds / 1000, milliseconds % 1000)
                .trim_end_matches('s')
                .trim_end_matches('0')
                .to_owned()
                + "s"
        }
    };
    let mut message = format!(
        "{:3} | {elapsed:>13} | {:>15} | {:<7} {}",
        entry.status,
        entry.client_ip,
        entry.method,
        serde_json::to_string(&url).expect("string JSON")
    );
    if entry.credits_used {
        message.push_str(" [credits]");
    }
    if !entry.private_errors.is_empty() {
        message.push_str(" | ");
        message.push_str(entry.private_errors);
    }
    Some(FormattedAccessLog {
        level: if entry.status >= 500 {
            "error"
        } else if entry.status >= 400 {
            "warning"
        } else {
            "info"
        },
        message,
    })
}
