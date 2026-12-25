use chrono::{DateTime, Local};
use std::{
    sync::{
        RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

pub const CPA_TRACE_ID_HEADER: &str = "X-CPA-TRACE-ID";

#[derive(Clone, Copy)]
pub(crate) struct RequestId(pub uuid::Uuid);

#[derive(Debug)]
pub struct RequestLogState {
    request_id: Option<uuid::Uuid>,
    selected_trace: RwLock<String>,
    used_credit: AtomicBool,
}

impl RequestLogState {
    pub fn new(request_id: Option<uuid::Uuid>) -> Self {
        Self {
            request_id,
            selected_trace: RwLock::new(String::new()),
            used_credit: AtomicBool::new(false),
        }
    }

    pub fn trace_id(&self) -> String {
        self.selected_trace
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub fn credits_used(&self) -> bool {
        self.used_credit.load(Ordering::Relaxed)
    }

    pub(crate) fn select_credential(&self, selected_at: DateTime<Local>, auth_index: &str) {
        let Some(request_id) = self.request_id else {
            return;
        };
        let trace = format_cpa_trace_id(selected_at, auth_index, &request_id.to_string());
        if !trace.is_empty() {
            *self
                .selected_trace
                .write()
                .unwrap_or_else(|error| error.into_inner()) = trace;
        }
    }

    pub(crate) fn mark_credits_used(&self) {
        self.used_credit.store(true, Ordering::Relaxed);
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn selected_trace_uses_captured_request_identity_and_latest_nonempty_selection() {
        let id = uuid::Uuid::from_u128(1);
        let selected_at = Local.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();
        let state = RequestLogState::new(Some(id));
        assert_eq!(state.trace_id(), "");
        state.select_credential(selected_at, " first ");
        assert_eq!(state.trace_id(), format!("20260102030405-first-{id}"));
        state.select_credential(selected_at + chrono::Duration::seconds(1), "second");
        assert_eq!(state.trace_id(), format!("20260102030406-second-{id}"));
        state.select_credential(selected_at, " ");
        assert_eq!(state.trace_id(), format!("20260102030406-second-{id}"));
        let missing = RequestLogState::new(None);
        missing.select_credential(selected_at, "auth");
        assert_eq!(missing.trace_id(), "");
    }

    #[test]
    fn credits_bit_survives_shared_ownership_until_request_completion() {
        let state = std::sync::Arc::new(RequestLogState::new(None));
        let attempt = state.clone();
        assert!(!state.credits_used());
        attempt.mark_credits_used();
        drop(attempt);
        assert!(state.credits_used());
    }
}
