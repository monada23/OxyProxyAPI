use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

pub(super) fn zero_time() -> DateTime<Utc> {
    DateTime::from_timestamp(-62_135_596_800, 0).unwrap()
}

// Keep the source wire object intact, including quota observations and error metadata.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct SourceRecord {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub provider: String,
    pub auth_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub model: String,
    #[serde(default = "zero_time")]
    pub next_retry_after: DateTime<Utc>,
    #[serde(default = "zero_time")]
    pub updated_at: DateTime<Utc>,
    #[serde(flatten)]
    pub fields: BTreeMap<String, Value>,
}
impl SourceRecord {
    pub fn time(&self, key: &str) -> DateTime<Utc> {
        self.fields
            .get(key)
            .and_then(Value::as_str)
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.with_timezone(&Utc))
            .unwrap_or_else(zero_time)
    }
    pub fn flag(&self, key: &str) -> bool {
        self.fields
            .get(key)
            .and_then(Value::as_bool)
            .unwrap_or(false)
    }
    pub fn error_code(&self) -> &str {
        self.fields
            .get("last_error")
            .and_then(|v| v.get("code"))
            .and_then(Value::as_str)
            .unwrap_or("")
    }
    pub fn quota(&self) -> Map<String, Value> {
        self.fields
            .get("quota")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default()
    }
    pub fn quota_time(&self) -> DateTime<Utc> {
        self.quota()
            .get("next_recover_at")
            .and_then(Value::as_str)
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.with_timezone(&Utc))
            .unwrap_or(self.next_retry_after)
    }
    pub fn credential_quota(&self) -> bool {
        self.quota().get("reason").and_then(Value::as_str) == Some("credential_quota")
    }
    pub fn wrapped(&self) -> bool {
        self.credential_quota()
            || self.flag("credential_quota_propagated")
            || self.fields.contains_key("independent_state")
    }
    pub fn force_time(&self) -> DateTime<Utc> {
        if self.flag("force_cooldown_evaluated") {
            self.time("force_cooldown_until")
        } else if self.error_code() == "force_cooldown" {
            self.next_retry_after
        } else {
            zero_time()
        }
    }
    pub fn independent(&self) -> Result<Option<Self>, serde_json::Error> {
        let Some(Value::Object(state)) = self.fields.get("independent_state") else {
            return Ok(None);
        };
        let mut state = state.clone();
        state.insert("auth_id".into(), Value::String(self.auth_id.clone()));
        state.insert("provider".into(), Value::String(self.provider.clone()));
        state.insert("model".into(), Value::String(self.model.clone()));
        for name in [
            "force_cooldown_until",
            "quota_force_cooldown_until",
            "non_quota_cooldown_until",
            "non_capacity_cooldown_until",
            "cooldown_signals",
        ] {
            if let Some(value) = self.fields.get(&format!("independent_{name}")) {
                state.insert(name.into(), value.clone());
            }
        }
        state.insert(
            "force_cooldown_evaluated".into(),
            Value::Bool(self.flag("force_cooldown_evaluated")),
        );
        serde_json::from_value(Value::Object(state)).map(Some)
    }
}

pub(super) fn validate_times(value: &Value) -> Result<(), serde_json::Error> {
    if let Value::Object(fields) = value {
        for (key, value) in fields {
            if key.ends_with("_until")
                || matches!(
                    key.as_str(),
                    "next_retry_after"
                        | "next_recover_at"
                        | "updated_at"
                        | "observed_at"
                        | "credential_retry_after"
                        | "non_auth_credential_retry_after"
                )
            {
                if !value.is_null() {
                    serde_json::from_value::<DateTime<Utc>>(value.clone())?;
                }
            } else if !value.is_null() {
                match key.as_str() {
                    "status" | "reason" | "status_message" | "code" | "message" => {
                        serde_json::from_value::<String>(value.clone())?;
                    }
                    "exceeded"
                    | "retryable"
                    | "unavailable"
                    | "credential_quota_propagated"
                    | "force_cooldown_evaluated"
                    | "non_auth_credential_retry_evaluated" => {
                        serde_json::from_value::<bool>(value.clone())?;
                    }
                    "backoff_level" | "http_status" => {
                        serde_json::from_value::<i64>(value.clone())?;
                    }
                    "cooldown_signals"
                    | "independent_cooldown_signals"
                    | "signals"
                    | "metadata" => {
                        serde_json::from_value::<BTreeMap<String, String>>(value.clone())?;
                    }
                    "quota"
                    | "last_error"
                    | "non_auth_credential_last_error"
                    | "independent_state" => {
                        serde_json::from_value::<Map<String, Value>>(value.clone())?;
                        validate_times(value)?;
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

pub(super) fn finish_wire(record: &mut SourceRecord) {
    for key in [
        "force_cooldown_until",
        "cred_quota_force_cooldown_until",
        "independent_force_cooldown_until",
        "credential_retry_after",
        "non_auth_credential_retry_after",
        "quota_force_cooldown_until",
        "independent_quota_force_cooldown_until",
        "non_quota_cooldown_until",
        "independent_non_quota_cooldown_until",
        "non_capacity_cooldown_until",
        "independent_non_capacity_cooldown_until",
    ] {
        record
            .fields
            .entry(key.into())
            .or_insert_with(|| serde_json::json!(zero_time()));
    }
    let mut quota = record.quota();
    quota
        .entry("observed_at")
        .or_insert_with(|| serde_json::json!(zero_time()));
    record.fields.insert("quota".into(), Value::Object(quota));
}

pub(super) fn rejected_signals(headers: &http::HeaderMap) -> BTreeMap<String, String> {
    let mut signals = BTreeMap::new();
    for name in headers.keys() {
        if !name.as_str().starts_with("anthropic-ratelimit-unified-") {
            continue;
        }
        let Some(value) = headers
            .get_all(name)
            .iter()
            .last()
            .and_then(|value| value.to_str().ok())
        else {
            continue;
        };
        let value = value.trim();
        if value.is_empty()
            || value.len() > 512
            || value.chars().any(|ch| ch < '\u{20}' || ch == '\u{7f}')
        {
            continue;
        }
        let mut upper = true;
        let name = name
            .as_str()
            .chars()
            .map(|ch| {
                let next = if upper { ch.to_ascii_uppercase() } else { ch };
                upper = ch == '-';
                next
            })
            .collect::<String>();
        signals.insert(name, value.to_string());
    }
    while signals.len() > 64 {
        signals.pop_last();
    }
    let rejected = signals.iter().any(|(name, value)| {
        let name = name.to_ascii_lowercase();
        let window = name
            .strip_prefix("anthropic-ratelimit-unified-")
            .and_then(|name| name.strip_suffix("-status"));
        value.eq_ignore_ascii_case("rejected")
            && (name == "anthropic-ratelimit-unified-status"
                || window.is_some_and(|window| !window.is_empty() && window != "overage"))
    });
    if !rejected {
        signals.clear();
    }
    signals
}
