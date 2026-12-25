//! Request-scoped error actions from CLIProxyAPI's conductor (MIT).
use super::{AttemptOutcome, CredentialSnapshot, ExecutionError, ExecutionResponse};
use regex::Regex;
use serde_json::Value;
use std::{sync::Arc, time::Duration};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Action {
    Stop,
    StopAndCooldown,
    Continue,
    ContinueAndCooldown,
}
impl Action {
    pub(crate) fn continues(self) -> bool {
        matches!(self, Self::Continue | Self::ContinueAndCooldown)
    }
    fn cools(self) -> bool {
        matches!(self, Self::StopAndCooldown | Self::ContinueAndCooldown)
    }
}
#[derive(Clone)]
pub(crate) struct Rule {
    status: u16,
    matches: Vec<String>,
    regexes: Vec<Regex>,
    action: Option<Action>,
}
pub(crate) enum ControlAttempt {
    Reselect,
    Finished {
        result: Result<ExecutionResponse, ExecutionError>,
        action: Option<Action>,
    },
}
#[derive(Clone)]
pub(crate) struct Policy {
    pub rules: Arc<[Rule]>,
    pub refresh_unauthorized: bool,
}
impl Policy {
    pub(crate) fn action(&self, status: u16, body: &str) -> Option<Action> {
        self.rules.iter().find_map(|rule| {
            (rule.status == status
                && (rule
                    .matches
                    .iter()
                    .any(|text| !text.is_empty() && body.contains(text))
                    || rule.regexes.iter().any(|regex| regex.is_match(body))))
            .then_some(rule.action)
            .flatten()
        })
    }

    pub(crate) fn error(
        &self,
        error: &ExecutionError,
        provider: &str,
    ) -> (AttemptOutcome, Option<Action>) {
        let body = if error.body.is_empty() {
            std::borrow::Cow::Borrowed(error.message.as_ref())
        } else {
            String::from_utf8_lossy(&error.body)
        };
        let action = self.action(error.status.as_u16(), &body);
        let mut outcome = AttemptOutcome {
            success: false,
            status: Some(error.status.as_u16()),
            retry_after: error.retry_after,
            request_scoped: action.map_or(error.request_scoped, |action| !action.cools()),
            credential_scoped: error.credential_scoped,
            stream_truncated: error.stream_truncated,
            transient_rate_limit: error.transient_rate_limit,
            accepted: error.accepted,
            error_code: action
                .map(|action| {
                    Arc::from(if action.cools() {
                        "force_cooldown"
                    } else {
                        "request_scoped"
                    })
                })
                .or_else(|| {
                    error
                        .stream_truncated
                        .then(|| Arc::from("stream_truncated"))
                }),
            error_message: Some(Arc::from(error.message.as_ref())),
            response_headers: error.headers.clone(),
            ..Default::default()
        };
        if action.is_none()
            && provider.eq_ignore_ascii_case("devin")
            && error.status == http::StatusCode::BAD_GATEWAY
            && serde_json::from_slice::<Value>(&error.body)
                .ok()
                .as_ref()
                .and_then(|value| value.pointer("/error/code"))
                .and_then(Value::as_str)
                == Some("transient_transport")
        {
            outcome.error_code = Some(Arc::from("transient_transport"));
        }
        if provider.eq_ignore_ascii_case("antigravity") {
            let builtin = crate::providers::antigravity::policy::classify(
                &serde_json::from_slice(&error.body).unwrap_or(Value::Null),
            );
            if builtin.request_terminal {
                if builtin.credential_terminal {
                    outcome.error_code = Some(Arc::from("tos_violation"));
                    outcome.credential_scoped = true;
                    outcome.request_scoped = false;
                } else if action.is_none_or(Action::continues) {
                    // A configured continue must not turn a built-in request-only stop into credential cooling.
                    outcome.error_code = Some(Arc::from("request_scoped"));
                    outcome.request_scoped = true;
                    outcome.credential_scoped = false;
                }
                return (outcome, Some(Action::Stop));
            }
        }
        (outcome, action)
    }

    pub fn classify(
        &self,
        status: u16,
        body: &str,
        headers: &http::HeaderMap,
        transport_error: bool,
    ) -> (AttemptOutcome, Option<Action>) {
        let action = self.action(status, body);
        let cools = action.is_some_and(Action::cools);
        let record = transport_error
            || (200..400).contains(&status)
            || status >= 500
            || matches!(status, 401 | 402 | 403 | 429)
            || cools;
        (
            AttemptOutcome {
                success: (200..400).contains(&status) && !transport_error,
                status: Some(status),
                // Non-credential HTTP failures must release capacity without poisoning a healthy credential.
                request_scoped: !record || action.is_some_and(|action| !action.cools()),
                credential_scoped: true,
                error_code: action.map(|action| {
                    Arc::from(if action.cools() {
                        "force_cooldown"
                    } else {
                        "request_scoped"
                    })
                }),
                error_message: (!(200..400).contains(&status)).then(|| Arc::from(body)),
                retry_after: retry_after(headers),
                response_headers: headers.clone(),
                ..Default::default()
            },
            action,
        )
    }
}
pub(crate) fn retry_after(headers: &http::HeaderMap) -> Option<Duration> {
    let raw = headers
        .get(http::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    if let Ok(seconds) = raw.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let deadline = chrono::DateTime::parse_from_rfc2822(raw).ok()?;
    Some(
        (deadline.with_timezone(&chrono::Utc) - chrono::Utc::now())
            .to_std()
            .unwrap_or_default(),
    )
}

pub(crate) fn oauth(credential: &CredentialSnapshot) -> bool {
    if credential.metadata.get("use_siwc").and_then(Value::as_bool) == Some(true) {
        return true;
    }
    for kind in [
        credential.attributes.get("auth_kind").map(String::as_str),
        credential.metadata.get("auth_kind").and_then(Value::as_str),
    ]
    .into_iter()
    .flatten()
    {
        match kind.trim().to_ascii_lowercase().as_str() {
            "oauth" | "oauth2" => return true,
            "apikey" | "api_key" | "api-key" => return false,
            _ => {}
        }
    }
    if credential
        .attributes
        .get("api_key")
        .is_some_and(|key| !key.trim().is_empty())
    {
        return false;
    }
    [
        "access_token",
        "refresh_token",
        "id_token",
        "email",
        "token_type",
        "expires_at",
        "expired",
    ]
    .iter()
    .any(|key| {
        credential
            .metadata
            .get(*key)
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
    }) || ["token", "siwc", "service_account"].iter().any(|key| {
        credential
            .metadata
            .get(*key)
            .and_then(Value::as_object)
            .is_some_and(|value| !value.is_empty())
    })
}
pub(crate) fn refreshable(credential: &CredentialSnapshot) -> bool {
    ["refresh_token", "refreshToken"].iter().any(|key| {
        credential
            .metadata
            .get(*key)
            .and_then(Value::as_str)
            .is_some_and(|value| !value.trim().is_empty())
    }) || credential
        .metadata
        .get("siwc")
        .and_then(Value::as_object)
        .is_some_and(|token| !token.is_empty())
        || (credential.provider.trim().eq_ignore_ascii_case("meta")
            && credential
                .attributes
                .get("dca_token")
                .map(String::as_str)
                .or_else(|| credential.metadata.get("dca_token").and_then(Value::as_str))
                .is_some_and(|value| !value.trim().is_empty()))
}
pub(crate) fn resolve_rules(credential: &CredentialSnapshot, config: &Value) -> Arc<[Rule]> {
    if let Some(rules) = credential
        .metadata
        .get("request_scoped_errors")
        .or_else(|| credential.metadata.get("request-scoped-errors"))
        .and_then(parse_rules)
        .filter(|rules| !rules.is_empty())
    {
        return rules.into();
    }
    let provider = credential.provider.trim().to_ascii_lowercase();
    if oauth(credential) {
        return config
            .get("oauth-request-scoped-errors")
            .or_else(|| config.pointer("/oauth/request-scoped-errors"))
            .and_then(|rules| rules.get(&provider))
            .and_then(parse_rules)
            .unwrap_or_default()
            .into();
    }
    let index = credential
        .attributes
        .get("config_index")
        .and_then(|index| index.trim().parse::<usize>().ok());
    let compat = credential
        .attributes
        .get("compat_name")
        .map(String::as_str)
        .filter(|name| !name.is_empty())
        .or_else(|| provider.strip_prefix("openai-compatible-"))
        .or_else(|| provider.strip_prefix("openai-compatibility:"));
    let provider_key = credential
        .attributes
        .get("provider_key")
        .map(String::as_str)
        .unwrap_or("");
    if compat.is_some() || !provider_key.is_empty() || provider.starts_with("openai-compatib") {
        return config
            .get("openai-compatibility")
            .and_then(Value::as_array)
            .and_then(|entries| {
                entries.iter().find(|entry| {
                    let name = entry.get("name").and_then(Value::as_str).unwrap_or("");
                    compat.is_some_and(|compat| name.eq_ignore_ascii_case(compat))
                        || (!provider_key.is_empty() && name.eq_ignore_ascii_case(provider_key))
                })
            })
            .and_then(|entry| entry.get("request-scoped-errors"))
            .and_then(parse_rules)
            .unwrap_or_default()
            .into();
    }
    let section = match provider.as_str() {
        "claude" => "claude-api-key",
        "codex" => "codex-api-key",
        "xai" => "xai-api-key",
        "meta" => "meta-api-key",
        "gemini" => "gemini-api-key",
        "interactions" | "gemini-interactions" => "interactions-api-key",
        "vertex" => "vertex-api-key",
        _ => return Arc::from([]),
    };
    index
        .and_then(|index| {
            config
                .get(section)?
                .as_array()?
                .get(index)?
                .get("request-scoped-errors")
        })
        .and_then(parse_rules)
        .unwrap_or_default()
        .into()
}
fn parse_rules(value: &Value) -> Option<Vec<Rule>> {
    Some(
        value
            .as_array()?
            .iter()
            .map(|rule| Rule {
                status: rule
                    .get("status")
                    .and_then(Value::as_u64)
                    .and_then(|status| u16::try_from(status).ok())
                    .unwrap_or_default(),
                matches: rule
                    .get("match")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect(),
                regexes: rule
                    .get("match-regexr")
                    .or_else(|| rule.get("match_regexr"))
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .filter(|pattern| !pattern.is_empty())
                    .filter_map(|pattern| Regex::new(pattern).ok())
                    .collect(),
                action: rule
                    .get("action")
                    .and_then(Value::as_str)
                    .and_then(|action| match action.trim().to_ascii_lowercase().as_str() {
                        "stop" => Some(Action::Stop),
                        "stop-and-cooldown" => Some(Action::StopAndCooldown),
                        "continue" => Some(Action::Continue),
                        "continue-and-cooldown" => Some(Action::ContinueAndCooldown),
                        _ => None,
                    }),
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncated_stream_retains_failure_code_for_usage_publication() {
        let policy = Policy {
            rules: Arc::from([]),
            refresh_unauthorized: false,
        };
        let mut error = crate::providers::gemini::failure(
            http::StatusCode::BAD_GATEWAY,
            "upstream stream closed before finishReason",
        );
        error.stream_truncated = true;
        let (outcome, _) = policy.error(&error, "gemini");
        assert_eq!(outcome.error_code.as_deref(), Some("stream_truncated"));
        assert!(outcome.stream_truncated);
    }
}
