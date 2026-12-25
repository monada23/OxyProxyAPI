use crate::core::{CredentialId, CredentialSnapshot, SelectionRequest};
use std::{collections::HashSet, sync::Arc, time::Duration};

#[derive(Clone, Copy, Debug, Default)]
pub struct RetryConfig {
    /// Additional credential rounds, not a cap on total attempts.
    pub request_retry: u32,
    pub max_retry_interval: Duration,
    /// Zero visits every distinct eligible credential in each round.
    pub max_retry_credentials: usize,
}
#[derive(Debug)]
pub struct RetryState {
    config: RetryConfig,
    round: u32,
    attempted: HashSet<CredentialId>,
    exhausted: HashSet<CredentialId>,
    round_attempts: usize,
    stopped: bool,
}
impl RetryState {
    pub fn new(config: RetryConfig) -> Self {
        Self {
            config,
            round: 0,
            attempted: HashSet::new(),
            exhausted: HashSet::new(),
            round_attempts: 0,
            stopped: false,
        }
    }
    pub fn round(&self) -> u32 {
        self.round
    }
    pub fn is_finished(&self) -> bool {
        self.stopped
    }
    pub fn excluded(&self) -> impl Iterator<Item = &CredentialId> {
        self.attempted.iter().chain(self.exhausted.iter())
    }
    pub(crate) fn attempted(&self, credential: &str) -> bool {
        self.attempted.contains(credential)
    }
    pub fn apply(&self, request: &mut SelectionRequest) {
        request.excluded.clear();
        request.excluded.extend(self.excluded().cloned());
    }
    /// Outer bootstrap redispatch must retain the request-wide credential round budget.
    pub(crate) fn restart_round(&mut self) {
        self.attempted.clear();
        self.round_attempts = 0;
    }
    pub fn record_attempt(&mut self, credential: &CredentialSnapshot) {
        if self.attempted.insert(Arc::clone(&credential.id)) {
            self.round_attempts += 1;
        }
        if self.round >= self.credential_round_limit(credential) {
            self.exhausted.insert(Arc::clone(&credential.id));
        }
    }
    pub fn eligible(&self, credential: &CredentialSnapshot) -> bool {
        !self.stopped
            && self.round <= self.credential_round_limit(credential)
            && !self.attempted.contains(&credential.id)
            && !self.exhausted.contains(&credential.id)
    }
    pub(crate) fn eligible_next_round(&self, credential: &CredentialSnapshot) -> bool {
        !self.stopped
            && self.round.saturating_add(1) <= self.credential_round_limit(credential)
            && !self.exhausted.contains(&credential.id)
    }
    pub fn round_full(&self) -> bool {
        self.config.max_retry_credentials > 0
            && self.round_attempts >= self.config.max_retry_credentials
    }
    /// Advance even skipped credentials' round windows: per-credential retries are
    /// bounded by request round, not by how often a capped round happened to pick it.
    pub fn next_round(&mut self, credentials: &[Arc<CredentialSnapshot>]) -> bool {
        if self.stopped {
            return false;
        }
        let next = self.round.saturating_add(1);
        for credential in credentials {
            if next > self.credential_round_limit(credential) {
                self.exhausted.insert(Arc::clone(&credential.id));
            }
        }
        if !credentials.iter().any(|c| self.eligible_next_round(c)) {
            self.stopped = true;
            return false;
        }
        self.round = next;
        self.attempted.clear();
        self.round_attempts = 0;
        true
    }
    pub(crate) fn home_retry_allowed(&self, round: u32, limit: Option<u32>) -> bool {
        !self.stopped && round < limit.unwrap_or(self.config.request_retry)
    }
    pub(crate) fn next_home_round(&mut self, limit: Option<u32>) -> bool {
        if !self.home_retry_allowed(self.round, limit) {
            return false;
        }
        self.round += 1;
        self.attempted.clear();
        self.exhausted.clear();
        self.round_attempts = 0;
        true
    }
    pub fn cooldown_wait(&self, delay: Duration) -> Option<Duration> {
        (!self.stopped
            && !self.config.max_retry_interval.is_zero()
            && delay <= self.config.max_retry_interval)
            .then_some(delay)
    }
    pub fn stop(&mut self) {
        self.stopped = true;
    }
    pub(crate) fn round_error_eligible(&self, error: &crate::core::ExecutionError) -> bool {
        !self.stopped
            && (matches!(
                error.status.as_u16(),
                403 | 408 | 429 | 500 | 502 | 503 | 504
            ) || (!error.credential_scoped
                && serde_json::from_slice::<serde_json::Value>(&error.body)
                    .ok()
                    .and_then(|body| {
                        body.pointer("/error/code")
                            .and_then(serde_json::Value::as_str)
                            .map(|code| code.trim().eq_ignore_ascii_case("transient_transport"))
                    })
                    .unwrap_or(false)))
    }
    pub fn should_retry(&self, outcome: &crate::core::AttemptOutcome) -> bool {
        !self.stopped
            && !outcome.success
            && !outcome.request_scoped
            && !outcome.stream_truncated
            && !outcome.accepted
    }
    pub(crate) fn credential_round_limit(&self, credential: &CredentialSnapshot) -> u32 {
        credential_round_limit(credential, self.config.request_retry)
    }
}

pub(super) fn credential_round_limit(credential: &CredentialSnapshot, default: u32) -> u32 {
    credential
        .request_retry_override()
        .map(|n| n.min(i64::from(u32::MAX)) as u32)
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn additional_rounds_use_status_or_explicit_transient_transport_not_same_round_rules() {
        let retry = RetryState::new(RetryConfig::default());
        for (status, eligible) in [
            (400, false),
            (401, false),
            (402, false),
            (403, true),
            (404, false),
            (408, true),
            (429, true),
            (500, true),
            (501, false),
            (502, true),
            (503, true),
            (504, true),
        ] {
            let mut error = crate::core::coordinator::failure(
                http::StatusCode::from_u16(status).unwrap(),
                "upstream_error",
                "failure",
            );
            error.request_scoped = false;
            assert_eq!(retry.round_error_eligible(&error), eligible, "{status}");
            assert!(retry.should_retry(&crate::core::AttemptOutcome {
                status: Some(status),
                ..Default::default()
            }));
        }
        let mut error = crate::core::coordinator::failure(
            http::StatusCode::BAD_REQUEST,
            " transient_transport ",
            "failure",
        );
        assert!(retry.round_error_eligible(&error));
        error.credential_scoped = true;
        assert!(!retry.round_error_eligible(&error));
        error.credential_scoped = false;
        let mut stopped = retry;
        stopped.stop();
        assert!(!stopped.round_error_eligible(&error));
    }

    #[test]
    fn home_round_budget_does_not_require_a_previously_selected_credential() {
        let mut retry = RetryState::new(RetryConfig {
            request_retry: 1,
            ..Default::default()
        });
        assert!(retry.next_home_round(None));
        assert_eq!(retry.round(), 1);
        assert!(retry.next_home_round(Some(3)));
        assert!(retry.next_home_round(Some(3)));
        assert_eq!(retry.round(), 3);
        assert!(!retry.next_home_round(Some(3)));
        let mut retry = RetryState::new(RetryConfig {
            request_retry: 5,
            ..Default::default()
        });
        assert!(!retry.next_home_round(Some(0)));
        retry.stop();
        assert!(!retry.next_home_round(Some(10)));
    }
}
