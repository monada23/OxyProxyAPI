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
        if !credentials
            .iter()
            .any(|c| self.eligible_next_round(c))
        {
            self.stopped = true;
            return false;
        }
        self.round = next;
        self.attempted.clear();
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
    pub fn should_retry(&self, outcome: &crate::core::AttemptOutcome) -> bool {
        !self.stopped
            && !outcome.success
            && !outcome.request_scoped
            && !outcome.stream_truncated
            && !outcome.accepted
    }
    fn credential_round_limit(&self, credential: &CredentialSnapshot) -> u32 {
        credential_round_limit(credential, self.config.request_retry)
    }
}

pub(super) fn credential_round_limit(credential: &CredentialSnapshot, default: u32) -> u32 {
    credential
        .metadata
        .get("request_retry")
        .and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        })
        .map(|n| n.min(u64::from(u32::MAX)) as u32)
        .unwrap_or(default)
}
