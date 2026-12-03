use super::SchedulerConfig;
use crate::core::{AttemptOutcome, CredentialLease, CredentialSnapshot};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};

pub const QUOTA_BACKOFF_BASE: Duration = Duration::from_secs(1);
pub const QUOTA_BACKOFF_MAX: Duration = Duration::from_secs(1800);
pub const MIN_QUOTA_COOLDOWN_FLOOR: Duration = Duration::from_secs(10);
pub const TRANSIENT_ERROR_COOLDOWN: Duration = Duration::from_secs(60);
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CooldownReason {
    #[default]
    Quota,
    CredentialQuota,
    Authentication,
    ModelSupport,
    Transient,
    Forced,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CooldownRecord {
    pub credential_id: Arc<str>,
    pub provider: Arc<str>,
    pub model: Arc<str>,
    pub reason: CooldownReason,
    pub remaining: Duration,
    #[serde(default = "chrono::Utc::now")]
    pub saved_at: chrono::DateTime<chrono::Utc>,
    pub quota_remaining: Option<Duration>,
    pub backoff_level: u32,
    pub terminal: bool,
    pub sequence: u64,
}
#[derive(Default)]
pub(super) struct CredentialState {
    pub models: HashMap<Arc<str>, Layer>,
    credential: Layer,
    pub terminal: bool,
}
#[derive(Default)]
pub(super) struct Layer {
    quota: Option<Instant>,
    non_quota: Option<Instant>,
    force: Option<Instant>,
    level: u32,
    sequence: u64,
    reason: CooldownReason,
}
impl Layer {
    fn deadline(&self, now: Instant) -> Option<Instant> {
        [self.quota, self.non_quota, self.force]
            .into_iter()
            .flatten()
            .filter(|t| *t > now)
            .max()
    }
    fn quota_active(&self, now: Instant) -> bool {
        self.quota.is_some_and(|t| t > now)
    }
    fn apply(
        &mut self,
        outcome: &AttemptOutcome,
        sequence: u64,
        config: &SchedulerConfig,
        disabled: bool,
        now: Instant,
    ) {
        if outcome.success {
            if sequence > self.sequence && !outcome.count_tokens {
                *self = Self::default();
            }
            return;
        }
        let force = outcome.error_code.as_deref() == Some("force_cooldown");
        if disabled && !force {
            *self = Self::default();
            return;
        }
        let status = outcome.status.unwrap_or(0);
        let code = outcome.error_code.as_deref().unwrap_or("");
        let message = outcome
            .error_message
            .as_deref()
            .unwrap_or("")
            .to_ascii_lowercase();
        let model_support = matches!(status, 400 | 404 | 422)
            && [
                "model_not_supported",
                "requested model is not supported",
                "requested model is unsupported",
                "requested model is unavailable",
                "model is not supported",
                "model not supported",
                "unsupported model",
                "model unavailable",
                "not available for your plan",
                "not available for your account",
            ]
            .iter()
            .any(|pattern| message.contains(pattern));
        let invalid_grant = matches!(status, 0 | 400 | 401)
            && (code.contains("invalid_grant") || message.contains("invalid_grant"));
        let transient = outcome.transient_rate_limit && !outcome.credential_scoped;
        let (duration, reason) = if status == 429 && !transient {
            let deadline = if let Some(hint) = outcome.retry_after {
                now + hint.max(MIN_QUOTA_COOLDOWN_FLOOR)
            } else if let Some(deadline) = self.quota.filter(|t| *t > now) {
                deadline
            } else {
                let (duration, level) = next_quota_cooldown(self.level);
                self.level = level;
                now + duration
            };
            self.quota = Some(
                self.quota
                    .filter(|t| *t > now)
                    .map_or(deadline, |old| old.max(deadline)),
            );
            self.sequence = self.sequence.max(sequence);
            self.reason = if outcome.credential_scoped {
                CooldownReason::CredentialQuota
            } else {
                CooldownReason::Quota
            };
            if force {
                self.force = Some(self.force.map_or(deadline, |old| old.max(deadline)));
            }
            return;
        } else if code == "model_not_supported"
            || code == "model_support"
            || status == 404
            || model_support
        {
            (
                Some(
                    outcome
                        .retry_after
                        .filter(|d| !d.is_zero())
                        .unwrap_or(Duration::from_secs(43200)),
                ),
                CooldownReason::ModelSupport,
            )
        } else if matches!(status, 401 | 402 | 403)
            || matches!(code, "invalid_grant" | "credit_balance_too_low")
            || invalid_grant
        {
            (
                Some(Duration::from_secs(1800)),
                CooldownReason::Authentication,
            )
        } else if status == 429 && transient && outcome.retry_after == Some(Duration::ZERO) {
            (None, CooldownReason::Transient)
        } else {
            let duration = config.transient_error_cooldown.map(|d| {
                if d.is_zero() {
                    TRANSIENT_ERROR_COOLDOWN
                } else {
                    d
                }
            });
            (
                duration.map(|default| {
                    outcome
                        .retry_after
                        .filter(|d| !d.is_zero())
                        .unwrap_or(default)
                }),
                CooldownReason::Transient,
            )
        };
        if let Some(duration) = duration {
            let deadline = now + duration;
            self.non_quota = Some(
                self.non_quota
                    .filter(|t| *t > now)
                    .map_or(deadline, |old| old.max(deadline)),
            );
            if force {
                self.force = Some(self.force.map_or(deadline, |old| old.max(deadline)));
            }
            self.reason = if force {
                CooldownReason::Forced
            } else {
                reason
            };
            self.sequence = self.sequence.max(sequence);
        }
    }
}
impl CredentialState {
    pub fn blocked_by_quota_or_auth(&self, model: &str, now: Instant) -> bool {
        self.terminal
            || self.credential.quota_active(now)
            || self.credential.reason == CooldownReason::Authentication
            || self.models.get(model).is_some_and(|layer| {
                layer.quota_active(now)
                    || matches!(
                        layer.reason,
                        CooldownReason::Authentication | CooldownReason::ModelSupport
                    )
            })
    }
    pub fn blocked_until(&self, model: &str, now: Instant) -> Option<(Instant, bool)> {
        let own = self.models.get(model).or_else(|| {
            self.models
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(model))
                .map(|(_, value)| value)
        });
        let credential = self.credential.deadline(now);
        let own_deadline = own.and_then(|l| l.deadline(now));
        let deadline = credential.into_iter().chain(own_deadline).max()?;
        Some((
            deadline,
            self.credential.quota_active(now) || own.is_some_and(|l| l.quota_active(now)),
        ))
    }
    pub fn apply(
        &mut self,
        lease: &CredentialLease,
        outcome: &AttemptOutcome,
        config: &SchedulerConfig,
        now: Instant,
    ) {
        let force = outcome.error_code.as_deref() == Some("force_cooldown");
        if !force
            && (outcome.request_scoped
                || outcome.stream_truncated
                || (outcome.count_tokens && outcome.status == Some(404))
                || matches!(
                    outcome.error_code.as_deref(),
                    Some(
                        "connection_lifecycle"
                            | "transient_transport"
                            | "alternate_token_unauthorized"
                            | "unclassified_unauthorized"
                            | "antigravity_terminal_oauth_grant"
                    )
                ))
        {
            return;
        }
        if lease.credential.disabled || lease.credential.status.as_ref() == "disabled" {
            return;
        }
        if outcome.error_code.as_deref() == Some("tos_violation") {
            self.terminal = true;
            return;
        }
        if self.terminal {
            return;
        }
        let disabled = lease
            .credential
            .metadata
            .get("disable_cooling")
            .and_then(|v| v.as_bool())
            .unwrap_or(config.disable_cooling);
        let model = super::canonical_model(&lease.model);
        if model.is_empty() || outcome.credential_scoped {
            self.credential
                .apply(outcome, lease.sequence, config, disabled, now);
        } else {
            if let Some(layer) = self.models.get_mut(model) {
                layer.apply(outcome, lease.sequence, config, disabled, now);
            } else {
                let mut layer = Layer::default();
                layer.apply(outcome, lease.sequence, config, disabled, now);
                self.models.insert(Arc::from(model), layer);
            }
            if outcome.success
                && lease.sequence > self.credential.sequence
                && !self.credential.quota_active(now)
                && !outcome.count_tokens
            {
                self.credential = Layer::default();
            }
        }
    }
    pub fn export(
        &self,
        credential: &CredentialSnapshot,
        now: Instant,
        records: &mut Vec<CooldownRecord>,
    ) {
        for (model, layer) in std::iter::once(("", &self.credential))
            .chain(self.models.iter().map(|(m, l)| (m.as_ref(), l)))
        {
            if let Some(deadline) = layer.deadline(now) {
                records.push(CooldownRecord {
                    credential_id: Arc::clone(&credential.id),
                    provider: Arc::clone(&credential.provider),
                    model: Arc::from(model),
                    reason: layer.reason,
                    remaining: deadline.saturating_duration_since(now),
                    saved_at: chrono::Utc::now(),
                    quota_remaining: layer
                        .quota
                        .filter(|t| *t > now)
                        .map(|t| t.saturating_duration_since(now)),
                    backoff_level: layer.level,
                    terminal: self.terminal,
                    sequence: layer.sequence,
                });
            }
        }
        if self.terminal && !records.iter().any(|r| r.credential_id == credential.id) {
            records.push(CooldownRecord {
                credential_id: Arc::clone(&credential.id),
                provider: Arc::clone(&credential.provider),
                model: Arc::from(""),
                reason: CooldownReason::Authentication,
                remaining: Duration::ZERO,
                saved_at: chrono::Utc::now(),
                quota_remaining: None,
                backoff_level: 0,
                terminal: true,
                sequence: 0,
            });
        }
    }
    pub fn restore(&mut self, record: &CooldownRecord, now: Instant) {
        self.terminal |= record.terminal;
        let layer = if record.model.is_empty() {
            &mut self.credential
        } else {
            self.models.entry(Arc::clone(&record.model)).or_default()
        };
        let elapsed = (chrono::Utc::now() - record.saved_at)
            .to_std()
            .unwrap_or(Duration::ZERO);
        let remaining = record.remaining.saturating_sub(elapsed);
        if remaining.is_zero() {
            return;
        }
        let deadline = now + remaining;
        layer.non_quota = Some(layer.non_quota.map_or(deadline, |old| old.max(deadline)));
        if let Some(duration) = record.quota_remaining {
            layer.quota = Some(now + duration.saturating_sub(elapsed));
        }
        layer.level = record.backoff_level;
        layer.reason = record.reason;
        layer.sequence = layer.sequence.max(record.sequence);
    }
}
pub fn next_quota_cooldown(level: u32) -> (Duration, u32) {
    let seconds = 1u64.checked_shl(level).unwrap_or(u64::MAX);
    if seconds >= QUOTA_BACKOFF_MAX.as_secs() {
        (QUOTA_BACKOFF_MAX, level)
    } else {
        (Duration::from_secs(seconds), level + 1)
    }
}
