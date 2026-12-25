use super::SchedulerConfig;
use crate::core::{AttemptOutcome, CredentialLease, CredentialSnapshot};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    ops::Deref,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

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
pub(super) struct RuntimeState {
    inner: Mutex<CredentialState>,
    may_block: AtomicBool,
}

impl RuntimeState {
    pub fn may_block(&self) -> bool {
        self.may_block.load(Ordering::Acquire)
    }

    pub fn read(&self) -> impl Deref<Target = CredentialState> + '_ {
        self.inner.lock().unwrap()
    }

    // A named mutation changes at most this model and the credential-wide layer.
    pub fn update<R>(
        &self,
        model: Option<&str>,
        change: impl FnOnce(&mut CredentialState) -> R,
    ) -> R {
        let mut state = self.inner.lock().unwrap();
        let previously_blocked =
            model.is_some_and(|id| state.models.get(id).is_some_and(Layer::has_deadline));
        let result = change(&mut state);
        state.blocking_models = match model {
            Some(id) => {
                state.blocking_models - usize::from(previously_blocked)
                    + usize::from(state.models.get(id).is_some_and(Layer::has_deadline))
            }
            None => state
                .models
                .values()
                .filter(|layer| layer.has_deadline())
                .count(),
        };
        let blocked =
            state.terminal || state.blocking_models != 0 || state.credential.has_deadline();
        if self.may_block.load(Ordering::Relaxed) != blocked {
            self.may_block.store(blocked, Ordering::Release);
        }
        result
    }
}

#[derive(Default)]
pub(super) struct CredentialState {
    pub models: HashMap<Arc<str>, Layer>,
    blocking_models: usize,
    credential: Layer,
    pub terminal: bool,
    reset_at: Option<chrono::DateTime<chrono::Utc>>,
    model_resets: HashMap<Arc<str>, chrono::DateTime<chrono::Utc>>,
    devin_revalidate_after: Option<Instant>,
    wraps: HashMap<Arc<str>, super::source_state::SourceRecord>,
}
#[derive(Default)]
pub(super) struct Layer {
    quota: Option<Instant>,
    non_quota: Option<Instant>,
    force: Option<Instant>,
    quota_force: Option<Instant>,
    non_auth: Option<Instant>,
    credential_quota: bool,
    level: u32,
    sequence: u64,
    reason: CooldownReason,
    source: Option<super::source_state::SourceRecord>,
    quota_source: Option<super::source_state::SourceRecord>,
    quota_shadow: Option<(Instant, Option<super::source_state::SourceRecord>, u32)>,
}
impl Layer {
    fn has_deadline(&self) -> bool {
        self.deadlines().next().is_some()
    }
    fn deadlines(&self) -> impl Iterator<Item = Instant> {
        [
            self.quota,
            self.non_quota,
            self.non_auth,
            self.force,
            self.quota_force,
        ]
        .into_iter()
        .flatten()
    }
    fn deadline(&self, now: Instant) -> Option<Instant> {
        self.deadlines().filter(|t| *t > now).max()
    }
    fn quota_active(&self, now: Instant) -> bool {
        self.quota.is_some_and(|t| t > now)
    }
    fn quota_only(&self, now: Instant) -> bool {
        if self.source.as_ref().is_some_and(|source| {
            source
                .fields
                .get("status")
                .and_then(serde_json::Value::as_str)
                == Some("disabled")
        }) {
            return false;
        }
        if self.deadline(now).is_none() {
            return true;
        }
        if self.non_quota.is_some_and(|until| until > now)
            || self.non_auth.is_some_and(|until| until > now)
        {
            return false;
        }
        let quota_force = self.quota_force.filter(|until| *until > now);
        let quota = self.quota_active(now);
        if !quota && quota_force.is_none() {
            return false;
        }
        if quota
            && self.source.as_ref().is_some_and(|source| {
                source
                    .fields
                    .get("quota")
                    .and_then(|quota| quota.get("reason"))
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|reason| {
                        reason.trim().eq_ignore_ascii_case("cloudflare challenge")
                    })
            })
        {
            return false;
        }
        if let Some(force) = self.force.filter(|until| *until > now)
            && quota_force.is_none_or(|until| force > until)
        {
            return quota
                && self.source.as_ref().is_none_or(|source| {
                    source.fields.get("last_error").is_none_or(|error| {
                        error.get("http_status").and_then(serde_json::Value::as_u64) == Some(429)
                    })
                });
        }
        true
    }
    fn retry_round_eligible(&self, now: Instant) -> bool {
        if self.source.as_ref().is_some_and(|source| {
            source
                .fields
                .get("status")
                .and_then(serde_json::Value::as_str)
                == Some("disabled")
        }) {
            return false;
        }
        self.source
            .as_ref()
            .and_then(|source| source.fields.get("last_error"))
            .filter(|error| !error.is_null())
            .map_or_else(
                || self.quota_active(now),
                |error| {
                    matches!(
                        error.get("http_status").and_then(serde_json::Value::as_u64),
                        Some(403 | 408 | 429 | 500 | 502 | 503 | 504)
                    )
                },
            )
    }
    fn apply(
        &mut self,
        outcome: &AttemptOutcome,
        sequence: u64,
        config: &SchedulerConfig,
        disabled: bool,
        devin: bool,
        now: Instant,
    ) {
        if outcome.success {
            if sequence > self.sequence && !outcome.count_tokens {
                let force = self.force;
                let quota_force = self.quota_force;
                *self = Self::default();
                if outcome.operator_verification {
                    self.force = force.filter(|until| *until > now);
                    self.quota_force = quota_force.filter(|until| *until > now);
                    if self.force.is_some() || self.quota_force.is_some() {
                        self.reason = CooldownReason::Forced;
                    }
                }
            }
            return;
        }
        let force = outcome.error_code.as_deref() == Some("force_cooldown");
        if disabled && !force {
            self.clear_ordinary();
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
            self.credential_quota |= outcome.credential_scoped;
            self.sequence = self.sequence.max(sequence);
            self.reason = if outcome.credential_scoped {
                CooldownReason::CredentialQuota
            } else {
                CooldownReason::Quota
            };
            self.record_outcome(outcome);
            if devin {
                self.quota_source = self.source.clone();
            }
            if force {
                self.quota_force = Some(self.quota_force.map_or(deadline, |old| old.max(deadline)));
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
        if duration.is_some() || transient {
            self.record_outcome(outcome);
        }
    }
    fn clear_ordinary(&mut self) {
        self.quota = None;
        self.non_quota = None;
        self.non_auth = None;
        self.level = 0;
        self.quota_source = None;
        self.quota_shadow = None;
    }
    fn devin_exhaustion(source: &super::source_state::SourceRecord) -> bool {
        let message = source
            .fields
            .get("last_error")
            .and_then(|error| error.get("message"))
            .and_then(serde_json::Value::as_str)
            .or_else(|| {
                source
                    .fields
                    .get("status_message")
                    .and_then(serde_json::Value::as_str)
            })
            .unwrap_or("")
            .as_bytes();
        let contains = |word: &[u8]| {
            message
                .windows(word.len())
                .any(|part| part.eq_ignore_ascii_case(word))
        };
        contains(b"quota") && contains(b"exhausted") && (contains(b"daily") || contains(b"weekly"))
    }
}
impl CredentialState {
    pub(super) fn claim_devin_revalidation(
        &mut self,
        credential: &CredentialSnapshot,
        now: Instant,
        wall: chrono::DateTime<chrono::Utc>,
    ) -> bool {
        if credential.provider.as_ref() != "devin"
            || credential.disabled
            || credential.status.as_ref() == "disabled"
            || self.terminal
            || self.credential.reason == CooldownReason::Authentication
            || self.devin_revalidate_after.is_some_and(|next| next > now)
        {
            return false;
        }
        let recover = self
            .credential
            .quota
            .filter(|until| *until > now && self.credential.credential_quota)
            .into_iter()
            .chain(
                self.models
                    .values()
                    .filter(|layer| {
                        layer
                            .quota_source
                            .as_ref()
                            .is_some_and(Layer::devin_exhaustion)
                    })
                    .filter_map(|layer| layer.quota.filter(|until| *until > now)),
            )
            .min();
        let Some(recover) = recover else {
            return false;
        };
        let since = ["last_refreshed_at", "quota_observed_at"]
            .into_iter()
            .find_map(|key| {
                credential
                    .metadata
                    .get(key)
                    .and_then(serde_json::Value::as_str)
                    .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
            });
        let due = since
            .and_then(|since| {
                (since.with_timezone(&chrono::Utc) + chrono::Duration::hours(1) - wall)
                    .to_std()
                    .ok()
            })
            .and_then(|remaining| now.checked_add(remaining))
            .unwrap_or(now)
            .min(recover);
        if due > now {
            return false;
        }
        self.devin_revalidate_after = Some((now + Duration::from_secs(3600)).min(recover));
        true
    }

    pub(super) fn restore_devin_observation(
        &mut self,
        previous: &CredentialSnapshot,
        updated: &CredentialSnapshot,
        now: Instant,
        wall: chrono::DateTime<chrono::Utc>,
    ) {
        if updated.provider.as_ref() != "devin"
            || updated.disabled
            || self.terminal
            || self.credential.reason == CooldownReason::Authentication
        {
            return;
        }
        let observed = |auth: &CredentialSnapshot| {
            auth.metadata
                .get("quota_observed_at")
                .and_then(serde_json::Value::as_str)
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&chrono::Utc))
        };
        let Some(observed_at) = observed(updated) else {
            return;
        };
        if observed_at > wall || observed(previous).is_some_and(|old| observed_at <= old) {
            return;
        }
        if ![
            "daily_quota_remaining_percent",
            "weekly_quota_remaining_percent",
        ]
        .iter()
        .all(|key| {
            updated
                .metadata
                .get("quota_signals")
                .and_then(|signals| signals.get(*key))
                .is_some_and(|value| {
                    value
                        .as_i64()
                        .or_else(|| {
                            value.as_str().and_then(|value| {
                                value
                                    .trim()
                                    .trim_end_matches('%')
                                    .trim()
                                    .parse::<i64>()
                                    .ok()
                            })
                        })
                        .is_some_and(|percent| percent > 0)
                })
        }) {
            return;
        }
        let credential_quota = self.credential.credential_quota;
        for layer in std::iter::once(&mut self.credential).chain(self.models.values_mut()) {
            if !layer.quota_active(now)
                || !(layer.credential_quota
                    || layer
                        .quota_source
                        .as_ref()
                        .is_some_and(Layer::devin_exhaustion))
                || layer
                    .quota_source
                    .as_ref()
                    .is_none_or(|source| source.updated_at > observed_at)
            {
                continue;
            }
            layer.quota = None;
            layer.credential_quota = false;
            layer.level = 0;
            layer.quota_source = None;
            if let Some((until, source, level)) = layer
                .quota_shadow
                .take()
                .filter(|(until, _, _)| *until > now)
            {
                layer.quota = Some(until);
                layer.quota_source = source;
                layer.level = level;
            }
        }
        if credential_quota && !self.credential.credential_quota {
            self.wraps.clear();
        }
    }

    pub(super) fn rescope_devin_quota(
        &mut self,
        credential: &CredentialSnapshot,
        enabled: bool,
        now: Instant,
    ) {
        if !enabled
            || credential.provider.as_ref() != "devin"
            || credential.disabled
            || credential.status.as_ref() == "disabled"
            || self.terminal
            || self.credential.reason == CooldownReason::Authentication
            || !self.credential.credential_quota
            || !self.credential.quota_active(now)
            || self.credential.quota_force.is_some_and(|until| until > now)
        {
            return;
        }
        let quota = self.credential.quota;
        for (model, layer) in &mut self.models {
            let Some(source) = self
                .wraps
                .get(model)
                .filter(|source| Layer::devin_exhaustion(source))
            else {
                continue;
            };
            if let Some(until) = layer.quota.filter(|until| *until > now)
                && !layer
                    .quota_source
                    .as_ref()
                    .is_some_and(Layer::devin_exhaustion)
            {
                layer.quota_shadow = Some((until, layer.quota_source.take(), layer.level));
            }
            layer.quota = layer.quota.into_iter().chain(quota).max();
            layer.quota_source = Some(source.clone());
            layer.sequence = layer.sequence.max(self.credential.sequence);
            layer.reason = CooldownReason::Quota;
            if layer.source.is_none() {
                layer.source = layer.quota_source.clone();
            }
        }
        self.credential.quota = None;
        self.credential.credential_quota = false;
        self.credential.level = 0;
        self.credential.quota_source = None;
        self.wraps.clear();
    }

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
        let matching = self
            .models
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(model));
        let deadline = self
            .credential
            .deadline(now)
            .into_iter()
            .chain(
                matching
                    .clone()
                    .filter_map(|(_, layer)| layer.deadline(now)),
            )
            .max()?;
        Some((
            deadline,
            self.credential.quota_active(now)
                || matching
                    .into_iter()
                    .any(|(_, layer)| layer.quota_active(now)),
        ))
    }
    pub fn retry_round_delay(&self, model: &str, now: Instant) -> Option<Duration> {
        let Some((until, _)) = self.blocked_until(model, now) else {
            return Some(Duration::ZERO);
        };
        if self.credential.credential_quota && self.credential.quota_active(now) {
            return self
                .credential
                .retry_round_eligible(now)
                .then(|| until.saturating_duration_since(now));
        }
        let mut model_blocked = false;
        for (_, layer) in self
            .models
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(model))
        {
            if layer.deadline(now).is_some() {
                if !layer.retry_round_eligible(now) {
                    return None;
                }
                model_blocked = true;
            }
        }
        (model_blocked || self.credential.retry_round_eligible(now))
            .then(|| until.saturating_duration_since(now))
    }

    pub fn transient_zero_wait(&self, model: &str, now: Instant) -> bool {
        if self.credential.quota_active(now)
            || self
                .models
                .iter()
                .any(|(key, layer)| key.eq_ignore_ascii_case(model) && layer.quota_active(now))
        {
            return false;
        }
        self.models
            .get(model)
            .unwrap_or(&self.credential)
            .source
            .as_ref()
            .is_some_and(|source| source.error_code() == "transient_rate_limit")
    }
    /// A quota bit alone is insufficient: independent shadows and force blocks still win.
    pub fn quota_only_block(&self, model: &str, now: Instant) -> bool {
        std::iter::once(&self.credential)
            .chain(
                self.models
                    .iter()
                    .filter(|(key, _)| key.eq_ignore_ascii_case(model))
                    .map(|(_, layer)| layer),
            )
            .all(|layer| layer.quota_only(now))
    }
    pub(super) fn catalog_projection(
        &self,
        model: &str,
        now: Instant,
    ) -> crate::registry::ClientModelProjection {
        let mut non_quota = None;
        let mut quota_until = None;
        let mut open_ended = self.terminal;
        for layer in std::iter::once(&self.credential).chain(
            self.models
                .iter()
                .filter(|(key, _)| key.eq_ignore_ascii_case(model))
                .map(|(_, layer)| layer),
        ) {
            for until in [layer.quota, layer.quota_force]
                .into_iter()
                .flatten()
                .filter(|until| *until > now)
            {
                quota_until = Some(quota_until.map_or(until, |old: Instant| old.max(until)));
            }
            if layer.quota_only(now) {
                continue;
            }
            // Stop hiding at the non-quota expiry, even if a longer quota remains.
            let until = layer
                .deadlines()
                .filter(|until| *until > now && layer.quota_only(*until))
                .min();
            if let Some(until) = until {
                non_quota = Some(non_quota.map_or(until, |old: Instant| old.max(until)));
            } else {
                open_ended = true;
            }
        }
        let suspension = if open_ended {
            Some(("unavailable", None))
        } else if let Some(until) = non_quota {
            Some(("unavailable", Some(until)))
        } else {
            quota_until.map(|until| ("quota", Some(until)))
        };
        crate::registry::ClientModelProjection {
            suspension,
            quota_until,
        }
    }
    pub(super) fn antigravity_credits_eligible(&self, model: &str, now: Instant) -> bool {
        if self.terminal || self.credential.deadline(now).is_some() {
            return false;
        }
        self.models
            .iter()
            .filter(|(key, _)| key.eq_ignore_ascii_case(model))
            .all(|(_, layer)| {
                if layer.force.is_some_and(|until| until > now)
                    || layer.quota_force.is_some_and(|until| until > now)
                    || layer.non_auth.is_some_and(|until| until > now)
                {
                    return false;
                }
                let source = layer.source.as_ref();
                if source.is_some_and(|source| {
                    source
                        .fields
                        .get("status")
                        .and_then(serde_json::Value::as_str)
                        == Some("disabled")
                        || source.time("non_capacity_cooldown_until") > chrono::Utc::now()
                        || source.flag("unavailable") && layer.deadline(now).is_none()
                }) {
                    return false;
                }
                if layer.deadline(now).is_none() {
                    return true;
                }
                let Some(error) = source.and_then(|source| source.fields.get("last_error")) else {
                    return layer.quota_only(now);
                };
                let status = error
                    .get("http_status")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0) as u16;
                let hint = error
                    .pointer("/metadata/antigravity_credits_retry_hint_ns")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|hint| hint.parse::<u64>().ok())
                    .map(Duration::from_nanos);
                matches!(status, 429 | 503)
                    && (status != 429 || layer.quota_only(now))
                    && crate::providers::antigravity::credits_admission::eligible_status(
                        status,
                        error
                            .get("message")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("")
                            .as_bytes(),
                        hint,
                        false,
                    )
            })
    }
    pub fn quota_reason(&self, now: Instant) -> CooldownReason {
        if self.credential.credential_quota && self.credential.quota_active(now) {
            CooldownReason::CredentialQuota
        } else {
            CooldownReason::Quota
        }
    }
    pub fn apply(
        &mut self,
        lease: &CredentialLease,
        outcome: &AttemptOutcome,
        config: &SchedulerConfig,
        watermark: u64,
        now: Instant,
    ) {
        let force = outcome.error_code.as_deref() == Some("force_cooldown");
        if !force
            && (outcome.request_scoped
                || outcome.stream_truncated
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
        let sequence = if outcome.success {
            lease.sequence
        } else {
            watermark
        };
        if outcome.success && outcome.operator_verification {
            if lease.sequence > self.credential.sequence && self.credential.credential_quota {
                self.credential.quota = None;
                self.credential.credential_quota = false;
                self.credential.level = 0;
                if self.credential.force.is_none_or(|until| until <= now)
                    && self.credential.quota_force.is_none_or(|until| until <= now)
                    && self.credential.non_quota.is_none_or(|until| until <= now)
                {
                    self.credential = Layer::default();
                }
            }
        }
        let model = lease.state_model.as_ref();
        if model.is_empty() || outcome.credential_scoped {
            self.credential.apply(
                outcome,
                sequence,
                config,
                disabled,
                lease.credential.provider.as_ref() == "devin",
                now,
            );
            if outcome.status == Some(429) && outcome.credential_scoped && !model.is_empty() {
                self.models.entry(Arc::from(model)).or_default();
                if lease.credential.provider.as_ref() == "devin"
                    && let Some(source) = &self.credential.quota_source
                {
                    let mut source = source.clone();
                    source.model = model.into();
                    source.auth_id = lease.credential.id.to_string();
                    source.provider = lease.credential.provider.to_string();
                    self.wraps.insert(Arc::from(model), source);
                }
            }
        } else {
            if let Some(layer) = self.models.get_mut(model) {
                layer.apply(
                    outcome,
                    sequence,
                    config,
                    disabled,
                    lease.credential.provider.as_ref() == "devin",
                    now,
                );
            } else {
                let mut layer = Layer::default();
                layer.apply(
                    outcome,
                    sequence,
                    config,
                    disabled,
                    lease.credential.provider.as_ref() == "devin",
                    now,
                );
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
        if !outcome.success
            && outcome.status == Some(429)
            && !outcome.transient_rate_limit
            && lease.credential.provider.as_ref() == "claude"
        {
            let signals = super::source_state::rejected_signals(&outcome.response_headers);
            let layer = if model.is_empty() || outcome.credential_scoped {
                Some(&mut self.credential)
            } else {
                self.models.get_mut(model)
            };
            if let Some(source) = layer.and_then(|layer| layer.source.as_mut()) {
                if signals.is_empty() {
                    source.fields.remove("cooldown_signals");
                } else {
                    source
                        .fields
                        .insert("cooldown_signals".into(), serde_json::json!(signals));
                }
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
        if record
            .quota_remaining
            .is_none_or(|quota| quota < record.remaining)
        {
            layer.non_quota = Some(layer.non_quota.map_or(deadline, |old| old.max(deadline)));
        }
        if let Some(duration) = record.quota_remaining {
            layer.quota = Some(now + duration.saturating_sub(elapsed));
        }
        layer.level = record.backoff_level;
        layer.reason = record.reason;
        layer.credential_quota |= record.reason == CooldownReason::CredentialQuota;
        layer.sequence = layer.sequence.max(record.sequence);
    }
}

impl CredentialState {
    pub(super) fn retain_models(
        &mut self,
        keep: impl Fn(&str) -> bool,
        wall_now: chrono::DateTime<chrono::Utc>,
    ) {
        let Self {
            models,
            wraps,
            model_resets,
            ..
        } = self;
        models.retain(|model, _| {
            if keep(model) {
                true
            } else {
                wraps.remove(model);
                model_resets.insert(Arc::clone(model), wall_now);
                false
            }
        });
    }

    pub fn disable_ordinary(&mut self) {
        self.credential.clear_ordinary();
        for layer in self.models.values_mut() {
            layer.clear_ordinary();
        }
    }
    pub fn reset(&mut self, model: Option<&str>, wall_now: chrono::DateTime<chrono::Utc>) {
        if let Some(model) = model {
            self.models.remove(model);
            self.wraps.remove(model);
            self.model_resets.insert(Arc::from(model), wall_now);
        } else {
            self.models.clear();
            self.credential = Layer::default();
            self.terminal = false;
            self.wraps.clear();
            self.reset_at = Some(wall_now);
        }
    }
    pub fn restore_source(
        &mut self,
        record: &super::source_state::SourceRecord,
        disabled: bool,
        watermark: u64,
        now: Instant,
        wall_now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), serde_json::Error> {
        if record.next_retry_after <= wall_now
            || self
                .reset_at
                .is_some_and(|reset| record.updated_at <= reset)
            || self
                .model_resets
                .get(record.model.as_str())
                .is_some_and(|reset| record.updated_at <= *reset)
        {
            return Ok(());
        }
        if !record.model.is_empty()
            && record.provider == "devin"
            && !record.credential_quota()
            && !record.flag("credential_quota_propagated")
            && record.fields.contains_key("independent_state")
        {
            let layer = self
                .models
                .entry(Arc::from(super::canonical_model(&record.model)))
                .or_default();
            layer.restore_source(record, disabled, watermark, now, wall_now);
            if let Some(independent) = record.independent()? {
                let mut shadow = Layer::default();
                shadow.restore_source(&independent, disabled, watermark, now, wall_now);
                if let Some(until) = shadow.quota {
                    layer.quota_shadow = Some((until, shadow.quota_source, shadow.level));
                }
            }
        } else if !record.model.is_empty() && record.wrapped() {
            let key: Arc<str> = Arc::from(super::canonical_model(&record.model));
            if self
                .wraps
                .get(&key)
                .is_none_or(|old| old.updated_at <= record.updated_at)
            {
                self.wraps.insert(Arc::clone(&key), record.clone());
            }
            self.models.entry(key).or_default();
            let mut outer = record.clone();
            outer.model.clear();
            outer.next_retry_after = record.quota_time();
            let force = outer.force_time();
            outer.fields.retain(|key, _| {
                !key.starts_with("independent_") && key != "credential_quota_propagated"
            });
            outer.fields.insert(
                "force_cooldown_until".into(),
                serde_json::json!(super::source_state::zero_time()),
            );
            if force > outer.time("cred_quota_force_cooldown_until") {
                outer.fields.insert(
                    "cred_quota_force_cooldown_until".into(),
                    serde_json::json!(force),
                );
            }
            // The outer retry can include a longer independent shadow: never promote it.
            self.credential
                .restore_source(&outer, disabled, watermark, now, wall_now);
            if let Some(independent) = record.independent()? {
                self.models
                    .entry(Arc::from(super::canonical_model(&record.model)))
                    .or_default()
                    .restore_source(&independent, disabled, watermark, now, wall_now);
            }
        } else if record.model.is_empty() {
            // Aggregated availability is a projection, not a model-less cooldown.
            let independent = record.credential_quota()
                || record.time("credential_retry_after") > wall_now
                || record.force_time() > wall_now
                || record.time("non_quota_cooldown_until") > wall_now
                || !record.flag("force_cooldown_evaluated");
            if independent {
                self.credential
                    .restore_source(record, disabled, watermark, now, wall_now);
            }
        } else {
            self.models
                .entry(Arc::from(super::canonical_model(&record.model)))
                .or_default()
                .restore_source(record, disabled, watermark, now, wall_now);
        }
        Ok(())
    }
    pub(super) fn has_persistable_cooldown(&self, cooling_disabled: bool, now: Instant) -> bool {
        std::iter::once(&self.credential)
            .chain(self.models.values())
            .any(|layer| layer.source_deadline(cooling_disabled, now).is_some())
    }
    pub fn export_source(
        &self,
        credential: &CredentialSnapshot,
        disabled: bool,
        now: Instant,
        wall_now: chrono::DateTime<chrono::Utc>,
        records: &mut Vec<serde_json::Value>,
    ) {
        let mut auth_record = self
            .credential
            .source_record(credential, "", disabled, now, wall_now);
        if let Some(record) = &mut auth_record {
            if self.credential.credential_quota && !disabled {
                for layer in self.models.values() {
                    if let Some(until) = layer.deadline(now) {
                        let wall = wall_now
                            + chrono::Duration::from_std(until.saturating_duration_since(now))
                                .unwrap();
                        record.next_retry_after = record.next_retry_after.max(wall);
                    }
                }
            }
        } else if !disabled {
            auth_record = self
                .models
                .values()
                .filter_map(|layer| layer.source_record(credential, "", false, now, wall_now))
                .min_by_key(|record| record.next_retry_after);
            if let Some(record) = &mut auth_record {
                record.fields.remove("last_error");
                for key in [
                    "credential_retry_after",
                    "non_auth_credential_retry_after",
                    "non_quota_cooldown_until",
                    "non_capacity_cooldown_until",
                    "force_cooldown_until",
                    "quota_force_cooldown_until",
                    "cred_quota_force_cooldown_until",
                ] {
                    record.fields.insert(
                        key.into(),
                        serde_json::json!(super::source_state::zero_time()),
                    );
                }
            }
        }
        if let Some(record) = auth_record {
            records.push(serde_json::to_value(record).expect("source cooldown serialization"));
        }
        for (model, layer) in &self.models {
            let own = layer.source_record(credential, model, disabled, now, wall_now);
            let outer = self
                .credential
                .credential_quota
                .then(|| {
                    self.credential
                        .source_record(credential, model, disabled, now, wall_now)
                })
                .flatten();
            let Some(mut record) = outer.clone().or_else(|| own.clone()) else {
                continue;
            };
            if let Some(outer) = outer {
                if credential.provider.as_ref() == "devin" {
                    record.fields.remove("last_error");
                    if let Some(error) = self
                        .wraps
                        .get(model)
                        .and_then(|source| source.fields.get("last_error"))
                    {
                        record.fields.insert("last_error".into(), error.clone());
                    }
                }
                if let Some(saved) = self.wraps.get(model) {
                    record = saved.clone();
                    record.next_retry_after = outer.next_retry_after;
                    record
                        .fields
                        .insert("quota".into(), outer.fields["quota"].clone());
                }
                record.fields.insert(
                    "credential_quota_propagated".into(),
                    serde_json::json!(true),
                );
                let force = self
                    .credential
                    .quota_force
                    .filter(|until| *until > now)
                    .map(|until| {
                        wall_now
                            + chrono::Duration::from_std(until.saturating_duration_since(now))
                                .unwrap()
                    })
                    .unwrap_or_else(super::source_state::zero_time);
                record
                    .fields
                    .insert("force_cooldown_until".into(), serde_json::json!(force));
                record.fields.insert(
                    "quota_force_cooldown_until".into(),
                    serde_json::json!(super::source_state::zero_time()),
                );
                record.fields.insert(
                    "cred_quota_force_cooldown_until".into(),
                    serde_json::json!(super::source_state::zero_time()),
                );
                record.fields.remove("non_auth_credential_retry_evaluated");
                if let Some(own) = own {
                    record.next_retry_after = record.next_retry_after.max(own.next_retry_after);
                    let mut independent =
                        serde_json::to_value(&own).expect("source cooldown serialization");
                    if let Some(state) = independent.as_object_mut() {
                        state.retain(|key, _| {
                            matches!(
                                key.as_str(),
                                "status"
                                    | "status_message"
                                    | "unavailable"
                                    | "next_retry_after"
                                    | "last_error"
                                    | "quota"
                                    | "updated_at"
                            )
                        });
                        state.insert("status".into(), serde_json::json!("error"));
                        state.insert("unavailable".into(), serde_json::json!(true));
                        if let Some(message) = layer
                            .source
                            .as_ref()
                            .and_then(|source| source.fields.get("status_message"))
                        {
                            state.insert("status_message".into(), message.clone());
                        }
                    }
                    record
                        .fields
                        .insert("independent_state".into(), independent);
                    for key in [
                        "force_cooldown_until",
                        "quota_force_cooldown_until",
                        "non_quota_cooldown_until",
                        "non_capacity_cooldown_until",
                        "cooldown_signals",
                    ] {
                        if let Some(value) = own.fields.get(key) {
                            record
                                .fields
                                .insert(format!("independent_{key}"), value.clone());
                        }
                    }
                } else {
                    record.fields.remove("independent_state");
                }
            }
            records.push(serde_json::to_value(record).expect("source cooldown serialization"));
        }
    }
    pub(super) fn project_observation(
        &self,
        credential: &CredentialSnapshot,
        disabled: bool,
        now: Instant,
        wall: chrono::DateTime<chrono::Utc>,
        observation: &mut super::AuthObservation,
    ) {
        let mut records = Vec::new();
        self.export_source(credential, disabled, now, wall, &mut records);
        observation.quota_blocked = records.iter().any(|record| {
            record
                .pointer("/quota/exceeded")
                .and_then(serde_json::Value::as_bool)
                == Some(true)
                || record
                    .pointer("/last_error/http_status")
                    .and_then(serde_json::Value::as_u64)
                    == Some(429)
        });
        let credential_retry = self.credential.deadline(now);
        let all_models_blocked = !self.models.is_empty()
            && self
                .models
                .values()
                .all(|layer| layer.deadline(now).is_some());
        observation.unavailable = self.terminal || credential_retry.is_some() || all_models_blocked;
        observation.next_retry_after = credential_retry
            .or_else(|| {
                all_models_blocked
                    .then(|| {
                        self.models
                            .values()
                            .filter_map(|layer| layer.deadline(now))
                            .min()
                    })
                    .flatten()
            })
            .map(|until| {
                wall + chrono::Duration::from_std(until.saturating_duration_since(now)).unwrap()
            });
        for record in records {
            let model = record["model"].as_str().unwrap_or("");
            let quota = &record["quota"];
            let credential_quota =
                quota["exceeded"] == true && quota["reason"] == "credential_quota";
            if model.is_empty() && !credential_quota && !self.models.is_empty() {
                continue;
            }
            let Some(retry_at) = record["next_retry_after"]
                .as_str()
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&chrono::Utc))
            else {
                continue;
            };
            let remaining = retry_at - wall;
            if remaining <= chrono::Duration::zero() {
                continue;
            }
            let quota_time = quota["next_recover_at"]
                .as_str()
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .map(|value| value.with_timezone(&chrono::Utc));
            let status = record
                .pointer("/last_error/http_status")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0);
            let code = record
                .pointer("/last_error/code")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("");
            let error_reason = match code {
                "model_not_supported" | "model_support" => "model_not_supported",
                "invalid_grant" => "invalid_grant",
                "credit_balance_too_low" => "payment_required",
                "transient_rate_limit" => "transient_rate_limit",
                "cloudflare_challenge" => "cloudflare_challenge",
                _ => match status {
                    401 => "unauthorized",
                    402 | 403 => "payment_required",
                    404 => "not_found",
                    429 => "quota",
                    408 | 500 | 502 | 503 | 504 | 520..=526 => "transient_error",
                    _ => "unknown",
                },
            };
            let reason =
                if quota["exceeded"] == true && quota_time.is_none_or(|time| time >= retry_at) {
                    match quota["reason"].as_str().unwrap_or("") {
                        "credential_quota" => "credential_quota",
                        "quota" => "quota",
                        "cloudflare challenge" => "cloudflare_challenge",
                        _ => error_reason,
                    }
                } else {
                    error_reason
                };
            let seconds = remaining.num_seconds() + i64::from(remaining.subsec_nanos() != 0);
            let mut view = serde_json::json!({"scope":if model.is_empty() {"credential"} else {"model"},"reason":reason,"retry_at":retry_at,"remaining_seconds":seconds});
            if !model.is_empty() {
                view["model_key"] = serde_json::json!(model);
            }
            if matches!(reason, "quota" | "cloudflare_challenge") {
                view["backoff_level"] = quota
                    .get("backoff_level")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!(0));
            }
            if !credential_quota && (400..=599).contains(&status) && error_reason == reason {
                view["http_status"] = serde_json::json!(status);
            }
            observation.cooldowns.push(view);
        }
        observation.cooldowns.sort_by(|a, b| {
            a["scope"]
                .as_str()
                .cmp(&b["scope"].as_str())
                .then_with(|| a["model_key"].as_str().cmp(&b["model_key"].as_str()))
        });
    }
}

impl Layer {
    fn record_outcome(&mut self, outcome: &AttemptOutcome) {
        let mut record = self
            .source
            .take()
            .unwrap_or_else(|| super::source_state::SourceRecord {
                provider: String::new(),
                auth_id: String::new(),
                model: String::new(),
                next_retry_after: super::source_state::zero_time(),
                updated_at: chrono::Utc::now(),
                fields: Default::default(),
            });
        record.updated_at = chrono::Utc::now();
        record.fields.remove("reason");
        record.fields.insert(
            "last_error".into(),
            serde_json::json!({
                "code": if outcome.transient_rate_limit && !outcome.credential_scoped {
                    "transient_rate_limit"
                } else {
                    outcome.error_code.as_deref().unwrap_or("")
                },
                "message": outcome.error_message.as_deref().unwrap_or(""),
                "http_status": outcome.status.unwrap_or(0), "retryable": false,
            }),
        );
        if let Some(error) = record
            .fields
            .get_mut("last_error")
            .and_then(serde_json::Value::as_object_mut)
        {
            if !(outcome.transient_rate_limit && !outcome.credential_scoped)
                && outcome.error_code.as_deref().is_none_or(str::is_empty)
            {
                error.remove("code");
            }
            if outcome.status.is_none() {
                error.remove("http_status");
            }
        }
        if let Some(hint) = outcome.retry_after {
            if let Some(error) = record.fields.get_mut("last_error") {
                error["metadata"]["antigravity_credits_retry_hint_ns"] =
                    hint.as_nanos().to_string().into();
            }
        }
        self.source = Some(record);
    }
    fn restore_source(
        &mut self,
        record: &super::source_state::SourceRecord,
        disabled: bool,
        watermark: u64,
        now: Instant,
        wall_now: chrono::DateTime<chrono::Utc>,
    ) {
        let deadline = |time: chrono::DateTime<chrono::Utc>| {
            (time - wall_now)
                .to_std()
                .ok()
                .filter(|duration| !duration.is_zero())
                .and_then(|duration| now.checked_add(duration))
        };
        let force = deadline(record.force_time());
        let quota_force = [
            record.time("cred_quota_force_cooldown_until"),
            record.time("quota_force_cooldown_until"),
        ]
        .into_iter()
        .filter_map(deadline)
        .max();
        if disabled && force.is_none() && quota_force.is_none() {
            return;
        }
        let quota = record.quota();
        let quota_active = quota
            .get("exceeded")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        self.credential_quota |= record.credential_quota();
        if quota_active
            && self
                .quota_source
                .as_ref()
                .is_none_or(|old| old.updated_at <= record.updated_at)
        {
            self.quota_source = Some(record.clone());
        }
        if !disabled {
            if quota_active && let Some(recover) = deadline(record.quota_time()) {
                self.quota = Some(self.quota.map_or(recover, |old| old.max(recover)));
                self.credential_quota |= record.credential_quota();
            }
            let ordinary = [
                record.time("non_quota_cooldown_until"),
                record.time("non_auth_credential_retry_after"),
                record.time("credential_retry_after"),
            ]
            .into_iter()
            .filter_map(deadline)
            .max()
            .or_else(|| {
                (!quota_active)
                    .then(|| deadline(record.next_retry_after))
                    .flatten()
            });
            if let Some(until) = ordinary {
                self.non_quota = Some(self.non_quota.map_or(until, |old| old.max(until)));
            }
        }
        if let Some(until) = force {
            self.force = Some(self.force.map_or(until, |old| old.max(until)));
        }
        if let Some(until) = quota_force {
            self.quota_force = Some(self.quota_force.map_or(until, |old| old.max(until)));
        }
        if !disabled && let Some(until) = deadline(record.time("non_auth_credential_retry_after")) {
            self.non_auth = Some(self.non_auth.map_or(until, |old| old.max(until)));
        }
        self.level = self.level.max(
            quota
                .get("backoff_level")
                .and_then(serde_json::Value::as_u64)
                .unwrap_or(0)
                .min(u64::from(u32::MAX)) as u32,
        );
        self.sequence = self.sequence.max(watermark);
        if self
            .source
            .as_ref()
            .is_none_or(|old| old.updated_at <= record.updated_at)
        {
            self.reason = if record.credential_quota() {
                CooldownReason::CredentialQuota
            } else if quota_active {
                CooldownReason::Quota
            } else if force.is_some() {
                CooldownReason::Forced
            } else if matches!(
                record
                    .fields
                    .get("last_error")
                    .and_then(|e| e.get("http_status"))
                    .and_then(serde_json::Value::as_u64),
                Some(401 | 402 | 403)
            ) {
                CooldownReason::Authentication
            } else {
                CooldownReason::Transient
            };
            self.source = Some(record.clone());
        }
    }
    fn source_deadline(&self, cooling_disabled: bool, now: Instant) -> Option<Instant> {
        if cooling_disabled {
            self.force
                .into_iter()
                .chain(self.quota_force)
                .filter(|t| *t > now)
                .max()
        } else {
            self.deadline(now)
        }
    }
    fn source_record(
        &self,
        credential: &CredentialSnapshot,
        model: &str,
        disabled: bool,
        now: Instant,
        wall_now: chrono::DateTime<chrono::Utc>,
    ) -> Option<super::source_state::SourceRecord> {
        let deadline = self.source_deadline(disabled, now)?;
        let wall = |until: Instant| {
            wall_now + chrono::Duration::from_std(until.saturating_duration_since(now)).unwrap()
        };
        let mut record = self
            .source
            .clone()
            .unwrap_or_else(|| super::source_state::SourceRecord {
                provider: String::new(),
                auth_id: String::new(),
                model: String::new(),
                next_retry_after: super::source_state::zero_time(),
                updated_at: wall_now,
                fields: Default::default(),
            });
        record.provider = credential.provider.to_string();
        record.auth_id = credential.id.to_string();
        let auth_file = credential
            .attributes
            .get("path")
            .map(String::as_str)
            .filter(|path| !path.is_empty())
            .unwrap_or(&credential.file_name);
        if !auth_file.is_empty() {
            record
                .fields
                .insert("auth_file".into(), serde_json::json!(auth_file));
        }
        record.model = model.to_string();
        record.next_retry_after = wall(deadline);
        record
            .fields
            .insert("status".into(), serde_json::json!("cooling"));
        let mut quota = record.quota();
        let quota_deadline = self.quota.filter(|t| *t > now && !disabled);
        quota.insert(
            "exceeded".into(),
            serde_json::json!(quota_deadline.is_some()),
        );
        quota.insert(
            "next_recover_at".into(),
            serde_json::json!(
                quota_deadline
                    .map(wall)
                    .unwrap_or_else(super::source_state::zero_time)
            ),
        );
        if self.level > 0 {
            quota.insert("backoff_level".into(), serde_json::json!(self.level));
        }
        if quota_deadline.is_some() {
            quota.insert(
                "reason".into(),
                serde_json::json!(if self.credential_quota {
                    "credential_quota"
                } else {
                    "quota"
                }),
            );
        } else {
            quota.remove("reason");
        }
        record
            .fields
            .insert("quota".into(), serde_json::Value::Object(quota));
        if !record.fields.contains_key("reason") {
            let reason = record
                .fields
                .get("status_message")
                .and_then(serde_json::Value::as_str)
                .filter(|reason| !reason.is_empty())
                .or_else(|| (!record.error_code().is_empty()).then(|| record.error_code()))
                .or_else(|| {
                    record
                        .fields
                        .get("last_error")
                        .and_then(|error| error.get("message"))
                        .and_then(serde_json::Value::as_str)
                })
                .unwrap_or("");
            let reason = if self.credential_quota {
                "credential_quota"
            } else if quota_deadline.is_some() {
                "quota"
            } else {
                reason
            };
            if !reason.is_empty() {
                record
                    .fields
                    .insert("reason".into(), serde_json::json!(reason));
            }
        }
        record
            .fields
            .insert("force_cooldown_evaluated".into(), serde_json::json!(true));
        let force = self
            .force
            .into_iter()
            .chain((!model.is_empty()).then_some(self.quota_force).flatten())
            .filter(|until| *until > now)
            .max();
        record.fields.insert(
            "force_cooldown_until".into(),
            serde_json::json!(
                force
                    .map(wall)
                    .unwrap_or_else(super::source_state::zero_time)
            ),
        );
        record.fields.insert(
            if self.credential_quota && model.is_empty() {
                "cred_quota_force_cooldown_until"
            } else {
                "quota_force_cooldown_until"
            }
            .into(),
            serde_json::json!(
                self.quota_force
                    .filter(|t| *t > now)
                    .map(wall)
                    .unwrap_or_else(super::source_state::zero_time)
            ),
        );
        record.fields.insert(
            "non_quota_cooldown_until".into(),
            serde_json::json!(
                self.non_quota
                    .filter(|t| *t > now && !disabled)
                    .map(wall)
                    .unwrap_or_else(super::source_state::zero_time)
            ),
        );
        if model.is_empty() {
            record.fields.insert(
                "non_auth_credential_retry_evaluated".into(),
                serde_json::json!(true),
            );
            record.fields.insert(
                "credential_retry_after".into(),
                serde_json::json!(
                    self.non_quota
                        .filter(|t| *t > now && !disabled)
                        .map(wall)
                        .unwrap_or_else(super::source_state::zero_time)
                ),
            );
        }
        if !model.is_empty() {
            record.fields.remove("non_auth_credential_retry_evaluated");
        }
        if quota_deadline.is_none()
            || (!self.credential_quota && quota_deadline.is_some_and(|until| deadline > until))
        {
            record.fields.remove("cooldown_signals");
        }
        if credential.provider.as_ref() == "devin" && !model.is_empty() && !self.credential_quota {
            record.fields.remove("independent_state");
            if quota_deadline.is_some_and(|until| until >= deadline)
                && let Some(source) = &self.quota_source
            {
                record.updated_at = source.updated_at;
                if let Some(error) = source.fields.get("last_error") {
                    record.fields.insert("last_error".into(), error.clone());
                }
            }
            if let Some((until, source, level)) = self
                .quota_shadow
                .as_ref()
                .filter(|(until, _, _)| *until > now)
            {
                let mut shadow = serde_json::json!({
                    "status":"error", "unavailable":true, "updated_at":source.as_ref().map(|source| source.updated_at).unwrap_or(wall_now),
                    "next_retry_after":wall(*until),
                    "quota":{"exceeded":true,"reason":"quota","next_recover_at":wall(*until),"backoff_level":level}
                });
                if let Some(error) = source
                    .as_ref()
                    .and_then(|source| source.fields.get("last_error"))
                {
                    shadow["last_error"] = error.clone();
                }
                record.fields.insert("independent_state".into(), shadow);
            }
        }
        record.fields.remove("status_message");
        record.fields.remove("unavailable");
        super::source_state::finish_wire(&mut record);
        Some(record)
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

#[cfg(test)]
mod source_tests {
    use super::*;

    #[test]
    fn newer_metadata_and_longer_deadlines_merge_independently() {
        let now = Instant::now();
        let wall = chrono::Utc::now();
        let mut layer = Layer::default();
        let record = |seconds: i64, updated: i64, message: &str| {
            serde_json::from_value::<super::super::source_state::SourceRecord>(serde_json::json!({
                "provider":"p", "auth_id":"a", "model":"m", "status":"cooling",
                "next_retry_after": wall + chrono::Duration::seconds(seconds),
                "updated_at": wall + chrono::Duration::seconds(updated),
                "last_error":{"message":message,"retryable":false,"http_status":503},
                "force_cooldown_evaluated":true,
                "non_quota_cooldown_until":wall + chrono::Duration::seconds(seconds)
            }))
            .unwrap()
        };
        layer.restore_source(&record(30, 0, "new"), false, 3, now, wall);
        layer.restore_source(&record(60, -1, "old"), false, 4, now, wall);
        assert_eq!(layer.deadline(now), Some(now + Duration::from_secs(60)));
        assert_eq!(
            layer.source.as_ref().unwrap().fields["last_error"]["message"],
            "new"
        );
        assert_eq!(layer.sequence, 4);
    }
}
