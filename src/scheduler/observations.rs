use super::*;
use crate::registry::ModelRegistry;
use chrono::{DateTime, Local, Utc};
use serde::Serialize;
use serde_json::Value;

const BUCKET_SECONDS: i64 = 600;
const BUCKET_COUNT: usize = 20;

#[derive(Clone, Debug, Default, Serialize)]
pub struct RecentRequestBucket {
    pub time: String,
    pub success: i64,
    pub failed: i64,
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct QuotaObservation {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_at: Option<DateTime<Utc>>,
    pub signals: BTreeMap<String, String>,
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct AuthObservation {
    #[serde(skip)]
    pub(crate) last_result_at: Option<DateTime<Utc>>,
    pub success: i64,
    pub failed: i64,
    pub recent_requests: Vec<RecentRequestBucket>,
    pub quota: QuotaObservation,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub model_quotas: BTreeMap<Arc<str>, QuotaObservation>,
    pub cooldowns: Vec<Value>,
    pub quota_blocked: bool,
    pub unavailable: bool,
    pub next_retry_after: Option<DateTime<Utc>>,
}
impl AuthObservation {
    pub(crate) fn empty(wall: DateTime<Utc>) -> Self {
        Observations::default().snapshot(wall)
    }
}
#[derive(Clone, Copy, Default)]
struct Bucket {
    id: i64,
    success: i64,
    failed: i64,
}
#[derive(Default)]
pub(super) struct Observations {
    last_result_at: Option<DateTime<Utc>>,
    success: i64,
    failed: i64,
    buckets: [Bucket; BUCKET_COUNT],
    quota: QuotaObservation,
    models: BTreeMap<Arc<str>, QuotaObservation>,
}
impl Observations {
    pub(super) fn record(
        &mut self,
        model: &str,
        provider: &str,
        outcome: &AttemptOutcome,
        wall: DateTime<Utc>,
    ) {
        self.last_result_at = Some(wall);
        let id = wall.timestamp() / BUCKET_SECONDS;
        let bucket = &mut self.buckets[id.rem_euclid(BUCKET_COUNT as i64) as usize];
        if bucket.id != id {
            *bucket = Bucket {
                id,
                ..Default::default()
            };
        }
        if outcome.success {
            self.success += 1;
            bucket.success += 1;
        } else {
            self.failed += 1;
            bucket.failed += 1;
        }
        if !outcome.count_tokens {
            let signals = quota_signals(provider, &outcome.response_headers);
            if !signals.is_empty() {
                self.quota = QuotaObservation {
                    observed_at: Some(wall),
                    signals,
                };
                if !model.is_empty() {
                    self.models
                        .insert(Arc::from(canonical_model(model)), self.quota.clone());
                }
            }
        }
    }
    fn snapshot(&self, wall: DateTime<Utc>) -> AuthObservation {
        let current = wall.timestamp() / BUCKET_SECONDS;
        let recent_requests = (0..BUCKET_COUNT)
            .rev()
            .map(|offset| {
                let id = current - offset as i64;
                let bucket = self.buckets[id.rem_euclid(BUCKET_COUNT as i64) as usize];
                let start = DateTime::from_timestamp(id * BUCKET_SECONDS, 0)
                    .expect("bucket timestamp")
                    .with_timezone(&Local);
                let end = start + chrono::Duration::seconds(BUCKET_SECONDS);
                RecentRequestBucket {
                    time: format!("{}-{}", start.format("%H:%M"), end.format("%H:%M")),
                    success: if bucket.id == id { bucket.success } else { 0 },
                    failed: if bucket.id == id { bucket.failed } else { 0 },
                }
            })
            .collect();
        AuthObservation {
            last_result_at: self.last_result_at,
            success: self.success,
            failed: self.failed,
            recent_requests,
            quota: self.quota.clone(),
            model_quotas: self.models.clone(),
            ..Default::default()
        }
    }
}
impl Scheduler {
    pub(crate) fn lease_for_management(
        &self,
        expected: &Arc<CredentialSnapshot>,
        model: &str,
    ) -> Result<CredentialLease, SelectionError> {
        let snapshot = self.snapshot.read().unwrap();
        let slot = snapshot
            .credentials
            .get(expected.id.as_ref())
            .ok_or(SelectionError::StaleUpdate)?;
        if (
            slot.credential.registration_epoch,
            slot.credential.credential_version,
        ) != (expected.registration_epoch, expected.credential_version)
        {
            return Err(SelectionError::StaleUpdate);
        }
        let model: Arc<str> = Arc::from(model);
        let state_model = self.with_state_model(expected, &model, |key| {
            if key == model.as_ref() {
                Arc::clone(&model)
            } else {
                Arc::from(key)
            }
        });
        slot.in_flight.fetch_add(1, Ordering::AcqRel);
        Ok(CredentialLease {
            credential: expected.clone(),
            epoch: expected.registration_epoch,
            version: expected.credential_version,
            sequence: self.sequence.fetch_add(1, Ordering::AcqRel) + 1,
            model,
            state_model,
            acquired_at: Instant::now(),
            affinity_keys: Vec::new(),
            lcp_binding: None,
            in_flight: slot.in_flight.clone(),
        })
    }
    pub fn auth_observation(
        &self,
        id: &str,
        now: Instant,
        wall: DateTime<Utc>,
    ) -> Option<AuthObservation> {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let slot = snapshot.credentials.get(id)?;
        let mut observation = slot.observations.lock().unwrap().snapshot(wall);
        let disabled = slot
            .credential
            .metadata
            .get("disable_cooling")
            .and_then(Value::as_bool)
            .unwrap_or(self.config.read().unwrap().disable_cooling);
        slot.state.read().project_observation(
            &slot.credential,
            disabled,
            now,
            wall,
            &mut observation,
        );
        Some(observation)
    }
    /// Injectable wall time keeps ring rotation independent of elapsed scheduler time.
    pub fn complete_observed_at(
        &self,
        lease: CredentialLease,
        outcome: AttemptOutcome,
        now: Instant,
        wall: DateTime<Utc>,
    ) {
        self.complete_inner(lease, outcome, now, wall);
    }

    pub fn reset_auth_quota(
        &self,
        id: &str,
        registry: &ModelRegistry,
        track_persistence: bool,
    ) -> Option<(Vec<Arc<str>>, bool)> {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let slot = snapshot.credentials.get(id)?;
        let credential = &slot.credential;
        let cooling_disabled =
            (track_persistence && !credential.disabled && credential.status.as_ref() != "disabled")
                .then(|| {
                    credential
                        .metadata
                        .get("disable_cooling")
                        .and_then(Value::as_bool)
                        .unwrap_or_else(|| self.config.read().unwrap().disable_cooling)
                });
        let (mut models, cleared_persisted_state) = slot.state.update(None, |state| {
            let now = Instant::now();
            let wall = Utc::now();
            let cleared_persisted_state = slot.state.may_block()
                && cooling_disabled
                    .is_some_and(|disabled| state.has_persistable_cooldown(disabled, now));
            let mut models: Vec<_> = state.models.keys().cloned().collect();
            models.sort();
            state.reset(None, wall);
            self.project_slot(slot, state, now);
            (models, cleared_persisted_state)
        });
        if models.is_empty()
            && let Some((_, registered)) = registry.models_for_credential(id)
        {
            models.extend(registered.iter().map(|model| model.id.clone()));
        }
        Some((models, cleared_persisted_state))
    }
}
fn quota_signals(provider: &str, headers: &http::HeaderMap) -> BTreeMap<String, String> {
    let mut signals = Vec::new();
    for name in headers.keys() {
        let lower = name.as_str();
        let accepted = match provider.trim().to_ascii_lowercase().as_str() {
            "claude" => lower == "retry-after" || lower.starts_with("anthropic-ratelimit-unified-"),
            "codex" => crate::providers::codex::is_quota_header(lower),
            _ => false,
        };
        if !accepted {
            continue;
        }
        let Some(value) = headers
            .get_all(name)
            .iter()
            .last()
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| {
                !value.is_empty()
                    && value.len() <= 512
                    && !value.chars().any(|ch| ch < '\u{20}' || ch == '\u{7f}')
            })
        else {
            continue;
        };
        let rank = if lower == "retry-after" || lower.starts_with("anthropic-ratelimit-unified-") {
            0
        } else if matches!(lower, "x-codex-plan-type" | "x-codex-active-limit")
            || lower.starts_with("x-codex-credits-")
        {
            1
        } else if matches!(lower, "x-codex-allowed" | "x-codex-limit-reached")
            || lower.starts_with("x-codex-primary-")
            || lower.starts_with("x-codex-secondary-")
        {
            2
        } else if lower.starts_with("x-codex-code-review-") {
            3
        } else if lower.starts_with("x-codex-additional-") {
            5
        } else if lower.starts_with("x-codex-") {
            4
        } else {
            6
        };
        let canonical = lower
            .split('-')
            .map(|part| {
                let mut part = part.to_owned();
                if let Some(first) = part.get_mut(..1) {
                    first.make_ascii_uppercase();
                }
                part
            })
            .collect::<Vec<_>>()
            .join("-");
        signals.push((rank, canonical, value.to_owned()));
    }
    signals.sort_unstable();
    signals
        .into_iter()
        .take(64)
        .map(|(_, name, value)| (name, value))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn completion_counts_neutral_results_but_not_stale_or_canceled_and_preserves_reload() {
        let scheduler = Scheduler::default();
        let auth = scheduler
            .register(Arc::new(CredentialSnapshot {
                id: Arc::from("a"),
                provider: Arc::from("codex"),
                models: Arc::from([Arc::from("m")]),
                ..Default::default()
            }))
            .unwrap();
        let now = Instant::now();
        let wall = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let old = scheduler.lease_for_management(&auth, "m").unwrap();
        let canceled = scheduler.lease_for_management(&auth, "m").unwrap();
        scheduler.complete_observed_at(
            canceled,
            AttemptOutcome {
                error_code: Some(Arc::from("request_canceled")),
                ..Default::default()
            },
            now,
            wall,
        );
        let neutral = scheduler.lease_for_management(&auth, "m").unwrap();
        scheduler.complete_observed_at(
            neutral,
            AttemptOutcome {
                count_tokens: true,
                request_scoped: true,
                status: Some(404),
                ..Default::default()
            },
            now,
            wall,
        );
        let refreshed = scheduler.adopt_refresh(&auth, auth.clone()).unwrap();
        scheduler.complete_observed_at(
            old,
            AttemptOutcome {
                success: true,
                ..Default::default()
            },
            now,
            wall,
        );
        scheduler.replace(vec![refreshed.clone()]).unwrap();
        let stats = scheduler.auth_observation("a", now, wall).unwrap();
        assert_eq!((stats.success, stats.failed), (0, 1));
        assert_eq!(stats.last_result_at, Some(wall));
        assert!(stats.cooldowns.is_empty());
        let current = scheduler.lease_for_management(&refreshed, "m").unwrap();
        scheduler.complete_observed_at(
            current,
            AttemptOutcome {
                success: true,
                count_tokens: true,
                ..Default::default()
            },
            now,
            wall,
        );
        assert_eq!(
            scheduler.auth_observation("a", now, wall).unwrap().success,
            1
        );
        scheduler.remove("a");
        scheduler.register(refreshed).unwrap();
        let stats = scheduler.auth_observation("a", now, wall).unwrap();
        assert_eq!((stats.success, stats.failed), (0, 0));
    }
    #[test]
    fn ring_rotation_and_passive_watermarks_follow_source() {
        let mut observations = Observations::default();
        let wall = DateTime::from_timestamp(1_800_000_000, 0).unwrap();
        let mut outcome = AttemptOutcome {
            success: true,
            ..Default::default()
        };
        outcome
            .response_headers
            .insert("x-codex-primary-used-percent", "91".parse().unwrap());
        outcome
            .response_headers
            .insert("authorization", "secret".parse().unwrap());
        observations.record("m", "codex", &outcome, wall);
        outcome.success = false;
        outcome.count_tokens = true;
        outcome
            .response_headers
            .insert("x-codex-primary-used-percent", "99".parse().unwrap());
        observations.record("m", "codex", &outcome, wall);
        let snapshot = observations.snapshot(wall);
        assert_eq!((snapshot.success, snapshot.failed), (1, 1));
        assert_eq!(snapshot.recent_requests.len(), 20);
        assert_eq!(
            (
                snapshot.recent_requests[19].success,
                snapshot.recent_requests[19].failed
            ),
            (1, 1)
        );
        assert_eq!(
            snapshot.quota.signals,
            BTreeMap::from([("X-Codex-Primary-Used-Percent".into(), "91".into())])
        );
        let expired = observations.snapshot(wall + chrono::Duration::seconds(12_000));
        assert!(
            expired
                .recent_requests
                .iter()
                .all(|bucket| bucket.success == 0 && bucket.failed == 0)
        );
        assert_eq!((expired.success, expired.failed), (1, 1));
        outcome.count_tokens = false;
        outcome.response_headers.clear();
        outcome
            .response_headers
            .insert("retry-after", "10".parse().unwrap());
        observations.record("m", "codex", &outcome, wall);
        assert_eq!(
            observations.snapshot(wall).quota.signals,
            BTreeMap::from([("Retry-After".into(), "10".into())])
        );
    }
}
