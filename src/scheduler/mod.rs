// Scheduling behavior derived from CLIProxyAPI (MIT), revision in core::UPSTREAM_REVISION.
mod affinity;
mod continuity;
mod cooldown;
mod identity;
pub mod lcp;
mod management;
mod observations;
mod registry_projection;
mod retry;
mod session;
mod source_state;
mod weighted;

pub use affinity::{AffinityConfig, RebindPolicy};
pub(crate) use continuity::auth_kind;
pub use continuity::{
    CandidateAuthKind, CandidateCredentialPolicy, ContinuityCandidate, ContinuityObservationOptions,
};
pub use cooldown::{CooldownReason, CooldownRecord, next_quota_cooldown};
pub use identity::derive_session_id;
pub use observations::{AuthObservation, QuotaObservation, RecentRequestBucket};
pub use retry::{RetryConfig, RetryState};
pub use session::{
    SessionInfo, SessionInput, bound_session_identity, caller_scope, normalize_explicit_id,
    resolve_session, verified_antigravity_alias,
};
use weighted::WeightedPool;

use crate::core::{
    AttemptOutcome, CredentialId, CredentialLease, CredentialSnapshot, ProviderId, ScopeSnapshot,
    SelectionRequest,
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

pub const MAX_ROTATION_KEYS: usize = 4096;
pub const MAX_WEIGHT: u32 = 1_000_000;
pub const MAX_WEIGHTED_MEMBERS: usize = 1024;
pub const MAX_CREDIT_ROUNDS: i64 = 32;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Strategy {
    #[default]
    RoundRobin,
    FillFirst,
    WeightedRoundRobin,
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum SelectionError {
    #[error("no auth candidates")]
    NotFound,
    #[error("no auth available")]
    Unavailable,
    #[error("all credentials are cooling down")]
    Cooldown { retry_after: Duration },
    #[error("pinned auth is not available")]
    PinnedUnavailable,
    #[error("session-bound auth is not available")]
    SessionUnavailable,
    #[error("bound session credential is transiently unavailable")]
    SessionRetry,
    #[error("unbound prompt-cache keepalive")]
    UnboundKeepalive,
    #[error("credential weight must be an integer not exceeding 1000000")]
    InvalidWeight,
    #[error("credential identity and provider must not be empty")]
    InvalidIdentity,
    #[error("stale credential update")]
    StaleUpdate,
}
impl SelectionError {
    pub fn status_code(&self) -> u16 {
        match self {
            Self::Cooldown { .. } | Self::SessionUnavailable => 429,
            Self::UnboundKeepalive => 404,
            _ => 503,
        }
    }
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound | Self::UnboundKeepalive => "auth_not_found",
            Self::Cooldown { .. } => "model_cooldown",
            Self::SessionUnavailable => "session_auth_unavailable",
            Self::SessionRetry => "session_auth_retry",
            _ => "auth_unavailable",
        }
    }
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            Self::Cooldown { retry_after } => Some(*retry_after),
            _ => None,
        }
    }
}

struct Slot {
    credential: Arc<CredentialSnapshot>,
    in_flight: Arc<AtomicUsize>,
    state: Arc<cooldown::RuntimeState>,
    refresh: Arc<tokio::sync::Mutex<()>>,
    observations: Arc<Mutex<observations::Observations>>,
    websocket: bool,
}

#[derive(Default)]
struct RuntimeSnapshot {
    credentials: BTreeMap<CredentialId, Arc<Slot>>,
    providers: HashMap<ProviderId, Arc<ProviderState>>,
    generation: u64,
}
struct ProviderState {
    // Keys are canonical upstream models; model state never shares a selector lock.
    models: RwLock<HashMap<Arc<str>, Arc<Bucket>>>,
    slots: Vec<Arc<Slot>>,
    sessions: Arc<Mutex<affinity::SessionCache>>,
    matcher: Arc<Mutex<lcp::PrefixMatcher>>,
}
struct Bucket {
    slots: Vec<Arc<Slot>>,
    state: Arc<Mutex<BucketState>>,
}
#[derive(Default)]
struct BucketState {
    views: HashMap<ViewKey, View>,
    ready: Vec<usize>,
    mixed_cursor: usize,
}
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct ViewKey {
    priority: i64,
    websocket: bool,
}
#[derive(Default)]
struct View {
    last_picked: Option<CredentialId>,
    weighted: Vec<WeightedPool>,
}

#[derive(Clone, Debug)]
pub struct AffinityLookup {
    pub credential: Option<Arc<CredentialSnapshot>>,
    pub status: &'static str,
}
#[derive(Clone, Copy, Default)]
struct SelectionOptions<'a> {
    observe: bool,
    chosen: Option<&'a str>,
    strategy: Option<Strategy>,
    expected_generation: Option<u64>,
    antigravity_credits: bool,
    mixed: bool,
}

enum Selected {
    Lease(CredentialLease),
    Candidates(u64, Vec<Arc<CredentialSnapshot>>, Option<CredentialId>),
}

pub struct Scheduler {
    snapshot: RwLock<Arc<RuntimeSnapshot>>,
    config: RwLock<SchedulerConfig>,
    sequence: AtomicU64,
    epoch: AtomicU64,
    registry: Option<Arc<crate::registry::ModelRegistry>>,
    home_matcher: Arc<Mutex<lcp::PrefixMatcher>>,
    mixed: Mutex<HashMap<String, BucketState>>,
}
#[derive(Clone, Debug)]
pub struct SchedulerConfig {
    pub strategy: Strategy,
    pub affinity: AffinityConfig,
    pub retry: RetryConfig,
    pub disable_cooling: bool,
    pub devin_model_level_cooling: bool,
    /// None disables recoverable-error cooling; Some(0) uses the upstream 60s default.
    pub transient_error_cooldown: Option<Duration>,
}
impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            strategy: Strategy::default(),
            affinity: AffinityConfig::default(),
            retry: RetryConfig::default(),
            disable_cooling: false,
            devin_model_level_cooling: false,
            transient_error_cooldown: Some(Duration::ZERO),
        }
    }
}
impl Default for Scheduler {
    fn default() -> Self {
        Self::new(SchedulerConfig::default())
    }
}
impl Scheduler {
    pub fn new(config: SchedulerConfig) -> Self {
        let home_matcher = Arc::new(Mutex::new(lcp::PrefixMatcher::new(config.affinity.ttl)));
        Self {
            snapshot: RwLock::new(Arc::new(RuntimeSnapshot::default())),
            config: RwLock::new(config),
            sequence: AtomicU64::new(0),
            epoch: AtomicU64::new(0),
            registry: None,
            home_matcher,
            mixed: Mutex::new(HashMap::new()),
        }
    }
    pub fn with_registry(
        config: SchedulerConfig,
        registry: Arc<crate::registry::ModelRegistry>,
    ) -> Self {
        Self {
            registry: Some(registry),
            ..Self::new(config)
        }
    }
    pub fn configure(&self, config: SchedulerConfig) {
        let devin_model_level_cooling = config.devin_model_level_cooling;
        let disable_cooling = config.disable_cooling;
        let affinity_ttl = config.affinity.ttl;
        let selector_changed = {
            let mut current = self.config.write().unwrap();
            let selector_changed = current.strategy != config.strategy
                || current.affinity.enabled != config.affinity.enabled
                || current.affinity.ttl != affinity_ttl
                || (config.affinity.enabled
                    && (current.affinity.subagent_affinity != config.affinity.subagent_affinity
                        || current.affinity.rebind != config.affinity.rebind));
            *current = config;
            selector_changed
        };
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        if selector_changed {
            let mut matcher = self.home_matcher.lock().unwrap();
            matcher.clear();
            matcher.set_ttl(affinity_ttl);
            drop(matcher);
            for provider in snapshot.providers.values() {
                *provider.sessions.lock().unwrap() = affinity::SessionCache::default();
                let mut matcher = provider.matcher.lock().unwrap();
                matcher.clear();
                matcher.set_ttl(affinity_ttl);
            }
        }
        for slot in snapshot.credentials.values() {
            slot.state.update(None, |state| {
                let now = Instant::now();
                if slot
                    .credential
                    .metadata
                    .get("disable_cooling")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(disable_cooling)
                {
                    state.disable_ordinary();
                } else {
                    state.rescope_devin_quota(&slot.credential, devin_model_level_cooling, now);
                }
                self.project_slot(slot, state, now);
            });
        }
    }
    pub fn set_strategy(&self, strategy: Strategy) {
        self.config.write().unwrap().strategy = strategy;
    }
    pub fn set_retry_config(&self, config: RetryConfig) {
        self.config.write().unwrap().retry = config;
    }
    pub fn retry_state(&self) -> RetryState {
        RetryState::new(self.config.read().unwrap().retry)
    }
    pub(crate) fn max_retry_credentials(&self) -> usize {
        self.config.read().unwrap().retry.max_retry_credentials
    }
    pub fn generation(&self) -> u64 {
        self.snapshot.read().unwrap().generation
    }
    pub fn credentials(&self) -> Vec<Arc<CredentialSnapshot>> {
        self.snapshot
            .read()
            .unwrap()
            .credentials
            .values()
            .map(|slot| Arc::clone(&slot.credential))
            .collect()
    }
    pub fn credential(&self, id: &str) -> Option<Arc<CredentialSnapshot>> {
        self.snapshot
            .read()
            .unwrap()
            .credentials
            .get(id)
            .map(|slot| Arc::clone(&slot.credential))
    }
    /// Claims are runtime-fenced so failures cannot turn the watcher into a status-request loop.
    pub fn claim_devin_quota_revalidation(
        &self,
        now: Instant,
        wall: chrono::DateTime<chrono::Utc>,
    ) -> Vec<Arc<CredentialSnapshot>> {
        self.snapshot
            .read()
            .unwrap()
            .credentials
            .values()
            .filter(|slot| {
                slot.credential.provider.as_ref() == "devin"
                    && crate::runtime::credentials::refresh_eligible(&slot.credential)
            })
            .filter(|slot| {
                slot.state.update(None, |state| {
                    state.claim_devin_revalidation(&slot.credential, now, wall)
                })
            })
            .map(|slot| Arc::clone(&slot.credential))
            .collect()
    }
    pub(crate) fn home_lcp_prepare(
        &self,
        turns: &[lcp::CanonicalTurn],
    ) -> (Vec<String>, usize, Vec<String>, String) {
        if !self.config.read().unwrap().affinity.enabled {
            return Default::default();
        }
        lcp::PrefixMatcher::prepare(turns)
    }
    pub(crate) fn home_lcp_namespace(
        &self,
        provider: &str,
        model: &str,
        caller_scope: &str,
    ) -> Arc<str> {
        let raw_provider = provider.trim().to_ascii_lowercase();
        let provider = match raw_provider.as_str() {
            "google" | "gemini" => "gemini",
            "codex" | "openai" => "openai",
            "claude" | "anthropic" => "claude",
            provider => provider,
        };
        let config = self.config.read().unwrap();
        let model = if provider == "antigravity" && config.affinity.never_models.is_empty() {
            "*"
        } else {
            canonical_model(model)
        };
        Arc::from(format!("lcp:v1::{provider}::{model}::{caller_scope}"))
    }
    pub(crate) fn home_lcp_generation(&self) -> u64 {
        self.home_matcher.lock().unwrap().generation
    }
    pub(crate) fn home_lcp_lookup(
        &self,
        namespace: &str,
        fingerprints: &[String],
        minimum: usize,
        tails: &[String],
        environment: &str,
        now: Instant,
    ) -> Option<lcp::PrefixMatch> {
        self.home_matcher.lock().unwrap().lookup(
            namespace,
            fingerprints,
            minimum,
            tails,
            environment,
            now,
        )
    }
    pub(crate) fn home_lcp_peek(
        &self,
        namespace: &str,
        fingerprints: &[String],
        minimum: usize,
        tails: &[String],
        environment: &str,
        now: Instant,
    ) -> Option<lcp::PrefixMatch> {
        self.home_matcher.lock().unwrap().peek(
            namespace,
            fingerprints,
            minimum,
            tails,
            environment,
            now,
        )
    }
    pub(crate) fn home_lcp_bind(
        &self,
        namespace: Arc<str>,
        fingerprints: Vec<String>,
        minimum: usize,
        tails: Vec<String>,
        environment: String,
        credential: Arc<str>,
        preferred: Option<Arc<str>>,
        observed_generation: u64,
        now: Instant,
    ) -> Option<lcp::PrefixMatch> {
        self.home_matcher.lock().unwrap().bind(
            namespace,
            fingerprints,
            minimum,
            tails,
            environment,
            credential,
            preferred,
            observed_generation,
            now,
        )
    }
    pub(crate) fn home_lcp_touch(
        &self,
        namespace: Arc<str>,
        fingerprints: &[String],
        minimum: usize,
        tails: &[String],
        environment: &str,
        auth_id: Arc<str>,
        preferred: Option<Arc<str>>,
        observed_generation: u64,
        now: Instant,
    ) -> bool {
        self.home_matcher.lock().unwrap().touch(
            namespace,
            fingerprints,
            minimum,
            tails,
            environment,
            auth_id,
            preferred,
            observed_generation,
            now,
        )
    }
    pub(crate) fn home_lcp_mark_cross_account(
        &self,
        namespace: &str,
        fingerprints: &[String],
        session_id: &str,
    ) -> bool {
        self.home_matcher
            .lock()
            .unwrap()
            .mark_cross_account(namespace, fingerprints, session_id)
    }
    pub(crate) fn home_lcp_peek_latest(
        &self,
        namespace: &str,
        session_id: &str,
        now: Instant,
    ) -> Option<lcp::LatestSessionBinding> {
        self.home_matcher
            .lock()
            .unwrap()
            .peek_latest_session_binding(namespace, session_id, now)
    }
    pub(crate) fn home_lcp_unbind_before(
        &self,
        namespace: &str,
        session_id: &str,
        auth_id: &str,
        max_generation: u64,
    ) -> bool {
        self.home_matcher.lock().unwrap().unbind_session_before(
            namespace,
            session_id,
            auth_id,
            max_generation,
        )
    }
    pub(crate) fn home_lcp_remove(
        &self,
        namespace: &str,
        fingerprints: &[String],
        credential: &str,
        generation: u64,
    ) -> bool {
        self.home_matcher.lock().unwrap().remove_attempt(
            namespace,
            fingerprints,
            credential,
            generation,
        )
    }
    pub(crate) fn home_lcp_invalidate(&self, identity: &str) -> usize {
        self.home_matcher.lock().unwrap().invalidate(identity)
    }

    pub fn register(
        &self,
        credential: Arc<CredentialSnapshot>,
    ) -> Result<Arc<CredentialSnapshot>, SelectionError> {
        self.register_expected(credential, None)
    }
    pub(crate) fn update_model_registration(
        &self,
        expected: &CredentialSnapshot,
        mut updated: CredentialSnapshot,
    ) -> Result<Arc<CredentialSnapshot>, SelectionError> {
        updated.generation = expected
            .generation
            .checked_add(1)
            .ok_or(SelectionError::InvalidIdentity)?;
        self.register_expected(Arc::new(updated), Some(expected))
    }
    fn register_expected(
        &self,
        credential: Arc<CredentialSnapshot>,
        expected: Option<&CredentialSnapshot>,
    ) -> Result<Arc<CredentialSnapshot>, SelectionError> {
        let mut guard = self.snapshot.write().unwrap();
        if let Some(expected) = expected {
            let current = guard
                .credentials
                .get(expected.id.as_ref())
                .ok_or(SelectionError::StaleUpdate)?;
            if (
                current.credential.registration_epoch,
                current.credential.credential_version,
                current.credential.generation,
            ) != (
                expected.registration_epoch,
                expected.credential_version,
                expected.generation,
            ) {
                return Err(SelectionError::StaleUpdate);
            }
        }
        let mut credentials = guard.credentials.clone();
        let mut value = (*credential).clone();
        normalize(&mut value)?;
        let previous = credentials.get(value.id.as_ref());
        if let Some(old) = previous {
            if value.registration_epoch != 0
                && (value.registration_epoch, value.generation)
                    < (old.credential.registration_epoch, old.credential.generation)
            {
                return Err(SelectionError::StaleUpdate);
            }
            value.registration_epoch = old.credential.registration_epoch;
            value.credential_version = value
                .credential_version
                .max(old.credential.credential_version);
        } else {
            value.registration_epoch = self.epoch.fetch_add(1, Ordering::AcqRel) + 1;
            value.credential_version = value.credential_version.max(1);
        }
        let value = Arc::new(value);
        let slot = Arc::new(Slot {
            credential: Arc::clone(&value),
            in_flight: previous.map_or_else(
                || Arc::new(AtomicUsize::new(0)),
                |s| Arc::clone(&s.in_flight),
            ),
            state: previous.map(|s| Arc::clone(&s.state)).unwrap_or_default(),
            refresh: previous.map_or_else(
                || Arc::new(tokio::sync::Mutex::new(())),
                |s| Arc::clone(&s.refresh),
            ),
            observations: previous.map_or_else(
                || Arc::new(Mutex::new(Default::default())),
                |s| Arc::clone(&s.observations),
            ),
            websocket: value.websocket_override().unwrap_or(false),
        });
        if let Some(previous) = previous {
            let now = Instant::now();
            slot.state.update(None, |state| {
                state.restore_devin_observation(
                    &previous.credential,
                    &value,
                    now,
                    chrono::Utc::now(),
                );
                self.project_slot(&slot, state, now);
            });
        }
        credentials.insert(Arc::clone(&value.id), slot);
        *guard = Arc::new(rebuild(credentials, &guard));
        Ok(value)
    }
    pub fn remove(&self, id: &str) -> bool {
        let mut guard = self.snapshot.write().unwrap();
        let mut credentials = guard.credentials.clone();
        if credentials.remove(id).is_none() {
            return false;
        }
        for provider in guard.providers.values() {
            provider.sessions.lock().unwrap().remove_credential(id);
        }
        *guard = Arc::new(rebuild(credentials, &guard));
        true
    }
    pub fn replace(&self, credentials: Vec<Arc<CredentialSnapshot>>) -> Result<(), SelectionError> {
        // Validate the whole replacement before publishing any part of it.
        let mut normalized = Vec::with_capacity(credentials.len());
        let mut identities = HashSet::with_capacity(credentials.len());
        for credential in credentials {
            let mut value = (*credential).clone();
            normalize(&mut value)?;
            if !identities.insert(Arc::clone(&value.id)) {
                return Err(SelectionError::InvalidIdentity);
            }
            normalized.push(value);
        }
        let mut guard = self.snapshot.write().unwrap();
        let mut slots = BTreeMap::new();
        for mut value in normalized {
            let old = guard.credentials.get(value.id.as_ref());
            if let Some(old) = old {
                if value.registration_epoch != 0
                    && (value.registration_epoch, value.generation)
                        < (old.credential.registration_epoch, old.credential.generation)
                {
                    return Err(SelectionError::StaleUpdate);
                }
                value.registration_epoch = old.credential.registration_epoch;
                value.credential_version = value
                    .credential_version
                    .max(old.credential.credential_version);
            } else {
                value.registration_epoch = self.epoch.fetch_add(1, Ordering::AcqRel) + 1;
                value.credential_version = value.credential_version.max(1);
            }
            let value = Arc::new(value);
            let slot = Arc::new(Slot {
                websocket: value.websocket_override().unwrap_or(false),
                credential: Arc::clone(&value),
                in_flight: old.map_or_else(
                    || Arc::new(AtomicUsize::new(0)),
                    |s| Arc::clone(&s.in_flight),
                ),
                state: old.map(|s| Arc::clone(&s.state)).unwrap_or_default(),
                refresh: old.map_or_else(
                    || Arc::new(tokio::sync::Mutex::new(())),
                    |s| Arc::clone(&s.refresh),
                ),
                observations: old.map_or_else(
                    || Arc::new(Mutex::new(Default::default())),
                    |s| Arc::clone(&s.observations),
                ),
            });
            if let Some(old) = old {
                let now = Instant::now();
                slot.state.update(None, |state| {
                    state.restore_devin_observation(
                        &old.credential,
                        &value,
                        now,
                        chrono::Utc::now(),
                    );
                    self.project_slot(&slot, state, now);
                });
            }
            slots.insert(Arc::clone(&value.id), slot);
        }
        *guard = Arc::new(rebuild(slots, &guard));
        Ok(())
    }
    pub fn refresh_gate(&self, id: &str) -> Option<Arc<tokio::sync::Mutex<()>>> {
        self.snapshot
            .read()
            .unwrap()
            .credentials
            .get(id)
            .map(|s| Arc::clone(&s.refresh))
    }
    pub fn adopt_refresh(
        &self,
        expected: &CredentialSnapshot,
        refreshed: Arc<CredentialSnapshot>,
    ) -> Result<Arc<CredentialSnapshot>, SelectionError> {
        if refreshed.id != expected.id || refreshed.provider != expected.provider {
            return Err(SelectionError::InvalidIdentity);
        }
        let mut refreshed = (*refreshed).clone();
        refreshed.registration_epoch = expected.registration_epoch;
        refreshed.credential_version = expected.credential_version + 1;
        refreshed.created_at = expected.created_at;
        refreshed.updated_at = Some(chrono::Utc::now());
        refreshed.generation = expected.generation + 1;
        self.register_expected(Arc::new(refreshed), Some(expected))
    }
    /// Atomically accept a completed verification and publish its lifecycle state.
    pub(crate) fn update_verification(
        &self,
        expected: &CredentialSnapshot,
        updated: Arc<CredentialSnapshot>,
        model: &str,
        now: Instant,
    ) -> Result<Arc<CredentialSnapshot>, SelectionError> {
        if updated.id != expected.id || updated.provider != expected.provider {
            return Err(SelectionError::InvalidIdentity);
        }
        let mut guard = self.snapshot.write().unwrap();
        let previous = guard
            .credentials
            .get(expected.id.as_ref())
            .ok_or(SelectionError::StaleUpdate)?;
        if (
            previous.credential.registration_epoch,
            previous.credential.credential_version,
            previous.credential.generation,
        ) != (
            expected.registration_epoch,
            expected.credential_version,
            expected.generation,
        ) {
            return Err(SelectionError::StaleUpdate);
        }
        if previous.credential.disabled
            || previous.credential.status.as_ref() == "disabled"
            || self.with_state_model(&previous.credential, model, |key| {
                previous.state.read().blocked_until(key, now).is_some()
            })
        {
            return Err(SelectionError::Unavailable);
        }
        let mut value = (*updated).clone();
        value.registration_epoch = expected.registration_epoch;
        value.credential_version = expected.credential_version;
        value.generation = expected.generation + 1;
        value.updated_at = Some(chrono::Utc::now());
        normalize(&mut value)?;
        let value = Arc::new(value);
        let mut credentials = guard.credentials.clone();
        credentials.insert(
            Arc::clone(&value.id),
            Arc::new(Slot {
                credential: Arc::clone(&value),
                in_flight: Arc::clone(&previous.in_flight),
                state: Arc::clone(&previous.state),
                refresh: Arc::clone(&previous.refresh),
                observations: Arc::clone(&previous.observations),
                websocket: value.websocket_override().unwrap_or(false),
            }),
        );
        *guard = Arc::new(rebuild(credentials, &guard));
        Ok(value)
    }
    pub fn acquire(
        &self,
        request: &SelectionRequest,
        now: Instant,
    ) -> Result<CredentialLease, SelectionError> {
        match self.select_resolved(request, None, now, SelectionOptions::default())? {
            Selected::Lease(lease) => Ok(lease),
            Selected::Candidates(..) => unreachable!(),
        }
    }

    pub(crate) fn acquire_antigravity_credits(
        &self,
        request: &SelectionRequest,
        now: Instant,
    ) -> Result<CredentialLease, SelectionError> {
        if request.provider.as_ref() != "antigravity" {
            return Err(SelectionError::NotFound);
        }
        match self.select_resolved(
            request,
            None,
            now,
            SelectionOptions {
                antigravity_credits: true,
                ..Default::default()
            },
        )? {
            Selected::Lease(lease) => Ok(lease),
            Selected::Candidates(..) => unreachable!(),
        }
    }
    pub fn resolve_session(&self, input: SessionInput<'_>) -> SessionInfo {
        resolve_session(input)
    }
    pub fn acquire_with_session(
        &self,
        request: &SelectionRequest,
        session: &mut SessionInfo,
        now: Instant,
    ) -> Result<CredentialLease, SelectionError> {
        match self.select_with_session(request, session, now, SelectionOptions::default())? {
            Selected::Lease(lease) => Ok(lease),
            Selected::Candidates(..) => unreachable!(),
        }
    }

    /// The same eligibility path as acquisition, without a reservation or selector/cache advance.
    pub fn observe_plugin_candidates(
        &self,
        request: &SelectionRequest,
        session: &SessionInfo,
        now: Instant,
    ) -> Result<(u64, Vec<Arc<CredentialSnapshot>>), SelectionError> {
        match self.select_with_session(
            request,
            &mut session.clone(),
            now,
            SelectionOptions {
                observe: true,
                ..Default::default()
            },
        )? {
            Selected::Candidates(generation, candidates, _) => Ok((generation, candidates)),
            Selected::Lease(_) => unreachable!(),
        }
    }

    pub fn acquire_plugin_candidate(
        &self,
        request: &SelectionRequest,
        session: &mut SessionInfo,
        now: Instant,
        generation: u64,
        chosen: Option<&str>,
        strategy: Option<Strategy>,
    ) -> Result<CredentialLease, SelectionError> {
        match self.select_with_session(
            request,
            session,
            now,
            SelectionOptions {
                chosen,
                strategy,
                expected_generation: Some(generation),
                observe: false,
                antigravity_credits: false,
                mixed: false,
            },
        )? {
            Selected::Lease(lease) => Ok(lease),
            Selected::Candidates(..) => unreachable!(),
        }
    }

    /// Mixed routes share a priority pool; transport preference is single-provider only.
    pub fn acquire_across_providers(
        &self,
        requests: &[SelectionRequest],
        session: &mut SessionInfo,
        now: Instant,
    ) -> Result<CredentialLease, SelectionError> {
        if requests.len() == 1 {
            return self.acquire_with_session(&requests[0], session, now);
        }
        let mut normalized: Vec<_> = requests.iter().collect();
        normalized.sort_unstable_by(|a, b| a.provider.cmp(&b.provider));
        normalized.dedup_by(|a, b| a.provider == b.provider);
        let requests = normalized.as_slice();
        if requests.len() == 1 {
            return self.acquire_with_session(requests[0], session, now);
        }
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let config = self.config.read().unwrap();
        let strategy = config.strategy;
        let mut strict_binding = None;
        if config.affinity.enabled && !session.count_tokens {
            for request in requests {
                if config.affinity.policy_for(canonical_model(&request.model))
                    != RebindPolicy::Never
                    || !scope_allows_provider(&request.scope, &request.provider)
                {
                    continue;
                }
                let Some(provider) = snapshot.providers.get(&request.provider) else {
                    continue;
                };
                if let Some(binding) =
                    self.peek_request_binding(request, session, provider, &config, now)
                {
                    if strict_binding.as_ref().is_some_and(|id| *id != binding) {
                        return Err(SelectionError::SessionUnavailable);
                    }
                    strict_binding = Some(binding);
                }
            }
        }
        drop(config);
        if strict_binding.as_ref().is_some_and(|binding| {
            requests
                .iter()
                .any(|request| request.pinned.as_ref().is_some_and(|id| id != binding))
        }) {
            return Err(SelectionError::PinnedUnavailable);
        }
        let mut candidates = Vec::new();
        let mut generation = snapshot.generation;
        let mut bound = strict_binding.clone();
        let mut error = SelectionError::NotFound;
        for (request_index, request) in requests.iter().enumerate() {
            match self.select_with_session(
                request,
                &mut session.clone(),
                now,
                SelectionOptions {
                    observe: true,
                    mixed: true,
                    expected_generation: Some(generation),
                    ..Default::default()
                },
            ) {
                Ok(Selected::Candidates(observed, ready, binding)) => {
                    generation = observed;
                    if strict_binding.is_none() && binding.is_some() {
                        bound = binding;
                    }
                    candidates.extend(
                        ready
                            .into_iter()
                            .map(|credential| (request_index, credential)),
                    );
                }
                Ok(Selected::Lease(_)) => unreachable!(),
                Err(SelectionError::StaleUpdate) => return Err(SelectionError::StaleUpdate),
                Err(SelectionError::SessionUnavailable) => {
                    return Err(SelectionError::SessionUnavailable);
                }
                Err(SelectionError::SessionRetry) => return Err(SelectionError::SessionRetry),
                Err(next) => {
                    error = match (error, next) {
                        (
                            SelectionError::Cooldown { retry_after: a },
                            SelectionError::Cooldown { retry_after: b },
                        ) => SelectionError::Cooldown {
                            retry_after: a.min(b),
                        },
                        (
                            old @ SelectionError::Cooldown { .. },
                            SelectionError::NotFound | SelectionError::PinnedUnavailable,
                        ) => old,
                        (_, next) => next,
                    };
                }
            }
        }
        if strict_binding.as_ref().is_some_and(|binding| {
            !candidates
                .iter()
                .any(|(_, credential)| credential.id == *binding)
        }) {
            return Err(SelectionError::SessionUnavailable);
        }
        let priority = bound
            .as_ref()
            .and_then(|bound| candidates.iter().find(|(_, c)| c.id == *bound))
            .map(|(_, c)| c.priority)
            .or_else(|| candidates.iter().map(|(_, c)| c.priority).max())
            .ok_or(error)?;
        if requests.iter().any(|request| request.pinned.is_some()) && bound.is_none() {
            return Err(SelectionError::PinnedUnavailable);
        }
        candidates.retain(|(_, c)| c.priority == priority);
        if strategy == Strategy::WeightedRoundRobin {
            candidates.sort_unstable_by(|(_, a), (_, b)| a.id.cmp(&b.id));
        }
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        if generation != snapshot.generation {
            return Err(SelectionError::StaleUpdate);
        }
        let slots: Vec<_> = candidates
            .iter()
            .map(|(_, c)| Arc::clone(&snapshot.credentials[&c.id]))
            .collect();
        let ready: Vec<_> = (0..slots.len()).collect();
        let bound_index = bound
            .as_ref()
            .and_then(|id| slots.iter().position(|slot| slot.credential.id == *id));
        let mut route = String::from("mixed:");
        if strategy == Strategy::WeightedRoundRobin {
            route.push_str(canonical_model(&requests[0].model));
        } else {
            for request in requests {
                route.push_str(&request.provider);
                route.push(':');
                route.push_str(canonical_model(&request.model));
                route.push('\0');
            }
        }
        let mut mixed = self.mixed.lock().unwrap();
        if !mixed.contains_key(&route) && mixed.len() >= MAX_ROTATION_KEYS {
            mixed.clear();
        }
        let state = mixed.entry(route).or_default();
        let view = state
            .views
            .entry(ViewKey {
                priority,
                websocket: false,
            })
            .or_default();
        let mut pool = None;
        let chosen = if strategy == Strategy::WeightedRoundRobin {
            let dynamic =
                ready.len() > MAX_WEIGHTED_MEMBERS || view.weighted.iter().any(|p| p.dynamic);
            let index = view
                .weighted
                .iter()
                .position(|p| p.matches(&ready, &slots, dynamic))
                .unwrap_or_else(|| {
                    if view.weighted.len() >= MAX_ROTATION_KEYS {
                        view.weighted.clear();
                    }
                    view.weighted
                        .push(WeightedPool::new(&ready, &slots, dynamic));
                    view.weighted.len() - 1
                });
            let weighted = &mut view.weighted[index];
            let chosen = weighted.pick(&ready, &slots, bound_index);
            pool = Some(weighted);
            chosen
        } else {
            bound_index.unwrap_or_else(|| {
                if strategy == Strategy::FillFirst {
                    0
                } else {
                    state.mixed_cursor % ready.len()
                }
            })
        };
        let (request_index, credential) = &candidates[chosen];
        let chosen_id = (strategy == Strategy::WeightedRoundRobin || bound_index.is_some())
            .then_some(credential.id.as_ref());
        let selected = self.select_with_session(
            &requests[*request_index],
            session,
            now,
            SelectionOptions {
                chosen: chosen_id,
                expected_generation: Some(generation),
                strategy: Some(strategy),
                mixed: true,
                ..Default::default()
            },
        )?;
        let Selected::Lease(lease) = selected else {
            unreachable!()
        };
        if let Some(pool) = pool {
            pool.commit(bound_index.is_some());
        } else if bound_index.is_none() && strategy == Strategy::RoundRobin {
            state.mixed_cursor = chosen + 1;
        }
        Ok(lease)
    }

    pub(crate) fn recovery_for_next_round(
        &self,
        requests: &[SelectionRequest],
        session: &SessionInfo,
        error: &AttemptOutcome,
        retry: &RetryState,
        now: Instant,
    ) -> Option<Duration> {
        let snapshot = self.snapshot.read().unwrap();
        let config = self.config.read().unwrap();
        let weighted = config.strategy == Strategy::WeightedRoundRobin;
        let mut bound = None;
        if config.affinity.enabled && !session.count_tokens {
            for request in requests {
                if config.affinity.policy_for(canonical_model(&request.model))
                    != RebindPolicy::Never
                    || !scope_allows_provider(&request.scope, &request.provider)
                {
                    continue;
                }
                if error.error_code.as_deref() == Some("session_auth_unavailable") {
                    return None;
                }
                let Some(provider) = snapshot.providers.get(&request.provider) else {
                    continue;
                };
                let binding = self.peek_request_binding(request, session, provider, &config, now);
                if let Some(binding) = binding {
                    if bound.as_ref().is_some_and(|id| *id != binding)
                        || requests
                            .iter()
                            .any(|request| request.pinned.as_ref().is_some_and(|id| *id != binding))
                        || crate::core::home_session_alias::should_rebind_result(
                            error,
                            RebindPolicy::Quota,
                        )
                    {
                        return None;
                    }
                    bound = Some(binding);
                }
            }
        }
        let mut closest = None;
        for request in requests {
            if !scope_allows_provider(&request.scope, &request.provider) {
                continue;
            }
            let Some(provider) = snapshot.providers.get(&request.provider) else {
                continue;
            };
            let model = canonical_model(&request.model);
            for slot in &provider.slots {
                let c = &slot.credential;
                if !scope_allows_credential(&request.scope, &c.id)
                    || request.excluded.contains(&c.id)
                    || request.pinned.as_ref().is_some_and(|id| *id != c.id)
                    || bound.as_ref().is_some_and(|id| *id != c.id)
                    || c.disabled
                    || c.status.as_ref() == "disabled"
                    || (weighted && c.weight == 0)
                    || !supports_model(c, model)
                    || !retry.eligible_next_round(c)
                    || (c.capacity != 0 && slot.in_flight.load(Ordering::Acquire) >= c.capacity)
                {
                    continue;
                }
                let runtime = slot.state.read();
                if runtime.terminal || (c.unavailable && runtime.models.is_empty()) {
                    continue;
                }
                let Some(mut delay) = self
                    .with_state_model(c, &request.model, |key| runtime.retry_round_delay(key, now))
                else {
                    continue;
                };
                let cooling_disabled = c
                    .metadata
                    .get("disable_cooling")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(config.disable_cooling);
                if retry.attempted(&c.id)
                    && !cooling_disabled
                    && error.status == Some(429)
                    && !self.with_state_model(c, &request.model, |key| {
                        runtime.transient_zero_wait(key, now)
                    })
                {
                    delay = delay.max(cooldown::MIN_QUOTA_COOLDOWN_FLOOR);
                }
                closest = Some(closest.map_or(delay, |old: Duration| old.min(delay)));
            }
        }
        closest
    }

    fn peek_request_binding(
        &self,
        request: &SelectionRequest,
        session: &SessionInfo,
        provider: &ProviderState,
        config: &SchedulerConfig,
        now: Instant,
    ) -> Option<CredentialId> {
        if !session.explicit && !session.caller_scope.is_empty() {
            let (fingerprints, minimum, tails, environment) =
                lcp::PrefixMatcher::prepare(&session.turns);
            if minimum > 0 && minimum <= fingerprints.len() {
                let namespace = lcp_namespace(request, session, &config.affinity);
                if let Some(matched) = provider.matcher.lock().unwrap().peek(
                    &namespace,
                    &fingerprints,
                    minimum,
                    &tails,
                    &environment,
                    now,
                ) && !matched.is_fork
                    && scope_allows_credential(&request.scope, &matched.credential_id)
                {
                    return Some(matched.credential_id);
                }
            }
        }
        let cache_identity = session.cache_identity();
        let session_id = cache_identity.as_ref().or(request.session_id.as_ref());
        session_binding(
            request,
            Some(session),
            session_id.map(AsRef::as_ref),
            &provider.sessions.lock().unwrap(),
            &config.affinity,
            now,
        )
    }

    fn select_with_session(
        &self,
        request: &SelectionRequest,
        session: &mut SessionInfo,
        now: Instant,
        options: SelectionOptions<'_>,
    ) -> Result<Selected, SelectionError> {
        if session.explicit
            || session.count_tokens
            || !self.config.read().unwrap().affinity.enabled
            || session.caller_scope.is_empty()
        {
            return self.select_resolved(request, Some(session), now, options);
        }
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let options = SelectionOptions {
            expected_generation: options
                .expected_generation
                .or_else(|| options.observe.then_some(snapshot.generation)),
            ..options
        };
        let provider = snapshot
            .providers
            .get(request.provider.as_ref())
            .ok_or(SelectionError::NotFound)?;
        let config = self.config.read().unwrap();
        let namespace = lcp_namespace(request, session, &config.affinity);
        drop(config);
        let (fingerprints, minimum, tails, environment) =
            lcp::PrefixMatcher::prepare(&session.turns);
        if minimum == 0 || minimum > fingerprints.len() {
            return self.select_resolved(request, Some(session), now, options);
        }
        session.session_id = None;
        session.preferred_credential = None;
        let mut matcher = provider.matcher.lock().unwrap();
        if !options.observe {
            matcher.set_ttl(self.config.read().unwrap().affinity.ttl);
        }
        let observed = matcher.generation;
        let matched = if options.observe {
            matcher
                .find(
                    &namespace,
                    &fingerprints,
                    minimum,
                    &tails,
                    &environment,
                    now,
                )
                .map(|(_, matched)| matched)
        } else {
            matcher.lookup(
                &namespace,
                &fingerprints,
                minimum,
                &tails,
                &environment,
                now,
            )
        };
        if let Some(matched) = matched {
            session.session_id = Some(matched.session_id);
            session.parent_session_id = matched.parent_session_id;
            session.is_fork = matched.is_fork;
            session.is_compaction = matched.is_compaction;
            session.preferred_credential = Some(matched.credential_id);
        }
        let selected = self.select_resolved(request, Some(session), now, options)?;
        let Selected::Lease(mut lease) = selected else {
            return Ok(selected);
        };
        if let Some(matched) = matcher.bind(
            namespace.clone(),
            fingerprints.clone(),
            minimum,
            tails,
            environment,
            Arc::clone(&lease.credential.id),
            session.session_id.clone(),
            observed,
            now,
        ) {
            session.session_id = Some(matched.session_id);
            session.parent_session_id = matched.parent_session_id;
            session.is_fork = matched.is_fork;
            session.is_compaction = matched.is_compaction;
            session.client_type = Arc::from("lcp");
            lease.lcp_binding = Some((namespace, fingerprints, matched.generation));
        }
        Ok(Selected::Lease(lease))
    }
    fn select_resolved(
        &self,
        request: &SelectionRequest,
        session: Option<&SessionInfo>,
        now: Instant,
        options: SelectionOptions<'_>,
    ) -> Result<Selected, SelectionError> {
        let snapshot = self.snapshot.read().unwrap();
        if options
            .expected_generation
            .is_some_and(|generation| generation != snapshot.generation)
        {
            return Err(SelectionError::StaleUpdate);
        }
        if !scope_allows_provider(&request.scope, &request.provider) {
            return Err(SelectionError::NotFound);
        }
        let provider = snapshot
            .providers
            .get(request.provider.as_ref())
            .ok_or(SelectionError::NotFound)?;
        let model = canonical_model(&request.model);
        let cached = {
            let buckets = provider.models.read().unwrap();
            buckets
                .get(model)
                .or_else(|| {
                    buckets
                        .iter()
                        .find(|(key, _)| key.eq_ignore_ascii_case(model))
                        .map(|(_, bucket)| bucket)
                })
                .cloned()
        };
        let bucket = if let Some(bucket) = cached {
            bucket
        } else {
            if !provider
                .slots
                .iter()
                .any(|slot| supports_model(&slot.credential, model))
            {
                return Err(SelectionError::NotFound);
            }
            let mut buckets = provider.models.write().unwrap();
            Arc::clone(buckets.entry(Arc::from(model)).or_insert_with(|| {
                Arc::new(Bucket {
                    slots: provider
                        .slots
                        .iter()
                        .filter(|s| supports_model(&s.credential, model))
                        .cloned()
                        .collect(),
                    state: Arc::new(Mutex::new(BucketState::default())),
                })
            }))
        };
        let config = self.config.read().unwrap();
        let strategy = options.strategy.unwrap_or(config.strategy);
        let mut state = bucket.state.lock().unwrap();
        state.ready.clear();
        let mut earliest: Option<Instant> = None;
        let mut total = 0;
        let mut cooling = 0;
        let mut highest_priority = i64::MIN;
        let mut lowest_priority = i64::MAX;
        for (index, slot) in bucket.slots.iter().enumerate() {
            let c = &slot.credential;
            if !scope_allows_credential(&request.scope, &c.id)
                || request.excluded.contains(&c.id)
                || c.disabled
                || c.status.as_ref() == "disabled"
                || (config.strategy == Strategy::WeightedRoundRobin && c.weight == 0)
            {
                continue;
            }
            total += 1;
            // A completion can install a cooldown just before its lease frees capacity.
            if c.capacity != 0 || c.unavailable || slot.state.may_block() {
                let runtime = slot.state.read();
                if runtime.terminal {
                    continue;
                }
                if options.antigravity_credits
                    && !self.with_state_model(c, &request.model, |key| {
                        runtime.antigravity_credits_eligible(key, now)
                    })
                {
                    continue;
                }
                if !options.antigravity_credits {
                    if let Some((deadline, quota)) =
                        self.with_state_model(c, &request.model, |key| {
                            runtime.blocked_until(key, now)
                        })
                    {
                        earliest = Some(earliest.map_or(deadline, |old| old.min(deadline)));
                        if quota {
                            cooling += 1;
                        }
                        continue;
                    }
                }
                if c.unavailable && runtime.models.is_empty() {
                    continue;
                }
                if c.capacity != 0 && slot.in_flight.load(Ordering::Acquire) >= c.capacity {
                    continue;
                }
            }
            highest_priority = highest_priority.max(c.priority);
            lowest_priority = lowest_priority.min(c.priority);
            state.ready.push(index);
        }
        if state.ready.is_empty() {
            return Err(if request.pinned.is_some() {
                SelectionError::PinnedUnavailable
            } else if total > 0 && cooling == total {
                SelectionError::Cooldown {
                    retry_after: earliest.unwrap().saturating_duration_since(now),
                }
            } else if total == 0 {
                SelectionError::NotFound
            } else {
                SelectionError::Unavailable
            });
        }
        let mut sessions = (config.affinity.enabled && !session.is_some_and(|s| s.count_tokens))
            .then(|| provider.sessions.lock().unwrap());
        let cache_identity = session.and_then(SessionInfo::cache_identity);
        let session_id = cache_identity.as_ref().or(request.session_id.as_ref());
        let binding = sessions.as_ref().and_then(|sessions| {
            session_binding(
                request,
                session,
                session_id.map(AsRef::as_ref),
                sessions,
                &config.affinity,
                now,
            )
        });
        if session.is_some_and(|s| s.keepalive && !s.count_tokens)
            && binding.is_none()
            && request.pinned.is_none()
        {
            return Err(SelectionError::UnboundKeepalive);
        }
        let bound = request.pinned.as_ref().or(binding.as_ref());
        let bound_index = bound.and_then(|id| {
            state
                .ready
                .iter()
                .copied()
                .find(|index| bucket.slots[*index].credential.id == *id)
        });
        if request.pinned.is_some() && bound_index.is_none() && !(options.observe && options.mixed)
        {
            return Err(SelectionError::PinnedUnavailable);
        }
        if let Some(binding) = &binding
            && bound_index.is_none()
        {
            let policy = config.affinity.policy_for(model);
            if policy == RebindPolicy::Never {
                return Err(SelectionError::SessionUnavailable);
            }
            if policy == RebindPolicy::Quota
                && let Some(slot) = bucket.slots.iter().find(|s| s.credential.id == *binding)
            {
                if !slot.credential.disabled
                    && !self.with_state_model(&slot.credential, &request.model, |key| {
                        slot.state.read().blocked_by_quota_or_auth(key, now)
                    })
                {
                    return Err(SelectionError::SessionRetry);
                }
            }
        }
        let prefer_ws = !options.mixed
            && request
                .transport
                .as_deref()
                .is_some_and(|transport| transport == "ws" || transport == "websocket")
            && matches!(request.provider.as_ref(), "codex" | "xai");
        let websocket = prefer_ws
            && bound_index.map_or_else(
                || {
                    state
                        .ready
                        .iter()
                        .any(|index| bucket.slots[*index].websocket)
                },
                |index| bucket.slots[index].websocket,
            );
        if prefer_ws {
            state
                .ready
                .retain(|index| bucket.slots[*index].websocket == websocket);
        }
        if options.observe {
            let candidates = state
                .ready
                .iter()
                .copied()
                .filter(|index| options.mixed || bound_index.is_none_or(|bound| bound == *index))
                .map(|index| Arc::clone(&bucket.slots[index].credential))
                .collect();
            return Ok(Selected::Candidates(
                snapshot.generation,
                candidates,
                bound_index.map(|index| Arc::clone(&bucket.slots[index].credential.id)),
            ));
        }
        let chosen_index = options
            .chosen
            .map(|id| {
                state
                    .ready
                    .iter()
                    .copied()
                    .find(|index| bucket.slots[*index].credential.id.as_ref() == id)
                    .filter(|index| bound_index.is_none_or(|bound| bound == *index))
                    .ok_or(SelectionError::Unavailable)
            })
            .transpose()?;
        let bound_index = chosen_index.or(bound_index);
        let priority = bound_index
            .map(|index| bucket.slots[index].credential.priority)
            .unwrap_or_else(|| {
                state
                    .ready
                    .iter()
                    .map(|index| bucket.slots[*index].credential.priority)
                    .max()
                    .unwrap()
            });
        if lowest_priority != highest_priority {
            state
                .ready
                .retain(|index| bucket.slots[*index].credential.priority == priority);
        }
        let key = ViewKey {
            priority,
            websocket,
        };
        if !state.views.contains_key(&key) && state.views.len() >= MAX_ROTATION_KEYS {
            state.views.clear();
        }
        let BucketState { views, ready, .. } = &mut *state;
        let view = views.entry(key).or_default();
        let mut attempted = 0;
        loop {
            if ready.is_empty() {
                return Err(SelectionError::Unavailable);
            }
            let mut weighted_pool = None;
            let selected = if options.mixed
                && let Some(index) = bound_index
            {
                index
            } else if strategy == Strategy::WeightedRoundRobin {
                let dynamic =
                    ready.len() > MAX_WEIGHTED_MEMBERS || view.weighted.iter().any(|p| p.dynamic);
                let pool_index = view
                    .weighted
                    .iter()
                    .position(|p| p.matches(ready, &bucket.slots, dynamic));
                let pool_index = pool_index.unwrap_or_else(|| {
                    if view.weighted.len() >= MAX_ROTATION_KEYS {
                        view.weighted.clear();
                    }
                    view.weighted
                        .push(WeightedPool::new(ready, &bucket.slots, dynamic));
                    view.weighted.len() - 1
                });
                let pool = &mut view.weighted[pool_index];
                let selected = pool.pick(ready, &bucket.slots, bound_index);
                weighted_pool = Some(pool);
                selected
            } else if let Some(index) = bound_index {
                index
            } else if strategy == Strategy::FillFirst {
                ready[0]
            } else {
                let next = view.last_picked.as_ref().map_or(0, |last| {
                    ready.partition_point(|index| bucket.slots[*index].credential.id <= *last)
                });
                ready.get(next).copied().unwrap_or(ready[0])
            };
            let slot = &bucket.slots[selected];
            let claimed = if slot.credential.capacity == 0 {
                slot.in_flight.fetch_add(1, Ordering::AcqRel);
                true
            } else {
                slot.in_flight
                    .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                        (n < slot.credential.capacity).then_some(n + 1)
                    })
                    .is_ok()
            };
            if claimed {
                if let Some(pool) = weighted_pool {
                    pool.commit(bound_index.is_some());
                } else if bound_index.is_none() {
                    view.last_picked = Some(Arc::clone(&slot.credential.id));
                }
                if let (Some(session_id), Some(sessions)) = (session_id, &mut sessions) {
                    sessions.bind(
                        Arc::clone(session_id),
                        model,
                        Arc::clone(&slot.credential.id),
                        now,
                        &config.affinity,
                    );
                    if let Some(info) = session {
                        for alias in &info.aliases {
                            let key: Arc<str> = if info.caller_scope.is_empty() {
                                Arc::clone(alias)
                            } else {
                                Arc::from(format!("{}\0{alias}", info.caller_scope))
                            };
                            if sessions.lookup(&key, model, now).is_none() {
                                sessions.bind(
                                    key,
                                    model,
                                    Arc::clone(&slot.credential.id),
                                    now,
                                    &config.affinity,
                                );
                            }
                        }
                    }
                }
                let c = &slot.credential;
                let affinity_keys = if config.affinity.enabled
                    && !session.is_some_and(|info| info.count_tokens)
                {
                    if let Some(info) = session {
                        let mut keys = Vec::with_capacity(info.aliases.len() + 2);
                        if let Some(identity) =
                            info.cache_identity().or_else(|| request.session_id.clone())
                        {
                            keys.push(identity);
                        }
                        for alias in &info.aliases {
                            keys.push(if info.caller_scope.is_empty() {
                                Arc::clone(alias)
                            } else {
                                Arc::from(format!("{}\0{alias}", info.caller_scope))
                            });
                        }
                        if let Some(fallback) = &info.fallback_session_id {
                            if fallback.as_ref() != info.session_id.as_deref().unwrap_or_default()
                                && !info.is_subagent
                                && !info.is_fork
                            {
                                keys.push(if info.caller_scope.is_empty() {
                                    Arc::clone(fallback)
                                } else {
                                    Arc::from(format!("{}\0{fallback}", info.caller_scope))
                                });
                            }
                        }
                        keys
                    } else {
                        request.session_id.iter().cloned().collect()
                    }
                } else {
                    Vec::new()
                };
                return Ok(Selected::Lease(CredentialLease {
                    credential: Arc::clone(c),
                    epoch: c.registration_epoch,
                    version: c.credential_version,
                    sequence: self.sequence.fetch_add(1, Ordering::AcqRel) + 1,
                    model: Arc::clone(&request.model),
                    state_model: self.with_state_model(c, &request.model, |key| {
                        if key == request.model.as_ref() {
                            Arc::clone(&request.model)
                        } else {
                            Arc::from(key)
                        }
                    }),
                    acquired_at: now,
                    affinity_keys,
                    lcp_binding: None,
                    in_flight: Arc::clone(&slot.in_flight),
                }));
            }
            if bound_index.is_some() {
                return Err(SelectionError::Unavailable);
            }
            ready.retain(|index| *index != selected);
            attempted += 1;
            if attempted >= bucket.slots.len() {
                return Err(SelectionError::Unavailable);
            }
        }
    }
    pub fn complete(&self, lease: CredentialLease, outcome: AttemptOutcome) {
        self.complete_at(lease, outcome, Instant::now());
    }
    pub fn complete_at(&self, lease: CredentialLease, outcome: AttemptOutcome, now: Instant) {
        self.complete_inner(lease, outcome, now, chrono::Utc::now());
    }
    fn complete_inner(
        &self,
        lease: CredentialLease,
        outcome: AttemptOutcome,
        now: Instant,
        wall: chrono::DateTime<chrono::Utc>,
    ) {
        let snapshot = self.snapshot.read().unwrap();
        let Some(slot) = snapshot.credentials.get(lease.credential.id.as_ref()) else {
            return;
        };
        if slot.credential.registration_epoch != lease.epoch
            || slot.credential.credential_version != lease.version
        {
            return;
        }
        if outcome.error_code.as_deref() == Some("request_canceled")
            && outcome.retry_after.is_none()
        {
            return;
        }
        slot.observations.lock().unwrap().record(
            &lease.state_model,
            &slot.credential.provider,
            &outcome,
            wall,
        );
        if slot.credential.disabled || slot.credential.status.as_ref() == "disabled" {
            return;
        }
        let config = self.config.read().unwrap();
        let watermark = self.sequence.load(Ordering::Acquire);
        slot.state.update(Some(&lease.state_model), |state| {
            state.apply(&lease, &outcome, &config, watermark, now);
            self.project_slot(slot, state, now);
        });
        if !outcome.success && !outcome.request_scoped && !outcome.stream_truncated {
            let policy = config.affinity.policy_for(canonical_model(&lease.model));
            if policy == RebindPolicy::Any
                || (policy == RebindPolicy::Quota
                    && matches!(outcome.status, Some(401 | 402 | 403 | 404 | 429)))
            {
                if let Some(provider) = snapshot.providers.get(slot.credential.provider.as_ref()) {
                    let mut sessions = provider.sessions.lock().unwrap();
                    for key in &lease.affinity_keys {
                        sessions.remove_if(key, canonical_model(&lease.model), &slot.credential.id);
                    }
                }
                if let Some((namespace, fingerprints, generation)) = &lease.lcp_binding
                    && let Some(provider) =
                        snapshot.providers.get(slot.credential.provider.as_ref())
                {
                    provider.matcher.lock().unwrap().remove_attempt(
                        namespace,
                        fingerprints,
                        &slot.credential.id,
                        *generation,
                    );
                }
            }
        }
        // lease Drop is the sole capacity release, including stale and ignored results.
    }
    pub fn cooldowns(&self, now: Instant) -> Vec<CooldownRecord> {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let mut records = Vec::new();
        for slot in snapshot.credentials.values() {
            slot.state
                .read()
                .export(&slot.credential, now, &mut records);
        }
        records
    }
    pub fn restore_cooldowns(&self, records: &[CooldownRecord], now: Instant) {
        let snapshot = self.snapshot.read().unwrap();
        for record in records {
            if let Some(slot) = snapshot.credentials.get(record.credential_id.as_ref()) {
                slot.state.update(None, |state| {
                    state.restore(record, now);
                    self.project_slot(slot, state, now);
                });
            }
        }
    }
    /// Source CooldownStateRecord JSON, not the legacy duration-based debug projection.
    pub fn cooldown_state(
        &self,
        now: Instant,
        wall_now: chrono::DateTime<chrono::Utc>,
    ) -> Vec<serde_json::Value> {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let config = self.config.read().unwrap().clone();
        let mut records = Vec::new();
        for slot in snapshot.credentials.values() {
            let credential = &slot.credential;
            if credential.disabled || credential.status.as_ref() == "disabled" {
                continue;
            }
            let disabled = credential
                .metadata
                .get("disable_cooling")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(config.disable_cooling);
            slot.state
                .read()
                .export_source(credential, disabled, now, wall_now, &mut records);
        }
        records.sort_by(|a, b| {
            ["provider", "auth_id", "model"]
                .map(|key| a.get(key).and_then(serde_json::Value::as_str).unwrap_or(""))
                .cmp(
                    &["provider", "auth_id", "model"]
                        .map(|key| b.get(key).and_then(serde_json::Value::as_str).unwrap_or("")),
                )
        });
        records
    }
    /// Decode the entire load before changing live state; callers do backend I/O outside this method.
    pub fn restore_cooldown_state(
        &self,
        records: &[serde_json::Value],
        now: Instant,
        wall_now: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), serde_json::Error> {
        let decoded = records
            .iter()
            .map(|record| {
                source_state::validate_times(record)?;
                serde_json::from_value::<source_state::SourceRecord>(record.clone())
            })
            .collect::<Result<Vec<_>, _>>()?;
        let snapshot = self.snapshot.read().unwrap();
        let config = self.config.read().unwrap().clone();
        let watermark = self.sequence.load(Ordering::Acquire);
        for record in &decoded {
            let Some(slot) = snapshot.credentials.get(record.auth_id.trim()) else {
                continue;
            };
            let credential = &slot.credential;
            if credential.disabled
                || credential.status.as_ref() == "disabled"
                || (!record.provider.is_empty() && record.provider != credential.provider.as_ref())
            {
                continue;
            }
            let disabled = credential
                .metadata
                .get("disable_cooling")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(config.disable_cooling);
            slot.state.update(None, |state| {
                state.restore_source(record, disabled, watermark, now, wall_now)?;
                self.project_slot(slot, state, now);
                Ok::<_, serde_json::Error>(())
            })?;
        }
        for slot in snapshot.credentials.values() {
            slot.state.update(None, |state| {
                state.rescope_devin_quota(&slot.credential, config.devin_model_level_cooling, now);
                self.project_slot(slot, state, now);
            });
        }
        Ok(())
    }
    pub fn reset_cooldown(&self, id: &str, model: Option<&str>) -> bool {
        let snapshot = self.snapshot.read().unwrap();
        let Some(slot) = snapshot.credentials.get(id) else {
            return false;
        };
        let reset = |model: Option<Arc<str>>| {
            slot.state.update(None, |state| {
                state.reset(model.as_deref(), chrono::Utc::now());
                self.project_slot(slot, state, Instant::now());
            })
        };
        if let Some(model) = model {
            self.with_state_model(&slot.credential, model, |key| reset(Some(Arc::from(key))));
        } else {
            reset(None);
        }
        true
    }
    pub(crate) fn affinity_rebind_policy(&self, model: &str) -> RebindPolicy {
        let config = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner());
        if config.affinity.enabled {
            config.affinity.policy_for(&canonical_model(model.trim()))
        } else {
            RebindPolicy::Any
        }
    }
    pub fn lookup_affinity(
        &self,
        provider: &str,
        model: &str,
        session: &str,
        scope: &ScopeSnapshot,
        now: Instant,
    ) -> AffinityLookup {
        self.lookup_affinity_for_caller(provider, model, session, "", scope, now)
    }
    pub fn lookup_affinity_for_caller(
        &self,
        provider: &str,
        model: &str,
        session: &str,
        caller_scope: &str,
        scope: &ScopeSnapshot,
        now: Instant,
    ) -> AffinityLookup {
        let mut result = AffinityLookup {
            credential: None,
            status: "unbound",
        };
        if !self.config.read().unwrap().affinity.enabled {
            result.status = "unsupported";
            return result;
        }
        let (provider, model, session) = (
            provider.trim(),
            canonical_model(model.trim()),
            session.trim(),
        );
        if provider.is_empty() || model.is_empty() || session.is_empty() {
            return result;
        }
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        const PREFIXES: &[&str] = &[
            "lcp:v1:",
            "lcp:",
            "codex:",
            "claude:",
            "header:",
            "session:",
            "affinity:",
            "slot:",
            "task:",
            "conv:",
            "thread:",
            "clientreq:",
            "geminicache:",
            "pck:",
            "user:",
            "execution:",
            "agy:",
            "derived:",
        ];
        let known = PREFIXES.iter().any(|prefix| session.starts_with(prefix));
        let mut candidate = String::with_capacity(session.len() + 16);
        let mut ambiguous = false;
        let mut observe = |id: &str| {
            let Some(slot) = snapshot.credentials.get(id) else {
                return;
            };
            let credential = &slot.credential;
            if (provider != "mixed" && credential.provider.as_ref() != provider)
                || !scope_allows_provider(scope, &credential.provider)
                || !scope_allows_credential(scope, &credential.id)
            {
                return;
            }
            if let Some(found) = &result.credential {
                ambiguous |= found.id != credential.id;
            } else {
                result.credential = Some(Arc::clone(credential));
            }
        };
        // Never nest sessions -> matcher: selection holds matcher before its session cache.
        let candidates: Vec<_> = std::iter::once("")
            .chain(PREFIXES.iter().copied().filter(|_| !known))
            .map(|prefix| {
                candidate.clear();
                candidate.push_str(prefix);
                candidate.push_str(session);
                (candidate.clone(), bound_session_identity(&candidate))
            })
            .collect();
        let mut latest_found = false;
        if matches!(provider, "antigravity" | "mixed")
            && let Some(state) = snapshot.providers.get("antigravity")
        {
            let sessions = state.sessions.lock().unwrap();
            for (_, bounded) in &candidates {
                let key = if caller_scope.is_empty() {
                    Arc::clone(bounded)
                } else {
                    Arc::from(format!("{caller_scope}\0{bounded}"))
                };
                if let Some(binding) = sessions.latest(&key, now) {
                    latest_found = true;
                    observe(&binding);
                }
            }
        }
        if !latest_found {
            for (id, state) in &snapshot.providers {
                // Provider aliases apply to LCP namespaces, not explicit-cache keys.
                let lcp_provider = |value: &str| match value {
                    "google" | "gemini" => "gemini",
                    "codex" | "openai" => "openai",
                    "claude" | "anthropic" => "claude",
                    _ => "",
                };
                let aliases_match = !lcp_provider(provider).is_empty()
                    && lcp_provider(provider) == lcp_provider(id);
                if provider != "mixed" && id.as_ref() != provider && !aliases_match {
                    continue;
                }
                for (raw, bounded) in &candidates {
                    let key = if caller_scope.is_empty() {
                        Arc::clone(bounded)
                    } else {
                        Arc::from(format!("{caller_scope}\0{bounded}"))
                    };
                    if provider == "mixed" || id.as_ref() == provider {
                        let binding = state.sessions.lock().unwrap().lookup(&key, model, now);
                        if let Some(binding) = binding {
                            observe(&binding);
                        }
                    }
                    let matcher = state.matcher.lock().unwrap();
                    for binding in matcher.session_bindings(model, caller_scope, raw, now) {
                        observe(binding);
                    }
                }
            }
        }
        if ambiguous {
            result.credential = None;
            result.status = "ambiguous";
        } else if result.credential.is_some() {
            result.status = "bound";
        }
        result
    }
    pub fn invalidate_session(&self, provider: &str, session: &str) {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        if let Some(provider) = snapshot.providers.get(provider) {
            provider.matcher.lock().unwrap().invalidate(session);
            provider.sessions.lock().unwrap().remove(session);
        }
    }
    pub fn alias_session(
        &self,
        provider: &str,
        parent: &str,
        child: Arc<str>,
        model: &str,
        now: Instant,
    ) -> bool {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let Some(provider) = snapshot.providers.get(provider) else {
            return false;
        };
        let mut sessions = provider.sessions.lock().unwrap();
        let Some(credential) = sessions.lookup(parent, canonical_model(model), now) else {
            return false;
        };
        sessions.bind(
            child,
            canonical_model(model),
            credential,
            now,
            &self.config.read().unwrap().affinity,
        );
        true
    }
    pub fn models(&self, scope: &ScopeSnapshot, now: Instant) -> Vec<Arc<str>> {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let mut models = std::collections::BTreeSet::new();
        for slot in snapshot.credentials.values() {
            let c = &slot.credential;
            if c.disabled
                || c.status.as_ref() == "disabled"
                || !scope_allows_provider(scope, &c.provider)
                || !scope_allows_credential(scope, &c.id)
            {
                continue;
            }
            let runtime = slot.state.read();
            if runtime.terminal {
                continue;
            }
            for model in c.models.iter() {
                if self
                    .with_state_model(c, model, |key| runtime.blocked_until(key, now))
                    .is_none()
                {
                    models.insert(Arc::clone(model));
                }
            }
        }
        models.into_iter().collect()
    }
}

fn rebuild(
    credentials: BTreeMap<CredentialId, Arc<Slot>>,
    old: &RuntimeSnapshot,
) -> RuntimeSnapshot {
    let mut grouped: HashMap<ProviderId, Vec<Arc<Slot>>> = HashMap::new();
    for slot in credentials.values() {
        grouped
            .entry(Arc::clone(&slot.credential.provider))
            .or_default()
            .push(Arc::clone(slot));
    }
    let providers = grouped
        .into_iter()
        .map(|(id, slots)| {
            let mut models = HashMap::new();
            if let Some(previous) = old.providers.get(id.as_ref()) {
                for (model, bucket) in previous.models.read().unwrap().iter() {
                    models.insert(
                        Arc::clone(model),
                        Arc::new(Bucket {
                            slots: slots
                                .iter()
                                .filter(|s| supports_model(&s.credential, model))
                                .cloned()
                                .collect(),
                            state: Arc::clone(&bucket.state),
                        }),
                    );
                }
            }
            let sessions = old
                .providers
                .get(id.as_ref())
                .map(|p| Arc::clone(&p.sessions))
                .unwrap_or_default();
            let matcher = old
                .providers
                .get(id.as_ref())
                .map(|p| Arc::clone(&p.matcher))
                .unwrap_or_default();
            (
                id,
                Arc::new(ProviderState {
                    slots,
                    models: RwLock::new(models),
                    sessions,
                    matcher,
                }),
            )
        })
        .collect();
    RuntimeSnapshot {
        credentials,
        providers,
        generation: old.generation + 1,
    }
}
fn normalize(value: &mut CredentialSnapshot) -> Result<(), SelectionError> {
    if value.id.trim().is_empty() || value.provider.trim().is_empty() {
        return Err(SelectionError::InvalidIdentity);
    }
    value.adopted_at.get_or_insert_with(chrono::Utc::now);
    if let Some(priority) = value.attributes.get("priority") {
        value.priority = priority.trim().parse().unwrap_or(0);
    }
    let attribute = value
        .attributes
        .get("weight")
        .filter(|s| !s.trim().is_empty());
    let metadata = value.metadata.get("weight");
    for raw in attribute
        .into_iter()
        .map(|s| s.trim().to_owned())
        .chain(metadata.into_iter().map(|v| {
            v.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string())
        }))
    {
        let parsed: i64 = raw
            .trim()
            .parse()
            .map_err(|_| SelectionError::InvalidWeight)?;
        if parsed > i64::from(MAX_WEIGHT) {
            return Err(SelectionError::InvalidWeight);
        }
    }
    value.weight = if let Some(raw) = attribute {
        raw.trim().parse::<i64>().unwrap().max(0) as u32
    } else if let Some(raw) = metadata {
        raw.as_i64()
            .or_else(|| raw.as_str().and_then(|s| s.trim().parse().ok()))
            .ok_or(SelectionError::InvalidWeight)?
            .max(0) as u32
    } else if value.weight == 0 {
        1
    } else {
        value.weight
    };
    if value.weight > MAX_WEIGHT {
        return Err(SelectionError::InvalidWeight);
    }
    value.ensure_index();
    Ok(())
}
fn supports_model(c: &CredentialSnapshot, model: &str) -> bool {
    model.is_empty()
        || c.models
            .iter()
            .any(|m| canonical_model(m).eq_ignore_ascii_case(model))
}
pub fn canonical_model(model: &str) -> &str {
    let model = model.trim();
    if model.ends_with(')')
        && let Some(index) = model.rfind('(')
    {
        let base = model[..index].trim();
        if !base.is_empty() {
            return base;
        }
    }
    model
}
fn lcp_namespace(
    request: &SelectionRequest,
    session: &SessionInfo,
    config: &AffinityConfig,
) -> Arc<str> {
    let model = if request.provider.as_ref() == "antigravity" && config.never_models.is_empty() {
        "*"
    } else {
        canonical_model(&request.model)
    };
    Arc::from(format!(
        "lcp:v1::{}::{model}::{}",
        request.provider, session.caller_scope
    ))
}

fn session_binding(
    request: &SelectionRequest,
    session: Option<&SessionInfo>,
    session_id: Option<&str>,
    sessions: &affinity::SessionCache,
    config: &AffinityConfig,
    now: Instant,
) -> Option<CredentialId> {
    let model = canonical_model(&request.model);
    let mut binding = session_id.and_then(|id| sessions.lookup(id, model, now));
    if binding.is_none()
        && let Some(info) = session
    {
        let aliases = info
            .aliases
            .iter()
            .chain(
                info.parent_session_id
                    .iter()
                    .filter(|_| !info.is_subagent || config.subagent_affinity),
            )
            .chain(info.fallback_session_id.iter());
        for alias in aliases {
            let key: Arc<str> = if info.caller_scope.is_empty() {
                Arc::clone(alias)
            } else {
                Arc::from(format!("{}\0{alias}", info.caller_scope))
            };
            binding = sessions.lookup(&key, model, now);
            if binding.is_some() {
                break;
            }
        }
        if binding.is_none() {
            binding = info.preferred_credential.clone();
        }
    }
    binding.filter(|id| scope_allows_credential(&request.scope, id))
}

fn scope_allows_provider(scope: &ScopeSnapshot, id: &ProviderId) -> bool {
    scope.providers.as_ref().is_none_or(|set| set.contains(id))
}
fn scope_allows_credential(scope: &ScopeSnapshot, id: &CredentialId) -> bool {
    scope
        .credentials
        .as_ref()
        .is_none_or(|set| set.contains(id))
}

#[cfg(test)]
mod antigravity_credit_tests {
    use super::*;

    #[test]
    fn credit_pass_bypasses_only_positive_model_quota_and_preserves_capacity_and_force_blocks() {
        let scheduler = Scheduler::default();
        scheduler
            .register(Arc::new(CredentialSnapshot {
                id: "auth".into(),
                provider: "antigravity".into(),
                capacity: 1,
                models: Arc::from([Arc::from("claude-opus")]),
                ..Default::default()
            }))
            .unwrap();
        let request = SelectionRequest {
            provider: "antigravity".into(),
            model: "claude-opus".into(),
            pinned: Some("auth".into()),
            ..Default::default()
        };
        let now = Instant::now();
        let lease = scheduler.acquire(&request, now).unwrap();
        assert!(
            scheduler
                .acquire_antigravity_credits(&request, now)
                .is_err()
        );
        scheduler.complete_at(lease, crate::core::AttemptOutcome {
            status: Some(429), retry_after: Some(Duration::from_secs(600)),
            error_message: Some(r#"{"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXHAUSTED"}]}}"#.into()),
            ..Default::default()
        }, now);
        assert!(scheduler.acquire(&request, now).is_err());
        let lease = scheduler
            .acquire_antigravity_credits(&request, now)
            .unwrap();
        scheduler.complete_at(
            lease,
            crate::core::AttemptOutcome {
                status: Some(429),
                retry_after: Some(Duration::from_secs(600)),
                error_code: Some("force_cooldown".into()),
                error_message: Some("quota exhausted".into()),
                ..Default::default()
            },
            now,
        );
        assert!(
            scheduler
                .acquire_antigravity_credits(&request, now)
                .is_err()
        );
    }
}

#[cfg(test)]
mod standalone_recovery_tests {
    use super::*;

    #[test]
    fn next_round_recovery_observes_all_cooldowns_without_claiming_capacity() {
        let scheduler = Scheduler::default();
        scheduler
            .register(Arc::new(CredentialSnapshot {
                id: "auth".into(),
                provider: "p".into(),
                models: Arc::from([Arc::from("m")]),
                capacity: 1,
                ..Default::default()
            }))
            .unwrap();
        let request = SelectionRequest {
            provider: "p".into(),
            model: "m".into(),
            ..Default::default()
        };
        let now = Instant::now();
        let mut retry = RetryState::new(RetryConfig {
            request_retry: 1,
            ..Default::default()
        });
        let session = SessionInfo::default();
        let error = AttemptOutcome::default();
        assert_eq!(
            scheduler.recovery_for_next_round(
                std::slice::from_ref(&request),
                &session,
                &error,
                &retry,
                now
            ),
            Some(Duration::ZERO)
        );
        let lease = scheduler.acquire(&request, now).unwrap();
        assert_eq!(
            scheduler.recovery_for_next_round(
                std::slice::from_ref(&request),
                &session,
                &error,
                &retry,
                now
            ),
            None
        );
        retry.record_attempt(&lease.credential);
        scheduler.complete_at(
            lease,
            AttemptOutcome {
                status: Some(500),
                ..Default::default()
            },
            now,
        );
        assert_eq!(
            scheduler.recovery_for_next_round(
                std::slice::from_ref(&request),
                &session,
                &error,
                &retry,
                now
            ),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            scheduler.recovery_for_next_round(
                std::slice::from_ref(&request),
                &session,
                &error,
                &retry,
                now + Duration::from_secs(60)
            ),
            Some(Duration::ZERO)
        );
        let mut excluded = request.clone();
        excluded.excluded.insert("auth".into());
        assert_eq!(
            scheduler.recovery_for_next_round(&[excluded], &session, &error, &retry, now),
            None
        );
        let mut wrong_pin = request.clone();
        wrong_pin.pinned = Some("other".into());
        assert_eq!(
            scheduler.recovery_for_next_round(&[wrong_pin], &session, &error, &retry, now),
            None
        );
        assert!(retry.next_round(&scheduler.credentials()));
        assert_eq!(
            scheduler.recovery_for_next_round(&[request], &session, &error, &retry, now),
            None
        );
    }
    #[test]
    fn never_recovery_peeks_explicit_alias_parent_and_lcp_bindings_without_renewing() {
        for source in [
            "explicit",
            "alias",
            "parent",
            "fallback",
            "lcp",
            "model-never",
        ] {
            let scheduler = Scheduler::new(SchedulerConfig {
                affinity: AffinityConfig {
                    enabled: true,
                    ttl: Duration::from_secs(90),
                    rebind: if source == "model-never" {
                        RebindPolicy::Any
                    } else {
                        RebindPolicy::Never
                    },
                    never_models: if source == "model-never" {
                        [Arc::from("m")].into()
                    } else {
                        HashSet::new()
                    },
                    ..Default::default()
                },
                ..Default::default()
            });
            for id in ["bound", "ready"] {
                scheduler
                    .register(Arc::new(CredentialSnapshot {
                        id: id.into(),
                        provider: "p".into(),
                        models: Arc::from([Arc::from("m")]),
                        capacity: 1,
                        ..Default::default()
                    }))
                    .unwrap();
            }
            let now = Instant::now();
            let mut request = SelectionRequest {
                provider: "p".into(),
                model: "m(high)".into(),
                pinned: Some("bound".into()),
                ..Default::default()
            };
            let mut session = SessionInfo {
                explicit: source != "lcp",
                session_id: Some("session".into()),
                caller_scope: "caller".into(),
                ..Default::default()
            };
            if source == "lcp" {
                session.session_id = None;
                session.turns = lcp::canonical_turns(
                    "openai",
                    &serde_json::json!({"messages":[{"role":"user","content":"hello"}]}),
                );
            }
            let lease = scheduler
                .acquire_with_session(&request, &mut session, now)
                .unwrap();
            let mut retry = RetryState::new(RetryConfig {
                request_retry: 1,
                ..Default::default()
            });
            retry.record_attempt(&lease.credential);
            let error = AttemptOutcome {
                status: Some(500),
                ..Default::default()
            };
            scheduler.complete_at(lease, error.clone(), now);
            request.pinned = None;
            match source {
                "alias" => {
                    session.aliases.push(session.session_id.take().unwrap());
                }
                "parent" => {
                    session.parent_session_id = session.session_id.take();
                }
                "fallback" => {
                    session.fallback_session_id = session.session_id.take();
                }
                _ => {}
            }
            let snapshot = scheduler.snapshot.read().unwrap();
            let provider = &snapshot.providers["p"];
            let generation = provider.matcher.lock().unwrap().generation;
            assert_eq!(
                scheduler.recovery_for_next_round(
                    std::slice::from_ref(&request),
                    &session,
                    &error,
                    &retry,
                    now + Duration::from_secs(30)
                ),
                Some(Duration::from_secs(30)),
                "{source}"
            );
            assert_eq!(
                provider.matcher.lock().unwrap().generation,
                generation,
                "{source}"
            );
            assert_eq!(
                provider.sessions.lock().unwrap().lookup(
                    "caller\0session",
                    "m",
                    now + Duration::from_secs(90)
                ),
                None,
                "{source}"
            );
            if source == "lcp" {
                let (fingerprints, minimum, tails, environment) =
                    lcp::PrefixMatcher::prepare(&session.turns);
                assert!(
                    provider
                        .matcher
                        .lock()
                        .unwrap()
                        .peek(
                            &lcp_namespace(
                                &request,
                                &session,
                                &scheduler.config.read().unwrap().affinity
                            ),
                            &fingerprints,
                            minimum,
                            &tails,
                            &environment,
                            now + Duration::from_secs(90)
                        )
                        .is_none()
                );
            }
            let mut bypass = session.clone();
            bypass.count_tokens = true;
            assert_eq!(
                scheduler.recovery_for_next_round(
                    std::slice::from_ref(&request),
                    &bypass,
                    &error,
                    &retry,
                    now
                ),
                Some(Duration::ZERO),
                "{source}"
            );
            request.scope.credentials = Some(Arc::new([Arc::from("ready")].into()));
            assert_eq!(
                scheduler.recovery_for_next_round(&[request], &session, &error, &retry, now),
                Some(Duration::ZERO),
                "{source}"
            );
        }
    }

    #[test]
    fn never_recovery_rejects_conflicting_ambiguous_and_rebind_worthy_bindings() {
        let scheduler = Scheduler::new(SchedulerConfig {
            affinity: AffinityConfig {
                enabled: true,
                rebind: RebindPolicy::Never,
                ..Default::default()
            },
            ..Default::default()
        });
        let now = Instant::now();
        let mut session = SessionInfo {
            explicit: true,
            session_id: Some("session".into()),
            ..Default::default()
        };
        let mut requests = Vec::new();
        for (id, provider) in [("a", "p"), ("b", "q")] {
            scheduler
                .register(Arc::new(CredentialSnapshot {
                    id: id.into(),
                    provider: provider.into(),
                    models: Arc::from([Arc::from("m")]),
                    ..Default::default()
                }))
                .unwrap();
            let request = SelectionRequest {
                provider: provider.into(),
                model: "m".into(),
                ..Default::default()
            };
            drop(
                scheduler
                    .acquire_with_session(&request, &mut session, now)
                    .unwrap(),
            );
            requests.push(request);
        }
        let retry = RetryState::new(RetryConfig {
            request_retry: 1,
            ..Default::default()
        });
        let transient = AttemptOutcome {
            status: Some(500),
            ..Default::default()
        };
        assert_eq!(
            scheduler.recovery_for_next_round(&requests, &session, &transient, &retry, now),
            None
        );
        let mut conflict = requests[0].clone();
        conflict.pinned = Some("b".into());
        assert_eq!(
            scheduler.recovery_for_next_round(&[conflict], &session, &transient, &retry, now),
            None
        );
        for error in [
            AttemptOutcome {
                status: Some(403),
                ..Default::default()
            },
            AttemptOutcome {
                status: Some(429),
                ..Default::default()
            },
            AttemptOutcome {
                error_code: Some("session_auth_unavailable".into()),
                ..Default::default()
            },
            AttemptOutcome {
                status: Some(400),
                error_message: Some("invalid_grant".into()),
                ..Default::default()
            },
        ] {
            assert_eq!(
                scheduler.recovery_for_next_round(&requests[..1], &session, &error, &retry, now),
                None
            );
        }
        assert_eq!(
            scheduler.recovery_for_next_round(&requests[..1], &session, &transient, &retry, now),
            Some(Duration::ZERO)
        );
        scheduler.configure(SchedulerConfig::default());
        assert_eq!(
            scheduler.recovery_for_next_round(&requests, &session, &transient, &retry, now),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn quota_floor_only_applies_to_attempted_ordinary_quota_with_cooling_enabled() {
        for mode in [
            "ordinary",
            "unattempted",
            "global-disabled",
            "auth-disabled",
            "transient",
            "transient-zero",
            "live-quota",
        ] {
            let scheduler = Scheduler::new(SchedulerConfig {
                disable_cooling: mode == "global-disabled",
                ..Default::default()
            });
            let mut credential = CredentialSnapshot {
                id: "auth".into(),
                provider: "p".into(),
                models: Arc::from([Arc::from("m")]),
                ..Default::default()
            };
            if mode == "auth-disabled" {
                credential
                    .metadata
                    .insert("disable_cooling".into(), serde_json::json!(true));
            }
            let credential = Arc::new(credential);
            scheduler.register(Arc::clone(&credential)).unwrap();
            let request = SelectionRequest {
                provider: "p".into(),
                model: "m".into(),
                ..Default::default()
            };
            let now = Instant::now();
            let transient = matches!(mode, "transient" | "transient-zero" | "live-quota");
            // A concurrent ordinary quota remains authoritative over a transient zero hint.
            let quota_lease =
                (mode == "live-quota").then(|| scheduler.acquire(&request, now).unwrap());
            let lease = scheduler.acquire(&request, now).unwrap();
            if let Some(quota_lease) = quota_lease {
                scheduler.complete_at(
                    quota_lease,
                    AttemptOutcome {
                        status: Some(429),
                        ..Default::default()
                    },
                    now,
                );
            }
            let outcome = AttemptOutcome {
                status: Some(429),
                transient_rate_limit: transient,
                retry_after: if transient {
                    Some(Duration::from_secs(if mode == "transient" { 2 } else { 0 }))
                } else {
                    None
                },
                ..Default::default()
            };
            scheduler.complete_at(lease, outcome.clone(), now);
            let mut retry = RetryState::new(RetryConfig {
                request_retry: 1,
                max_retry_interval: Duration::from_secs(5),
                ..Default::default()
            });
            if mode != "unattempted" {
                retry.record_attempt(&credential);
            }
            let delay = scheduler
                .recovery_for_next_round(&[request], &SessionInfo::default(), &outcome, &retry, now)
                .unwrap();
            let seconds = match mode {
                "ordinary" | "live-quota" => 10,
                "unattempted" => 1,
                "transient" => 2,
                _ => 0,
            };
            assert_eq!(delay, Duration::from_secs(seconds), "{mode}");
            assert_eq!(retry.cooldown_wait(delay).is_some(), seconds <= 5, "{mode}");
        }
    }

    #[test]
    fn credential_state_recovery_reads_prefixed_and_oauth_alias_cooldowns() {
        for (failed, recovered) in [("team/public", "native"), ("native", "team/public")] {
            let scheduler = Scheduler::default();
            scheduler
                .register(Arc::new(CredentialSnapshot {
                    id: "a".into(),
                    provider: "codex".into(),
                    prefix: "team".into(),
                    models: ["team/public", "native"].map(Arc::from).into(),
                    metadata: [(
                        "model_aliases".into(),
                        serde_json::json!([{"name":"native", "alias":"public"}]),
                    )]
                    .into(),
                    ..Default::default()
                }))
                .unwrap();
            let now = Instant::now();
            let mut request = SelectionRequest {
                provider: "codex".into(),
                model: failed.into(),
                ..Default::default()
            };
            let lease = scheduler.acquire(&request, now).unwrap();
            scheduler.complete_at(
                lease,
                AttemptOutcome {
                    status: Some(429),
                    retry_after: Some(Duration::from_secs(120)),
                    ..Default::default()
                },
                now,
            );
            request.model = recovered.into();
            let retry = RetryState::new(RetryConfig {
                request_retry: 1,
                ..Default::default()
            });
            assert_eq!(
                scheduler.recovery_for_next_round(
                    &[request],
                    &SessionInfo::default(),
                    &AttemptOutcome::default(),
                    &retry,
                    now
                ),
                Some(Duration::from_secs(120))
            );
            let credential = scheduler.credential("a").unwrap();
            let verification = scheduler
                .lease_for_management(&credential, recovered)
                .unwrap();
            assert_eq!(verification.model.as_ref(), recovered);
            assert_eq!(verification.state_model.as_ref(), "native");
            scheduler.complete_at(
                verification,
                AttemptOutcome {
                    success: true,
                    ..Default::default()
                },
                now,
            );
            assert!(scheduler.cooldowns(now).is_empty());
        }
    }
}
