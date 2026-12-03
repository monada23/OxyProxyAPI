// Scheduling behavior derived from CLIProxyAPI (MIT), revision in core::UPSTREAM_REVISION.
mod affinity;
mod cooldown;
mod identity;
pub mod lcp;
mod retry;
mod session;
mod weighted;

pub use affinity::{AffinityConfig, RebindPolicy};
pub use cooldown::{CooldownReason, CooldownRecord, next_quota_cooldown};
pub use identity::derive_session_id;
pub use retry::{RetryConfig, RetryState};
pub use session::{
    SessionInfo, SessionInput, bound_session_identity, caller_scope, normalize_explicit_id,
    resolve_session, verified_antigravity_alias,
};
use weighted::WeightedPool;

use crate::core::{
    AttemptOutcome, CredentialId, CredentialLease, CredentialSnapshot, ProviderId, Scope,
    ScopeSnapshot, SelectionRequest,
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
    state: Arc<Mutex<cooldown::CredentialState>>,
    refresh: Arc<tokio::sync::Mutex<()>>,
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
}
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct ViewKey {
    provider_group: Option<i64>,
    credential_group: Option<i64>,
    revision: u64,
    priority: i64,
    websocket: bool,
}
#[derive(Default)]
struct View {
    last_picked: Option<CredentialId>,
    weighted: Vec<WeightedPool>,
}

pub struct Scheduler {
    snapshot: RwLock<Arc<RuntimeSnapshot>>,
    config: RwLock<SchedulerConfig>,
    sequence: AtomicU64,
    epoch: AtomicU64,
}
#[derive(Clone, Debug)]
pub struct SchedulerConfig {
    pub strategy: Strategy,
    pub affinity: AffinityConfig,
    pub retry: RetryConfig,
    pub disable_cooling: bool,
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
        Self {
            snapshot: RwLock::new(Arc::new(RuntimeSnapshot::default())),
            config: RwLock::new(config),
            sequence: AtomicU64::new(0),
            epoch: AtomicU64::new(0),
        }
    }
    pub fn configure(&self, config: SchedulerConfig) {
        *self.config.write().unwrap() = config;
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
    pub fn register(
        &self,
        credential: Arc<CredentialSnapshot>,
    ) -> Result<Arc<CredentialSnapshot>, SelectionError> {
        self.register_expected(credential, None)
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
            state: previous.map_or_else(
                || Arc::new(Mutex::new(Default::default())),
                |s| Arc::clone(&s.state),
            ),
            refresh: previous.map_or_else(
                || Arc::new(tokio::sync::Mutex::new(())),
                |s| Arc::clone(&s.refresh),
            ),
            websocket: websocket_enabled(&value),
        });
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
            slots.insert(
                Arc::clone(&value.id),
                Arc::new(Slot {
                    websocket: websocket_enabled(&value),
                    credential: value,
                    in_flight: old.map_or_else(
                        || Arc::new(AtomicUsize::new(0)),
                        |s| Arc::clone(&s.in_flight),
                    ),
                    state: old.map_or_else(
                        || Arc::new(Mutex::new(Default::default())),
                        |s| Arc::clone(&s.state),
                    ),
                    refresh: old.map_or_else(
                        || Arc::new(tokio::sync::Mutex::new(())),
                        |s| Arc::clone(&s.refresh),
                    ),
                }),
            );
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
        refreshed.generation = expected.generation + 1;
        self.register_expected(Arc::new(refreshed), Some(expected))
    }
    pub fn acquire(
        &self,
        request: &SelectionRequest,
        now: Instant,
    ) -> Result<CredentialLease, SelectionError> {
        self.acquire_resolved(request, None, now)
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
        if session.explicit
            || session.count_tokens
            || !self.config.read().unwrap().affinity.enabled
            || session.caller_scope.is_empty()
        {
            return self.acquire_resolved(request, Some(session), now);
        }
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let provider = snapshot
            .providers
            .get(request.provider.as_ref())
            .ok_or(SelectionError::NotFound)?;
        let config = self.config.read().unwrap();
        let model = if request.provider.as_ref() == "antigravity"
            && config.affinity.never_models.is_empty()
        {
            "*"
        } else {
            canonical_model(&request.model)
        };
        let namespace: Arc<str> = Arc::from(format!(
            "lcp:v1::{}::{model}::{}",
            request.provider, session.caller_scope
        ));
        drop(config);
        let (fingerprints, minimum, tails, environment) =
            lcp::PrefixMatcher::prepare(&session.turns);
        if minimum == 0 || minimum > fingerprints.len() {
            return self.acquire_resolved(request, Some(session), now);
        }
        session.session_id = None;
        session.preferred_credential = None;
        let mut matcher = provider.matcher.lock().unwrap();
        matcher.set_ttl(self.config.read().unwrap().affinity.ttl);
        let observed = matcher.generation;
        if let Some(matched) = matcher.lookup(
            &namespace,
            &fingerprints,
            minimum,
            &tails,
            &environment,
            now,
        ) {
            session.session_id = Some(matched.session_id);
            session.parent_session_id = matched.parent_session_id;
            session.is_fork = matched.is_fork;
            session.is_compaction = matched.is_compaction;
            session.preferred_credential = Some(matched.credential_id);
        }
        let lease = self.acquire_resolved(request, Some(session), now)?;
        if let Some(matched) = matcher.bind(
            namespace,
            fingerprints,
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
        }
        Ok(lease)
    }
    fn acquire_resolved(
        &self,
        request: &SelectionRequest,
        session: Option<&SessionInfo>,
        now: Instant,
    ) -> Result<CredentialLease, SelectionError> {
        let snapshot = self.snapshot.read().unwrap();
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
        let mut state = bucket.state.lock().unwrap();
        state.ready.clear();
        let mut earliest: Option<Instant> = None;
        let mut total = 0;
        let mut cooling = 0;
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
            let runtime = slot.state.lock().unwrap();
            if runtime.terminal {
                continue;
            }
            if let Some((deadline, quota)) = runtime.blocked_until(model, now) {
                earliest = Some(earliest.map_or(deadline, |old| old.min(deadline)));
                if quota {
                    cooling += 1;
                }
                continue;
            }
            if c.unavailable && runtime.models.is_empty() {
                continue;
            }
            if c.capacity > 0 && slot.in_flight.load(Ordering::Acquire) >= c.capacity {
                continue;
            }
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
        let mut binding = session_id.and_then(|id| {
            sessions
                .as_mut()
                .and_then(|sessions| sessions.lookup(id, &request.scope.scope, model, now))
        });
        if binding.is_none()
            && let (Some(info), Some(sessions)) = (session, &mut sessions)
        {
            let aliases = info
                .aliases
                .iter()
                .chain(
                    info.parent_session_id
                        .iter()
                        .filter(|_| !info.is_subagent || config.affinity.subagent_affinity),
                )
                .chain(info.fallback_session_id.iter());
            for alias in aliases {
                let key: Arc<str> = if info.caller_scope.is_empty() {
                    Arc::clone(alias)
                } else {
                    Arc::from(format!("{}\0{alias}", info.caller_scope))
                };
                binding = sessions.lookup(&key, &request.scope.scope, model, now);
                if binding.is_some() {
                    break;
                }
            }
            if binding.is_none() {
                binding = info.preferred_credential.clone();
            }
        }
        let binding = binding.filter(|id| scope_allows_credential(&request.scope, id));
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
        if request.pinned.is_some() && bound_index.is_none() {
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
                    && !slot
                        .state
                        .lock()
                        .unwrap()
                        .blocked_by_quota_or_auth(model, now)
                {
                    return Err(SelectionError::SessionRetry);
                }
            }
        }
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
        state
            .ready
            .retain(|index| bucket.slots[*index].credential.priority == priority);
        let prefer_ws = request
            .transport
            .as_deref()
            .is_some_and(|s| s == "ws" || s == "websocket")
            && matches!(request.provider.as_ref(), "codex" | "xai");
        let websocket = if let Some(index) = bound_index {
            prefer_ws && bucket.slots[index].websocket
        } else {
            prefer_ws
                && state
                    .ready
                    .iter()
                    .any(|index| bucket.slots[*index].websocket)
        };
        if prefer_ws {
            state
                .ready
                .retain(|index| bucket.slots[*index].websocket == websocket);
        }
        let key = ViewKey {
            provider_group: request.scope.scope.provider_group_id,
            credential_group: request.scope.scope.credential_group_id,
            revision: request.scope.scope.revision,
            priority,
            websocket,
        };
        if !state.views.contains_key(&key) && state.views.len() >= MAX_ROTATION_KEYS {
            state.views.clear();
        }
        let BucketState { views, ready } = &mut *state;
        let view = views.entry(key).or_default();
        let mut attempted = 0;
        loop {
            if ready.is_empty() {
                return Err(SelectionError::Unavailable);
            }
            let selected = if config.strategy == Strategy::WeightedRoundRobin {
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
                view.weighted[pool_index].pick(ready, &bucket.slots, bound_index)
            } else if let Some(index) = bound_index {
                index
            } else if config.strategy == Strategy::FillFirst {
                ready[0]
            } else {
                ready
                    .iter()
                    .copied()
                    .find(|index| {
                        view.last_picked
                            .as_ref()
                            .is_none_or(|last| bucket.slots[*index].credential.id > *last)
                    })
                    .unwrap_or(ready[0])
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
                if config.strategy == Strategy::WeightedRoundRobin {
                    for pool in &mut view.weighted {
                        if pool.reserved {
                            pool.finish(true);
                        }
                    }
                } else if bound_index.is_none() {
                    view.last_picked = Some(Arc::clone(&slot.credential.id));
                }
                if let (Some(session_id), Some(sessions)) = (session_id, &mut sessions) {
                    sessions.bind(
                        Arc::clone(session_id),
                        &request.scope.scope,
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
                            if sessions
                                .lookup(&key, &request.scope.scope, model, now)
                                .is_none()
                            {
                                sessions.bind(
                                    key,
                                    &request.scope.scope,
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
                return Ok(CredentialLease {
                    credential: Arc::clone(c),
                    epoch: c.registration_epoch,
                    version: c.credential_version,
                    sequence: self.sequence.fetch_add(1, Ordering::AcqRel) + 1,
                    model: Arc::clone(&request.model),
                    acquired_at: now,
                    in_flight: Arc::clone(&slot.in_flight),
                });
            }
            for pool in &mut view.weighted {
                if pool.reserved {
                    pool.finish(false);
                }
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
        let snapshot = self.snapshot.read().unwrap();
        let Some(slot) = snapshot.credentials.get(lease.credential.id.as_ref()) else {
            return;
        };
        if slot.credential.registration_epoch != lease.epoch
            || slot.credential.credential_version != lease.version
        {
            return;
        }
        if slot.credential.disabled || slot.credential.status.as_ref() == "disabled" {
            return;
        }
        let config = self.config.read().unwrap();
        slot.state
            .lock()
            .unwrap()
            .apply(&lease, &outcome, &config, now);
        if !outcome.success && !outcome.request_scoped && !outcome.stream_truncated {
            let policy = config.affinity.policy_for(canonical_model(&lease.model));
            if policy == RebindPolicy::Any
                || (policy == RebindPolicy::Quota
                    && matches!(outcome.status, Some(401 | 402 | 403 | 404 | 429)))
            {
                if let Some(provider) = snapshot.providers.get(slot.credential.provider.as_ref()) {
                    provider
                        .sessions
                        .lock()
                        .unwrap()
                        .remove_credential(&slot.credential.id);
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
                .lock()
                .unwrap()
                .export(&slot.credential, now, &mut records);
        }
        records
    }
    pub fn restore_cooldowns(&self, records: &[CooldownRecord], now: Instant) {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        for record in records {
            if let Some(slot) = snapshot.credentials.get(record.credential_id.as_ref()) {
                slot.state.lock().unwrap().restore(record, now);
            }
        }
    }
    pub fn reset_cooldown(&self, id: &str, model: Option<&str>) -> bool {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let Some(slot) = snapshot.credentials.get(id) else {
            return false;
        };
        let mut state = slot.state.lock().unwrap();
        if let Some(model) = model {
            state.models.remove(canonical_model(model));
        } else {
            *state = Default::default();
        }
        true
    }
    pub fn invalidate_session(&self, provider: &str, session: &str, scope: &Scope) {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        if let Some(provider) = snapshot.providers.get(provider) {
            provider.matcher.lock().unwrap().invalidate(session);
            provider.sessions.lock().unwrap().remove(session, scope);
        }
    }
    pub fn alias_session(
        &self,
        provider: &str,
        parent: &str,
        child: Arc<str>,
        scope: &Scope,
        model: &str,
        now: Instant,
    ) -> bool {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let Some(provider) = snapshot.providers.get(provider) else {
            return false;
        };
        let mut sessions = provider.sessions.lock().unwrap();
        let Some(credential) = sessions.lookup(parent, scope, canonical_model(model), now) else {
            return false;
        };
        sessions.bind(
            child,
            scope,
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
            let runtime = slot.state.lock().unwrap();
            if runtime.terminal {
                continue;
            }
            for model in c.models.iter() {
                if runtime.blocked_until(canonical_model(model), now).is_none() {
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
    Ok(())
}
fn websocket_enabled(c: &CredentialSnapshot) -> bool {
    c.attributes
        .get("websockets")
        .and_then(|s| match s.trim() {
            "true" | "1" | "TRUE" | "True" => Some(true),
            "false" | "0" | "FALSE" | "False" => Some(false),
            _ => None,
        })
        .or_else(|| {
            c.metadata.get("websockets").and_then(|v| {
                v.as_bool()
                    .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
            })
        })
        .unwrap_or(false)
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
fn scope_allows_provider(scope: &ScopeSnapshot, id: &ProviderId) -> bool {
    scope.providers.as_ref().is_none_or(|set| set.contains(id))
}
fn scope_allows_credential(scope: &ScopeSnapshot, id: &CredentialId) -> bool {
    scope
        .credentials
        .as_ref()
        .is_none_or(|set| set.contains(id))
}
