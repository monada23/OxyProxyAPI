// Scheduling behavior derived from CLIProxyAPI (MIT), revision in core::UPSTREAM_REVISION.
mod affinity;
mod continuity;
mod cooldown;
mod identity;
pub mod lcp;
mod management;
mod observations;
mod retry;
mod session;
mod source_state;
mod weighted;

pub use affinity::{AffinityConfig, RebindPolicy};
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
}

enum Selected {
    Lease(CredentialLease),
    Candidates(u64, Vec<Arc<CredentialSnapshot>>),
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
        let disable_cooling = config.disable_cooling;
        *self.config.write().unwrap() = config;
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        for slot in snapshot.credentials.values() {
            if slot
                .credential
                .metadata
                .get("disable_cooling")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(disable_cooling)
            {
                slot.state
                    .update(None, cooldown::CredentialState::disable_ordinary);
            }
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
            state: previous.map(|s| Arc::clone(&s.state)).unwrap_or_default(),
            refresh: previous.map_or_else(
                || Arc::new(tokio::sync::Mutex::new(())),
                |s| Arc::clone(&s.refresh),
            ),
            observations: previous.map_or_else(
                || Arc::new(Mutex::new(Default::default())),
                |s| Arc::clone(&s.observations),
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
                    state: old.map(|s| Arc::clone(&s.state)).unwrap_or_default(),
                    refresh: old.map_or_else(
                        || Arc::new(tokio::sync::Mutex::new(())),
                        |s| Arc::clone(&s.refresh),
                    ),
                    observations: old.map_or_else(
                        || Arc::new(Mutex::new(Default::default())),
                        |s| Arc::clone(&s.observations),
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
        match self.select_resolved(request, None, now, SelectionOptions::default())? {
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
            Selected::Candidates(generation, candidates) => Ok((generation, candidates)),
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
            },
        )? {
            Selected::Lease(lease) => Ok(lease),
            Selected::Candidates(..) => unreachable!(),
        }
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
        let Selected::Lease(lease) = selected else {
            return Ok(selected);
        };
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
        let mut binding = session_id.and_then(|id| {
            sessions
                .as_mut()
                .and_then(|sessions| sessions.lookup(id, model, now))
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
                binding = sessions.lookup(&key, model, now);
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
                    && !slot.state.read().blocked_by_quota_or_auth(model, now)
                {
                    return Err(SelectionError::SessionRetry);
                }
            }
        }
        let prefer_ws = request
            .transport
            .as_deref()
            .is_some_and(|transport| transport == "ws" || transport == "websocket")
            && matches!(request.provider.as_ref(), "codex" | "xai");
        if options.observe {
            let candidates = state
                .ready
                .iter()
                .copied()
                .filter(|index| bound_index.is_none_or(|bound| bound == *index))
                .filter(|index| {
                    !prefer_ws
                        || bound_index.is_some()
                        || bucket.slots[*index].websocket
                        || !state.ready.iter().any(|other| {
                            bucket.slots[*other].websocket
                                && bucket.slots[*other].credential.priority
                                    == bucket.slots[*index].credential.priority
                        })
                })
                .map(|index| Arc::clone(&bucket.slots[index].credential))
                .collect();
            return Ok(Selected::Candidates(snapshot.generation, candidates));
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
            .unwrap_or(highest_priority);
        if lowest_priority != highest_priority {
            state
                .ready
                .retain(|index| bucket.slots[*index].credential.priority == priority);
        }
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
            let mut weighted_pool = None;
            let selected = if strategy == Strategy::WeightedRoundRobin {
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
                return Ok(Selected::Lease(CredentialLease {
                    credential: Arc::clone(c),
                    epoch: c.registration_epoch,
                    version: c.credential_version,
                    sequence: self.sequence.fetch_add(1, Ordering::AcqRel) + 1,
                    model: Arc::clone(&request.model),
                    acquired_at: now,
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
        if outcome.error_code.as_deref() == Some("request_canceled") {
            return;
        }
        slot.observations.lock().unwrap().record(
            &lease.model,
            &slot.credential.provider,
            &outcome,
            wall,
        );
        if slot.credential.disabled || slot.credential.status.as_ref() == "disabled" {
            return;
        }
        let config = self.config.read().unwrap();
        let watermark = self.sequence.load(Ordering::Acquire);
        slot.state
            .update(Some(canonical_model(&lease.model)), |state| {
                state.apply(&lease, &outcome, &config, watermark, now)
            });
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
                .read()
                .export(&slot.credential, now, &mut records);
        }
        records
    }
    pub fn restore_cooldowns(&self, records: &[CooldownRecord], now: Instant) {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        for record in records {
            if let Some(slot) = snapshot.credentials.get(record.credential_id.as_ref()) {
                slot.state
                    .update(Some(&record.model), |state| state.restore(record, now));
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
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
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
            slot.state
                .update(Some(canonical_model(&record.model)), |state| {
                    state.restore_source(record, disabled, watermark, now, wall_now)
                })?;
        }
        Ok(())
    }
    pub fn reset_cooldown(&self, id: &str, model: Option<&str>) -> bool {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let Some(slot) = snapshot.credentials.get(id) else {
            return false;
        };
        let model = model.map(canonical_model);
        slot.state
            .update(model, |state| state.reset(model, chrono::Utc::now()));
        true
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
    value.ensure_index();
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
