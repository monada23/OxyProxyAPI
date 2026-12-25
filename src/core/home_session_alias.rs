use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use sha2::{Digest, Sha256};

use crate::scheduler::SessionInfo;

const CLEANUP_OPERATIONS: u64 = 256;
const SOFT_LIMIT: usize = 4096;
const MAX_ALIASES: usize = 8;
const LCP_ROUTE_SCOPE: &str = "\0home-lcp-route";

#[derive(Clone, Debug)]
pub(crate) struct HomeSessionBinding {
    pub(crate) caller_scope: Arc<str>,
    pub(crate) canonical: Arc<str>,
    pub(crate) aliases: Vec<Arc<str>>,
    candidates: Vec<String>,
    keepalive: bool,
    pub(crate) keepalive_auth: Option<Arc<str>>,
    pub(crate) cross_account: bool,
    pub(crate) ttl: Duration,
}

#[derive(Clone, Debug)]
pub(crate) struct HomeLcpRoute {
    pub(crate) provider: Arc<str>,
    pub(crate) auth_id: Arc<str>,
    pub(crate) grant: Arc<str>,
}

#[derive(Clone)]
struct Group {
    canonical: String,
    aliases: Vec<String>,
    expires_at: Instant,
    auth_id: String,
    provider: String,
    lcp_route: Option<HomeLcpRoute>,
    canonical_verified: bool,
    verified_aliases: Vec<String>,
    cross_account: bool,
    touched: u64,
}

#[derive(Default)]
struct State {
    ttl: Option<Duration>,
    operations: u64,
    groups: HashMap<String, Group>,
    aliases: HashMap<String, String>,
    order: BTreeMap<u64, String>,
    sequence: u64,
}

#[derive(Default)]
pub(crate) struct HomeSessionAliasCache {
    state: Mutex<State>,
}

impl HomeSessionAliasCache {
    pub(crate) fn clear(&self) {
        *self.state.lock().unwrap_or_else(|error| error.into_inner()) = State::default();
    }

    pub(crate) fn lcp_route(&self, caller: &str, session: &str) -> Option<HomeLcpRoute> {
        let canonical = lcp_route_key(caller, session)?;
        let key = group_key(LCP_ROUTE_SCOPE, &canonical);
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        state
            .groups
            .get(&key)
            .filter(|group| group.expires_at > Instant::now())
            .and_then(|group| group.lcp_route.clone())
    }

    pub(crate) fn claim_lcp_route(
        &self,
        caller: &str,
        session: &str,
        provider: &str,
        auth_id: &str,
        grant: &str,
        ttl: Duration,
    ) -> bool {
        if provider.is_empty() || auth_id.trim().is_empty() || auth_id.trim() == "home-pending" {
            return false;
        }
        let Some(canonical) = lcp_route_key(caller, session) else {
            return false;
        };
        let key = group_key(LCP_ROUTE_SCOPE, &canonical);
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        prepare(&mut state, ttl);
        expire_candidate(&mut state, LCP_ROUTE_SCOPE, &canonical);
        if let Some(group) = state.groups.get(&key)
            && group.lcp_route.as_ref().is_none_or(|route| {
                route.provider.as_ref() != provider
                    || route.auth_id.as_ref() != auth_id
                    || route.grant.as_ref() != grant
            })
        {
            return false;
        }
        let mut group = remove_group(&mut state, &key).unwrap_or_else(|| Group {
            aliases: vec![canonical.clone()],
            canonical,
            expires_at: Instant::now() + ttl,
            auth_id: String::new(),
            provider: String::new(),
            lcp_route: Some(HomeLcpRoute {
                provider: Arc::from(provider),
                auth_id: Arc::from(auth_id),
                grant: Arc::from(grant),
            }),
            canonical_verified: true,
            verified_aliases: Vec::new(),
            cross_account: false,
            touched: 0,
        });
        group.expires_at = Instant::now() + ttl;
        state.operations = state.operations.saturating_add(1);
        cleanup_if_needed(&mut state);
        set_group(&mut state, LCP_ROUTE_SCOPE, key, group);
        enforce_limit(&mut state);
        true
    }

    pub(crate) fn for_session(
        &self,
        caller_scope: &str,
        session: &SessionInfo,
        ttl: Duration,
    ) -> Option<HomeSessionBinding> {
        let caller_scope = caller_scope.trim();
        let primary = session.session_id.as_deref().and_then(normalize_id)?;
        if session.count_tokens {
            return None;
        }
        let mut candidates = Vec::with_capacity(2 + session.aliases.len());
        push_candidate(&mut candidates, primary);
        if let Some(fallback) = session
            .fallback_session_id
            .as_deref()
            .filter(|fallback| Some(*fallback) != session.parent_session_id.as_deref())
            .and_then(normalize_id)
        {
            push_candidate(&mut candidates, fallback);
        }
        for alias in &session.aliases {
            if Some(alias.as_ref()) != session.parent_session_id.as_deref()
                && let Some(alias) = normalize_id(alias)
            {
                push_candidate(&mut candidates, alias);
            }
        }
        if session.keepalive {
            let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
            let now = Instant::now();
            let mut resolved: Option<&Group> = None;
            for candidate in &candidates {
                if is_content_hash(candidate) {
                    continue;
                }
                let key = group_key(caller_scope, candidate);
                let group = state
                    .aliases
                    .get(&key)
                    .and_then(|mapped| state.groups.get(mapped))
                    .or_else(|| state.groups.get(&key));
                let Some(group) = group.filter(|group| {
                    group.expires_at > now
                        && !group.auth_id.is_empty()
                        && group.auth_id != "home-pending"
                        && (group.provider.is_empty() || group.provider == "antigravity")
                        && ((group.canonical_verified && group.canonical == *candidate)
                            || group.verified_aliases.contains(candidate))
                }) else {
                    continue;
                };
                if resolved.is_some_and(|previous| {
                    previous.canonical != group.canonical || previous.auth_id != group.auth_id
                }) {
                    return None;
                }
                resolved = Some(group);
            }
            let group = resolved?;
            return Some(HomeSessionBinding {
                caller_scope: Arc::from(caller_scope),
                canonical: Arc::from(group.canonical.as_str()),
                aliases: Vec::new(),
                candidates,
                keepalive: true,
                keepalive_auth: Some(Arc::from(group.auth_id.as_str())),
                cross_account: group.cross_account,
                ttl,
            });
        }
        let (canonical, cross_account) = self.canonicalize(caller_scope, &candidates, ttl)?;
        let mut aliases = Vec::new();
        if !session.aliases.is_empty() {
            for alias in session
                .aliases
                .iter()
                .map(AsRef::as_ref)
                .chain(std::iter::once(primary))
            {
                if alias != canonical
                    && Some(alias) != session.parent_session_id.as_deref()
                    && !is_content_hash(alias)
                    && !aliases
                        .iter()
                        .any(|current: &Arc<str>| current.as_ref() == alias)
                    && aliases.len() < MAX_ALIASES
                {
                    aliases.push(Arc::from(alias));
                }
            }
        }
        Some(HomeSessionBinding {
            caller_scope: Arc::from(caller_scope),
            canonical: Arc::from(canonical),
            aliases,
            candidates,
            keepalive: session.keepalive,
            keepalive_auth: None,
            cross_account,
            ttl,
        })
    }
    pub(crate) fn canonical_parent(
        &self,
        caller_scope: &str,
        parent: &str,
        ttl: Duration,
    ) -> Option<Arc<str>> {
        let caller_scope = caller_scope.trim();
        let parent = normalize_id(parent)?;
        self.canonicalize(caller_scope, &[parent.to_owned()], ttl)
            .map(|(canonical, _)| Arc::from(canonical))
    }

    pub(crate) fn record_result(
        &self,
        binding: &HomeSessionBinding,
        auth_id: &str,
        provider: &str,
        outcome: &super::AttemptOutcome,
        rebind: crate::scheduler::RebindPolicy,
    ) {
        if binding.keepalive || outcome.count_tokens {
            return;
        }
        if outcome.success {
            self.bind(binding, auth_id, provider, binding.ttl);
            return;
        }
        if !should_rebind_result(outcome, rebind) {
            return;
        }
        self.unbind(binding, auth_id, binding.ttl);
    }

    pub(crate) fn bind(
        &self,
        binding: &HomeSessionBinding,
        auth_id: &str,
        provider: &str,
        ttl: Duration,
    ) {
        let auth_id = auth_id.trim();
        let canonical = binding.canonical.trim();
        if auth_id.is_empty()
            || auth_id == "home-pending"
            || canonical.is_empty()
            || is_content_hash(canonical)
            || canonical.starts_with("lcp:")
        {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        prepare(&mut state, ttl);
        state.operations = state.operations.saturating_add(1);
        cleanup_if_needed(&mut state);
        let mut candidates = binding.candidates.clone();
        push_candidate(&mut candidates, canonical);
        let mut previous = HashSet::new();
        for candidate in &candidates {
            expire_candidate(&mut state, &binding.caller_scope, candidate);
            let key = group_key(&binding.caller_scope, candidate);
            if let Some(mapped) = state.aliases.get(&key) {
                previous.insert(mapped.clone());
            }
            if state.groups.contains_key(&key) {
                previous.insert(key);
            }
        }
        let mut aliases = candidates.clone();
        let mut verified_aliases = candidates.clone();
        let mut cross_account = binding.cross_account;
        for key in previous {
            let Some(mut group) = remove_group(&mut state, &key) else {
                continue;
            };
            if group.canonical != canonical && !candidates.contains(&group.canonical) {
                if candidates.iter().any(|candidate| {
                    (group.canonical_verified && candidate == &group.canonical)
                        || group.verified_aliases.contains(candidate)
                }) {
                    cross_account |= group.cross_account
                        || (!group.auth_id.is_empty() && group.auth_id != auth_id);
                }
                group.aliases.retain(|alias| !candidates.contains(alias));
                push_candidate(&mut group.aliases, &group.canonical);
                group.aliases = compact_aliases(group.aliases);
                group
                    .verified_aliases
                    .retain(|alias| !candidates.contains(alias));
                if group.verified_aliases.is_empty() && !group.canonical_verified {
                    group.auth_id.clear();
                    group.provider.clear();
                }
                set_group(&mut state, &binding.caller_scope, key, group);
            } else {
                cross_account |=
                    group.cross_account || (!group.auth_id.is_empty() && group.auth_id != auth_id);
                merge_aliases(&mut aliases, &group.aliases);
                merge_aliases(&mut verified_aliases, &group.verified_aliases);
            }
        }
        let provider = provider.trim().to_ascii_lowercase();
        let group = Group {
            canonical: canonical.to_owned(),
            aliases: compact_aliases(aliases),
            expires_at: Instant::now() + ttl,
            auth_id: auth_id.to_owned(),
            provider: match provider.as_str() {
                "kimi.com" => "kimi".into(),
                "kimi.ai" => "kimi-ai".into(),
                _ => provider,
            },
            lcp_route: None,
            canonical_verified: true,
            verified_aliases: compact_aliases(verified_aliases),
            cross_account,
            touched: 0,
        };
        set_group(
            &mut state,
            &binding.caller_scope,
            group_key(&binding.caller_scope, canonical),
            group,
        );
        enforce_limit(&mut state);
    }

    pub(crate) fn unbind(&self, binding: &HomeSessionBinding, auth_id: &str, ttl: Duration) {
        let auth_id = auth_id.trim();
        if auth_id.is_empty() || auth_id == "home-pending" {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        prepare(&mut state, ttl);
        let mut candidates = binding.candidates.clone();
        push_candidate(&mut candidates, &binding.canonical);
        for candidate in &candidates {
            expire_candidate(&mut state, &binding.caller_scope, candidate);
        }
        let mut keys = HashSet::new();
        for candidate in candidates {
            let key = group_key(&binding.caller_scope, &candidate);
            if let Some(mapped) = state.aliases.get(&key) {
                keys.insert(mapped.clone());
            } else if state.groups.contains_key(&key) {
                keys.insert(key);
            }
        }
        for key in keys {
            if state
                .groups
                .get(&key)
                .is_none_or(|group| group.auth_id != auth_id)
            {
                continue;
            }
            let Some(mut group) = remove_group(&mut state, &key) else {
                continue;
            };
            group.auth_id.clear();
            group.provider.clear();
            group.canonical_verified = false;
            group.verified_aliases.clear();
            set_group(&mut state, &binding.caller_scope, key, group);
        }
    }

    fn canonicalize(
        &self,
        caller_scope: &str,
        candidates: &[String],
        ttl: Duration,
    ) -> Option<(String, bool)> {
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        prepare(&mut state, ttl);
        state.operations = state.operations.saturating_add(1);
        cleanup_if_needed(&mut state);
        let primary = candidates.first()?;
        let mut canonical = primary.clone();
        let mut previous = HashSet::new();
        let mut merged = candidates.to_vec();
        let mut primary_found = false;
        let mut live_alias = false;
        for (index, candidate) in candidates.iter().enumerate() {
            expire_candidate(&mut state, caller_scope, candidate);
            if let Some(key) = state.aliases.get(&group_key(caller_scope, candidate)) {
                let group = &state.groups[key];
                live_alias = true;
                if !primary_found {
                    canonical.clone_from(&group.canonical);
                }
                primary_found |= index == 0;
                merge_aliases(&mut merged, &group.aliases);
                previous.insert(key.clone());
            }
        }
        let chosen_key = group_key(caller_scope, &canonical);
        if let Some(group) = state.groups.get(&chosen_key) {
            if !live_alias {
                return Some((canonical, group.cross_account));
            }
            merge_aliases(&mut merged, &group.aliases);
            previous.insert(chosen_key.clone());
        }
        for alias in &merged {
            expire_candidate(&mut state, caller_scope, alias);
            let key = group_key(caller_scope, alias);
            if state
                .groups
                .get(&key)
                .is_some_and(|group| !group.auth_id.is_empty())
            {
                previous.insert(key.clone());
            }
            if let Some(mapped) = state.aliases.get(&key)
                && !state.groups[mapped].auth_id.is_empty()
            {
                previous.insert(mapped.clone());
            }
        }
        let mut protected = HashSet::new();
        let mut owner = None;
        let mut cross_account = false;
        for key in previous {
            let Some(group) = state.groups.get(&key) else {
                continue;
            };
            if key != chosen_key && !group.auth_id.is_empty() {
                protected.insert(group.canonical.clone());
                protected.extend(group.aliases.iter().cloned());
                protected.extend(group.verified_aliases.iter().cloned());
                continue;
            }
            let Some(group) = remove_group(&mut state, &key) else {
                continue;
            };
            cross_account |= group.cross_account;
            if key == chosen_key && !group.auth_id.is_empty() {
                owner = Some(group);
            }
        }
        merged.retain(|alias| !protected.contains(alias));
        push_candidate(&mut merged, &canonical);
        let mut group = owner.unwrap_or_else(|| Group {
            canonical: canonical.clone(),
            aliases: Vec::new(),
            expires_at: Instant::now() + ttl,
            auth_id: String::new(),
            provider: String::new(),
            lcp_route: None,
            canonical_verified: false,
            verified_aliases: Vec::new(),
            cross_account: false,
            touched: 0,
        });
        group.aliases = compact_aliases(merged);
        group.expires_at = Instant::now() + ttl;
        group.cross_account = cross_account;
        set_group(&mut state, caller_scope, chosen_key, group);
        enforce_limit(&mut state);
        Some((canonical, cross_account))
    }
}

pub(crate) fn should_rebind_result(
    outcome: &super::AttemptOutcome,
    rebind: crate::scheduler::RebindPolicy,
) -> bool {
    let force_cooldown = outcome.error_code.as_deref() == Some("force_cooldown");
    if !force_cooldown
        && (outcome.request_scoped
            || outcome.stream_truncated
            || matches!(
                outcome.error_code.as_deref(),
                Some(
                    "request_canceled"
                        | "connection_lifecycle"
                        | "transient_transport"
                        | "alternate_token_unauthorized"
                        | "unclassified_unauthorized"
                        | "antigravity_terminal_oauth_grant"
                )
            ))
    {
        return false;
    }
    if rebind == crate::scheduler::RebindPolicy::Never {
        return false;
    }
    if rebind == crate::scheduler::RebindPolicy::Any {
        return true;
    }
    let status = outcome.status.unwrap_or(0);
    if matches!(status, 401 | 402 | 403 | 404 | 429) {
        return true;
    }
    let message = outcome
        .error_message
        .as_deref()
        .unwrap_or("")
        .to_ascii_lowercase();
    let code = outcome.error_code.as_deref().unwrap_or("");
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
        && (code.to_ascii_lowercase().contains("invalid_grant")
            || message.contains("invalid_grant"));
    let challenge = status < 500
        && (["challenge-platform", "cf-mitigated", "cloudflare challenge"]
            .iter()
            .any(|pattern| message.contains(pattern))
            || (message.contains("just a moment") && message.contains("cloudflare")));
    let raw_message = outcome.error_message.as_deref().unwrap_or("").trim();
    let credit_body = if raw_message
        .to_ascii_lowercase()
        .starts_with("responses stream terminated after ")
    {
        raw_message["responses stream terminated after ".len()..]
            .split_once(':')
            .map_or(raw_message, |(_, body)| body.trim())
    } else {
        raw_message
    };
    let credit_exhausted = status == 400
        && serde_json::from_str::<serde_json::Value>(credit_body)
            .ok()
            .is_some_and(|body| {
                [
                    "/error/message",
                    "/message",
                    "/response/error/message",
                    "/body/error/message",
                ]
                .iter()
                .any(|path| {
                    body.pointer(path)
                        .and_then(serde_json::Value::as_str)
                        .is_some_and(|message| {
                            message
                                .trim()
                                .to_ascii_lowercase()
                                .starts_with("your credit balance is too low")
                        })
                })
            });
    model_support
        || invalid_grant
        || challenge
        || credit_exhausted
        || model_not_found_identifier(code)
        || serde_json::from_str::<serde_json::Value>(raw_message)
            .ok()
            .is_some_and(|body| structured_model_not_found(&body))
}

fn prepare(state: &mut State, ttl: Duration) {
    if state.ttl != Some(ttl) {
        state.groups.clear();
        state.aliases.clear();
        state.order.clear();
        state.sequence = 0;
        state.operations = 0;
        state.ttl = Some(ttl);
    }
}

fn expire_candidate(state: &mut State, scope: &str, candidate: &str) {
    let candidate_key = group_key(scope, candidate);
    let now = Instant::now();
    if let Some(mapped) = state.aliases.get(&candidate_key)
        && state
            .groups
            .get(mapped)
            .is_some_and(|group| group.expires_at <= now)
    {
        let mapped = mapped.clone();
        remove_group(state, &mapped);
    }
    if state
        .groups
        .get(&candidate_key)
        .is_some_and(|group| group.expires_at <= now)
    {
        remove_group(state, &candidate_key);
    }
}

fn cleanup_if_needed(state: &mut State) {
    if state.operations == 0 || !state.operations.is_multiple_of(CLEANUP_OPERATIONS) {
        return;
    }
    let now = Instant::now();
    let expired: Vec<_> = state
        .groups
        .iter()
        .filter(|(_, group)| group.expires_at <= now)
        .map(|(key, _)| key.clone())
        .collect();
    for key in expired {
        remove_group(state, &key);
    }
}

fn enforce_limit(state: &mut State) {
    while state.aliases.len() > SOFT_LIMIT {
        let Some((_, key)) = state.order.first_key_value() else {
            break;
        };
        let key = key.clone();
        remove_group(state, &key);
    }
}

fn set_group(state: &mut State, scope: &str, key: String, mut group: Group) {
    remove_group(state, &key);
    state.sequence += 1;
    group.touched = state.sequence;
    for alias in &group.aliases {
        state.aliases.insert(group_key(scope, alias), key.clone());
    }
    state.order.insert(group.touched, key.clone());
    state.groups.insert(key, group);
}

fn remove_group(state: &mut State, key: &str) -> Option<Group> {
    let group = state.groups.remove(key)?;
    let prefix = &key[..key.len() - group.canonical.len()];
    for alias in &group.aliases {
        let alias_key = format!("{prefix}{alias}");
        if state
            .aliases
            .get(&alias_key)
            .is_some_and(|mapped| mapped == key)
        {
            state.aliases.remove(&alias_key);
        }
    }
    state.order.remove(&group.touched);
    Some(group)
}

fn group_key(scope: &str, alias: &str) -> String {
    format!("{scope}\0{alias}")
}

fn lcp_route_key(caller: &str, session: &str) -> Option<String> {
    let caller = caller.trim();
    let session = session.trim();
    if caller.is_empty() || session.is_empty() {
        return None;
    }
    let mut hash = Sha256::new();
    hash.update(caller.as_bytes());
    hash.update(b"\0");
    hash.update(session.as_bytes());
    Some(format!("ctx:v1:home-lcp-route:{:x}", hash.finalize()))
}

fn merge_aliases(target: &mut Vec<String>, aliases: &[String]) {
    for alias in aliases {
        push_candidate(target, alias);
    }
}

fn push_candidate(target: &mut Vec<String>, alias: &str) {
    let Some(alias) = normalize_id(alias) else {
        return;
    };
    if target.iter().any(|current| current == alias) {
        return;
    }
    target.push(alias.to_owned());
}

fn compact_aliases(mut aliases: Vec<String>) -> Vec<String> {
    let mut prompt = false;
    let mut stable = 0;
    aliases.retain(|alias| {
        if alias.starts_with("pck:") {
            let retain = !prompt;
            prompt = true;
            retain
        } else {
            stable += 1;
            stable <= 64
        }
    });
    aliases
}

fn normalize_id(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty() && value.len() <= 256 && !value.chars().any(char::is_control))
        .then_some(value)
}

fn is_content_hash(value: &str) -> bool {
    ["msg:", "derived:", "ctx:"]
        .iter()
        .any(|prefix| value.starts_with(prefix))
}

fn model_not_found_identifier(value: &str) -> bool {
    let lower = value.trim().to_ascii_lowercase();
    let candidate = if let Some((_, fragment)) = lower
        .rsplit_once('#')
        .filter(|(_, fragment)| !fragment.is_empty())
    {
        fragment
    } else {
        let path = lower.split('?').next().unwrap_or("").trim_end_matches('/');
        path.rsplit(['/', ':']).next().unwrap_or("")
    };
    matches!(
        candidate.replace(['-', ' '], "_").as_str(),
        "model_not_found"
            | "model_not_found_error"
            | "unknown_model"
            | "model_does_not_exist"
            | "model_not_exist"
    )
}

fn explicit_model_not_found_message(value: &str) -> bool {
    let lower = value.trim().to_ascii_lowercase();
    let message = lower.trim_matches([' ', '.', '!', ';', '\t', '\r', '\n']);
    if ["in request", "in body", "request body"]
        .iter()
        .any(|pattern| message.contains(pattern))
    {
        return false;
    }
    let normalized = message.replace('-', "_");
    if normalized.contains("model_not_found") || normalized.contains("unknown_model") {
        return true;
    }
    for prefix in ["no such model", "unknown model"] {
        if let Some(rest) = message.strip_prefix(prefix)
            && (rest.is_empty() || rest.starts_with([' ', ':']))
        {
            let rest = rest.trim();
            return rest.strip_prefix(':').unwrap_or(rest).trim().is_empty();
        }
    }
    for prefix in [
        "the requested model",
        "requested model",
        "the model",
        "model",
    ] {
        if let Some(rest) = message.strip_prefix(prefix)
            && (rest.is_empty() || rest.starts_with([' ', ':']))
        {
            let rest = rest.trim();
            let rest = rest.strip_prefix(':').unwrap_or(rest).trim();
            return matches!(
                rest,
                "not found"
                    | "was not found"
                    | "could not be found"
                    | "does not exist"
                    | "doesn't exist"
                    | "not exist"
                    | "is unknown"
                    | "does not exist or you do not have access to it"
            );
        }
    }
    false
}

pub(super) fn structured_model_not_found(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Object(fields) => fields.iter().any(|(key, value)| {
            let recognized =
                value
                    .as_str()
                    .is_some_and(|text| match key.trim().to_ascii_lowercase().as_str() {
                        "code" | "type" => model_not_found_identifier(text),
                        "error" | "message" | "detail" | "error_description" | "title" => {
                            explicit_model_not_found_message(text)
                        }
                        _ => false,
                    });
            recognized || structured_model_not_found(value)
        }),
        serde_json::Value::Array(items) => items.iter().any(|item| {
            item.as_str().is_some_and(explicit_model_not_found_message)
                || structured_model_not_found(item)
        }),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderMap;
    use std::{collections::BTreeMap, time::Duration};

    fn session(body: &str, caller: &str) -> SessionInfo {
        crate::scheduler::resolve_session(crate::scheduler::SessionInput {
            headers: &HeaderMap::new(),
            body: body.as_bytes(),
            metadata: &BTreeMap::from([(String::from("caller_scope"), caller.into())]),
            format: "openai",
            count_tokens: false,
        })
    }

    #[test]
    fn lcp_route_claim_is_isolated_exact_and_read_only_until_refreshed() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        assert!(cache.lcp_route("caller", "session").is_none());
        for (caller, session, provider, auth) in [
            ("", "session", "codex", "auth"),
            ("caller", " ", "codex", "auth"),
            ("caller", "session", "", "auth"),
            ("caller", "session", "codex", ""),
            ("caller", "session", "codex", "home-pending"),
        ] {
            assert!(!cache.claim_lcp_route(caller, session, provider, auth, "grant", ttl));
        }
        assert!(cache.claim_lcp_route("caller", "session", "codex", "auth", "grant", ttl));
        let canonical = lcp_route_key("caller", "session").unwrap();
        let key = group_key(LCP_ROUTE_SCOPE, &canonical);
        let before = {
            let state = cache.state.lock().unwrap();
            let group = &state.groups[&key];
            (group.expires_at, group.touched, state.operations)
        };
        let route = cache.lcp_route("caller", "session").unwrap();
        assert_eq!(route.provider.as_ref(), "codex");
        assert_eq!(route.auth_id.as_ref(), "auth");
        assert_eq!(route.grant.as_ref(), "grant");
        assert!(cache.lcp_route("other", "session").is_none());
        assert!(cache.lcp_route("caller", "other").is_none());
        assert!(cache.lcp_route("", "session").is_none());
        for (provider, auth, grant) in [
            ("copilot", "auth", "grant"),
            ("codex", "other", "grant"),
            ("codex", "auth", "other"),
        ] {
            assert!(!cache.claim_lcp_route("caller", "session", provider, auth, grant, ttl));
        }
        {
            let state = cache.state.lock().unwrap();
            let group = &state.groups[&key];
            assert_eq!((group.expires_at, group.touched, state.operations), before);
        }
        assert!(cache.claim_lcp_route("caller", "session", "codex", "auth", "grant", ttl));
        {
            let mut state = cache.state.lock().unwrap();
            let group = state.groups.get_mut(&key).unwrap();
            assert!(group.expires_at >= before.0);
            assert!(group.touched > before.1);
            group.expires_at = Instant::now() - Duration::from_secs(1);
        }
        assert!(cache.lcp_route("caller", "session").is_none());
        assert!(cache.claim_lcp_route("caller", "session", "copilot", "new", "", ttl));
        assert_eq!(
            cache
                .lcp_route("caller", "session")
                .unwrap()
                .auth_id
                .as_ref(),
            "new"
        );
        cache.canonicalize("caller", &["session:other".into()], Duration::from_secs(60));
        assert!(cache.lcp_route("caller", "session").is_none());
        assert!(cache.claim_lcp_route("caller", "session", "codex", "auth", "grant", ttl));
        cache.clear();
        assert!(cache.lcp_route("caller", "session").is_none());
    }

    #[test]
    fn lcp_routes_share_capacity_and_refresh_eviction_order() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        for index in 0..SOFT_LIMIT {
            assert!(cache.claim_lcp_route("caller", &index.to_string(), "codex", "auth", "", ttl));
        }
        assert!(cache.claim_lcp_route("caller", "0", "codex", "auth", "", ttl));
        cache.canonicalize("caller", &["session:new".into()], ttl);
        assert!(cache.lcp_route("caller", "0").is_some());
        assert!(cache.lcp_route("caller", "1").is_none());
        let state = cache.state.lock().unwrap();
        assert_eq!(state.aliases.len(), SOFT_LIMIT);
        assert_eq!(state.order.len(), state.groups.len());
    }

    #[test]
    fn canonicalizes_conversation_and_prompt_cache_sequences() {
        let cases = [
            (
                [
                    r#"{"conversation":{"id":"conversation-session"}}"#,
                    r#"{"conversation":{"id":"conversation-session"},"prompt_cache_key":"shared-cache-bucket"}"#,
                    r#"{"prompt_cache_key":"shared-cache-bucket"}"#,
                ],
                "conv:conversation-session",
            ),
            (
                [
                    r#"{"prompt_cache_key":"shared-cache-bucket"}"#,
                    r#"{"conversation":{"id":"conversation-session"},"prompt_cache_key":"shared-cache-bucket"}"#,
                    r#"{"conversation":{"id":"conversation-session"}}"#,
                ],
                "pck:shared-cache-bucket",
            ),
            (
                [
                    r#"{"conversation":{"id":"conversation-session"},"prompt_cache_key":"shared-cache-bucket"}"#,
                    r#"{"conversation":{"id":"conversation-session"}}"#,
                    r#"{"prompt_cache_key":"shared-cache-bucket"}"#,
                ],
                "pck:shared-cache-bucket",
            ),
        ];
        for (payloads, expected) in cases {
            let cache = HomeSessionAliasCache::default();
            for payload in payloads {
                let binding = cache
                    .for_session(
                        "caller",
                        &session(payload, "caller"),
                        Duration::from_secs(3600),
                    )
                    .unwrap();
                assert_eq!(binding.canonical.as_ref(), expected);
            }
        }
    }

    #[test]
    fn isolates_callers_and_clears_on_ttl_change() {
        let cache = HomeSessionAliasCache::default();
        let conversation = session(r#"{"conversation":{"id":"same"}}"#, "caller");
        let prompt = session(r#"{"prompt_cache_key":"other"}"#, "caller");
        let first = cache
            .for_session("a", &conversation, Duration::from_secs(3600))
            .unwrap();
        cache.bind(&first, "auth", "provider", Duration::from_secs(3600));
        let isolated = cache
            .for_session("b", &prompt, Duration::from_secs(3600))
            .unwrap();
        assert_eq!(isolated.canonical.as_ref(), "pck:other");
        let reset = cache
            .for_session("a", &conversation, Duration::from_secs(60))
            .unwrap();
        assert_eq!(reset.canonical.as_ref(), "conv:same");
    }

    #[test]
    fn live_primary_precedes_verified_fallback() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        let conversation = session(r#"{"conversation":{"id":"existing"}}"#, "caller");
        let verified = cache.for_session("caller", &conversation, ttl).unwrap();
        cache.bind(&verified, "auth", "antigravity", ttl);
        let prompt = session(r#"{"prompt_cache_key":"primary"}"#, "caller");
        let primary = cache.for_session("caller", &prompt, ttl).unwrap();
        let combined = session(
            r#"{"prompt_cache_key":"primary","conversation":{"id":"existing"}}"#,
            "caller",
        );
        assert_eq!(
            cache
                .for_session("caller", &combined, ttl)
                .unwrap()
                .canonical,
            primary.canonical
        );
        assert_eq!(
            cache
                .for_session("caller", &conversation, ttl)
                .unwrap()
                .canonical,
            verified.canonical
        );
    }

    #[test]
    fn expired_alias_starts_a_fresh_session_before_periodic_cleanup() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        let combined = session(
            r#"{"prompt_cache_key":"old","conversation":{"id":"renewed"}}"#,
            "caller",
        );
        let binding = cache.for_session("caller", &combined, ttl).unwrap();
        {
            let mut state = cache.state.lock().unwrap();
            state
                .groups
                .get_mut(&group_key("caller", &binding.canonical))
                .unwrap()
                .expires_at = Instant::now() - Duration::from_secs(1);
        }
        let conversation = session(r#"{"conversation":{"id":"renewed"}}"#, "caller");
        assert_eq!(
            cache
                .for_session("caller", &conversation, ttl)
                .unwrap()
                .canonical
                .as_ref(),
            "conv:renewed"
        );
    }

    #[test]
    fn rotating_prompt_keys_preserve_the_live_conversation() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        for index in 0..16 {
            let input = session(
                &format!(
                    r#"{{"prompt_cache_key":"cache-{index}","conversation":{{"id":"stable"}}}}"#
                ),
                "caller",
            );
            assert_eq!(
                cache
                    .for_session("caller", &input, ttl)
                    .unwrap()
                    .canonical
                    .as_ref(),
                "pck:cache-0"
            );
        }
        let old = session(r#"{"prompt_cache_key":"cache-0"}"#, "caller");
        assert_eq!(
            cache
                .for_session("caller", &old, ttl)
                .unwrap()
                .canonical
                .as_ref(),
            "pck:cache-0"
        );
        let conversation = session(r#"{"conversation":{"id":"stable"}}"#, "caller");
        let binding = cache.for_session("caller", &conversation, ttl).unwrap();
        assert_eq!(binding.canonical.as_ref(), "pck:cache-0");
        let state = cache.state.lock().unwrap();
        let group = &state.groups[&group_key("caller", &binding.canonical)];
        assert_eq!(group.aliases, ["conv:stable", "pck:cache-15"]);
    }

    #[test]
    fn completion_keeps_the_dispatched_canonical_after_concurrent_merge() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        let original = session(r#"{"conversation":{"id":"dispatched"}}"#, "caller");
        let binding = cache.for_session("caller", &original, ttl).unwrap();
        let unrelated = session(r#"{"prompt_cache_key":"unrelated"}"#, "caller");
        cache.for_session("caller", &unrelated, ttl).unwrap();
        let merged = session(
            r#"{"prompt_cache_key":"unrelated","conversation":{"id":"dispatched"}}"#,
            "caller",
        );
        cache.for_session("caller", &merged, ttl).unwrap();
        cache.bind(&binding, "auth-a", "antigravity", ttl);
        assert_eq!(
            cache
                .for_session("caller", &original, ttl)
                .unwrap()
                .canonical,
            binding.canonical
        );
        assert_eq!(
            cache
                .for_session("caller", &unrelated, ttl)
                .unwrap()
                .canonical
                .as_ref(),
            "pck:unrelated"
        );
        let state = cache.state.lock().unwrap();
        assert_eq!(
            state.groups[&group_key("caller", "conv:dispatched")].auth_id,
            "auth-a"
        );
        assert_eq!(
            state.groups[&group_key("caller", "pck:unrelated")].auth_id,
            ""
        );
    }

    #[test]
    fn dispatch_aliases_describe_this_request_instead_of_cached_history() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        let mut input = SessionInfo {
            session_id: Some(Arc::from("session:primary")),
            aliases: vec![Arc::from("session:old")],
            ..Default::default()
        };
        cache.for_session("caller", &input, ttl).unwrap();
        input.aliases = vec![Arc::from("session:current"), Arc::from("derived:hash")];
        let binding = cache.for_session("caller", &input, ttl).unwrap();
        assert_eq!(binding.aliases, [Arc::<str>::from("session:current")]);
        input.aliases.clear();
        assert_eq!(
            cache.for_session("caller", &input, ttl).unwrap().aliases,
            Vec::<Arc<str>>::new()
        );
    }

    #[test]
    fn content_hash_continuation_remains_unverified() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        let input = SessionInfo {
            session_id: Some(Arc::from("derived:first")),
            fallback_session_id: Some(Arc::from("msg:continuation")),
            ..Default::default()
        };
        let binding = cache.for_session("caller", &input, ttl).unwrap();
        cache.bind(&binding, "auth", "antigravity", ttl);
        let continuation = SessionInfo {
            session_id: Some(Arc::from("msg:continuation")),
            ..Default::default()
        };
        assert_eq!(
            cache
                .for_session("caller", &continuation, ttl)
                .unwrap()
                .canonical,
            binding.canonical
        );
        assert_eq!(
            cache.state.lock().unwrap().groups[&group_key("caller", &binding.canonical)].auth_id,
            ""
        );
    }

    #[test]
    fn capacity_keeps_the_most_recently_touched_sessions() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        let canonicalize = |id: &str| cache.canonicalize("caller", &[id.to_owned()], ttl).unwrap();
        canonicalize("session:oldest");
        canonicalize("session:active");
        for index in 0..SOFT_LIMIT - 2 {
            canonicalize(&format!("session:{index}"));
        }
        canonicalize("session:oldest");
        canonicalize("session:newest");
        let state = cache.state.lock().unwrap();
        assert_eq!(state.aliases.len(), SOFT_LIMIT);
        let mut retained: Vec<_> = ["session:oldest", "session:active", "session:newest"]
            .into_iter()
            .filter(|id| state.aliases.contains_key(&group_key("caller", id)))
            .collect();
        retained.sort_unstable();
        assert_eq!(retained, ["session:newest", "session:oldest"]);
        assert_eq!(state.order.len(), state.groups.len());
    }

    #[test]
    fn result_recording_preserves_or_rebinds_the_selected_account_by_policy() {
        use crate::scheduler::RebindPolicy;
        for (policy, status, request_scoped, truncated, force, expected) in [
            (RebindPolicy::Never, 429, false, false, false, "auth"),
            (RebindPolicy::Quota, 503, false, false, false, "auth"),
            (RebindPolicy::Quota, 429, false, false, false, ""),
            (RebindPolicy::Any, 503, false, false, false, ""),
            (RebindPolicy::Any, 429, true, false, false, "auth"),
            (RebindPolicy::Any, 503, false, true, false, "auth"),
            (RebindPolicy::Any, 429, true, false, true, ""),
        ] {
            let cache = HomeSessionAliasCache::default();
            let ttl = Duration::from_secs(3600);
            let input = session(r#"{"conversation":{"id":"result"}}"#, "caller");
            let binding = cache.for_session("caller", &input, ttl).unwrap();
            cache.record_result(
                &binding,
                "auth",
                "antigravity",
                &super::super::AttemptOutcome {
                    success: true,
                    ..Default::default()
                },
                policy,
            );
            cache.record_result(
                &binding,
                "auth",
                "antigravity",
                &super::super::AttemptOutcome {
                    status: Some(status),
                    credential_scoped: true,
                    request_scoped,
                    stream_truncated: truncated,
                    error_code: force.then(|| Arc::from("force_cooldown")),
                    ..Default::default()
                },
                policy,
            );
            let state = cache.state.lock().unwrap();
            assert_eq!(
                state.groups[&group_key("caller", &binding.canonical)].auth_id,
                expected,
                "{policy:?} {status}"
            );
        }
    }

    #[test]
    fn keepalive_and_count_results_preserve_the_verified_account() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        let input = session(r#"{"conversation":{"id":"verified"}}"#, "caller");
        let mut binding = cache.for_session("caller", &input, ttl).unwrap();
        cache.bind(&binding, "auth", "antigravity", ttl);
        for (keepalive, count_tokens) in [(true, false), (false, true)] {
            binding.keepalive = keepalive;
            cache.record_result(
                &binding,
                "other-auth",
                "antigravity",
                &super::super::AttemptOutcome {
                    success: true,
                    count_tokens,
                    ..Default::default()
                },
                crate::scheduler::RebindPolicy::Any,
            );
            assert_eq!(
                cache.state.lock().unwrap().groups[&group_key("caller", &binding.canonical)]
                    .auth_id,
                "auth"
            );
        }
    }

    #[test]
    fn ordinary_model_failures_rebind_while_transport_classifications_preserve_auth() {
        for (code, credential_scoped, expected) in [
            (None, false, ""),
            (Some("connection_lifecycle"), true, "auth"),
            (Some("transient_transport"), true, "auth"),
            (Some("alternate_token_unauthorized"), true, "auth"),
            (Some("unclassified_unauthorized"), true, "auth"),
            (Some("antigravity_terminal_oauth_grant"), true, "auth"),
        ] {
            let cache = HomeSessionAliasCache::default();
            let ttl = Duration::from_secs(3600);
            let input = session(r#"{"conversation":{"id":"classified"}}"#, "caller");
            let binding = cache.for_session("caller", &input, ttl).unwrap();
            cache.bind(&binding, "auth", "antigravity", ttl);
            cache.record_result(
                &binding,
                "auth",
                "antigravity",
                &super::super::AttemptOutcome {
                    status: Some(429),
                    credential_scoped,
                    error_code: code.map(Arc::from),
                    ..Default::default()
                },
                crate::scheduler::RebindPolicy::Quota,
            );
            assert_eq!(
                cache.state.lock().unwrap().groups[&group_key("caller", &binding.canonical)]
                    .auth_id,
                expected,
                "{code:?}"
            );
        }
    }

    #[test]
    fn verified_keepalive_resolves_read_only_and_pins_dispatch() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        let input = session(
            r#"{"prompt_cache_key":"cache","conversation":{"id":"verified"}}"#,
            "caller",
        );
        let original = cache.for_session("caller", &input, ttl).unwrap();
        cache.bind(&original, "auth", "antigravity", ttl);
        let (expires, touched, operations) = {
            let state = cache.state.lock().unwrap();
            let group = &state.groups[&group_key("caller", &original.canonical)];
            (group.expires_at, group.touched, state.operations)
        };
        let mut ping = session(r#"{"conversation":{"id":"verified"}}"#, "caller");
        ping.keepalive = true;
        let resolved = cache.for_session("caller", &ping, ttl).unwrap();
        assert_eq!(resolved.canonical, original.canonical);
        let mut dispatch = crate::home::DispatchRequest::new("model".into());
        dispatch.parent_session_id = "parent".into();
        dispatch.session_aliases = vec!["alias".into()];
        super::super::home_execution::HomeExecution::pin_keepalive(&mut dispatch, Some(&resolved))
            .unwrap();
        assert_eq!(dispatch.pinned_auth_id, "auth");
        assert_eq!(dispatch.parent_session_id, "");
        assert_eq!(dispatch.session_aliases, Vec::<String>::new());
        let state = cache.state.lock().unwrap();
        let group = &state.groups[&group_key("caller", &original.canonical)];
        assert_eq!(
            (group.expires_at, group.touched, state.operations),
            (expires, touched, operations)
        );
    }

    #[test]
    fn keepalive_resolution_tracks_verified_candidate_agreement() {
        for (provider, second_auth, expected) in [
            ("antigravity", None, Some("auth-a")),
            ("codex", None, None),
            ("antigravity", Some("auth-b"), None),
        ] {
            let cache = HomeSessionAliasCache::default();
            let ttl = Duration::from_secs(3600);
            let mut first = session(r#"{"conversation":{"id":"first"}}"#, "caller");
            let binding = cache.for_session("caller", &first, ttl).unwrap();
            cache.bind(&binding, "auth-a", provider, ttl);
            if let Some(auth) = second_auth {
                let second = session(r#"{"prompt_cache_key":"second"}"#, "caller");
                let binding = cache.for_session("caller", &second, ttl).unwrap();
                cache.bind(&binding, auth, "antigravity", ttl);
                first.aliases.push(Arc::from("pck:second"));
            }
            first.keepalive = true;
            let resolved = cache.for_session("caller", &first, ttl);
            assert_eq!(
                resolved
                    .as_ref()
                    .and_then(|binding| binding.keepalive_auth.as_deref()),
                expected
            );
        }
    }

    #[test]
    fn runtime_reset_starts_a_new_canonical_group() {
        let cache = HomeSessionAliasCache::default();
        let ttl = Duration::from_secs(3600);
        let input = session(
            r#"{"prompt_cache_key":"old","conversation":{"id":"live"}}"#,
            "caller",
        );
        let binding = cache.for_session("caller", &input, ttl).unwrap();
        cache.bind(&binding, "auth", "antigravity", ttl);
        cache.clear();
        let next = session(r#"{"conversation":{"id":"live"}}"#, "caller");
        assert_eq!(
            cache
                .for_session("caller", &next, ttl)
                .unwrap()
                .canonical
                .as_ref(),
            "conv:live"
        );
    }

    #[test]
    fn quota_rebind_handles_provider_specific_account_and_model_faults() {
        for (status, message, expected) in [
            (400, "requested model is unsupported", ""),
            (422, "model unavailable", ""),
            (400, "oauth invalid_grant", ""),
            (200, "Cloudflare challenge-platform", ""),
            (
                400,
                r#"{"error":{"message":"Your credit balance is too low to use this model"}}"#,
                "",
            ),
            (
                400,
                r#"{"error":{"type":"https://errors.test/types/unknown-model?version=1"}}"#,
                "",
            ),
            (
                422,
                r#"{"details":[{"message":"the requested model was not found"}]}"#,
                "",
            ),
            (422, r#"{"error":{"message":"unknown model   :"}}"#, ""),
            (400, r#"{"error":{"message":"model :\twas not found"}}"#, ""),
            (
                422,
                r#"{"error":{"message":"requested model \t: does not exist"}}"#,
                "",
            ),
            (
                400,
                r#"responses stream terminated after 2 chunks: {"message":"Your credit balance is too low"}"#,
                "",
            ),
            (503, "Cloudflare challenge-platform", "auth"),
            (500, "invalid_grant", "auth"),
        ] {
            let cache = HomeSessionAliasCache::default();
            let ttl = Duration::from_secs(3600);
            let input = session(r#"{"conversation":{"id":"specific-fault"}}"#, "caller");
            let binding = cache.for_session("caller", &input, ttl).unwrap();
            cache.bind(&binding, "auth", "antigravity", ttl);
            cache.record_result(
                &binding,
                "auth",
                "antigravity",
                &super::super::AttemptOutcome {
                    status: Some(status),
                    error_message: Some(Arc::from(message)),
                    ..Default::default()
                },
                crate::scheduler::RebindPolicy::Quota,
            );
            assert_eq!(
                cache.state.lock().unwrap().groups[&group_key("caller", &binding.canonical)]
                    .auth_id,
                expected,
                "{status} {message}"
            );
        }
    }
}
