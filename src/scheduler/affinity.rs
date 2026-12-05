use crate::core::Scope;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

pub const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(3600);
pub const DEFAULT_MAX_SESSION_ENTRIES: usize = 65536;
pub const MAX_STABLE_SESSION_ALIASES: usize = 64;
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RebindPolicy {
    #[default]
    Any,
    Quota,
    Never,
}
#[derive(Clone, Debug)]
pub struct AffinityConfig {
    pub enabled: bool,
    pub ttl: Duration,
    pub max_entries: usize,
    pub rebind: RebindPolicy,
    pub subagent_affinity: bool,
    pub never_models: HashSet<Arc<str>>,
}
impl Default for AffinityConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            ttl: DEFAULT_SESSION_TTL,
            max_entries: DEFAULT_MAX_SESSION_ENTRIES,
            rebind: RebindPolicy::Any,
            subagent_affinity: true,
            never_models: HashSet::new(),
        }
    }
}
impl AffinityConfig {
    pub fn policy_for(&self, model: &str) -> RebindPolicy {
        if self
            .never_models
            .iter()
            .any(|m| m.eq_ignore_ascii_case(model))
        {
            RebindPolicy::Never
        } else {
            self.rebind
        }
    }
}
#[derive(Clone)]
struct Entry {
    provider_group: Option<i64>,
    credential_group: Option<i64>,
    model: Arc<str>,
    credential: Arc<str>,
    expires: Instant,
    sequence: u64,
}
impl Entry {
    fn matches(&self, scope: &Scope, model: &str) -> bool {
        self.provider_group == scope.provider_group_id
            && self.credential_group == scope.credential_group_id
            && self.model.as_ref() == model
    }
}
#[derive(Default)]
pub(super) struct SessionCache {
    // Revision is deliberately not part of the key: every use rechecks membership.
    // Nested model/scope entries permit borrowed session lookup without allocation.
    entries: HashMap<Arc<str>, Vec<Entry>>,
    order: BTreeMap<u64, Arc<str>>,
    sequence: u64,
    count: usize,
}
impl SessionCache {
    pub fn lookup(
        &self,
        session: &str,
        scope: &Scope,
        model: &str,
        now: Instant,
    ) -> Option<Arc<str>> {
        let entries = self.entries.get(session)?;
        let entry = entries.iter().find(|entry| entry.matches(scope, model))?;
        if entry.expires > now {
            Some(Arc::clone(&entry.credential))
        } else {
            None
        }
    }
    pub fn latest(&self, session: &str, scope: &Scope, now: Instant) -> Option<Arc<str>> {
        self.entries
            .get(session)?
            .iter()
            .filter(|entry| {
                entry.provider_group == scope.provider_group_id
                    && entry.credential_group == scope.credential_group_id
                    && entry.expires > now
            })
            .max_by_key(|entry| entry.sequence)
            .map(|entry| Arc::clone(&entry.credential))
    }
    pub fn bind(
        &mut self,
        session: Arc<str>,
        scope: &Scope,
        model: &str,
        credential: Arc<str>,
        now: Instant,
        config: &AffinityConfig,
    ) {
        let expires = now
            + if config.ttl.is_zero() {
                DEFAULT_SESSION_TTL
            } else {
                config.ttl
            };
        let entries = self.entries.entry(Arc::clone(&session)).or_default();
        if let Some(old) = entries.iter_mut().find(|entry| entry.matches(scope, model)) {
            old.expires = expires;
            // Binding order is independent of TTL refresh and eviction order.
            self.order.remove(&old.sequence);
            self.sequence += 1;
            old.credential = credential;
            old.sequence = self.sequence;
            self.order.insert(self.sequence, session);
        } else {
            self.sequence += 1;
            entries.push(Entry {
                provider_group: scope.provider_group_id,
                credential_group: scope.credential_group_id,
                model: Arc::from(model),
                credential,
                expires,
                sequence: self.sequence,
            });
            self.order.insert(self.sequence, session);
            self.count += 1;
        }
        let limit = if config.max_entries == 0 {
            DEFAULT_MAX_SESSION_ENTRIES
        } else {
            config.max_entries
        };
        while self.count > limit {
            let Some((sequence, session)) = self.order.pop_first() else {
                break;
            };
            if let Some(entries) = self.entries.get_mut(session.as_ref()) {
                entries.retain(|entry| entry.sequence != sequence);
                self.count -= 1;
                if entries.is_empty() {
                    self.entries.remove(session.as_ref());
                }
            }
        }
    }
    pub fn remove(&mut self, session: &str, scope: &Scope) {
        if let Some(entries) = self.entries.get_mut(session) {
            entries.retain(|entry| {
                if entry.provider_group == scope.provider_group_id
                    && entry.credential_group == scope.credential_group_id
                {
                    self.order.remove(&entry.sequence);
                    self.count -= 1;
                    false
                } else {
                    true
                }
            });
            if entries.is_empty() {
                self.entries.remove(session);
            }
        }
    }
    pub fn invalidate_sessions(&mut self, sessions: &[Arc<str>]) -> usize {
        let mut removed = 0;
        self.entries.retain(|key, entries| {
            // Caller scopes prefix already-bounded IDs; the session itself is never rehashed.
            let session = key.split_once('\0').map_or(key.as_ref(), |(_, id)| id);
            if sessions.iter().any(|id| id.as_ref() == session) {
                for entry in entries.iter() {
                    self.order.remove(&entry.sequence);
                }
                removed += entries.len();
                false
            } else {
                true
            }
        });
        self.count -= removed;
        removed
    }
    pub fn remove_credential(&mut self, credential: &str) -> usize {
        let mut removed = 0;
        self.entries.retain(|_, entries| {
            entries.retain(|entry| {
                if entry.credential.as_ref() == credential {
                    self.order.remove(&entry.sequence);
                    removed += 1;
                    false
                } else {
                    true
                }
            });
            !entries.is_empty()
        });
        self.count -= removed;
        removed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalidation_keeps_bounded_ids_and_removes_every_caller_scope() {
        let now = Instant::now();
        let config = AffinityConfig::default();
        let mut cache = SessionCache::default();
        let raw = format!("session:{}", "x".repeat(250));
        let bounded = crate::scheduler::bound_session_identity(&raw);
        assert_ne!(raw, bounded.as_ref());
        for caller in ["", "caller-a", "caller-b"] {
            for group in [None, Some(7)] {
                let key = if caller.is_empty() {
                    bounded.clone()
                } else {
                    Arc::from(format!("{caller}\0{bounded}"))
                };
                cache.bind(
                    key,
                    &Scope {
                        provider_group_id: group,
                        ..Default::default()
                    },
                    "model",
                    Arc::from("auth"),
                    now,
                    &config,
                );
            }
        }
        let child: Arc<str> = Arc::from(format!("caller-a\0{bounded}:agent:child"));
        cache.bind(
            child.clone(),
            &Scope::default(),
            "model",
            Arc::from("auth"),
            now,
            &config,
        );
        assert_eq!(cache.invalidate_sessions(&[bounded]), 6);
        assert_eq!(cache.count, 1);
        assert_eq!(cache.order.len(), 1);
        assert_eq!(
            cache
                .lookup(&child, &Scope::default(), "model", now)
                .as_deref(),
            Some("auth")
        );
    }
}
