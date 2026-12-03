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
            && self.model.eq_ignore_ascii_case(model)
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
        &mut self,
        session: &str,
        scope: &Scope,
        model: &str,
        now: Instant,
    ) -> Option<Arc<str>> {
        let entries = self.entries.get_mut(session)?;
        let entry = entries
            .iter_mut()
            .find(|entry| entry.matches(scope, model))?;
        if entry.expires > now {
            Some(Arc::clone(&entry.credential))
        } else {
            None
        }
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
    pub fn remove_credential(&mut self, credential: &str) {
        self.entries.retain(|_, entries| {
            entries.retain(|entry| {
                if entry.credential.as_ref() == credential {
                    self.order.remove(&entry.sequence);
                    self.count -= 1;
                    false
                } else {
                    true
                }
            });
            !entries.is_empty()
        });
    }
}
