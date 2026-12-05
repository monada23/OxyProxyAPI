use super::{Scheduler, session::bound_session_identity};
use std::{collections::BTreeSet, sync::Arc};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct AffinityInvalidationResult {
    pub removed: usize,
    pub cache_removed: usize,
    pub lcp_removed: usize,
    pub active: bool,
}

const SESSION_PREFIXES: &[&str] = &[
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

impl Scheduler {
    pub(crate) fn invalidate_session_all(&self, session: &str) -> AffinityInvalidationResult {
        let candidates = session_candidates(session);
        let cache_ids: Vec<Arc<str>> = candidates
            .iter()
            .map(|id| bound_session_identity(id))
            .collect();
        let lcp_ids: Vec<String> = candidates
            .iter()
            .flat_map(|id| {
                let bounded = bound_session_identity(id);
                if bounded.as_ref() == id {
                    vec![id.clone()]
                } else {
                    vec![id.clone(), bounded.to_string()]
                }
            })
            .collect();
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let mut result = AffinityInvalidationResult {
            active: !snapshot.providers.is_empty(),
            ..Default::default()
        };
        for provider in snapshot.providers.values() {
            result.cache_removed += provider
                .sessions
                .lock()
                .unwrap()
                .invalidate_sessions(&cache_ids);
            result.lcp_removed += provider
                .matcher
                .lock()
                .unwrap()
                .invalidate_sessions(&lcp_ids);
        }
        result.removed = result.cache_removed + result.lcp_removed;
        result
    }

    pub(crate) fn invalidate_auth_session_affinity(
        &self,
        credential: &str,
    ) -> AffinityInvalidationResult {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let mut result = AffinityInvalidationResult {
            active: !snapshot.providers.is_empty(),
            ..Default::default()
        };
        for provider in snapshot.providers.values() {
            result.cache_removed += provider
                .sessions
                .lock()
                .unwrap()
                .remove_credential(credential);
            result.lcp_removed += provider.matcher.lock().unwrap().invalidate(credential);
        }
        result.removed = result.cache_removed + result.lcp_removed;
        result
    }
}

fn session_candidates(session: &str) -> Vec<String> {
    let known = SESSION_PREFIXES
        .iter()
        .any(|prefix| session.starts_with(prefix));
    let mut candidates = BTreeSet::from([session.to_owned()]);
    if !known {
        candidates.extend(
            SESSION_PREFIXES
                .iter()
                .map(|prefix| format!("{prefix}{session}")),
        );
    }
    candidates.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidate_ids_include_prefixes_only_for_unprefixed_sessions() {
        let plain = session_candidates("session-1");
        assert!(plain.iter().any(|id| id == "codex:session-1"));
        assert_eq!(
            session_candidates("codex:session-1"),
            vec!["codex:session-1"]
        );
    }
}
