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
            active: self.config.read().unwrap().affinity.enabled,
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
        result.lcp_removed += self
            .home_matcher
            .lock()
            .unwrap()
            .invalidate_sessions(&lcp_ids);
        result.removed = result.cache_removed + result.lcp_removed;
        result
    }

    pub(crate) fn invalidate_auth_session_affinity(
        &self,
        credential: &str,
    ) -> AffinityInvalidationResult {
        let snapshot = Arc::clone(&self.snapshot.read().unwrap());
        let mut result = AffinityInvalidationResult {
            active: self.config.read().unwrap().affinity.enabled,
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
        result.lcp_removed += self.home_lcp_invalidate(credential);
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
    use crate::scheduler::{AffinityConfig, RebindPolicy, SchedulerConfig, Strategy};
    use std::time::{Duration, Instant};

    #[test]
    fn candidate_ids_include_prefixes_only_for_unprefixed_sessions() {
        let plain = session_candidates("session-1");
        assert!(plain.iter().any(|id| id == "codex:session-1"));
        assert_eq!(
            session_candidates("codex:session-1"),
            vec!["codex:session-1"]
        );
    }

    #[test]
    fn home_management_removal_counts_bindings_and_fences_delayed_success() {
        for by_credential in [false, true] {
            let scheduler = Scheduler::new(SchedulerConfig {
                affinity: AffinityConfig {
                    enabled: true,
                    ..Default::default()
                },
                ..Default::default()
            });
            let now = Instant::now();
            let namespace = Arc::from("home");
            let fingerprints = vec!["turn".to_owned()];
            let matched = scheduler
                .home_lcp_bind(
                    Arc::clone(&namespace),
                    fingerprints.clone(),
                    1,
                    vec![],
                    String::new(),
                    Arc::from("account"),
                    None,
                    scheduler.home_lcp_generation(),
                    now,
                )
                .unwrap();
            let delayed = scheduler
                .home_lcp_lookup(&namespace, &fingerprints, 1, &[], "", now)
                .unwrap();
            scheduler
                .home_lcp_bind(
                    Arc::from("other-home"),
                    fingerprints.clone(),
                    1,
                    vec![],
                    String::new(),
                    Arc::from("other-account"),
                    None,
                    scheduler.home_lcp_generation(),
                    now,
                )
                .unwrap();

            let result = if by_credential {
                scheduler.invalidate_auth_session_affinity("account")
            } else {
                scheduler.invalidate_session_all(&matched.session_id)
            };
            assert!(result.active);
            assert_eq!(result.cache_removed, 0);
            assert_eq!(result.lcp_removed, 1);
            assert_eq!(result.removed, 1);
            assert!(scheduler.home_lcp_generation() > delayed.generation);
            assert!(!scheduler.home_lcp_touch(
                Arc::clone(&namespace),
                &fingerprints,
                1,
                &[],
                "",
                Arc::from("account"),
                Some(Arc::clone(&matched.session_id)),
                delayed.generation,
                now,
            ));
            assert!(
                scheduler
                    .home_lcp_peek(&namespace, &fingerprints, 1, &[], "", now)
                    .is_none()
            );
            assert!(
                scheduler
                    .home_lcp_peek("other-home", &fingerprints, 1, &[], "", now)
                    .is_some()
            );
            let result = scheduler.invalidate_session_all(&matched.session_id);
            assert!(result.active);
            assert_eq!(result.removed, 0);
        }
        assert!(
            !Scheduler::default()
                .invalidate_session_all("missing")
                .active
        );
    }

    #[test]
    fn home_ttl_reconfiguration_clears_binding_and_fences_delayed_success() {
        let mut config = SchedulerConfig {
            affinity: AffinityConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let scheduler = Scheduler::new(config.clone());
        let now = Instant::now();
        let fingerprints = vec!["turn".to_owned()];
        let matched = scheduler
            .home_lcp_bind(
                Arc::from("home"),
                fingerprints.clone(),
                1,
                vec![],
                String::new(),
                Arc::from("account"),
                None,
                scheduler.home_lcp_generation(),
                now,
            )
            .unwrap();
        config.affinity.ttl = Duration::from_secs(120);
        scheduler.configure(config);
        assert!(scheduler.home_lcp_generation() > matched.generation);
        assert!(
            scheduler
                .home_lcp_peek("home", &fingerprints, 1, &[], "", now)
                .is_none()
        );
        assert!(!scheduler.home_lcp_touch(
            Arc::from("home"),
            &fingerprints,
            1,
            &[],
            "",
            Arc::from("account"),
            Some(matched.session_id),
            matched.generation,
            now,
        ));

        scheduler
            .home_lcp_bind(
                Arc::from("home"),
                fingerprints.clone(),
                1,
                vec![],
                String::new(),
                Arc::from("account"),
                None,
                scheduler.home_lcp_generation(),
                now,
            )
            .unwrap();
        assert!(
            scheduler
                .home_lcp_peek(
                    "home",
                    &fingerprints,
                    1,
                    &[],
                    "",
                    now + Duration::from_secs(119),
                )
                .is_some()
        );
        assert!(
            scheduler
                .home_lcp_peek(
                    "home",
                    &fingerprints,
                    1,
                    &[],
                    "",
                    now + Duration::from_secs(121),
                )
                .is_none()
        );
    }

    #[test]
    fn home_selector_reconfiguration_clears_only_selector_recreating_changes() {
        for change in 0..6 {
            let mut config = SchedulerConfig {
                affinity: AffinityConfig {
                    enabled: true,
                    ..Default::default()
                },
                ..Default::default()
            };
            let scheduler = Scheduler::new(config.clone());
            let now = Instant::now();
            let fingerprints = vec!["turn".to_owned()];
            scheduler
                .home_lcp_bind(
                    Arc::from("home"),
                    fingerprints.clone(),
                    1,
                    vec![],
                    String::new(),
                    Arc::from("account"),
                    None,
                    scheduler.home_lcp_generation(),
                    now,
                )
                .unwrap();
            match change {
                0 => config.strategy = Strategy::FillFirst,
                1 => config.affinity.enabled = false,
                2 => config.affinity.subagent_affinity = false,
                3 => config.affinity.rebind = RebindPolicy::Never,
                4 => {
                    config.affinity.never_models.insert(Arc::from("model"));
                }
                _ => config.disable_cooling = true,
            }
            scheduler.configure(config);
            assert_eq!(
                scheduler
                    .home_lcp_peek("home", &fingerprints, 1, &[], "", now)
                    .is_none(),
                change < 4,
                "routing change {change}",
            );
        }
    }
}
