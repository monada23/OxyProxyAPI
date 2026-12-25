use oxyproxy_api::{
    core::{
        AttemptOutcome, CredentialSnapshot, ScopeSnapshot, SelectionRequest, UPSTREAM_REVISION,
    },
    scheduler::{
        AffinityConfig, CandidateAuthKind, CandidateCredentialPolicy, ContinuityObservationOptions,
        CooldownReason, RebindPolicy, RetryConfig, Scheduler, SchedulerConfig, SelectionError,
        SessionInput, Strategy, next_quota_cooldown,
    },
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        Arc, Barrier,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

fn credential(id: &str, provider: &str) -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: Arc::from(id),
        provider: Arc::from(provider),
        models: Arc::from([Arc::from("m")]),
        weight: 1,
        ..Default::default()
    })
}
fn request(provider: &str) -> SelectionRequest {
    SelectionRequest {
        provider: Arc::from(provider),
        model: Arc::from("m"),
        ..Default::default()
    }
}
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/compat/scheduler/scheduler.json")).unwrap()
}
fn pick(scheduler: &Scheduler, request: &SelectionRequest, now: Instant) -> String {
    scheduler
        .acquire(request, now)
        .unwrap()
        .credential
        .id
        .to_string()
}

#[test]
fn shrinking_round_robin_matches_go_identity_trace() {
    let scheduler = Scheduler::default();
    scheduler
        .replace(["a", "b", "c"].map(|id| credential(id, "p")).into())
        .unwrap();
    let mut request = request("p");
    let now = Instant::now();
    let mut sequence = Vec::new();
    for excluded in [vec![], vec!["a"], vec!["a", "b"], vec![], vec!["c"], vec![]] {
        request.excluded = excluded.into_iter().map(Arc::from).collect();
        sequence.push(pick(&scheduler, &request, now));
    }
    let oracle = fixture();
    assert_eq!(oracle["source_revision"], UPSTREAM_REVISION);
    assert_eq!(json!(sequence), oracle["shrinking_rr"]);
}

#[test]
fn weighted_plain_and_pinned_compensation_match_go() {
    let now = Instant::now();
    for (bound_calls, fixture_key) in [(0, "weighted_5_1_1"), (5, "weighted_bound_compensation")] {
        let scheduler = Scheduler::new(SchedulerConfig {
            strategy: Strategy::WeightedRoundRobin,
            ..Default::default()
        });
        let mut a = (*credential("a", "p")).clone();
        a.weight = 5;
        scheduler
            .replace(vec![
                Arc::new(a),
                credential("b", "p"),
                credential("c", "p"),
            ])
            .unwrap();
        let mut request = request("p");
        let mut sequence = Vec::new();
        for i in 0..14 {
            request.pinned = (i < bound_calls).then(|| Arc::from("b"));
            sequence.push(pick(&scheduler, &request, now));
        }
        assert_eq!(json!(sequence), fixture()[fixture_key]);
    }
}

#[test]
fn weighted_candidate_sets_and_scopes_have_independent_credit() {
    let scheduler = Scheduler::new(SchedulerConfig {
        strategy: Strategy::WeightedRoundRobin,
        ..Default::default()
    });
    scheduler
        .replace(["a", "b", "c"].map(|id| credential(id, "p")).into())
        .unwrap();
    let now = Instant::now();
    let mut a = request("p");
    assert_eq!(pick(&scheduler, &a, now), "a");
    a.excluded.insert(Arc::from("c"));
    assert_eq!(pick(&scheduler, &a, now), "a");
    a.excluded.clear();
    assert_eq!(pick(&scheduler, &a, now), "b");
    a.scope.credentials = Some(Arc::new([Arc::from("a"), Arc::from("b")].into()));
    assert_eq!(pick(&scheduler, &a, now), "b");
    assert_eq!(pick(&scheduler, &a, now), "a");
}

#[test]
fn dynamic_weighted_pool_preserves_credit_through_membership_and_weight_changes() {
    let scheduler = Scheduler::new(SchedulerConfig {
        strategy: Strategy::WeightedRoundRobin,
        ..Default::default()
    });
    let initial = ["b", "d", "f"]
        .map(|id| credential(id, "p"))
        .into_iter()
        .chain(
            (3..=oxyproxy_api::scheduler::MAX_WEIGHTED_MEMBERS)
                .map(|i| credential(&format!("z{i}"), "p")),
        );
    scheduler.replace(initial.collect()).unwrap();
    let mut request = request("p");
    let now = Instant::now();
    assert_eq!(pick(&scheduler, &request, now), "b");

    scheduler
        .replace(
            ["a", "b", "c", "d", "f"]
                .map(|id| credential(id, "p"))
                .into(),
        )
        .unwrap();
    request.pinned = Some(Arc::from("c"));
    assert_eq!(pick(&scheduler, &request, now), "c");
    request.pinned = None;
    assert_eq!(pick(&scheduler, &request, now), "d");

    let mut heavier = credential("d", "p");
    Arc::make_mut(&mut heavier).weight = 2;
    scheduler.register(Arc::clone(&heavier)).unwrap();
    assert_eq!(pick(&scheduler, &request, now), "d");

    scheduler.remove("d");
    scheduler
        .replace(vec![heavier, credential("f", "p")])
        .unwrap();
    assert_eq!(pick(&scheduler, &request, now), "d");
}

#[test]
fn scope_intersection_is_enforced_for_pin_sticky_retry_and_models() {
    let scheduler = Scheduler::new(SchedulerConfig {
        affinity: AffinityConfig {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    });
    let mut c2 = (*credential("c2", "p1")).clone();
    c2.models = Arc::from([Arc::from("m"), Arc::from("n")]);
    scheduler
        .replace(vec![
            credential("c1", "p1"),
            Arc::new(c2),
            credential("c3", "p2"),
        ])
        .unwrap();
    let now = Instant::now();
    let mut a = request("p1");
    a.scope = ScopeSnapshot {
        providers: Some(Arc::new([Arc::from("p1")].into())),
        credentials: Some(Arc::new([Arc::from("c1"), Arc::from("c3")].into())),
    };
    a.session_id = Some(Arc::from("session"));
    for _ in 0..4 {
        assert_eq!(pick(&scheduler, &a, now), "c1");
    }
    assert_eq!(scheduler.models(&a.scope, now), vec![Arc::<str>::from("m")]);
    a.pinned = Some(Arc::from("c2"));
    assert_eq!(
        scheduler.acquire(&a, now).unwrap_err(),
        SelectionError::PinnedUnavailable
    );
    a.pinned = None;
    a.excluded.insert(Arc::from("c1"));
    assert!(scheduler.acquire(&a, now).is_err());
    a.excluded.clear();
    a.scope.credentials = Some(Arc::new([Arc::from("c2")].into()));
    assert_eq!(pick(&scheduler, &a, now), "c2");
    assert_eq!(
        scheduler.models(&a.scope, now),
        vec![Arc::<str>::from("m"), Arc::from("n")]
    );
    a.provider = Arc::from("p2");
    assert_eq!(
        scheduler.acquire(&a, now).unwrap_err(),
        SelectionError::NotFound
    );
    let mut unrestricted = request("p1");
    unrestricted.model = Arc::from("n");
    assert_eq!(pick(&scheduler, &unrestricted, now), "c2");
}

#[test]
fn retry_rounds_match_go_four_three_three_and_cap_ages_skipped_credentials() {
    let scheduler = Scheduler::default();
    let credentials: Vec<_> = [
        ("retry-round-a", 3),
        ("retry-round-b", 2),
        ("retry-round-c", 2),
    ]
    .into_iter()
    .map(|(id, retries)| {
        let mut c = (*credential(id, "p")).clone();
        c.metadata.insert("request_retry".into(), json!(retries));
        Arc::new(c)
    })
    .collect();
    scheduler.replace(credentials.clone()).unwrap();
    let mut retry = oxyproxy_api::scheduler::RetryState::new(RetryConfig {
        request_retry: 3,
        ..Default::default()
    });
    let mut request = request("p");
    let mut trace = Vec::new();
    let now = Instant::now();
    loop {
        retry.apply(&mut request);
        if let Ok(lease) = scheduler.acquire(&request, now) {
            trace.push(lease.credential.id.to_string());
            retry.record_attempt(&lease.credential);
            drop(lease);
        } else if !retry.next_round(&credentials) {
            break;
        }
    }
    let mut counts = BTreeMap::new();
    for id in &trace {
        *counts.entry(id).or_insert(0) += 1;
    }
    assert_eq!(json!(trace), fixture()["retry_round_sequence"]);
    assert_eq!(json!(counts), fixture()["retry_round_counts"]);
    let mut capped = oxyproxy_api::scheduler::RetryState::new(RetryConfig {
        request_retry: 2,
        max_retry_credentials: 3,
        ..Default::default()
    });
    let credentials: Vec<_> = [("a", 1), ("b", 1), ("c", 1), ("d", 2)]
        .into_iter()
        .map(|(id, retries)| {
            let mut c = (*credential(id, "p")).clone();
            c.metadata.insert("request_retry".into(), json!(retries));
            Arc::new(c)
        })
        .collect();
    for c in &credentials[..3] {
        capped.record_attempt(c);
    }
    assert!(capped.round_full());
    assert!(capped.next_round(&credentials));
    for c in &credentials[..3] {
        capped.record_attempt(c);
    }
    assert!(capped.next_round(&credentials));
    assert!(!capped.eligible(&credentials[0]));
    assert!(capped.eligible(&credentials[3]));
    capped.record_attempt(&credentials[3]);
    assert!(!capped.next_round(&credentials));
}

#[test]
fn cooldown_sibling_layers_match_go_and_do_not_promote_independent_deadline() {
    let scheduler = Scheduler::default();
    let mut c = (*credential("c", "claude")).clone();
    c.models = Arc::from([Arc::from("model-a"), Arc::from("model-b")]);
    scheduler.register(Arc::new(c)).unwrap();
    let now = Instant::now();
    let mut request = request("claude");
    request.model = Arc::from("model-b");
    let b = scheduler.acquire(&request, now).unwrap();
    request.model = Arc::from("model-a");
    let a = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        b,
        AttemptOutcome {
            status: Some(404),
            ..Default::default()
        },
        now,
    );
    scheduler.complete_at(
        a,
        AttemptOutcome {
            status: Some(429),
            credential_scoped: true,
            retry_after: Some(Duration::from_secs(300)),
            ..Default::default()
        },
        now,
    );
    let mut blocked = Vec::new();
    for model in ["model-a", "model-b"] {
        request.model = Arc::from(model);
        blocked.push(
            scheduler
                .acquire(&request, now + Duration::from_secs(360))
                .is_err(),
        );
    }
    assert_eq!(json!(blocked), fixture()["cooldown_sibling_after_6m"]);
    assert!(
        scheduler
            .acquire(&request, now + Duration::from_secs(43200))
            .is_ok()
    );
}

#[test]
fn stale_success_epoch_and_version_cannot_clear_new_cooldowns() {
    let scheduler = Scheduler::default();
    scheduler.register(credential("a", "p")).unwrap();
    let request = request("p");
    let now = Instant::now();
    let old_success = scheduler.acquire(&request, now).unwrap();
    let failure = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        failure,
        AttemptOutcome {
            status: Some(429),
            retry_after: Some(Duration::from_secs(120)),
            ..Default::default()
        },
        now,
    );
    scheduler.complete_at(
        old_success,
        AttemptOutcome {
            success: true,
            ..Default::default()
        },
        now,
    );
    assert_eq!(
        scheduler.acquire(&request, now).unwrap_err(),
        SelectionError::Cooldown {
            retry_after: Duration::from_secs(120)
        }
    );
    assert!(scheduler.reset_cooldown("a", None));
    let old = scheduler.acquire(&request, now).unwrap();
    assert!(scheduler.remove("a"));
    scheduler.register(credential("a", "p")).unwrap();
    let new = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        new,
        AttemptOutcome {
            status: Some(429),
            retry_after: Some(Duration::from_secs(60)),
            ..Default::default()
        },
        now,
    );
    scheduler.complete_at(
        old,
        AttemptOutcome {
            success: true,
            ..Default::default()
        },
        now,
    );
    assert!(scheduler.acquire(&request, now).is_err());
    scheduler.reset_cooldown("a", None);
    let old_version = scheduler.acquire(&request, now).unwrap();
    let current = scheduler.credential("a").unwrap();
    scheduler
        .adopt_refresh(&current, Arc::clone(&current))
        .unwrap();
    scheduler.complete_at(
        old_version,
        AttemptOutcome {
            status: Some(429),
            ..Default::default()
        },
        now,
    );
    assert!(scheduler.acquire(&request, now).is_ok());
    assert_eq!(
        scheduler
            .adopt_refresh(&current, current.clone())
            .unwrap_err(),
        SelectionError::StaleUpdate
    );
}

#[test]
fn quota_backoff_zero_hint_and_transient_zero_keep_source_distinctions() {
    let mut seconds = Vec::new();
    let mut levels = Vec::new();
    let mut level = 0;
    for _ in 0..14 {
        let (duration, next) = next_quota_cooldown(level);
        seconds.push(duration.as_secs());
        levels.push(next);
        level = next;
    }
    assert_eq!(json!(seconds), fixture()["quota_backoff_seconds"]);
    assert_eq!(json!(levels), fixture()["quota_backoff_levels"]);
    let scheduler = Scheduler::default();
    scheduler.register(credential("a", "p")).unwrap();
    let request = request("p");
    let now = Instant::now();
    let lease = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        lease,
        AttemptOutcome {
            status: Some(429),
            retry_after: Some(Duration::ZERO),
            ..Default::default()
        },
        now,
    );
    assert_eq!(
        scheduler.acquire(&request, now).unwrap_err(),
        SelectionError::Cooldown {
            retry_after: Duration::from_secs(10)
        }
    );
    scheduler.reset_cooldown("a", None);
    let lease = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        lease,
        AttemptOutcome {
            status: Some(429),
            transient_rate_limit: true,
            retry_after: Some(Duration::ZERO),
            ..Default::default()
        },
        now,
    );
    assert!(scheduler.acquire(&request, now).is_ok());
}

#[test]
fn capacity_is_shared_across_models_and_drop_releases_exactly_once() {
    let scheduler = Arc::new(Scheduler::default());
    let mut c = (*credential("a", "p")).clone();
    c.capacity = 1;
    c.models = Arc::from([Arc::from("m"), Arc::from("n")]);
    scheduler.register(Arc::new(c)).unwrap();
    let barrier = Arc::new(Barrier::new(9));
    let release = Arc::new(Barrier::new(9));
    let successes = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for i in 0..8 {
            let scheduler = &scheduler;
            let barrier = &barrier;
            let release = &release;
            let successes = &successes;
            scope.spawn(move || {
                let mut request = request("p");
                if i % 2 == 1 {
                    request.model = Arc::from("n")
                };
                barrier.wait();
                let lease = scheduler.acquire(&request, Instant::now());
                if lease.is_ok() {
                    successes.fetch_add(1, Ordering::Relaxed);
                }
                release.wait();
                drop(lease);
            });
        }
        barrier.wait();
        release.wait();
    });
    assert_eq!(successes.load(Ordering::Relaxed), 1);
    let request = request("p");
    let now = Instant::now();
    let lease = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        lease,
        AttemptOutcome {
            success: true,
            ..Default::default()
        },
        now,
    );
    assert!(scheduler.acquire(&request, now).is_ok());
}

#[test]
fn affinity_outweighs_recovered_priority_and_never_crosses_model_or_scope() {
    let scheduler = Scheduler::new(SchedulerConfig {
        affinity: AffinityConfig {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    });
    let mut low = (*credential("low", "p")).clone();
    low.priority = 1;
    low.models = Arc::from([Arc::from("m"), Arc::from("n")]);
    let mut high = (*credential("high", "p")).clone();
    high.priority = 2;
    scheduler
        .replace(vec![Arc::new(low), Arc::new(high)])
        .unwrap();
    let now = Instant::now();
    let mut request = request("p");
    let high = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        high,
        AttemptOutcome {
            status: Some(500),
            ..Default::default()
        },
        now,
    );
    request.session_id = Some(Arc::from("session"));
    assert_eq!(pick(&scheduler, &request, now), "low");
    assert_eq!(
        pick(&scheduler, &request, now + Duration::from_secs(61)),
        "low"
    );
    request.session_id = Some(Arc::from("cold"));
    assert_eq!(
        pick(&scheduler, &request, now + Duration::from_secs(61)),
        "high"
    );
    assert!(scheduler.alias_session("p", "session", Arc::from("child"), "m", now));
    request.session_id = Some(Arc::from("child"));
    assert_eq!(
        pick(&scheduler, &request, now + Duration::from_secs(61)),
        "low"
    );
    request.scope.credentials = Some(Arc::new([Arc::from("high")].into()));
    assert_eq!(
        pick(&scheduler, &request, now + Duration::from_secs(61)),
        "high"
    );
}

#[test]
fn failed_session_releases_only_its_own_affinity_binding() {
    let scheduler = Scheduler::new(SchedulerConfig {
        affinity: AffinityConfig {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    });
    scheduler
        .replace(vec![credential("a", "p"), credential("b", "p")])
        .unwrap();
    let now = Instant::now();
    let mut first = request("p");
    first.session_id = Some(Arc::from("session:first"));
    let failed = scheduler.acquire(&first, now).unwrap();
    assert_eq!(failed.credential.id.as_ref(), "a");

    let mut unrelated = request("p");
    unrelated.session_id = Some(Arc::from("session:unrelated"));
    let bound = scheduler.acquire(&unrelated, now).unwrap();
    assert_eq!(bound.credential.id.as_ref(), "b");
    drop(bound);

    scheduler.complete_at(
        failed,
        AttemptOutcome {
            status: Some(500),
            ..Default::default()
        },
        now,
    );
    assert_eq!(pick(&scheduler, &unrelated, now), "b");
}

#[test]
fn quota_only_affinity_preserves_transient_binding_and_never_policy_rejects_failover() {
    for policy in [RebindPolicy::Quota, RebindPolicy::Never] {
        let scheduler = Scheduler::new(SchedulerConfig {
            affinity: AffinityConfig {
                enabled: true,
                rebind: policy,
                ..Default::default()
            },
            ..Default::default()
        });
        scheduler
            .replace(vec![credential("a", "p"), credential("b", "p")])
            .unwrap();
        let now = Instant::now();
        let mut request = request("p");
        request.session_id = Some(Arc::from("s"));
        let lease = scheduler.acquire(&request, now).unwrap();
        assert_eq!(&*lease.credential.id, "a");
        scheduler.complete_at(
            lease,
            AttemptOutcome {
                status: Some(500),
                ..Default::default()
            },
            now,
        );
        assert_eq!(
            scheduler.acquire(&request, now).unwrap_err(),
            if policy == RebindPolicy::Never {
                SelectionError::SessionUnavailable
            } else {
                SelectionError::SessionRetry
            }
        );
        assert_eq!(
            pick(&scheduler, &request, now + Duration::from_secs(61)),
            "a"
        );
    }
}

#[test]
fn count_and_request_scoped_or_truncated_results_do_not_poison_credentials() {
    let scheduler = Scheduler::default();
    scheduler.register(credential("a", "p")).unwrap();
    let request = request("p");
    let now = Instant::now();
    for outcome in [
        AttemptOutcome {
            status: Some(429),
            request_scoped: true,
            ..Default::default()
        },
        AttemptOutcome {
            status: Some(500),
            stream_truncated: true,
            accepted: true,
            ..Default::default()
        },
        AttemptOutcome {
            status: None,
            error_code: Some(Arc::from("transient_transport")),
            ..Default::default()
        },
    ] {
        let lease = scheduler.acquire(&request, now).unwrap();
        scheduler.complete_at(lease, outcome, now);
        assert!(scheduler.acquire(&request, now).is_ok());
    }
    let count = scheduler.acquire(&request, now).unwrap();
    let failed = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        failed,
        AttemptOutcome {
            status: Some(429),
            ..Default::default()
        },
        now,
    );
    scheduler.complete_at(
        count,
        AttemptOutcome {
            success: true,
            count_tokens: true,
            ..Default::default()
        },
        now,
    );
    assert!(scheduler.acquire(&request, now).is_err());
}

#[test]
fn persisted_cooldown_roundtrip_and_disabled_credentials_keep_operator_state() {
    let now = Instant::now();
    let scheduler = Scheduler::default();
    scheduler.register(credential("a", "p")).unwrap();
    let request = request("p");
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
    let records = scheduler.cooldowns(now);
    let encoded = serde_json::to_vec(&records).unwrap();
    let records: Vec<oxyproxy_api::scheduler::CooldownRecord> =
        serde_json::from_slice(&encoded).unwrap();
    let restored = Scheduler::default();
    restored.register(credential("a", "p")).unwrap();
    restored.restore_cooldowns(&records, now);
    assert!(
        restored
            .acquire(&request, now + Duration::from_secs(119))
            .is_err()
    );
    assert!(
        restored
            .acquire(&request, now + Duration::from_secs(120))
            .is_ok()
    );
    let lease = restored
        .acquire(&request, now + Duration::from_secs(120))
        .unwrap();
    let mut disabled = (*restored.credential("a").unwrap()).clone();
    disabled.disabled = true;
    restored.register(Arc::new(disabled)).unwrap();
    restored.complete_at(
        lease,
        AttemptOutcome {
            success: true,
            ..Default::default()
        },
        now + Duration::from_secs(121),
    );
    assert!(
        restored
            .acquire(&request, now + Duration::from_secs(121))
            .is_err()
    );
}

#[test]
fn websocket_preference_precedes_priority_but_not_pins_or_affinity() {
    for provider in ["codex", "xai"] {
        for strategy in [
            Strategy::RoundRobin,
            Strategy::FillFirst,
            Strategy::WeightedRoundRobin,
        ] {
            let scheduler = Scheduler::new(SchedulerConfig {
                strategy,
                affinity: AffinityConfig {
                    enabled: true,
                    ..Default::default()
                },
                ..Default::default()
            });
            let mut http = (*credential("http", provider)).clone();
            http.priority = 10;
            let mut ws = (*credential("ws", provider)).clone();
            ws.attributes.insert("websockets".into(), "true".into());
            let mut zero = (*credential("zero", provider)).clone();
            zero.priority = 20;
            zero.attributes.insert("websockets".into(), "true".into());
            zero.attributes.insert("weight".into(), "0".into());
            scheduler
                .replace(vec![Arc::new(http), Arc::new(ws), Arc::new(zero)])
                .unwrap();
            let now = Instant::now();
            let mut selected = request(provider);
            selected.session_id = Some("bound-http".into());
            // Bind HTTP before switching the downstream transport.
            selected.scope.credentials = Some(Arc::new([Arc::from("http")].into()));
            assert_eq!(pick(&scheduler, &selected, now), "http");
            selected.scope = ScopeSnapshot::default();
            selected.transport = Some("ws".into());
            assert_eq!(pick(&scheduler, &selected, now), "http");
            selected.session_id = None;
            selected.pinned = Some("http".into());
            assert_eq!(pick(&scheduler, &selected, now), "http");
            selected.pinned = None;
            let session = oxyproxy_api::scheduler::SessionInfo::default();
            let (_, candidates) = scheduler
                .observe_plugin_candidates(&selected, &session, now)
                .unwrap();
            assert!(candidates.iter().all(|c| c.id.as_ref() != "http"));
            if strategy == Strategy::WeightedRoundRobin {
                assert_eq!(
                    candidates.iter().map(|c| c.id.as_ref()).collect::<Vec<_>>(),
                    ["ws"]
                );
                assert_eq!(pick(&scheduler, &selected, now), "ws");
            } else {
                assert_eq!(pick(&scheduler, &selected, now), "zero");
            }
            selected.excluded.insert("zero".into());
            assert_eq!(pick(&scheduler, &selected, now), "ws");
            assert_eq!(
                scheduler
                    .acquire_across_providers(
                        &[selected.clone(), selected.clone()],
                        &mut oxyproxy_api::scheduler::SessionInfo::default(),
                        now,
                    )
                    .unwrap()
                    .credential
                    .id
                    .as_ref(),
                "ws",
            );
            selected.excluded.insert("ws".into());
            assert_eq!(pick(&scheduler, &selected, now), "http");
        }
    }
}

#[test]
fn selector_reload_clears_explicit_and_lcp_bindings_but_model_policy_retains_them() {
    for change in ["strategy", "enabled", "ttl", "subagent", "rebind", "models"] {
        for implicit in [false, true] {
            let mut config = SchedulerConfig {
                affinity: AffinityConfig {
                    enabled: true,
                    ..Default::default()
                },
                ..Default::default()
            };
            let scheduler = Scheduler::new(config.clone());
            scheduler
                .replace(vec![credential("a", "p"), credential("b", "p")])
                .unwrap();
            let headers = if implicit {
                http::HeaderMap::new()
            } else {
                let mut headers = http::HeaderMap::new();
                headers.insert("x-session-id", http::HeaderValue::from_static("reload"));
                headers
            };
            let metadata = BTreeMap::from([("caller_scope".into(), json!("caller"))]);
            let body = br#"{"messages":[{"role":"user","content":"reload binding"}]}"#;
            let now = Instant::now();
            let mut session = scheduler.resolve_session(SessionInput {
                headers: &headers,
                body,
                metadata: &metadata,
                format: "openai",
                count_tokens: false,
            });
            assert_eq!(
                scheduler
                    .acquire_with_session(&request("p"), &mut session, now)
                    .unwrap()
                    .credential
                    .id
                    .as_ref(),
                "a"
            );
            match change {
                "strategy" => config.strategy = Strategy::WeightedRoundRobin,
                "enabled" => config.affinity.enabled = false,
                "ttl" => config.affinity.ttl += Duration::from_secs(1),
                "subagent" => config.affinity.subagent_affinity = false,
                "rebind" => config.affinity.rebind = RebindPolicy::Quota,
                "models" => {
                    config.affinity.never_models.insert("unrelated".into());
                }
                _ => unreachable!(),
            }
            scheduler.configure(config.clone());
            if change == "enabled" {
                config.affinity.enabled = true;
                scheduler.configure(config);
            }
            // A recovered higher-priority credential exposes whether the old binding survived.
            let mut b = (*credential("b", "p")).clone();
            b.priority = 10;
            scheduler.register(Arc::new(b)).unwrap();
            let mut session = scheduler.resolve_session(SessionInput {
                headers: &headers,
                body,
                metadata: &metadata,
                format: "openai",
                count_tokens: false,
            });
            assert_eq!(
                scheduler
                    .acquire_with_session(&request("p"), &mut session, now)
                    .unwrap()
                    .credential
                    .id
                    .as_ref(),
                if change == "models" { "a" } else { "b" },
                "{change}, implicit={implicit}"
            );
        }
    }
}

#[test]
fn mixed_provider_priority_rotation_weights_and_transport_match_pinned_scheduler() {
    let now = Instant::now();
    let mut session = oxyproxy_api::scheduler::SessionInfo::default();
    let mut requests = vec![request("codex"), request("xai")];
    for selected in &mut requests {
        selected.transport = Some("ws".into());
    }
    let scheduler = Scheduler::default();
    let mut high = (*credential("high", "xai")).clone();
    high.priority = 10;
    let mut low = (*credential("low", "codex")).clone();
    low.attributes.insert("websockets".into(), "true".into());
    scheduler
        .replace(vec![Arc::new(low), Arc::new(high)])
        .unwrap();
    assert_eq!(
        scheduler
            .acquire_across_providers(&requests, &mut session, now)
            .unwrap()
            .credential
            .id
            .as_ref(),
        "high"
    );
    let scheduler = Scheduler::default();
    scheduler
        .replace(vec![
            credential("a", "codex"),
            credential("b", "codex"),
            credential("c", "xai"),
        ])
        .unwrap();
    let trace: Vec<_> = (0..6)
        .map(|_| {
            scheduler
                .acquire_across_providers(&requests, &mut session, now)
                .unwrap()
                .credential
                .id
                .to_string()
        })
        .collect();
    assert_eq!(trace, ["a", "b", "c", "a", "b", "c"]);

    let scheduler = Scheduler::new(SchedulerConfig {
        strategy: Strategy::WeightedRoundRobin,
        ..Default::default()
    });
    let mut a = (*credential("a", "codex")).clone();
    a.weight = 3;
    let mut zero = (*credential("zero", "xai")).clone();
    zero.attributes.insert("weight".into(), "0".into());
    scheduler
        .replace(vec![Arc::new(a), credential("b", "xai"), Arc::new(zero)])
        .unwrap();
    let trace: Vec<_> = (0..8)
        .map(|_| {
            scheduler
                .acquire_across_providers(&requests, &mut session, now)
                .unwrap()
                .credential
                .id
                .to_string()
        })
        .collect();
    assert_eq!(trace.iter().filter(|id| id.as_str() == "a").count(), 6);
    assert_eq!(trace.iter().filter(|id| id.as_str() == "b").count(), 2);
    for request in &mut requests {
        request.pinned = Some("b".into());
    }
    assert_eq!(
        scheduler
            .acquire_across_providers(&requests, &mut session, now)
            .unwrap()
            .credential
            .id
            .as_ref(),
        "b"
    );
    requests[0].pinned = None;
    assert_eq!(
        scheduler
            .acquire_across_providers(&requests[..1], &mut session, now)
            .unwrap()
            .credential
            .id
            .as_ref(),
        "a"
    );
}

#[test]
fn mixed_weighted_pins_do_not_charge_the_provider_local_pool() {
    let scheduler = Scheduler::new(SchedulerConfig {
        strategy: Strategy::WeightedRoundRobin,
        ..Default::default()
    });
    scheduler
        .replace(vec![
            credential("a", "p"),
            credential("b", "p"),
            credential("c", "q"),
        ])
        .unwrap();
    let now = Instant::now();
    let mut session = oxyproxy_api::scheduler::SessionInfo::default();
    let mut requests = [request("p"), request("q")];
    for selected in &mut requests {
        selected.pinned = Some("b".into());
    }
    for _ in 0..2 {
        assert_eq!(
            scheduler
                .acquire_across_providers(&requests, &mut session, now)
                .unwrap()
                .credential
                .id
                .as_ref(),
            "b"
        );
    }
    requests[0].pinned = None;
    let trace: Vec<_> = (0..2)
        .map(|_| {
            scheduler
                .acquire_across_providers(&requests[..1], &mut session, now)
                .unwrap()
                .credential
                .id
                .to_string()
        })
        .collect();
    assert_eq!(trace, ["a", "b"]);
}

#[test]
fn mixed_never_binding_refuses_failover_when_its_provider_has_no_ready_credentials() {
    for implicit in [false, true] {
        for unavailable in ["quota", "capacity", "disabled"] {
            let scheduler = Scheduler::new(SchedulerConfig {
                affinity: AffinityConfig {
                    enabled: true,
                    rebind: RebindPolicy::Never,
                    ..Default::default()
                },
                ..Default::default()
            });
            let mut bound = (*credential("bound", "p")).clone();
            bound.capacity = 1;
            scheduler
                .replace(vec![Arc::new(bound), credential("other", "q")])
                .unwrap();
            let now = Instant::now();
            let mut headers = http::HeaderMap::new();
            if !implicit {
                headers.insert(
                    "x-session-id",
                    http::HeaderValue::from_static("strict-mixed"),
                );
            }
            let metadata = BTreeMap::from([("caller_scope".into(), json!("caller"))]);
            let body = br#"{"messages":[{"role":"user","content":"keep this account"}]}"#;
            let mut session = scheduler.resolve_session(SessionInput {
                headers: &headers,
                body,
                metadata: &metadata,
                format: "openai",
                count_tokens: false,
            });
            let lease = scheduler
                .acquire_with_session(&request("p"), &mut session, now)
                .unwrap();
            let held = if unavailable == "capacity" {
                Some(lease)
            } else {
                scheduler.complete_at(
                    lease,
                    AttemptOutcome {
                        status: Some(429),
                        retry_after: Some(Duration::from_secs(60)),
                        ..Default::default()
                    },
                    now,
                );
                if unavailable == "disabled" {
                    let mut bound = (*scheduler.credential("bound").unwrap()).clone();
                    bound.disabled = true;
                    scheduler.register(Arc::new(bound)).unwrap();
                }
                None
            };
            // Resolve fresh input so the implicit case must recover its LCP authority.
            let mut session = scheduler.resolve_session(SessionInput {
                headers: &headers,
                body,
                metadata: &metadata,
                format: "openai",
                count_tokens: false,
            });
            assert_eq!(
                scheduler
                    .acquire_across_providers(&[request("p"), request("q")], &mut session, now,)
                    .unwrap_err(),
                SelectionError::SessionUnavailable,
                "implicit={implicit}/{unavailable}"
            );
            drop(held);
            assert_eq!(pick(&scheduler, &request("q"), now), "other");
        }
    }
}

#[test]
fn mixed_provider_affinity_survives_recovered_global_priority() {
    let scheduler = Scheduler::new(SchedulerConfig {
        affinity: AffinityConfig {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    });
    scheduler
        .replace(vec![credential("bound", "p"), credential("other", "q")])
        .unwrap();
    let now = Instant::now();
    let mut session = oxyproxy_api::scheduler::SessionInfo::default();
    let mut requests = vec![request("p"), request("q")];
    for request in &mut requests {
        request.session_id = Some("session".into());
    }
    assert_eq!(
        scheduler
            .acquire_across_providers(&requests, &mut session, now)
            .unwrap()
            .credential
            .id
            .as_ref(),
        "bound"
    );
    let mut other = (*credential("other", "q")).clone();
    other.priority = 10;
    scheduler.register(Arc::new(other)).unwrap();
    assert_eq!(
        scheduler
            .acquire_across_providers(&requests, &mut session, now)
            .unwrap()
            .credential
            .id
            .as_ref(),
        "bound"
    );
    for request in &mut requests {
        request.session_id = None;
    }
    assert_eq!(
        scheduler
            .acquire_across_providers(&requests, &mut session, now)
            .unwrap()
            .credential
            .id
            .as_ref(),
        "other"
    );
}

#[test]
fn empty_groups_zero_weights_validation_and_websocket_preference() {
    let scheduler = Scheduler::new(SchedulerConfig {
        strategy: Strategy::WeightedRoundRobin,
        ..Default::default()
    });
    let mut a = (*credential("a", "codex")).clone();
    a.attributes.insert("weight".into(), "0".into());
    let mut b = (*credential("b", "codex")).clone();
    b.attributes.insert("websockets".into(), "true".into());
    scheduler.replace(vec![Arc::new(a), Arc::new(b)]).unwrap();
    let now = Instant::now();
    let mut request = request("codex");
    request.transport = Some(Arc::from("ws"));
    assert_eq!(pick(&scheduler, &request, now), "b");
    request.scope.credentials = Some(Arc::new(HashSet::new()));
    assert!(scheduler.acquire(&request, now).is_err());
    let mut invalid = (*credential("invalid", "codex")).clone();
    invalid.attributes.insert("weight".into(), "1000001".into());
    assert_eq!(
        scheduler.register(Arc::new(invalid)).unwrap_err(),
        SelectionError::InvalidWeight
    );
}

#[test]
fn explicit_session_resolution_matches_go_header_body_and_alias_fixtures() {
    use oxyproxy_api::scheduler::{SessionInput, resolve_session};
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/scheduler/session.json")).unwrap();
    let metadata = BTreeMap::new();
    for case in oracle["cases"].as_array().unwrap() {
        let mut headers = http::HeaderMap::new();
        for (name, value) in case["headers"].as_object().unwrap() {
            headers.insert(
                http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                http::HeaderValue::from_str(value.as_str().unwrap()).unwrap(),
            );
        }
        let info = resolve_session(SessionInput {
            headers: &headers,
            body: case["body"].as_str().unwrap().as_bytes(),
            metadata: &metadata,
            format: "openai",
            count_tokens: false,
        });
        let expected = &case["info"];
        assert_eq!(
            info.session_id.as_deref(),
            expected["session_id"].as_str(),
            "{}",
            case["name"]
        );
        assert_eq!(
            info.parent_session_id.as_deref(),
            expected["parent_session_id"].as_str(),
            "{}",
            case["name"]
        );
        assert_eq!(
            info.client_type.as_ref(),
            expected["client_type"].as_str().unwrap(),
            "{}",
            case["name"]
        );
        assert_eq!(
            info.agent_name.as_ref(),
            expected["agent_name"].as_str().unwrap(),
            "{}",
            case["name"]
        );
        assert_eq!(
            info.is_fork,
            expected["is_fork"].as_bool().unwrap_or(false),
            "{}",
            case["name"]
        );
        assert_eq!(
            info.is_subagent,
            expected["is_subagent"].as_bool().unwrap_or(false),
            "{}",
            case["name"]
        );
        assert_eq!(
            json!(info.aliases),
            expected
                .get("alias_session_ids")
                .cloned()
                .unwrap_or(json!([])),
            "{}",
            case["name"]
        );
    }
}

#[test]
fn canonical_turn_fingerprints_and_lcp_fork_ids_match_go() {
    use oxyproxy_api::scheduler::lcp::{PrefixMatcher, canonical_turns, turn_fingerprint};
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/scheduler/session.json")).unwrap();
    for case in oracle["canonical"].as_array().unwrap() {
        let body: Value = serde_json::from_str(case["body"].as_str().unwrap()).unwrap();
        let fingerprints: Vec<_> = canonical_turns(case["format"].as_str().unwrap(), &body)
            .iter()
            .map(turn_fingerprint)
            .collect();
        assert_eq!(
            json!(fingerprints),
            case["fingerprints"],
            "{}",
            case["name"]
        );
    }
    let turns = |texts: &[&str]| {
        let mut messages = vec![json!({"role":"system","content":"system"})];
        for (i, text) in texts.iter().enumerate() {
            messages.push(json!({"role":if i%2==0{"user"}else{"assistant"},"content":text}));
        }
        canonical_turns("openai", &json!({"messages":messages}))
    };
    let now = Instant::now();
    let mut matcher = PrefixMatcher::default();
    let (fingerprints, minimum, tails, environment) =
        PrefixMatcher::prepare(&turns(&["one", "answer", "two", "answer2"]));
    let root = matcher
        .bind(
            Arc::from("lcp:v1::p::m::caller"),
            fingerprints,
            minimum,
            tails,
            environment,
            Arc::from("a"),
            None,
            0,
            now,
        )
        .unwrap();
    assert_eq!(
        root.session_id.as_ref(),
        oracle["root_session"].as_str().unwrap()
    );
    let (fingerprints, minimum, tails, environment) =
        PrefixMatcher::prepare(&turns(&["one", "different"]));
    let fork = matcher
        .lookup(
            "lcp:v1::p::m::caller",
            &fingerprints,
            minimum,
            &tails,
            &environment,
            now,
        )
        .unwrap();
    assert!(fork.is_fork);
    assert_eq!(fork.prefix_length, 2);
    assert_eq!(
        fork.session_id.as_ref(),
        oracle["fork"]["session_id"].as_str().unwrap()
    );
    assert_eq!(
        fork.parent_session_id.as_deref(),
        oracle["fork"]["parent_session_id"].as_str()
    );
    matcher.invalidate("a");
    assert!(
        matcher
            .bind(
                Arc::from("lcp:v1::p::m::caller"),
                fingerprints,
                minimum,
                tails,
                environment,
                Arc::from("a"),
                None,
                0,
                now
            )
            .is_none()
    );
}

#[test]
fn per_turn_lcp_and_explicit_parent_honor_scope_and_count_bypasses_bindings() {
    use oxyproxy_api::scheduler::SessionInput;
    let scheduler = Scheduler::new(SchedulerConfig {
        affinity: AffinityConfig {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    });
    scheduler
        .replace(vec![credential("a", "p"), credential("b", "p")])
        .unwrap();
    let headers = http::HeaderMap::new();
    let mut metadata = BTreeMap::new();
    metadata.insert("caller_scope".into(), json!("caller"));
    let body = br#"{"messages":[{"role":"user","content":"hello"}]}"#;
    let now = Instant::now();
    let mut request = request("p");
    let mut first = scheduler.resolve_session(SessionInput {
        headers: &headers,
        body,
        metadata: &metadata,
        format: "openai",
        count_tokens: false,
    });
    let lease = scheduler
        .acquire_with_session(&request, &mut first, now)
        .unwrap();
    assert_eq!(lease.credential.id.as_ref(), "a");
    drop(lease);
    assert!(first.session_id.as_deref().unwrap().starts_with("lcp:v1:"));
    let mut next = scheduler.resolve_session(SessionInput {
        headers: &headers,
        body,
        metadata: &metadata,
        format: "openai",
        count_tokens: false,
    });
    assert_eq!(
        scheduler
            .acquire_with_session(&request, &mut next, now)
            .unwrap()
            .credential
            .id
            .as_ref(),
        "a"
    );
    assert_eq!(first.session_id, next.session_id);
    request.scope.credentials = Some(Arc::new([Arc::from("b")].into()));
    assert_eq!(
        scheduler
            .acquire_with_session(&request, &mut next, now)
            .unwrap()
            .credential
            .id
            .as_ref(),
        "b"
    );
    request.scope = ScopeSnapshot::default();
    assert_eq!(
        scheduler
            .lookup_affinity_for_caller(
                "p",
                "m",
                next.session_id.as_deref().unwrap(),
                "caller",
                &request.scope,
                now,
            )
            .credential
            .unwrap()
            .id
            .as_ref(),
        "b"
    );
    let mut count = scheduler.resolve_session(SessionInput {
        headers: &headers,
        body,
        metadata: &metadata,
        format: "openai",
        count_tokens: true,
    });
    count.session_id = next.session_id.clone();
    // CPA shares the route cursor: the restricted pick advanced it to b, so count wraps to a.
    assert_eq!(
        scheduler
            .acquire_with_session(&request, &mut count, now)
            .unwrap()
            .credential
            .id
            .as_ref(),
        "a"
    );
    assert_eq!(
        scheduler
            .acquire_with_session(&request, &mut next, now)
            .unwrap()
            .credential
            .id
            .as_ref(),
        "b"
    );
    let mut headers = http::HeaderMap::new();
    headers.insert("x-session-id", http::HeaderValue::from_static("parent"));
    let mut parent = scheduler.resolve_session(SessionInput {
        headers: &headers,
        body: b"{}",
        metadata: &metadata,
        format: "openai",
        count_tokens: false,
    });
    let id = scheduler
        .acquire_with_session(&request, &mut parent, now)
        .unwrap()
        .credential
        .id
        .clone();
    let mut child = scheduler.resolve_session(SessionInput {
        headers: &headers,
        body: br#"{"metadata":{"agent_id":"child"}}"#,
        metadata: &metadata,
        format: "openai",
        count_tokens: false,
    });
    assert_eq!(
        scheduler
            .acquire_with_session(&request, &mut child, now)
            .unwrap()
            .credential
            .id,
        id
    );
}

#[test]
fn credential_scoped_transient_quota_and_force_rules_keep_precedence() {
    let scheduler = Scheduler::default();
    scheduler.register(credential("a", "p")).unwrap();
    let request = request("p");
    let now = Instant::now();
    let lease = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        lease,
        AttemptOutcome {
            status: Some(429),
            credential_scoped: true,
            transient_rate_limit: true,
            retry_after: Some(Duration::ZERO),
            ..Default::default()
        },
        now,
    );
    assert_eq!(
        scheduler.acquire(&request, now).unwrap_err(),
        SelectionError::Cooldown {
            retry_after: Duration::from_secs(10)
        }
    );
    scheduler.reset_cooldown("a", None);
    let lease = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        lease,
        AttemptOutcome {
            status: Some(404),
            count_tokens: true,
            ..Default::default()
        },
        now,
    );
    assert!(scheduler.acquire(&request, now).is_ok());
    let lease = scheduler.acquire(&request, now).unwrap();
    scheduler.complete_at(
        lease,
        AttemptOutcome {
            status: Some(429),
            request_scoped: true,
            error_code: Some(Arc::from("force_cooldown")),
            retry_after: Some(Duration::from_secs(30)),
            ..Default::default()
        },
        now,
    );
    assert!(scheduler.acquire(&request, now).is_err());
    assert_eq!(oxyproxy_api::scheduler::canonical_model("(high)"), "(high)");
}

#[test]
fn affinity_observation_preserves_capacity_rotation_and_expiry() {
    let scheduler = Scheduler::new(SchedulerConfig {
        affinity: AffinityConfig {
            enabled: true,
            ttl: Duration::from_secs(10),
            ..Default::default()
        },
        ..Default::default()
    });
    let mut a = (*credential("a", "p")).clone();
    a.capacity = 1;
    scheduler
        .replace(vec![Arc::new(a), credential("b", "p")])
        .unwrap();
    let now = Instant::now();
    let mut selected = request("p");
    selected.session_id = Some(Arc::from("session:observed"));
    let lease = scheduler.acquire(&selected, now).unwrap();
    for offset in [0, 5, 9] {
        let observed = scheduler.lookup_affinity(
            "p",
            "m",
            "observed",
            &selected.scope,
            now + Duration::from_secs(offset),
        );
        assert_eq!(observed.status, "bound");
        assert_eq!(observed.credential.unwrap().id, lease.credential.id);
    }
    assert_eq!(
        scheduler
            .lookup_affinity(
                "p",
                "m",
                "observed",
                &selected.scope,
                now + Duration::from_secs(10)
            )
            .status,
        "unbound"
    );
    drop(lease);
    assert_eq!(pick(&scheduler, &request("p"), now), "b");
}

#[test]
fn source_cooldown_wire_restore_restart_and_tombstone_match_go() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/scheduler/durable.json")).unwrap();
    let now = Instant::now();
    let wall: chrono::DateTime<chrono::Utc> =
        serde_json::from_value(fixture["now"].clone()).unwrap();
    let scheduler = Scheduler::default();
    for id in ["a", "b"] {
        let mut credential = (*credential(id, "p")).clone();
        credential.models = vec![Arc::from("m"), Arc::from("n")].into();
        scheduler.register(Arc::new(credential)).unwrap();
    }
    scheduler
        .restore_cooldown_state(fixture["input"].as_array().unwrap(), now, wall)
        .unwrap();
    assert_eq!(
        serde_json::to_value(scheduler.cooldown_state(now, wall)).unwrap(),
        fixture["restored"]
    );
    for event in fixture["events"].as_array().unwrap() {
        let offset = event["seconds"].as_u64().unwrap();
        for id in ["a", "b"] {
            for model in ["m", "n"] {
                let mut selected = request("p");
                selected.model = Arc::from(model);
                selected.pinned = Some(Arc::from(id));
                let blocked = scheduler
                    .acquire(&selected, now + Duration::from_secs(offset))
                    .is_err();
                assert_eq!(
                    blocked,
                    event[format!("{id}:{model}")],
                    "offset {offset}, {id}/{model}"
                );
            }
        }
    }
    let restarted = Scheduler::default();
    restarted.replace(scheduler.credentials()).unwrap();
    let offset = Duration::from_secs(121);
    restarted
        .restore_cooldown_state(
            &scheduler.cooldown_state(now, wall),
            now + offset,
            wall + chrono::Duration::seconds(121),
        )
        .unwrap();
    for event in fixture["restart_events"].as_array().unwrap() {
        let offset = event["seconds"].as_u64().unwrap();
        for model in ["m", "n"] {
            let mut selected = request("p");
            selected.model = Arc::from(model);
            selected.pinned = Some(Arc::from("a"));
            assert_eq!(
                restarted
                    .acquire(&selected, now + Duration::from_secs(offset))
                    .is_err(),
                event[model]
            );
        }
    }
    for id in ["a", "b"] {
        assert!(scheduler.reset_cooldown(id, None));
    }
    assert_eq!(
        scheduler.cooldown_state(now, wall).len(),
        fixture["tombstone_count"].as_u64().unwrap() as usize
    );
}

#[test]
fn source_observational_ambiguity_and_resource_scope_match_go() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/compat/scheduler/durable.json")).unwrap();
    let scheduler = Scheduler::new(SchedulerConfig {
        affinity: AffinityConfig {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    });
    scheduler
        .replace(vec![credential("a", "p"), credential("b", "p")])
        .unwrap();
    let now = Instant::now();
    for (session, id) in [("session:observe", "a"), ("claude:observe", "b")] {
        let mut selected = request("p");
        selected.session_id = Some(Arc::from(session));
        selected.pinned = Some(Arc::from(id));
        drop(scheduler.acquire(&selected, now).unwrap());
    }
    let scope = ScopeSnapshot::default();
    for event in fixture["observations"].as_array().unwrap() {
        let observed =
            scheduler.lookup_affinity("p", "m", event["session"].as_str().unwrap(), &scope, now);
        assert_eq!(observed.status, event["status"]);
        assert_eq!(
            observed
                .credential
                .as_ref()
                .map_or("", |credential| credential.id.as_ref()),
            event["auth_id"]
        );
    }
    let filtered = ScopeSnapshot {
        credentials: Some(Arc::new(HashSet::from([Arc::from("b")]))),
        ..Default::default()
    };
    let observed = scheduler.lookup_affinity("p", "m", "observe", &filtered, now);
    assert_eq!(observed.status, "bound");
    assert_eq!(observed.credential.unwrap().id.as_ref(), "b");
}

#[test]
fn source_lookup_caller_namespace_case_colons_and_antigravity_latest_are_read_only() {
    let scheduler = Scheduler::new(SchedulerConfig {
        affinity: AffinityConfig {
            enabled: true,
            ..Default::default()
        },
        ..Default::default()
    });
    let now = Instant::now();
    let mut c = (*credential("a", "p")).clone();
    c.models = vec![Arc::from("team::ModelA")].into();
    scheduler.register(Arc::new(c)).unwrap();
    let metadata = BTreeMap::from([("caller_scope".into(), serde_json::json!("caller-a"))]);
    let headers = http::HeaderMap::new();
    let mut session = scheduler.resolve_session(SessionInput { headers:&headers, body:br#"{"messages":[{"role":"system","content":"system"},{"role":"user","content":"turn"}]}"#, metadata:&metadata, format:"openai", count_tokens:false });
    let mut selected = request("p");
    selected.model = Arc::from("team::ModelA");
    drop(
        scheduler
            .acquire_with_session(&selected, &mut session, now)
            .unwrap(),
    );
    let id = session.session_id.unwrap();
    for (caller, model, expected) in [
        ("caller-a", "team::ModelA", "bound"),
        ("caller-b", "team::ModelA", "unbound"),
        ("", "team::ModelA", "unbound"),
        ("caller-a", "team", "unbound"),
        ("caller-a", "team::modela", "unbound"),
    ] {
        assert_eq!(
            scheduler
                .lookup_affinity_for_caller("p", model, &id, caller, &selected.scope, now)
                .status,
            expected
        );
    }
    for id in ["ag-a", "ag-b"] {
        let mut c = (*credential(id, "antigravity")).clone();
        c.models = vec![Arc::from("m"), Arc::from("n")].into();
        scheduler.register(Arc::new(c)).unwrap();
    }
    for (model, id) in [("m", "ag-a"), ("n", "ag-b")] {
        let mut selected = request("antigravity");
        selected.model = Arc::from(model);
        selected.pinned = Some(Arc::from(id));
        selected.session_id = Some(Arc::from("session:latest"));
        drop(scheduler.acquire(&selected, now).unwrap());
    }
    assert_eq!(
        scheduler
            .lookup_affinity("antigravity", "m", "latest", &ScopeSnapshot::default(), now)
            .credential
            .unwrap()
            .id
            .as_ref(),
        "ag-b"
    );
}

#[test]
fn source_restore_preserves_exact_force_and_fences_pre_restore_success() {
    let now = Instant::now();
    let wall = chrono::Utc::now();
    let scheduler = Scheduler::default();
    scheduler.register(credential("a", "p")).unwrap();
    let selected = request("p");
    let earlier = scheduler.acquire(&selected, now).unwrap();
    let record = serde_json::json!({"provider":"p","auth_id":"a","model":"m","status":"cooling",
        "next_retry_after": wall + chrono::Duration::seconds(120), "updated_at":wall,
        "last_error":{"code":"force_cooldown","message":"force","http_status":503,"retryable":true},
        "force_cooldown_evaluated":true,"force_cooldown_until":wall + chrono::Duration::seconds(30),
        "non_quota_cooldown_until":wall + chrono::Duration::seconds(120),
        "quota":{"exceeded":false,"next_recover_at":"0001-01-01T00:00:00Z"}});
    scheduler
        .restore_cooldown_state(&[record], now, wall)
        .unwrap();
    scheduler.complete_at(
        earlier,
        AttemptOutcome {
            success: true,
            ..Default::default()
        },
        now,
    );
    assert!(scheduler.acquire(&selected, now).is_err());
    scheduler.configure(SchedulerConfig {
        disable_cooling: true,
        ..Default::default()
    });
    assert!(
        scheduler
            .acquire(&selected, now + Duration::from_secs(29))
            .is_err()
    );
    assert!(
        scheduler
            .acquire(&selected, now + Duration::from_secs(30))
            .is_ok()
    );
    assert!(
        scheduler
            .cooldown_state(
                now + Duration::from_secs(30),
                wall + chrono::Duration::seconds(30)
            )
            .is_empty()
    );
}

#[test]
fn source_claude_rejected_signals_survive_restart_without_passive_header_overwrite() {
    let scheduler = Scheduler::default();
    scheduler.register(credential("a", "claude")).unwrap();
    let now = Instant::now();
    let wall = chrono::Utc::now();
    let selected = request("claude");
    let lease = scheduler.acquire(&selected, now).unwrap();
    let mut headers = http::HeaderMap::new();
    headers.insert(
        "anthropic-ratelimit-unified-status",
        "rejected".parse().unwrap(),
    );
    headers.insert(
        "anthropic-ratelimit-unified-5h-reset",
        "2030-01-01T00:00:00Z".parse().unwrap(),
    );
    headers.insert("authorization", "Bearer never-persist".parse().unwrap());
    scheduler.complete_at(
        lease,
        AttemptOutcome {
            status: Some(429),
            retry_after: Some(Duration::from_secs(120)),
            response_headers: headers,
            ..Default::default()
        },
        now,
    );
    let records = scheduler.cooldown_state(now, wall);
    let model = records
        .iter()
        .find(|record| record["model"] == "m")
        .unwrap();
    assert_eq!(
        model["cooldown_signals"]["Anthropic-Ratelimit-Unified-Status"],
        "rejected"
    );
    assert_eq!(model["cooldown_signals"].as_object().unwrap().len(), 2);
    assert!(
        !serde_json::to_string(&records)
            .unwrap()
            .contains("never-persist")
    );
    let restarted = Scheduler::default();
    restarted.replace(scheduler.credentials()).unwrap();
    restarted
        .restore_cooldown_state(&records, now, wall)
        .unwrap();
    let restored = restarted.cooldown_state(now, wall);
    assert_eq!(
        restored
            .iter()
            .find(|record| record["model"] == "m")
            .unwrap()["cooldown_signals"],
        model["cooldown_signals"]
    );
}

#[test]
fn source_restore_is_atomic_on_decode_and_reset_blocks_stale_snapshot_revival() {
    let now = Instant::now();
    let wall = chrono::Utc::now();
    let scheduler = Scheduler::default();
    scheduler.register(credential("a", "p")).unwrap();
    let record = serde_json::json!({"provider":"p","auth_id":"a","model":"m",
        "next_retry_after":wall + chrono::Duration::seconds(120),
        "updated_at":wall - chrono::Duration::seconds(10),
        "quota":{"exceeded":true,"reason":"quota","next_recover_at":wall + chrono::Duration::seconds(120)}});
    let mut malformed = record.clone();
    malformed["quota"]["next_recover_at"] = serde_json::json!("not-time");
    assert!(
        scheduler
            .restore_cooldown_state(&[record.clone(), malformed], now, wall)
            .is_err()
    );
    assert!(scheduler.acquire(&request("p"), now).is_ok());
    scheduler
        .restore_cooldown_state(&[record.clone()], now, wall)
        .unwrap();
    assert!(scheduler.acquire(&request("p"), now).is_err());
    scheduler.reset_cooldown("a", None);
    scheduler
        .restore_cooldown_state(&[record], now, wall)
        .unwrap();
    assert!(scheduler.acquire(&request("p"), now).is_ok());
    assert!(scheduler.cooldown_state(now, wall).is_empty());
}

#[test]
fn continuity_observes_ready_and_quota_across_priorities_without_secrets() {
    let scheduler = Scheduler::default();
    let now = Instant::now();
    for (id, priority) in [("b", 20), ("a", 20), ("low", -1)] {
        let mut c = (*credential(id, "codex")).clone();
        c.priority = priority;
        c.status = Arc::from("active");
        c.attributes.insert("plan_type".into(), "plus".into());
        for key in [
            "api_key",
            "Access-Token",
            "client.secret",
            "auth header",
            "ProxyURL",
            "storage",
        ] {
            c.attributes.insert(key.into(), "must-not-escape".into());
        }
        c.metadata
            .insert("token".into(), json!({"access_token":"hidden"}));
        scheduler.register(Arc::new(c)).unwrap();
    }
    let mut selected = request("codex");
    selected.pinned = Some(Arc::from("a"));
    let lease = scheduler.acquire(&selected, now).unwrap();
    scheduler.complete_at(
        lease,
        AttemptOutcome {
            status: Some(429),
            credential_scoped: true,
            retry_after: Some(Duration::from_secs(120)),
            ..Default::default()
        },
        now,
    );
    selected.pinned = None;
    let observed = scheduler.observe_codex_continuity(&selected, Default::default(), now);
    assert_eq!(
        observed
            .iter()
            .map(|c| (c.id.as_ref(), c.priority))
            .collect::<Vec<_>>(),
        [("a", 20), ("b", 20), ("low", -1)]
    );
    assert_eq!(
        observed[0].quota_deadline,
        Some(now + Duration::from_secs(120))
    );
    assert_eq!(
        observed[0].cooldown_reason,
        Some(CooldownReason::CredentialQuota)
    );
    assert_eq!(observed[1].quota_deadline, None);
    for candidate in &observed {
        assert_eq!(candidate.provider.as_ref(), "codex");
        assert_eq!(candidate.status.as_ref(), "active");
        assert_eq!(
            candidate.attributes,
            BTreeMap::from([("plan_type".into(), "plus".into())])
        );
    }
    selected.pinned = Some(Arc::from("b"));
    let lease = scheduler.acquire(&selected, now).unwrap();
    scheduler.complete_at(
        lease,
        AttemptOutcome {
            status: Some(429),
            retry_after: Some(Duration::from_secs(60)),
            ..Default::default()
        },
        now,
    );
    selected.pinned = None;
    let model_quota = scheduler.observe_codex_continuity(&selected, Default::default(), now);
    assert_eq!(model_quota[1].cooldown_reason, Some(CooldownReason::Quota));
    assert_eq!(
        model_quota[1].quota_deadline,
        Some(now + Duration::from_secs(60))
    );
    let recovered = scheduler.observe_codex_continuity(
        &selected,
        Default::default(),
        now + Duration::from_secs(120),
    );
    assert!(recovered.iter().all(|c| c.quota_deadline.is_none()));
}

#[test]
fn continuity_honors_scope_model_pin_exclusions_and_request_eligibility() {
    let scheduler = Scheduler::new(SchedulerConfig {
        strategy: Strategy::WeightedRoundRobin,
        retry: RetryConfig {
            request_retry: 1,
            ..Default::default()
        },
        ..Default::default()
    });
    for id in [
        "oauth",
        "api",
        "free",
        "disabled",
        "status-disabled",
        "zero",
        "negative",
        "other-model",
        "unavailable",
    ] {
        let mut c = (*credential(id, "codex")).clone();
        c.attributes.insert("auth_kind".into(), "oauth2".into());
        match id {
            "oauth" => {
                c.metadata.insert("request_retry".into(), json!("2"));
            }
            "api" => {
                c.attributes.insert("auth_kind".into(), "api-key".into());
            }
            "free" => {
                c.attributes.insert("plan_type".into(), " FREE ".into());
            }
            "disabled" => c.disabled = true,
            "status-disabled" => c.status = Arc::from("disabled"),
            "zero" => {
                c.attributes.insert("weight".into(), "0".into());
            }
            "negative" => {
                c.attributes.insert("weight".into(), "-2".into());
            }
            "other-model" => c.models = Arc::from([Arc::from("n")]),
            "unavailable" => c.unavailable = true,
            _ => {}
        }
        scheduler.register(Arc::new(c)).unwrap();
    }
    scheduler
        .register(credential("other-provider", "claude"))
        .unwrap();
    let mut selected = request("codex");
    selected.model = Arc::from("m(high)");
    let ids = |selected: &SelectionRequest, options| {
        scheduler
            .observe_codex_continuity(selected, options, Instant::now())
            .into_iter()
            .map(|c| c.id.to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&selected, Default::default()), ["api", "free", "oauth"]);
    let options = ContinuityObservationOptions {
        required_auth_kind: Some(CandidateAuthKind::OAuth),
        disallow_free_auth: true,
        credential_policy: Some(CandidateCredentialPolicy::CodexAlphaSearchV1),
        ..Default::default()
    };
    assert_eq!(ids(&selected, options), ["oauth"]);
    assert_eq!(
        ids(
            &selected,
            ContinuityObservationOptions {
                required_auth_kind: Some(CandidateAuthKind::ApiKey),
                ..Default::default()
            }
        ),
        ["api"]
    );
    assert_eq!(
        ids(
            &selected,
            ContinuityObservationOptions {
                retry_round: Some(2),
                ..Default::default()
            }
        ),
        ["oauth"]
    );
    assert!(
        ids(
            &selected,
            ContinuityObservationOptions {
                retry_round: Some(3),
                ..Default::default()
            }
        )
        .is_empty()
    );
    assert!(
        ids(
            &selected,
            ContinuityObservationOptions {
                decisions_route: true,
                ..Default::default()
            }
        )
        .is_empty()
    );
    selected.scope.credentials = Some(Arc::new(
        [Arc::from("api"), Arc::from("other-provider")].into(),
    ));
    assert_eq!(ids(&selected, Default::default()), ["api"]);
    selected.pinned = Some(Arc::from("oauth"));
    assert!(ids(&selected, Default::default()).is_empty());
    selected.pinned = Some(Arc::from("api"));
    assert_eq!(ids(&selected, Default::default()), ["api"]);
    selected.excluded.insert(Arc::from("api"));
    assert!(ids(&selected, Default::default()).is_empty());
    selected.excluded.clear();
    selected.scope.providers = Some(Arc::new([Arc::from("claude")].into()));
    assert!(ids(&selected, Default::default()).is_empty());
    selected.scope = Default::default();
    selected.pinned = None;
    selected.provider = Arc::from("claude");
    assert!(ids(&selected, Default::default()).is_empty());
}

#[test]
fn continuity_excludes_overlapping_nonquota_shadows_and_force_blocks() {
    let scheduler = Scheduler::default();
    let now = Instant::now();
    let wall = chrono::Utc::now();
    let ids = [
        "quota",
        "shadow",
        "force",
        "credential-retry",
        "challenge",
        "unauthorized",
    ];
    scheduler
        .replace(ids.map(|id| credential(id, "codex")).into())
        .unwrap();
    let until = wall + chrono::Duration::seconds(120);
    let shorter = wall + chrono::Duration::seconds(30);
    let mut records = Vec::new();
    for id in ids {
        let mut record = json!({"provider":"codex","auth_id":id,"model":"",
            "next_retry_after":until,"updated_at":wall,"force_cooldown_evaluated":true,
            "quota":{"exceeded":true,"reason":"credential_quota","next_recover_at":until},
            "last_error":{"http_status":429}});
        if id == "credential-retry" {
            record["credential_retry_after"] = json!(shorter);
        }
        if id == "force" {
            record["force_cooldown_until"] = json!(shorter);
            record["last_error"] = json!({"http_status":503,"code":"force_cooldown"});
        }
        if id == "challenge" {
            record["model"] = json!("m");
            record["quota"]["reason"] = json!("cloudflare challenge");
        }
        if id == "unauthorized" {
            record["model"] = json!("m");
            record["quota"]["reason"] = json!("quota");
            record["quota"]["exceeded"] = json!(false);
            record["last_error"] = json!({"http_status":401});
        }
        records.push(record);
        if id == "shadow" {
            records.push(json!({"provider":"codex","auth_id":id,"model":"m",
                "next_retry_after":until,"updated_at":wall,"force_cooldown_evaluated":true,
                "credential_quota_propagated":true,
                "quota":{"exceeded":true,"reason":"credential_quota","next_recover_at":until},
                "independent_non_quota_cooldown_until":shorter,
                "independent_state":{"status":"error","unavailable":true,
                    "next_retry_after":shorter,"last_error":{"http_status":503},
                    "quota":{"exceeded":false}}}));
        }
    }
    scheduler
        .restore_cooldown_state(&records, now, wall)
        .unwrap();
    let selected = request("codex");
    let observed = scheduler.observe_codex_continuity(&selected, Default::default(), now);
    assert_eq!(
        observed.iter().map(|c| c.id.as_ref()).collect::<Vec<_>>(),
        ["quota"]
    );
    let recovered = scheduler.observe_codex_continuity(
        &selected,
        Default::default(),
        now + Duration::from_secs(30),
    );
    assert_eq!(
        recovered.iter().map(|c| c.id.as_ref()).collect::<Vec<_>>(),
        ["credential-retry", "force", "quota", "shadow"]
    );
    assert!(
        recovered
            .iter()
            .all(|c| c.quota_deadline == Some(now + Duration::from_secs(120)))
    );
}

#[test]
fn repeated_continuity_observation_preserves_selectors_affinity_and_capacity() {
    let now = Instant::now();
    for strategy in [Strategy::RoundRobin, Strategy::WeightedRoundRobin] {
        let config = SchedulerConfig {
            strategy,
            affinity: AffinityConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let observed = Scheduler::new(config.clone());
        let control = Scheduler::new(config);
        let credentials = ["a", "b", "c"].map(|id| {
            let mut c = (*credential(id, "codex")).clone();
            c.capacity = 1;
            c.weight = if id == "a" { 5 } else { 1 };
            Arc::new(c)
        });
        observed.replace(credentials.clone().into()).unwrap();
        control.replace(credentials.into()).unwrap();
        let mut selected = request("codex");
        for turn in 0..14 {
            selected.session_id = (turn < 3).then(|| Arc::from("bound"));
            selected.pinned = (turn == 4).then(|| Arc::from("b"));
            for _ in 0..3 {
                let candidates =
                    observed.observe_codex_continuity(&selected, Default::default(), now);
                assert_eq!(
                    candidates.len(),
                    if selected.pinned.is_some() { 1 } else { 3 }
                );
            }
            let actual = observed.acquire(&selected, now).unwrap();
            let expected = control.acquire(&selected, now).unwrap();
            assert_eq!(actual.credential.id, expected.credential.id);
            let mut pinned = selected.clone();
            pinned.pinned = Some(actual.credential.id.clone());
            assert_eq!(
                observed
                    .observe_codex_continuity(&pinned, Default::default(), now)
                    .len(),
                1
            );
            assert_eq!(
                observed.acquire(&pinned, now).unwrap_err(),
                SelectionError::PinnedUnavailable
            );
            drop(actual);
            drop(expected);
        }
    }
}

#[test]
fn credential_state_prefix_routes_share_failures_observation_reset_and_restore() {
    let now = Instant::now();
    let wall = chrono::DateTime::from_timestamp(1_800_000_000, 0).unwrap();
    for (failed, observed) in [("team/gpt", "gpt"), ("gpt", "team/gpt")] {
        let scheduler = Scheduler::default();
        let mut auth = (*credential("a", "codex")).clone();
        auth.prefix = "team".into();
        auth.models = ["gpt", "team/gpt", "other/gpt"].map(Arc::from).into();
        let auth = Arc::new(auth);
        scheduler.register(auth.clone()).unwrap();
        let mut selected = request("codex");
        selected.model = failed.into();
        let old_success = scheduler.acquire(&selected, now).unwrap();
        let failure = scheduler.acquire(&selected, now).unwrap();
        assert_eq!(failure.model.as_ref(), failed);
        let mut headers = http::HeaderMap::new();
        headers.insert("x-codex-primary-used-percent", "100".parse().unwrap());
        scheduler.complete_observed_at(
            failure,
            AttemptOutcome {
                status: Some(429),
                retry_after: Some(Duration::from_secs(120)),
                response_headers: headers,
                ..Default::default()
            },
            now,
            wall,
        );
        scheduler.complete_at(
            old_success,
            AttemptOutcome {
                success: true,
                ..Default::default()
            },
            now,
        );
        selected.model = observed.into();
        assert_eq!(
            scheduler.acquire(&selected, now).unwrap_err(),
            SelectionError::Cooldown {
                retry_after: Duration::from_secs(120)
            }
        );
        let continuity = scheduler.observe_codex_continuity(&selected, Default::default(), now);
        assert_eq!(continuity.len(), 1);
        assert_eq!(
            continuity[0].quota_deadline,
            Some(now + Duration::from_secs(120))
        );
        let observation = scheduler.auth_observation("a", now, wall).unwrap();
        assert!(observation.model_quotas.contains_key("gpt"));
        assert!(!observation.model_quotas.contains_key("team/gpt"));
        assert_eq!(
            scheduler.models(&Default::default(), now),
            vec![Arc::<str>::from("other/gpt")]
        );
        let records = scheduler.cooldown_state(now, wall);
        assert!(records.iter().any(|record| record["model"] == "gpt"));
        assert!(!records.iter().any(|record| record["model"] == "team/gpt"));
        let restarted = Scheduler::default();
        restarted.register(auth).unwrap();
        restarted
            .restore_cooldown_state(&records, now, wall)
            .unwrap();
        assert!(restarted.acquire(&selected, now).is_err());
        assert!(restarted.reset_cooldown("a", Some(observed)));
        assert!(restarted.acquire(&selected, now).is_ok());
        selected.model = "other/gpt".into();
        assert!(scheduler.acquire(&selected, now).is_ok());
        assert!(scheduler.reset_cooldown("a", Some(observed)));
        selected.model = failed.into();
        assert!(scheduler.acquire(&selected, now).is_ok());
    }
}

#[test]
fn credential_state_oauth_aliases_use_exact_then_base_but_api_keys_keep_route_keys() {
    let now = Instant::now();
    for kind in ["oauth", "api-key"] {
        let scheduler = Scheduler::default();
        let mut auth = (*credential("a", "codex")).clone();
        auth.prefix = "team".into();
        auth.models = ["public", "team/public", "native", "special", "other/native"]
            .map(Arc::from)
            .into();
        auth.attributes.insert("auth_kind".into(), kind.into());
        auth.metadata.insert(
            "model_aliases".into(),
            json!([
                {"name":"native", "alias":"public"},
                {"name":"special", "alias":"public(high)"}
            ]),
        );
        scheduler.register(Arc::new(auth)).unwrap();
        let mut selected = request("codex");
        selected.model = "team/public(high)".into();
        let failure = scheduler.acquire(&selected, now).unwrap();
        scheduler.complete_at(
            failure,
            AttemptOutcome {
                status: Some(429),
                retry_after: Some(Duration::from_secs(120)),
                ..Default::default()
            },
            now,
        );
        let expected = if kind == "oauth" { "special" } else { "public" };
        assert_eq!(scheduler.cooldowns(now)[0].model.as_ref(), expected);
        selected.model = "special".into();
        assert_eq!(scheduler.acquire(&selected, now).is_err(), kind == "oauth");
        selected.model = "native".into();
        assert!(scheduler.acquire(&selected, now).is_ok());
        selected.model = "other/native".into();
        assert!(scheduler.acquire(&selected, now).is_ok());
        assert!(scheduler.reset_cooldown("a", Some("team/public(high)")));
        selected.model = "team/public(low)".into();
        let failure = scheduler.acquire(&selected, now).unwrap();
        scheduler.complete_at(
            failure,
            AttemptOutcome {
                status: Some(429),
                retry_after: Some(Duration::from_secs(120)),
                ..Default::default()
            },
            now,
        );
        let expected = if kind == "oauth" { "native" } else { "public" };
        assert_eq!(scheduler.cooldowns(now)[0].model.as_ref(), expected);
    }
}

#[test]
fn credential_state_registry_aliases_and_inflight_grants_keep_separate_route_identity() {
    use oxyproxy_api::registry::{ModelInfo, ModelRegistry};
    let registry = Arc::new(ModelRegistry::default());
    let scheduler = Scheduler::with_registry(Default::default(), registry.clone());
    let mut auth = (*credential("a", "codex")).clone();
    auth.prefix = "team".into();
    auth.models = ["team/public", "native", "next"].map(Arc::from).into();
    scheduler.register(Arc::new(auth)).unwrap();
    let publish = |target: &str| {
        registry.register(
            "a".into(),
            "codex".into(),
            [
                Arc::new(ModelInfo {
                    id: "team/public".into(),
                    metadata: [("oauth_alias_source".into(), json!(target))].into(),
                    ..Default::default()
                }),
                Arc::new(ModelInfo {
                    id: "native".into(),
                    ..Default::default()
                }),
                Arc::new(ModelInfo {
                    id: "next".into(),
                    ..Default::default()
                }),
            ]
            .into(),
        )
    };
    publish("native");
    let now = Instant::now();
    let mut selected = request("codex");
    selected.model = "team/public".into();
    let failure = scheduler.acquire(&selected, now).unwrap();
    assert_eq!(failure.model.as_ref(), "team/public");
    publish("next");
    scheduler.complete_at(
        failure,
        AttemptOutcome {
            status: Some(429),
            retry_after: Some(Duration::from_secs(120)),
            ..Default::default()
        },
        now,
    );
    assert_eq!(scheduler.cooldowns(now)[0].model.as_ref(), "native");
    assert!(scheduler.acquire(&selected, now).is_ok());
    selected.model = "native".into();
    assert!(scheduler.acquire(&selected, now).is_err());
    publish("native");
    selected.model = "team/public".into();
    assert!(scheduler.acquire(&selected, now).is_err());
    assert!(scheduler.reset_cooldown("a", Some("team/public")));
    assert!(scheduler.acquire(&selected, now).is_ok());
}
