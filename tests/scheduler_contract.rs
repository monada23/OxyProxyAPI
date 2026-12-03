use oxyproxy_api::{
    core::{
        AttemptOutcome, CredentialSnapshot, Scope, ScopeSnapshot, SelectionRequest,
        UPSTREAM_REVISION,
    },
    scheduler::{
        AffinityConfig, RebindPolicy, RetryConfig, Scheduler, SchedulerConfig, SelectionError,
        Strategy, next_quota_cooldown,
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
    a.scope.scope.credential_group_id = Some(1);
    a.scope.credentials = Some(Arc::new([Arc::from("a"), Arc::from("b")].into()));
    assert_eq!(pick(&scheduler, &a, now), "a");
    a.scope.scope.credential_group_id = Some(2);
    assert_eq!(pick(&scheduler, &a, now), "a");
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
        scope: Scope {
            provider_group_id: Some(1),
            credential_group_id: Some(1),
            revision: 1,
        },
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
    a.scope.scope.revision += 1;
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
    assert!(scheduler.alias_session(
        "p",
        "session",
        Arc::from("child"),
        &request.scope.scope,
        "m",
        now
    ));
    request.session_id = Some(Arc::from("child"));
    assert_eq!(
        pick(&scheduler, &request, now + Duration::from_secs(61)),
        "low"
    );
    request.scope.scope.credential_group_id = Some(1);
    request.scope.credentials = Some(Arc::new([Arc::from("high")].into()));
    assert_eq!(
        pick(&scheduler, &request, now + Duration::from_secs(61)),
        "high"
    );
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
    request.scope.scope.credential_group_id = Some(1);
    request.scope.scope.revision = 1;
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
    let mut count = scheduler.resolve_session(SessionInput {
        headers: &headers,
        body,
        metadata: &metadata,
        format: "openai",
        count_tokens: true,
    });
    assert_eq!(
        scheduler
            .acquire_with_session(&request, &mut count, now)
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
