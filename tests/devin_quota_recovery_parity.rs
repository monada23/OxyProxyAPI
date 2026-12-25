use axum::{Router, body::Body, routing::post};
use chrono::{DateTime, Utc};
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, SelectionRequest, coordinator::Coordinator},
    providers::{ProviderExecutor, devin::DevinProvider},
    registry::{ModelRegistry, catalog::Catalogs},
    runtime::{
        RuntimeTasks,
        credentials::{refresh_eligible, synthesize_file},
    },
    scheduler::{Scheduler, SchedulerConfig},
    transport::{Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

const EXHAUSTED: &str = "Your weekly usage quota has been exhausted.";

fn credential(id: &str, wall: DateTime<Utc>) -> Arc<CredentialSnapshot> {
    Arc::new(CredentialSnapshot {
        id: id.into(),
        provider: "devin".into(),
        status: "active".into(),
        models: ["paid", "free", "unrelated", "newer", "forced"]
            .map(Arc::from)
            .into(),
        metadata: [
            ("session_token".into(), json!("permanent-session")),
            (
                "quota_observed_at".into(),
                json!(wall - chrono::Duration::hours(2)),
            ),
        ]
        .into(),
        ..Default::default()
    })
}

fn request(model: &str) -> SelectionRequest {
    SelectionRequest {
        provider: "devin".into(),
        model: model.into(),
        ..Default::default()
    }
}

fn quota(model: &str, reason: &str, message: &str, wall: DateTime<Utc>) -> Value {
    json!({
        "provider":"devin", "auth_id":"account", "model":model,
        "updated_at":wall - chrono::Duration::hours(1),
        "next_retry_after":wall + chrono::Duration::hours(4),
        "quota":{"exceeded":true,"reason":reason,"next_recover_at":wall + chrono::Duration::hours(4)},
        "last_error":{"http_status":429,"message":message},
        "force_cooldown_evaluated":true
    })
}

fn scheduler(wall: DateTime<Utc>) -> Scheduler {
    let scheduler = Scheduler::default();
    scheduler.register(credential("account", wall)).unwrap();
    scheduler
}

fn observe(scheduler: &Scheduler, observed_at: DateTime<Utc>, daily: &str, weekly: &str) {
    let previous = scheduler.credential("account").unwrap();
    let mut updated = (*previous).clone();
    updated
        .metadata
        .insert("quota_observed_at".into(), json!(observed_at));
    updated.metadata.insert(
        "quota_signals".into(),
        json!({
            "daily_quota_remaining_percent":daily,"weekly_quota_remaining_percent":weekly
        }),
    );
    scheduler
        .adopt_refresh(&previous, Arc::new(updated))
        .unwrap();
}

#[test]
fn permanent_tokens_revalidate_only_exhausted_credentials_once_an_hour() {
    let now = Instant::now();
    let wall = Utc::now();
    for model in ["", "paid"] {
        let scheduler = scheduler(wall);
        scheduler.register(credential("healthy", wall)).unwrap();
        let auth = scheduler.credential("account").unwrap();
        let mut auth = (*auth).clone();
        auth.metadata
            .insert("last_refreshed_at".into(), json!(wall));
        scheduler.register(Arc::new(auth)).unwrap();
        scheduler
            .restore_cooldown_state(
                &[quota(
                    model,
                    if model.is_empty() {
                        "credential_quota"
                    } else {
                        "quota"
                    },
                    EXHAUSTED,
                    wall,
                )],
                now,
                wall,
            )
            .unwrap();
        assert!(refresh_eligible(&scheduler.credential("account").unwrap()));
        assert!(
            scheduler
                .claim_devin_quota_revalidation(
                    now + Duration::from_secs(3599),
                    wall + chrono::Duration::seconds(3599)
                )
                .is_empty()
        );
        let due = scheduler.claim_devin_quota_revalidation(
            now + Duration::from_secs(3600),
            wall + chrono::Duration::hours(1),
        );
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].id.as_ref(), "account");
        assert!(
            scheduler
                .claim_devin_quota_revalidation(
                    now + Duration::from_secs(3601),
                    wall + chrono::Duration::seconds(3601)
                )
                .is_empty()
        );
    }
    let scheduler = scheduler(wall);
    scheduler
        .restore_cooldown_state(
            &[quota("paid", "quota", "ordinary rate limit", wall)],
            now,
            wall,
        )
        .unwrap();
    assert!(
        scheduler
            .claim_devin_quota_revalidation(now, wall)
            .is_empty()
    );
}

#[test]
fn positive_observations_clear_only_matching_exhaustion_and_keep_newer_and_forced_blocks() {
    let now = Instant::now();
    let wall = Utc::now();
    let scheduler = scheduler(wall);
    let mut newer = quota("newer", "quota", EXHAUSTED, wall);
    newer["updated_at"] = json!(wall - chrono::Duration::minutes(5));
    let mut forced = quota("forced", "quota", EXHAUSTED, wall);
    forced["force_cooldown_until"] = json!(wall + chrono::Duration::hours(5));
    scheduler
        .restore_cooldown_state(
            &[
                quota("paid", "quota", EXHAUSTED, wall),
                quota("unrelated", "quota", "ordinary rate limit", wall),
                newer,
                forced,
            ],
            now,
            wall,
        )
        .unwrap();
    observe(
        &scheduler,
        wall - chrono::Duration::minutes(90),
        "55%",
        "66%",
    );
    assert!(scheduler.acquire(&request("paid"), now).is_err());
    observe(
        &scheduler,
        wall - chrono::Duration::minutes(45),
        "55%",
        "0%",
    );
    assert!(scheduler.acquire(&request("paid"), now).is_err());
    observe(
        &scheduler,
        wall - chrono::Duration::minutes(30),
        " 55% ",
        "66%",
    );
    scheduler.acquire(&request("paid"), now).unwrap();
    for model in ["unrelated", "newer", "forced"] {
        assert!(scheduler.acquire(&request(model), now).is_err(), "{model}");
    }
    let records = scheduler.cooldown_state(now, wall);
    let forced = records
        .iter()
        .find(|record| record["model"] == "forced")
        .unwrap();
    assert_eq!(forced["quota"]["exceeded"], false);
    assert_eq!(
        forced["force_cooldown_until"],
        json!(wall + chrono::Duration::hours(5))
    );
}

#[test]
fn replayed_or_future_observations_do_not_release_quota() {
    let now = Instant::now();
    let wall = Utc::now();
    for observed in [
        wall - chrono::Duration::hours(2),
        wall + chrono::Duration::hours(1),
    ] {
        let scheduler = scheduler(wall);
        scheduler
            .restore_cooldown_state(&[quota("paid", "quota", EXHAUSTED, wall)], now, wall)
            .unwrap();
        observe(&scheduler, observed, "55%", "66%");
        assert!(scheduler.acquire(&request("paid"), now).is_err());
    }
}

#[test]
fn reload_and_restore_rescope_reporting_models_without_losing_deadlines_or_shadows() {
    let now = Instant::now();
    let wall = Utc::now();
    let scheduler = scheduler(wall);
    let mut paid = quota("paid", "credential_quota", EXHAUSTED, wall);
    paid["credential_quota_propagated"] = json!(true);
    paid["independent_state"] = json!({
        "updated_at":wall - chrono::Duration::hours(1),
        "next_retry_after":wall + chrono::Duration::hours(2),
        "quota":{"exceeded":true,"reason":"quota","next_recover_at":wall + chrono::Duration::hours(2)},
        "last_error":{"http_status":429,"message":"independent model limit"}
    });
    let mut free = quota("free", "credential_quota", "", wall);
    free["credential_quota_propagated"] = json!(true);
    let records = vec![paid, free, quota("", "credential_quota", EXHAUSTED, wall)];
    scheduler
        .restore_cooldown_state(&records, now, wall)
        .unwrap();
    assert!(scheduler.acquire(&request("free"), now).is_err());
    scheduler.configure(SchedulerConfig {
        devin_model_level_cooling: true,
        ..Default::default()
    });
    scheduler.acquire(&request("free"), now).unwrap();
    assert!(scheduler.acquire(&request("paid"), now).is_err());
    let saved = scheduler.cooldown_state(now, wall);
    let paid = saved
        .iter()
        .find(|record| record["model"] == "paid")
        .unwrap();
    assert_eq!(
        paid["quota"]["next_recover_at"],
        json!(wall + chrono::Duration::hours(4))
    );
    assert_eq!(paid["quota"]["reason"], "quota");
    for records in [&records, &saved] {
        let restored = Scheduler::new(SchedulerConfig {
            devin_model_level_cooling: true,
            ..Default::default()
        });
        restored.register(credential("account", wall)).unwrap();
        restored.restore_cooldown_state(records, now, wall).unwrap();
        restored.acquire(&request("free"), now).unwrap();
        assert!(restored.acquire(&request("paid"), now).is_err());
        observe(
            &restored,
            wall - chrono::Duration::minutes(30),
            "55%",
            "66%",
        );
        assert!(restored.acquire(&request("paid"), now).is_err());
        restored
            .acquire(&request("paid"), now + Duration::from_secs(7201))
            .unwrap();
    }
}

#[tokio::test]
async fn exhausted_permanent_token_uses_local_status_refresh_and_recovers_early() {
    let calls = Arc::new(AtomicUsize::new(0));
    let failing = Arc::new(AtomicBool::new(true));
    let router = Router::new().route(
        "/exa.seat_management_pb.SeatManagementService/GetUserStatus",
        post({
            let calls = calls.clone();
            let failing = failing.clone();
            move |request: http::Request<Body>| {
                let calls = calls.clone();
                let failing = failing.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(
                        request.headers()["authorization"],
                        "Basic permanent-session-permanent-session"
                    );
                    if failing.load(Ordering::SeqCst) {
                        return http::Response::builder()
                            .status(503)
                            .body(Body::from("status unavailable"))
                            .unwrap();
                    }
                    // GetUserStatus.status.plan: daily=55, weekly=66 (pinned protobuf fields 14/15).
                    http::Response::new(Body::from(vec![10, 6, 106, 4, 112, 55, 120, 66]))
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let now = Instant::now();
    let wall = Utc::now();
    let scheduler = Arc::new(scheduler(wall));
    let mut auth = (*scheduler.credential("account").unwrap()).clone();
    auth.metadata.insert("base_url".into(), json!(base));
    auth.proxy_url = "direct".into();
    auth.pool_generation = 37;
    scheduler.register(Arc::new(auth)).unwrap();
    scheduler.register(credential("healthy", wall)).unwrap();
    scheduler
        .restore_cooldown_state(&[quota("paid", "quota", EXHAUSTED, wall)], now, wall)
        .unwrap();
    let coordinator = Coordinator::new(
        Arc::new(Config::parse_yaml(b"{}").unwrap()),
        scheduler.clone(),
        Arc::new(ModelRegistry::default()),
        Arc::new(RuntimeTasks::default()),
    );
    coordinator.register_executor(
        "devin".into(),
        Arc::new(ProviderExecutor::Devin(DevinProvider::new(
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
        ))),
    );
    coordinator
        .revalidate_devin_quotas(now, wall, CancellationToken::new())
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    coordinator
        .revalidate_devin_quotas(
            now + Duration::from_secs(3599),
            wall + chrono::Duration::seconds(3599),
            CancellationToken::new(),
        )
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    failing.store(false, Ordering::SeqCst);
    let before = scheduler.credential("account").unwrap();
    coordinator
        .revalidate_devin_quotas(
            now + Duration::from_secs(3600),
            wall + chrono::Duration::hours(1),
            CancellationToken::new(),
        )
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let refreshed = scheduler.credential("account").unwrap();
    assert_eq!(refreshed.registration_epoch, before.registration_epoch);
    assert_eq!(refreshed.credential_version, before.credential_version + 1);
    assert_eq!(refreshed.generation, before.generation + 1);
    assert_eq!(refreshed.pool_generation, 37);
    let selection = SelectionRequest {
        pinned: Some("account".into()),
        ..request("paid")
    };
    scheduler.acquire(&selection, now).unwrap();
    assert_eq!(
        scheduler.credential("account").unwrap().metadata["quota_signals"]["daily_quota_remaining_percent"],
        "55%"
    );
    coordinator
        .revalidate_devin_quotas(
            now + Duration::from_secs(7200),
            wall + chrono::Duration::hours(2),
            CancellationToken::new(),
        )
        .await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    server.abort();
}

#[test]
fn enriched_devin_files_preserve_display_identity_and_permanent_token_eligibility() {
    let auth = synthesize_file(Path::new("auth"), Path::new("auth/devin.json"), &serde_json::to_vec(&json!({
        "type":"devin", "session_token":"permanent", "api_key":"permanent", "auth_kind":"oauth",
        "label":"Account label", "user_name":"User", "user_id":"user-id", "org_id":"org-id", "plan":"Pro", "email":"u@example.test",
        "quota_signals":{"daily_quota_remaining_percent":"55%","weekly_quota_remaining_percent":"66%"},
        "quota_observed_at":"2026-01-01T00:00:00Z"
    })).unwrap()).unwrap().unwrap();
    assert!(refresh_eligible(&auth));
    assert_eq!(auth.label.as_ref(), "Account label");
    for (name, value) in [
        ("user_name", "User"),
        ("org_id", "org-id"),
        ("plan", "Pro"),
        ("auth_kind", "oauth"),
    ] {
        assert_eq!(auth.attributes[name], value);
    }
    assert_eq!(
        auth.metadata["quota_signals"]["weekly_quota_remaining_percent"],
        "66%"
    );
}

#[test]
fn live_quota_reporting_model_survives_reload_and_persistence() {
    let now = Instant::now();
    let wall = Utc::now();
    let scheduler = scheduler(wall);
    let lease = scheduler.acquire(&request("paid"), now).unwrap();
    scheduler.complete_at(
        lease,
        oxyproxy_api::core::AttemptOutcome {
            status: Some(429),
            credential_scoped: true,
            error_message: Some(EXHAUSTED.into()),
            retry_after: Some(Duration::from_secs(14400)),
            ..Default::default()
        },
        now,
    );
    assert!(scheduler.acquire(&request("free"), now).is_err());
    let saved = scheduler.cooldown_state(now, wall);
    assert!(saved.iter().any(|record| record["model"] == "paid"));
    scheduler.configure(SchedulerConfig {
        devin_model_level_cooling: true,
        ..Default::default()
    });
    scheduler.acquire(&request("free"), now).unwrap();
    assert!(scheduler.acquire(&request("paid"), now).is_err());
    let restored = Scheduler::new(SchedulerConfig {
        devin_model_level_cooling: true,
        ..Default::default()
    });
    restored.register(credential("account", wall)).unwrap();
    restored.restore_cooldown_state(&saved, now, wall).unwrap();
    restored.acquire(&request("free"), now).unwrap();
    assert!(restored.acquire(&request("paid"), now).is_err());
}

#[test]
fn model_cooling_reload_does_not_release_forced_credential_quota() {
    let now = Instant::now();
    let wall = Utc::now();
    let scheduler = scheduler(wall);
    let mut outer = quota("", "credential_quota", EXHAUSTED, wall);
    outer["cred_quota_force_cooldown_until"] = json!(wall + chrono::Duration::hours(5));
    scheduler
        .restore_cooldown_state(
            &[quota("paid", "credential_quota", EXHAUSTED, wall), outer],
            now,
            wall,
        )
        .unwrap();
    scheduler.configure(SchedulerConfig {
        devin_model_level_cooling: true,
        ..Default::default()
    });
    assert!(scheduler.acquire(&request("free"), now).is_err());
}
