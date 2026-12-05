use oxyproxy_api::{
    core::{Admission, AdmissionRequest, AttemptStart, ResetCommand, Settlement, UsageRecord},
    store::{
        CredentialInfo, Inventory, KeyCreate, KeyPatch, PhaseCompletion, PhaseStart, PriceCreate,
        ProviderInfo, Store, StoreError,
    },
    usage::{self, MetricRate, PriceSpec, PricingMode, TokenRates},
};
use serde_json::{Value, json};
use std::sync::Arc;
use uuid::Uuid;
const NOW: i64 = 1_735_732_800;

async fn setup() -> (tempfile::TempDir, Arc<Store>) {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("ledger.sqlite3")).unwrap();
    store
        .set_inventory(Inventory {
            providers: vec![ProviderInfo {
                provider_id: "codex".into(),
                display_name: "Codex".into(),
            }],
            credentials: vec![CredentialInfo {
                credential_id: "c1".into(),
                provider_id: "codex".into(),
                name: "first".into(),
                auth_index: "0".into(),
            }],
        })
        .await
        .unwrap();
    (dir, store)
}
fn rates() -> TokenRates {
    TokenRates {
        input_uncached: "1".into(),
        input_cache_read: "0.1".into(),
        input_cache_write: "0".into(),
        output_non_reasoning: "2".into(),
        output_reasoning: "0".into(),
        unclassified: "0".into(),
    }
}
fn local(model: &str) -> PriceCreate {
    PriceCreate {
        provider_id: "codex".into(),
        upstream_model: model.into(),
        service_tier: "".into(),
        operation: "generate".into(),
        spec: PriceSpec {
            mode: PricingMode::Local,
            reported_field: None,
            token_rates: Some(rates()),
            metric_rates: vec![],
        },
    }
}
fn detail() -> Value {
    usage::parse_openai(&json!({"usage":{"prompt_tokens":120,"completion_tokens":40,"total_tokens":160,"prompt_tokens_details":{"cached_tokens":20}}})).unwrap()
}
async fn key(store: &Store, cap: &str) -> i64 {
    store
        .create_key(
            KeyCreate {
                name: "A".into(),
                quota_usd: Some(cap.into()),
                ..Default::default()
            },
            NOW,
        )
        .await
        .unwrap()
        .resource
        .id
}
async fn admit(store: &Store, key: i64, now: i64) -> Admission {
    store
        .admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: key,
            now,
        })
        .await
        .unwrap()
}
async fn attempt(store: &Store, admission: Admission, now: i64) -> AttemptStart {
    let book = store.price_book().await.unwrap();
    let price = book
        .find("codex", "m", "", "generate")
        .map(|p| (p.id, p.revision));
    let start = AttemptStart {
        attempt_id: Uuid::new_v4(),
        admission,
        credential_id: "c1".into(),
        provider: "codex".into(),
        model: "m".into(),
        requested_model: "alias".into(),
        service_tier: "".into(),
        operation: "generate".into(),
        pricing_revision: price,
        now,
    };
    store
        .start_attempt_with_prices(start.clone(), book)
        .await
        .unwrap();
    start
}
fn record(start: &AttemptStart, detail: Value) -> UsageRecord {
    UsageRecord {
        execution_id: Uuid::new_v4(),
        parent_attempt_id: start.attempt_id,
        request_id: start.admission.request_id,
        key_id: start.admission.key_id,
        provider: start.provider.clone(),
        credential_id: start.credential_id.clone(),
        model: start.model.clone(),
        requested_model: start.requested_model.clone(),
        service_tier: start.service_tier.clone(),
        operation: start.operation.clone(),
        pricing_revision: start.pricing_revision,
        additional: false,
        failed: false,
        completed_at: NOW,
        detail,
    }
}
fn settlement(start: &AttemptStart, records: Vec<UsageRecord>, now: i64) -> Settlement {
    Settlement {
        attempt_id: start.attempt_id,
        key_id: start.admission.key_id,
        records,
        completed_at: now,
        accepted: true,
        failed: false,
    }
}

#[tokio::test]
async fn exact_postcharge_overshoot_isolated_keys_and_delivery_idempotence() {
    let (_dir, s) = setup().await;
    s.create_price(local("m")).await.unwrap();
    let a = key(&s, "0.00030000").await;
    let b = key(&s, "0.00030000").await;
    for _ in 0..2 {
        let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
        let delivery = settlement(&start, vec![record(&start, detail())], NOW);
        s.settle(delivery.clone()).await.unwrap();
        s.settle(delivery.clone()).await.unwrap();
        let mut conflict = delivery;
        conflict.records[0].detail["input_tokens"] = json!(999);
        assert!(matches!(
            s.settle(conflict).await,
            Err(StoreError::Conflict(_))
        ));
    }
    assert!(
        matches!(s.admit(AdmissionRequest{request_id:Uuid::new_v4(),key_id:a,now:NOW}).await,Err(StoreError::QuotaExhausted{code,..})if code=="api_key_quota_exhausted")
    );
    let summary = s.usage(a, None, None, NOW).await.unwrap();
    assert_eq!(summary.quota.used_usd, "0.00036400");
    assert_eq!(summary.quota.remaining_usd.as_deref(), Some("0.00000000"));
    assert_eq!(summary.totals.requests, 2);
    assert_eq!(summary.totals.attempts, 2);
    assert_eq!(summary.totals.token_breakdown.input.uncached_tokens, 200);
    assert_eq!(summary.totals.token_breakdown.input.cache_read_tokens, 40);
    assert_eq!(summary.totals.charged_usd, "0.00036400");
    assert_eq!(
        s.usage(b, None, None, NOW).await.unwrap().quota.used_usd,
        "0.00000000"
    );
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_admissions_and_reset_charge_current_generation_without_erasing_history() {
    let (_dir, s) = setup().await;
    s.create_price(local("m")).await.unwrap();
    let a = key(&s, "0.00030000").await;
    let (first, second) = tokio::join!(
        s.admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: a,
            now: NOW
        }),
        s.admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: a,
            now: NOW
        })
    );
    let first = attempt(&s, first.unwrap(), NOW).await;
    let second = attempt(&s, second.unwrap(), NOW).await;
    let before = s
        .reset(ResetCommand {
            key_id: a,
            counters: vec!["quota".into()],
            now: NOW,
        })
        .await
        .unwrap();
    assert_eq!(before.generations, [1, 0, 0, 0]);
    let (one, two) = tokio::join!(
        s.settle(settlement(&first, vec![record(&first, detail())], NOW)),
        s.settle(settlement(&second, vec![record(&second, detail())], NOW))
    );
    one.unwrap();
    two.unwrap();
    let summary = s.usage(a, None, None, NOW).await.unwrap();
    assert_eq!(summary.quota.generation, 1);
    assert_eq!(summary.quota.used_usd, "0.00036400");
    assert_eq!(summary.windows["5h"].used_usd, "0.00036400");
    assert_eq!(summary.totals.charged_usd, "0.00036400");
    assert_eq!(summary.daily[0].totals.requests, 2);
    for counters in [
        vec![],
        vec!["bad".into()],
        vec!["quota".into(), "quota".into()],
    ] {
        assert!(matches!(
            s.reset(ResetCommand {
                key_id: a,
                counters,
                now: NOW
            })
            .await,
            Err(StoreError::Invalid(_))
        ));
    }
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn rolling_windows_have_inclusive_expiry_and_utc_midnight_day_starts() {
    let (_dir, s) = setup().await;
    s.create_price(local("m")).await.unwrap();
    let a = key(&s, "0").await;
    s.patch_key(
        a,
        KeyPatch {
            limit_5h_usd: Some("0.0001".into()),
            ..Default::default()
        },
        NOW,
    )
    .await
    .unwrap();
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    s.settle(settlement(&start, vec![record(&start, detail())], NOW))
        .await
        .unwrap();
    let summary = s.usage(a, None, None, NOW).await.unwrap();
    assert_eq!(summary.windows["5h"].window_start, Some(NOW));
    assert_eq!(
        summary.windows["1d"].window_start,
        Some(NOW.div_euclid(86400) * 86400)
    );
    assert_eq!(
        summary.windows["7d"].window_start,
        summary.windows["1d"].window_start
    );
    assert!(
        matches!(s.admit(AdmissionRequest{request_id:Uuid::new_v4(),key_id:a,now:NOW+17999}).await,Err(StoreError::QuotaExhausted{retry_at:Some(at),..})if at==NOW+18000)
    );
    let expired = s.usage(a, None, None, NOW + 18000).await.unwrap();
    assert_eq!(expired.windows["5h"].used_usd, "0.00000000");
    assert_eq!(expired.windows["5h"].reset_at, None);
    let next = attempt(&s, admit(&s, a, NOW + 18000).await, NOW + 18000).await;
    let mut r = record(&next, detail());
    r.completed_at = NOW + 18000;
    s.settle(settlement(&next, vec![r], NOW + 18000))
        .await
        .unwrap();
    let summary = s.usage(a, None, None, NOW + 18000).await.unwrap();
    assert_eq!(summary.windows["5h"].generation, 1);
    assert_eq!(summary.windows["5h"].window_start, Some(NOW + 18000));
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn pending_reconcile_reset_and_historical_day_survive_restart() {
    let (dir, s) = setup().await;
    s.create_price(local("m")).await.unwrap();
    let a = key(&s, "1").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    s.settle(settlement(&start, vec![], NOW)).await.unwrap();
    let records = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(records[0].billing_status, "pending");
    assert!(matches!(
        s.admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: a,
            now: NOW
        })
        .await,
        Err(StoreError::PendingReconciliation)
    ));
    s.reset(ResetCommand {
        key_id: a,
        counters: vec!["quota".into(), "5h".into()],
        now: NOW + 1,
    })
    .await
    .unwrap();
    assert!(matches!(
        s.admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: a,
            now: NOW + 2
        })
        .await,
        Err(StoreError::PendingReconciliation)
    ));
    let execution = records[0].execution_id;
    s.reconcile(
        a,
        execution,
        "0.001".into(),
        "upstream bill".into(),
        NOW + 86400,
    )
    .await
    .unwrap();
    s.reconcile(
        a,
        execution,
        "0.001".into(),
        "upstream bill".into(),
        NOW + 86401,
    )
    .await
    .unwrap();
    assert!(matches!(
        s.reconcile(
            a,
            execution,
            "0.002".into(),
            "upstream bill".into(),
            NOW + 86401
        )
        .await,
        Err(StoreError::Conflict(_))
    ));
    let summary = s.usage(a, None, None, NOW + 86400).await.unwrap();
    assert_eq!(summary.quota.used_usd, "0.00100000");
    assert_eq!(summary.quota.generation, 1);
    assert_eq!(summary.windows["5h"].window_start, Some(NOW + 86400));
    assert_eq!(summary.daily[0].date, "2025-01-01");
    assert_eq!(summary.daily[0].totals.charged_usd, "0.00100000");
    assert_eq!(summary.unresolved_attempts, 0);
    s.shutdown().await.unwrap();
    let s = Store::open(dir.path().join("ledger.sqlite3")).unwrap();
    assert_eq!(
        s.usage(a, None, None, NOW + 86400)
            .await
            .unwrap()
            .quota
            .used_usd,
        "0.00100000"
    );
    admit(&s, a, NOW + 86400).await;
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn durable_started_crash_recovery_and_finite_conversion_block_unknown_liability() {
    let (dir, s) = setup().await;
    let a = key(&s, "0").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    s.patch_key(
        a,
        KeyPatch {
            quota_usd: Some("1".into()),
            ..Default::default()
        },
        NOW,
    )
    .await
    .unwrap();
    assert!(matches!(
        s.admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: a,
            now: NOW
        })
        .await,
        Err(StoreError::PendingReconciliation)
    ));
    s.shutdown().await.unwrap();
    let s = Store::open(dir.path().join("ledger.sqlite3")).unwrap();
    let rows = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(rows[0].execution_id, start.attempt_id);
    assert_eq!(rows[0].billing_status, "pending");
    s.reconcile(
        a,
        start.attempt_id,
        "0".into(),
        "waived by billing".into(),
        NOW,
    )
    .await
    .unwrap();
    admit(&s, a, NOW).await;
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn retry_and_children_use_frozen_revisions_and_do_not_duplicate_requests() {
    let (_dir, s) = setup().await;
    let primary_price = s.create_price(local("m")).await.unwrap();
    let image_price = s.create_price(local("image")).await.unwrap();
    let a = key(&s, "1").await;
    let admission = admit(&s, a, NOW).await;
    let first = attempt(&s, admission.clone(), NOW).await;
    let mut failure = record(&first, detail());
    failure.failed = true;
    let mut failed = settlement(&first, vec![failure], NOW);
    failed.failed = true;
    s.settle(failed).await.unwrap();
    let second = attempt(&s, admission, NOW).await;
    let mut child = record(&second, detail());
    child.execution_id = Uuid::new_v4();
    child.additional = true;
    child.model = "image".into();
    child.pricing_revision = Some((image_price.id, image_price.revision));
    let mut replacement = local("image");
    replacement
        .spec
        .token_rates
        .as_mut()
        .unwrap()
        .input_uncached = "999".into();
    s.replace_price(image_price.id, replacement).await.unwrap();
    s.delete_price(primary_price.id).await.unwrap();
    s.settle(settlement(
        &second,
        vec![record(&second, detail()), child],
        NOW,
    ))
    .await
    .unwrap();
    let summary = s.usage(a, None, None, NOW).await.unwrap();
    assert_eq!(summary.totals.requests, 1);
    assert_eq!(summary.totals.successes, 1);
    assert_eq!(summary.totals.failures, 0);
    assert_eq!(summary.totals.attempts, 2);
    assert_eq!(summary.quota.used_usd, "0.00054600");
    let rows = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(
        rows.iter().find(|r| r.additional).unwrap().pricing_revision,
        Some((image_price.id, 1))
    );
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn reported_parent_covers_child_and_raw_xai_ticks_round_only_once() {
    let (_dir, s) = setup().await;
    let mut price = local("m");
    price.spec = PriceSpec {
        mode: PricingMode::Reported,
        reported_field: Some("cost_in_usd_ticks".into()),
        token_rates: None,
        metric_rates: vec![],
    };
    s.create_price(price).await.unwrap();
    let a = key(&s, "1").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let mut child = record(&start, json!({"cost_in_usd_ticks":999999,"image_count":1}));
    child.model = "unpriced-image".into();
    child.pricing_revision = None;
    child.additional = true;
    let delivery = settlement(
        &start,
        vec![
            record(&start, json!({"cost_details":{"cost_in_usd_ticks":101}})),
            child,
        ],
        NOW,
    );
    s.settle(delivery.clone()).await.unwrap();
    s.settle(delivery).await.unwrap();
    let rows = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(
        rows.iter().find(|r| r.additional).unwrap().billing_status,
        "covered_by_parent"
    );
    assert_eq!(
        rows.iter()
            .find(|r| !r.additional)
            .unwrap()
            .raw_cost
            .as_deref(),
        Some("101")
    );
    assert_eq!(
        s.usage(a, None, None, NOW).await.unwrap().quota.used_usd,
        "0.00000002"
    );
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn media_only_local_rules_and_unlimited_unpriced_are_not_fake_free_usage() {
    let (_dir, s) = setup().await;
    let a = key(&s, "0").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    s.settle(settlement(&start,vec![record(&start,json!({"image_count":2,"media_counts":{"audio_seconds":1.001},"tool_usage_details":{"web_search_calls":3},"authorization":"secret","failure_body":"secret"}))],NOW)).await.unwrap();
    assert_eq!(
        s.usage(a, None, None, NOW).await.unwrap().totals.unpriced,
        1
    );
    assert_eq!(
        s.usage(a, None, None, NOW).await.unwrap().totals.media["media_counts.audio_seconds"],
        "1.001"
    );
    assert!(
        s.usage_records(a, None, 100).await.unwrap()[0]
            .detail
            .get("authorization")
            .is_none()
    );
    let mut price = local("m");
    let rates = price.spec.token_rates.as_mut().unwrap();
    *rates = TokenRates {
        input_uncached: "0".into(),
        input_cache_read: "0".into(),
        input_cache_write: "0".into(),
        output_non_reasoning: "0".into(),
        output_reasoning: "0".into(),
        unclassified: "0".into(),
    };
    price.spec.metric_rates = vec![MetricRate {
        metric: "image_count".into(),
        per: 1,
        usd: "0.04".into(),
    }];
    s.create_price(price).await.unwrap();
    let b = key(&s, "1").await;
    let start = attempt(&s, admit(&s, b, NOW).await, NOW).await;
    s.settle(settlement(
        &start,
        vec![record(&start, json!({"image_count":2}))],
        NOW,
    ))
    .await
    .unwrap();
    assert_eq!(
        s.usage(b, None, None, NOW).await.unwrap().quota.used_usd,
        "0.08000000"
    );
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn short_managed_and_config_secrets_are_masked_in_storage_and_resources() {
    let (dir, s) = setup().await;
    let managed = s
        .create_key(
            KeyCreate {
                name: "short-managed".into(),
                key: Some("abc123".into()),
                ..Default::default()
            },
            NOW,
        )
        .await
        .unwrap();
    assert_eq!(managed.resource.key_prefix, "[redacted]");
    s.upsert_config_keys(vec![("cfg123".into(), Some("short-config".into()))], NOW)
        .await
        .unwrap();
    let configured = s
        .keys(None, 100)
        .await
        .unwrap()
        .into_iter()
        .find(|key| key.name == "short-config")
        .unwrap();
    assert_eq!(configured.key_prefix, "[redacted]");
    s.shutdown().await.unwrap();

    let db = rusqlite::Connection::open(dir.path().join("ledger.sqlite3")).unwrap();
    for (id, secret) in [(managed.resource.id, "abc123"), (configured.id, "cfg123")] {
        let (hash, prefix): (Vec<u8>, String) = db
            .query_row(
                "SELECT key_hash,key_prefix FROM client_keys WHERE id=?",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(hash.len(), 32);
        assert_eq!(prefix, "[redacted]");
        assert_ne!(prefix, secret);
    }
    let bytes = std::fs::read(dir.path().join("ledger.sqlite3")).unwrap();
    assert!(!bytes.windows(6).any(|v| v == b"abc123"));
    assert!(!bytes.windows(6).any(|v| v == b"cfg123"));
    db.execute(
        "UPDATE client_keys SET key_prefix=CASE id WHEN ?1 THEN 'abc123' ELSE 'cfg123' END",
        rusqlite::params![managed.resource.id],
    )
    .unwrap();
    drop(db);
    let reopened = Store::open(dir.path().join("ledger.sqlite3")).unwrap();
    assert_eq!(reopened.key(managed.resource.id).await.unwrap().key_prefix, "[redacted]");
    assert_eq!(reopened.key(configured.id).await.unwrap().key_prefix, "[redacted]");
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn authority_lock_and_hash_only_storage() {
    let (dir, s) = setup().await;
    assert!(Store::open(dir.path().join("ledger.sqlite3")).is_err());
    let created = s
        .create_key(
            KeyCreate {
                name: "managed".into(),
                ..Default::default()
            },
            NOW,
        )
        .await
        .unwrap();
    let secret = created.key.unwrap();
    assert!(secret.starts_with("oxy_"));
    assert_eq!(secret.len(), 47);
    s.shutdown().await.unwrap();
    let db = rusqlite::Connection::open(dir.path().join("ledger.sqlite3")).unwrap();
    let (hash, prefix): (Vec<u8>, String) = db
        .query_row(
            "SELECT key_hash,key_prefix FROM client_keys WHERE id=?",
            [created.resource.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(hash.len(), 32);
    assert_eq!(prefix, secret[..8]);
    let bytes = std::fs::read(dir.path().join("ledger.sqlite3")).unwrap();
    assert!(!bytes.windows(secret.len()).any(|v| v == secret.as_bytes()));
}

#[test]
fn provider_parsers_precise_rational_and_price_validation() {
    for invalid in ["-1", "0.000000001", "1e-8", "NaN", " 1", ".1", "1."] {
        assert!(usage::decimal_ticks(invalid).is_err());
    }
    let claude=usage::parse_claude(&json!({"usage":{"input_tokens":100,"cache_read_input_tokens":20,"cache_creation_input_tokens":10,"output_tokens":40,"output_tokens_details":{"thinking_tokens":15}}})).unwrap();
    let b = usage::parse_token_breakdown(&claude).unwrap().unwrap();
    assert_eq!(b.input.total_tokens, 130);
    assert_eq!(b.output.non_reasoning_tokens, 25);
    assert_eq!(b.output.reasoning_tokens, 15);
    assert!(b.valid());
    let gemini=usage::parse_gemini(&json!({"usageMetadata":{"promptTokenCount":100,"cachedContentTokenCount":20,"candidatesTokenCount":30,"thoughtsTokenCount":10,"totalTokenCount":140}})).unwrap();
    let b = usage::parse_token_breakdown(&gemini).unwrap().unwrap();
    assert_eq!(b.output.total_tokens, 40);
    assert_eq!(b.input.uncached_tokens, 80);
    let bad = usage::parse_openai(
        &json!({"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":1}}),
    )
    .unwrap();
    assert_eq!(
        usage::parse_token_breakdown(&bad).unwrap().unwrap().quality,
        usage::AccountingQuality::Inconsistent
    );
    let mut price = local("m").spec;
    price.metric_rates = vec![MetricRate {
        metric: "media_counts.audio_seconds".into(),
        per: 3,
        usd: "0.00000001".into(),
    }];
    let mut d = detail();
    d["media_counts"] = serde_json::from_str("{\"audio_seconds\":0.0000000000000000001}").unwrap();
    assert_eq!(
        usage::price_execution(&d, &price).unwrap().cost_ticks,
        Some(18201)
    );
    price.metric_rates = vec![MetricRate {
        metric: "extra.fake".into(),
        per: 1,
        usd: "1".into(),
    }];
    assert!(usage::validate_spec(&price).is_err());
    price.metric_rates = vec![
        MetricRate {
            metric: "image_count".into(),
            per: 1,
            usd: "1".into(),
        },
        MetricRate {
            metric: "media_counts.completion_media".into(),
            per: 1,
            usd: "1".into(),
        },
    ];
    assert!(usage::validate_spec(&price).is_err());
    let terminal = json!({"response":{"usage":{"input_tokens":1,"output_tokens":1},"tool_usage":{"image_gen":{"input_tokens":3,"output_tokens":4}}}});
    let items = vec![
        json!({"type":"image_generation_call","id":"image-1","status":"completed","size":"1024x1024"}),
    ];
    let primary = usage::parse_codex_with_output_items(&terminal, &items).unwrap();
    assert!(primary.get("image_count").is_none());
    let image = usage::parse_codex_image_with_context(
        &terminal,
        &items,
        &json!({"tools":[{"type":"image_generation","quality":"high"}]}),
    )
    .unwrap();
    assert_eq!(image["image_count"], 1);
    assert_eq!(image["requested_image_details"]["quality"], "high");
}

#[test]
fn pinned_go_usage_oracle() {
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/ledger-usage.json")).unwrap();
    assert_eq!(
        fixtures["upstream_revision"],
        oxyproxy_api::core::UPSTREAM_REVISION
    );
    for case in fixtures["cases"].as_array().unwrap() {
        let actual =
            usage::parse_provider(case["provider"].as_str().unwrap(), &case["input"]).unwrap();
        for field in [
            "token_breakdown",
            "image_count",
            "tool_usage_details",
            "cost_details",
        ] {
            assert_eq!(
                actual.get(field).unwrap_or(&Value::Null),
                &case[field],
                "{} / {}",
                case["name"],
                field
            );
        }
        for (field, expected) in case["details"].as_object().unwrap() {
            let absent = if field == "upstream_service_tier" {
                json!("")
            } else {
                Value::Null
            };
            assert_eq!(
                actual.get(field).unwrap_or(&absent),
                expected,
                "{} / {}",
                case["name"],
                field
            );
        }
    }
}

#[tokio::test]
async fn missing_prices_do_not_start_and_accounting_overflow_retains_reconcilable_liability() {
    let (_dir, s) = setup().await;
    let a = key(&s, "1").await;
    let admission = admit(&s, a, NOW).await;
    let start = AttemptStart {
        attempt_id: Uuid::new_v4(),
        admission,
        credential_id: "c1".into(),
        provider: "codex".into(),
        model: "m".into(),
        requested_model: "m".into(),
        service_tier: "".into(),
        operation: "generate".into(),
        pricing_revision: None,
        now: NOW,
    };
    assert!(matches!(
        s.start_attempt(start).await,
        Err(StoreError::PricingUnavailable)
    ));
    assert_eq!(
        s.usage(a, None, None, NOW).await.unwrap().totals.attempts,
        0
    );
    let mut price = local("m");
    price.spec.token_rates.as_mut().unwrap().input_uncached = "92233720368.54775807".into();
    s.create_price(price).await.unwrap();
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let mut huge = usage::parse_openai(
        &json!({"usage":{"prompt_tokens":i64::MAX,"completion_tokens":0,"total_tokens":i64::MAX}}),
    )
    .unwrap();
    huge["media_counts"] =
        serde_json::from_str("{\"audio_seconds\":0.0000000000000000001}").unwrap();
    huge["authorization"] = json!("must-not-persist");
    let execution = record(&start, huge);
    let execution_id = execution.execution_id;
    assert!(matches!(
        s.settle(settlement(&start, vec![execution], NOW)).await,
        Err(StoreError::Accounting)
    ));
    let records = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(records[0].execution_id, execution_id);
    assert_eq!(records[0].billing_status, "pending");
    assert_eq!(
        records[0].detail["token_breakdown"]["input"]["uncached_tokens"],
        i64::MAX
    );
    assert_eq!(
        records[0].detail["media_counts"]["audio_seconds"].to_string(),
        "0.0000000000000000001"
    );
    assert!(records[0].detail.get("authorization").is_none());
    assert_eq!(
        s.usage(a, None, None, NOW).await.unwrap().quota.used_usd,
        "0.00000000"
    );
    assert!(matches!(
        s.admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: a,
            now: NOW
        })
        .await,
        Err(StoreError::PendingReconciliation)
    ));
    s.reconcile(a, execution_id, "0".into(), "billing waiver".into(), NOW)
        .await
        .unwrap();
    admit(&s, a, NOW).await;
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn oracle_observations_aggregate_through_usage_api_without_double_billing() {
    use axum::{
        body::{Body, to_bytes},
        http::Request,
    };
    use tower::ServiceExt;
    let (dir, s) = setup().await;
    s.create_price(local("m")).await.unwrap();
    let a = key(&s, "0").await;
    let fixtures: Value =
        serde_json::from_str(include_str!("fixtures/compat/ledger-usage.json")).unwrap();
    for offset in [0, 86400] {
        for name in [
            "openai-nested-submodal",
            "gemini-tool-modality",
            "claude-iterations-cache",
        ] {
            let case = fixtures["cases"]
                .as_array()
                .unwrap()
                .iter()
                .find(|v| v["name"] == name)
                .unwrap();
            let observed =
                usage::parse_provider(case["provider"].as_str().unwrap(), &case["input"]).unwrap();
            let start = attempt(&s, admit(&s, a, NOW + offset).await, NOW + offset).await;
            let mut part = record(&start, observed);
            part.completed_at = NOW + offset;
            s.settle(settlement(&start, vec![part], NOW + offset))
                .await
                .unwrap();
        }
    }
    let summary = s
        .usage(
            a,
            Some("2025-01-01".into()),
            Some("2025-01-03".into()),
            NOW + 86400,
        )
        .await
        .unwrap();
    assert_eq!(summary.totals.requests, 6);
    assert_eq!(summary.totals.charged_usd, "0.00100800");
    assert_eq!(summary.totals.submodal_tokens["text_input_tokens"], 320);
    assert_eq!(summary.totals.submodal_tokens["image_input_tokens"], 80);
    assert_eq!(summary.totals.submodal_tokens["audio_input_tokens"], 40);
    assert_eq!(summary.totals.submodal_tokens["cached_text_tokens"], 62);
    assert_eq!(summary.totals.submodal_tokens["text_output_tokens"], 110);
    assert_eq!(
        summary.totals.submodal_tokens["accepted_prediction_tokens"],
        8
    );
    assert_eq!(summary.totals.cache_creation_tokens_by_ttl["5m"], 14);
    assert_eq!(summary.totals.cache_creation_tokens_by_ttl["1h"], 10);
    assert_eq!(summary.totals.tool["extra.tool_use_prompt_tokens"], 20);
    let iterations = &summary.totals.iterations;
    assert_eq!(iterations.len(), 1);
    assert_eq!(iterations[0].kind, "message");
    assert_eq!(iterations[0].model, "claude-test");
    assert_eq!(iterations[0].count, 4);
    assert_eq!(iterations[0].tokens["input_tokens"], 200);
    assert_eq!(iterations[0].tokens["thinking_tokens"], 16);
    assert_eq!(iterations[0].tokens["reasoning_tokens"], 16);
    assert_eq!(iterations[0].cache_creation_tokens_by_ttl["5m"], 14);
    assert_eq!(iterations[0].cache_creation_tokens_by_ttl["1h"], 10);
    assert_eq!(summary.daily.len(), 2);
    for day in &summary.daily {
        assert_eq!(day.totals.requests, 3);
        assert_eq!(day.totals.submodal_tokens["text_input_tokens"], 160);
        assert_eq!(day.totals.cache_creation_tokens_by_ttl["5m"], 7);
        assert_eq!(day.totals.iterations[0].count, 2);
    }
    let api = oxyproxy_api::http::extensions::routes(s.clone());
    let response = api
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/client-keys/{a}/usage?from=2025-01-01&to=2025-01-03"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap())
            .unwrap();
    assert_eq!(body["totals"]["submodal_tokens"]["text_input_tokens"], 320);
    assert_eq!(body["daily"][0]["cache_creation_tokens_by_ttl"]["5m"], 7);
    assert_eq!(
        body["totals"]["iterations"][0]["tokens"]["reasoning_tokens"],
        16
    );
    s.shutdown().await.unwrap();
    let s = Store::open(dir.path().join("ledger.sqlite3")).unwrap();
    let restored = s
        .usage(
            a,
            Some("2025-01-01".into()),
            Some("2025-01-03".into()),
            NOW + 86400,
        )
        .await
        .unwrap();
    assert_eq!(
        restored.totals.submodal_tokens,
        summary.totals.submodal_tokens
    );
    assert_eq!(restored.totals.iterations[0].count, 4);
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn in_flight_liability_is_visible_once_before_and_after_completion() {
    let (_dir, s) = setup().await;
    let a = key(&s, "0").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    assert_eq!(
        s.usage(a, None, None, NOW)
            .await
            .unwrap()
            .unresolved_attempts,
        1
    );
    s.patch_key(
        a,
        KeyPatch {
            quota_usd: Some("1".into()),
            ..Default::default()
        },
        NOW,
    )
    .await
    .unwrap();
    assert_eq!(
        s.usage(a, None, None, NOW)
            .await
            .unwrap()
            .unresolved_attempts,
        1
    );
    assert!(matches!(
        s.admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: a,
            now: NOW
        })
        .await,
        Err(StoreError::PendingReconciliation)
    ));
    s.settle(settlement(&start, vec![], NOW)).await.unwrap();
    assert_eq!(
        s.usage(a, None, None, NOW)
            .await
            .unwrap()
            .unresolved_attempts,
        1
    );
    s.reconcile(
        a,
        start.attempt_id,
        "0".into(),
        "explicit waiver".into(),
        NOW,
    )
    .await
    .unwrap();
    assert_eq!(
        s.usage(a, None, None, NOW)
            .await
            .unwrap()
            .unresolved_attempts,
        0
    );
    admit(&s, a, NOW).await;
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn overflow_pending_audit_survives_restart_and_reported_children_remain_covered() {
    let (dir, s) = setup().await;
    let mut price = local("m");
    price.spec = PriceSpec {
        mode: PricingMode::Reported,
        reported_field: Some("cost".into()),
        token_rates: None,
        metric_rates: vec![],
    };
    s.create_price(price).await.unwrap();
    let a = key(&s, "1").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let detail:Value=serde_json::from_str("{\"cost_details\":{\"cost\":1e200},\"text_input_tokens\":4,\"cache_details\":{\"by_ttl\":{\"2h\":3}},\"failure_body\":\"private\"}").unwrap();
    let primary = record(&start, detail);
    let execution = primary.execution_id;
    let mut child = record(
        &start,
        json!({"image_count":1,"cost_details":{"cost":0.04}}),
    );
    child.additional = true;
    child.model = "image".into();
    child.pricing_revision = None;
    assert!(matches!(
        s.settle(settlement(&start, vec![primary, child], NOW))
            .await,
        Err(StoreError::Accounting)
    ));
    let before = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(
        before
            .iter()
            .filter(|v| v.billing_status == "pending")
            .count(),
        1
    );
    assert_eq!(
        before
            .iter()
            .filter(|v| v.billing_status == "covered_by_parent")
            .count(),
        1
    );
    let audit = before.iter().find(|r| r.execution_id == execution).unwrap();
    assert_eq!(audit.raw_cost.as_deref(), Some("1e200"));
    assert_eq!(audit.detail["text_input_tokens"], 4);
    assert!(audit.detail.get("failure_body").is_none());
    let expected = audit.detail.clone();
    s.shutdown().await.unwrap();
    let s = Store::open(dir.path().join("ledger.sqlite3")).unwrap();
    let rows = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(
        rows.iter()
            .find(|r| r.execution_id == execution)
            .unwrap()
            .detail,
        expected
    );
    let summary = s.usage(a, None, None, NOW).await.unwrap();
    assert_eq!(summary.unresolved_attempts, 1);
    assert_eq!(summary.totals.cache_creation_tokens_by_ttl["2h"], 3);
    assert_eq!(summary.totals.charged_usd, "0.00000000");
    s.reconcile(
        a,
        execution,
        "0".into(),
        "upstream confirmed waiver".into(),
        NOW,
    )
    .await
    .unwrap();
    assert_eq!(
        s.usage(a, None, None, NOW)
            .await
            .unwrap()
            .unresolved_attempts,
        0
    );
    admit(&s, a, NOW).await;
    s.shutdown().await.unwrap();
}

#[test]
fn upstream_number_lexemes_survive_json_parsing_and_usage_projection() {
    let price = PriceSpec {
        mode: PricingMode::Reported,
        reported_field: Some("cost".into()),
        token_rates: None,
        metric_rates: vec![],
    };
    for lexeme in [
        "1e200",
        "1E200",
        "1e+200",
        "1E+200",
        "1e0200",
        "1.2300e-4",
        "0.0000000100",
        "-0",
    ] {
        let source = format!("{{\"usage\":{{\"cost\":{lexeme}}}}}");
        let value: Value = serde_json::from_str(&source).unwrap();
        assert_eq!(
            value["usage"]["cost"].to_string(),
            lexeme,
            "source JSON boundary"
        );
        let detail = usage::parse_openai(&value).unwrap();
        assert_eq!(
            detail["cost_details"]["cost"].to_string(),
            lexeme,
            "provider usage projection"
        );
        let sanitized = usage::sanitize_detail(&detail);
        assert_eq!(
            sanitized["cost_details"]["cost"].to_string(),
            lexeme,
            "ledger privacy boundary"
        );
        if let Ok(priced) = usage::price_execution(&sanitized, &price) {
            assert_eq!(priced.raw_cost.as_deref(), Some(lexeme));
        }
        let reparsed: Value = serde_json::from_str(&sanitized.to_string()).unwrap();
        assert_eq!(
            reparsed["cost_details"]["cost"].to_string(),
            lexeme,
            "durable detail round trip"
        );
    }
}

#[tokio::test]
async fn one_sided_terminal_usage_remains_pending_for_nonzero_missing_side_rates() {
    let (_dir, s) = setup().await;
    let mut price = local("m");
    price.spec.token_rates = Some(TokenRates {
        input_uncached: "0".into(),
        input_cache_read: "0".into(),
        input_cache_write: "0".into(),
        output_non_reasoning: "2".into(),
        output_reasoning: "0".into(),
        unclassified: "0".into(),
    });
    s.create_price(price).await.unwrap();
    let key = key(&s, "1").await;
    let start = attempt(&s, admit(&s, key, NOW).await, NOW).await;
    let terminal = usage::parse_openai(&json!({"usage":{"prompt_tokens":100}})).unwrap();
    s.settle(settlement(&start, vec![record(&start, terminal)], NOW))
        .await
        .unwrap();
    let rows = s.usage_records(key, None, 100).await.unwrap();
    assert_eq!(rows[0].billing_status, "pending");
    assert_eq!(rows[0].cost_usd, None);
    assert_eq!(s.usage(key, None, None, NOW).await.unwrap().unresolved_attempts, 1);
    assert!(matches!(
        s.admit(AdmissionRequest {
            request_id: Uuid::new_v4(),
            key_id: key,
            now: NOW,
        })
        .await,
        Err(StoreError::PendingReconciliation)
    ));
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn accepted_missing_final_is_unknown_even_under_an_explicit_zero_price() {
    let (_dir, s) = setup().await;
    let mut price = local("m");
    price.spec.token_rates = Some(TokenRates {
        input_uncached: "0".into(),
        input_cache_read: "0".into(),
        input_cache_write: "0".into(),
        output_non_reasoning: "0".into(),
        output_reasoning: "0".into(),
        unclassified: "0".into(),
    });
    s.create_price(price).await.unwrap();
    for (cap, status) in [("1", "pending"), ("0", "unpriced")] {
        let key = key(&s, cap).await;
        let start = attempt(&s, admit(&s, key, NOW).await, NOW).await;
        let delivery = settlement(&start, vec![], NOW);
        s.settle(delivery.clone()).await.unwrap();
        s.settle(delivery).await.unwrap();
        let rows = s.usage_records(key, None, 100).await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].execution_id, start.attempt_id);
        assert_eq!(rows[0].billing_status, status);
        assert_eq!(rows[0].cost_usd, None);
        assert_eq!(rows[0].detail, json!({}));
        assert_eq!(
            s.usage(key, None, None, NOW)
                .await
                .unwrap()
                .unresolved_attempts,
            1
        );
        let next = s
            .admit(AdmissionRequest {
                request_id: Uuid::new_v4(),
                key_id: key,
                now: NOW,
            })
            .await;
        if cap == "1" {
            assert!(matches!(next, Err(StoreError::PendingReconciliation)));
        } else {
            next.unwrap();
        }
    }
    let key = key(&s, "1").await;
    let start = attempt(&s, admit(&s, key, NOW).await, NOW).await;
    let terminal = usage::parse_openai(
        &json!({"usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0}}),
    )
    .unwrap();
    let execution = record(&start, terminal);
    let execution_id = execution.execution_id;
    s.settle(settlement(&start, vec![execution], NOW))
        .await
        .unwrap();
    let rows = s.usage_records(key, None, 100).await.unwrap();
    assert_eq!(rows[0].execution_id, execution_id);
    assert_eq!(rows[0].billing_status, "zero");
    assert_eq!(rows[0].cost_usd.as_deref(), Some("0.00000000"));
    assert_eq!(
        s.usage(key, None, None, NOW)
            .await
            .unwrap()
            .unresolved_attempts,
        0
    );
    admit(&s, key, NOW).await;
    s.shutdown().await.unwrap();
}

fn phase(start: &AttemptStart, model: &str) -> PhaseStart {
    PhaseStart {
        execution_id: Uuid::new_v4(),
        parent_attempt_id: start.attempt_id,
        model: model.into(),
        service_tier: start.service_tier.clone(),
        operation: start.operation.clone(),
        now: NOW,
    }
}

fn phase_completion(phase: &PhaseStart, primary: bool) -> PhaseCompletion {
    PhaseCompletion {
        execution_id: phase.execution_id,
        accepted: true,
        terminal: true,
        failed: false,
        primary,
        additional_execution_ids: vec![],
    }
}

fn phase_record(start: &AttemptStart, phase: &PhaseStart, primary: bool) -> UsageRecord {
    let mut part = record(start, detail());
    part.execution_id = phase.execution_id;
    part.model = phase.model.clone();
    part.service_tier = phase.service_tier.clone();
    part.operation = phase.operation.clone();
    part.pricing_revision = None;
    part.additional = !primary;
    part
}

#[tokio::test]
async fn dynamic_phases_select_different_model_primary_and_freeze_all_prices_before_wire() {
    let (_dir, s) = setup().await;
    let mut prices = vec![];
    for (model, rate) in [("m", "1"), ("review", "3"), ("final", "5")] {
        let mut price = local(model);
        price.spec.token_rates.as_mut().unwrap().input_uncached = rate.into();
        prices.push(s.create_price(price).await.unwrap());
    }
    let a = key(&s, "1").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let draft = phase(&start, "m");
    s.begin_phase(draft.clone()).await.unwrap();
    for price in &prices {
        let mut replacement = local(&price.upstream_model);
        replacement
            .spec
            .token_rates
            .as_mut()
            .unwrap()
            .input_uncached = "999".into();
        s.replace_price(price.id, replacement).await.unwrap();
    }
    s.delete_price(prices[2].id).await.unwrap();
    let review = phase(&start, "review");
    let final_phase = phase(&start, "final");
    s.begin_phase(review.clone()).await.unwrap();
    s.begin_phase(final_phase.clone()).await.unwrap();
    let mut review_result = phase_completion(&review, false);
    review_result.failed = true;
    let completions = vec![
        phase_completion(&draft, false),
        review_result,
        phase_completion(&final_phase, true),
    ];
    let delivery = settlement(
        &start,
        vec![
            phase_record(&start, &draft, false),
            phase_record(&start, &review, false),
            phase_record(&start, &final_phase, true),
        ],
        NOW,
    );
    s.settle_phases(delivery.clone(), completions.clone())
        .await
        .unwrap();
    let mut reordered = completions;
    reordered.reverse();
    s.settle_phases(delivery, reordered).await.unwrap();
    let rows = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(rows.len(), 3);
    for (model, cost, additional, failed) in [
        ("m", "0.00018200", true, false),
        ("review", "0.00038200", true, true),
        ("final", "0.00058200", false, false),
    ] {
        let part = rows.iter().find(|r| r.model == model).unwrap();
        assert_eq!(part.cost_usd.as_deref(), Some(cost));
        assert_eq!(part.additional, additional);
        assert_eq!(part.failed, failed);
        assert_eq!(part.pricing_revision.unwrap().1, 1);
    }
    let summary = s.usage(a, None, None, NOW).await.unwrap();
    assert_eq!(summary.quota.used_usd, "0.00114600");
    assert_eq!(summary.totals.requests, 1);
    assert_eq!(summary.totals.attempts, 1);
    assert_eq!(summary.totals.successes, 1);
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn phase_registration_rejects_missing_captured_price_and_duplicate_or_wrong_first_ids() {
    let (dir, s) = setup().await;
    s.create_price(local("m")).await.unwrap();
    let a = key(&s, "1").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    assert!(matches!(
        s.begin_phase(phase(&start, "other")).await,
        Err(StoreError::Conflict(_))
    ));
    let first = phase(&start, "m");
    s.begin_phase(first.clone()).await.unwrap();
    assert!(matches!(
        s.begin_phase(first.clone()).await,
        Err(StoreError::Conflict(_))
    ));
    // A price introduced after attempt start cannot authorize an already frozen price book.
    s.create_price(local("other")).await.unwrap();
    assert!(matches!(
        s.begin_phase(phase(&start, "other")).await,
        Err(StoreError::PricingUnavailable)
    ));
    let mut wrong_primary = phase_record(&start, &first, true);
    wrong_primary.model = "other".into();
    assert!(matches!(
        s.settle(settlement(&start, vec![wrong_primary], NOW)).await,
        Err(StoreError::Conflict(_))
    ));
    s.settle_phases(
        settlement(&start, vec![phase_record(&start, &first, true)], NOW),
        vec![phase_completion(&first, true)],
    )
    .await
    .unwrap();
    assert!(matches!(
        s.begin_phase(phase(&start, "m")).await,
        Err(StoreError::Conflict(_))
    ));
    s.shutdown().await.unwrap();
    let db = rusqlite::Connection::open(dir.path().join("ledger.sqlite3")).unwrap();
    assert_eq!(
        db.query_row("SELECT COUNT(*) FROM execution_phases", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn missing_and_omitted_phase_usage_is_unknown_even_when_every_rate_is_zero() {
    let (_dir, s) = setup().await;
    let mut price = local("m");
    price.spec.token_rates = Some(TokenRates {
        input_uncached: "0".into(),
        input_cache_read: "0".into(),
        input_cache_write: "0".into(),
        output_non_reasoning: "0".into(),
        output_reasoning: "0".into(),
        unclassified: "0".into(),
    });
    s.create_price(price).await.unwrap();
    for (cap, status, terminal) in [("1", "pending", false), ("0", "unpriced", true)] {
        let a = key(&s, cap).await;
        let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
        let draft = phase(&start, "m");
        let final_phase = phase(&start, "m");
        let omitted = phase(&start, "m");
        for p in [&draft, &final_phase, &omitted] {
            s.begin_phase(p.clone()).await.unwrap();
        }
        let mut final_result = phase_completion(&final_phase, true);
        final_result.terminal = terminal;
        final_result.failed = true;
        let completions = vec![phase_completion(&draft, false), final_result];
        let delivery = settlement(&start, vec![phase_record(&start, &draft, false)], NOW);
        s.settle_phases(delivery.clone(), completions.clone())
            .await
            .unwrap();
        s.settle_phases(delivery.clone(), completions.clone())
            .await
            .unwrap();
        let rows = s.usage_records(a, None, 100).await.unwrap();
        assert_eq!(rows.len(), 3);
        let observed = rows
            .iter()
            .find(|r| r.execution_id == draft.execution_id)
            .unwrap();
        assert_eq!(observed.billing_status, "zero");
        assert_eq!(observed.cost_usd.as_deref(), Some("0.00000000"));
        assert!(!rows.iter().any(|r| r.execution_id == start.attempt_id));
        for id in [final_phase.execution_id, omitted.execution_id] {
            let row = rows.iter().find(|r| r.execution_id == id).unwrap();
            assert_eq!(row.billing_status, status);
            assert_eq!(row.cost_usd, None);
        }
        assert!(
            !rows
                .iter()
                .find(|r| r.execution_id == final_phase.execution_id)
                .unwrap()
                .additional
        );
        let mut known = delivery;
        known.records.push(phase_record(&start, &final_phase, true));
        let mut changed = completions;
        changed[1].terminal = true;
        assert!(matches!(
            s.settle_phases(known, changed).await,
            Err(StoreError::Conflict(_))
        ));
        let summary = s.usage(a, None, None, NOW).await.unwrap();
        assert_eq!(summary.unresolved_attempts, 1);
        assert_eq!(summary.quota.used_usd, "0.00000000");
        let next = s
            .admit(AdmissionRequest {
                request_id: Uuid::new_v4(),
                key_id: a,
                now: NOW,
            })
            .await;
        if cap == "1" {
            assert!(matches!(next, Err(StoreError::PendingReconciliation)));
        } else {
            next.unwrap();
        }
    }
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn restart_recovers_exact_begun_phase_ids_and_frozen_models_without_parent_duplicate() {
    let (dir, s) = setup().await;
    let first_price = s.create_price(local("m")).await.unwrap();
    let second_price = s.create_price(local("review")).await.unwrap();
    let a = key(&s, "1").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let first = phase(&start, "m");
    let second = phase(&start, "review");
    s.begin_phase(first.clone()).await.unwrap();
    s.delete_price(second_price.id).await.unwrap();
    s.begin_phase(second.clone()).await.unwrap();
    s.shutdown().await.unwrap();
    let s = Store::open(dir.path().join("ledger.sqlite3")).unwrap();
    let rows = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(rows.len(), 2);
    for (p, price) in [(&first, first_price), (&second, second_price)] {
        let row = rows
            .iter()
            .find(|r| r.execution_id == p.execution_id)
            .unwrap();
        assert_eq!(row.model, &*p.model);
        assert_eq!(row.pricing_revision, Some((price.id, 1)));
        assert_eq!(row.billing_status, "pending");
    }
    assert!(!rows.iter().any(|r| r.execution_id == start.attempt_id));
    let summary = s.usage(a, None, None, NOW).await.unwrap();
    assert_eq!(summary.totals.attempts, 1);
    assert_eq!(summary.totals.requests, 1);
    s.reset(ResetCommand {
        key_id: a,
        counters: vec!["quota".into()],
        now: NOW,
    })
    .await
    .unwrap();
    for (i, p) in [&first, &second].iter().enumerate() {
        s.reconcile(
            a,
            p.execution_id,
            "0.001".into(),
            "verified statement".into(),
            NOW,
        )
        .await
        .unwrap();
        if i == 0 {
            assert!(matches!(
                s.admit(AdmissionRequest {
                    request_id: Uuid::new_v4(),
                    key_id: a,
                    now: NOW
                })
                .await,
                Err(StoreError::PendingReconciliation)
            ));
        }
    }
    let summary = s.usage(a, None, None, NOW).await.unwrap();
    assert_eq!(summary.quota.generation, 1);
    assert_eq!(summary.quota.used_usd, "0.00200000");
    assert_eq!(summary.unresolved_attempts, 0);
    admit(&s, a, NOW).await;
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn later_phase_revalidates_scope_and_inventory_but_not_postcharge_balance() {
    let (_dir, s) = setup().await;
    s.create_price(local("m")).await.unwrap();
    let a = key(&s, "0.0001").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let other = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let first = phase(&start, "m");
    s.begin_phase(first.clone()).await.unwrap();
    s.settle(settlement(&other, vec![record(&other, detail())], NOW))
        .await
        .unwrap();
    let second = phase(&start, "m");
    s.begin_phase(second.clone()).await.unwrap();
    let unaccepted = phase(&start, "m");
    s.begin_phase(unaccepted.clone()).await.unwrap();
    let mut refused = phase_completion(&unaccepted, false);
    refused.accepted = false;
    refused.terminal = false;
    refused.failed = true;
    s.settle_phases(
        settlement(
            &start,
            vec![
                phase_record(&start, &first, false),
                phase_record(&start, &second, true),
            ],
            NOW,
        ),
        vec![
            phase_completion(&first, false),
            phase_completion(&second, true),
            refused,
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        s.usage(a, None, None, NOW).await.unwrap().quota.used_usd,
        "0.00054600"
    );
    assert!(
        !s.usage_records(a, None, 100)
            .await
            .unwrap()
            .iter()
            .any(|r| r.execution_id == unaccepted.execution_id)
    );

    let b = key(&s, "1").await;
    let group = s
        .create_provider_group("allowed".into(), vec!["codex".into()])
        .await
        .unwrap();
    s.patch_key(
        b,
        KeyPatch {
            provider_group_id: Some(Some(group.id)),
            ..Default::default()
        },
        NOW,
    )
    .await
    .unwrap();
    let start = attempt(&s, admit(&s, b, NOW).await, NOW).await;
    let first = phase(&start, "m");
    s.begin_phase(first.clone()).await.unwrap();
    s.patch_provider_group(group.id, None, Some(vec![]))
        .await
        .unwrap();
    assert!(matches!(
        s.begin_phase(phase(&start, "m")).await,
        Err(StoreError::PolicyChanged)
    ));
    s.settle_phases(
        settlement(&start, vec![phase_record(&start, &first, true)], NOW),
        vec![phase_completion(&first, true)],
    )
    .await
    .unwrap();

    let c = key(&s, "1").await;
    let start = attempt(&s, admit(&s, c, NOW).await, NOW).await;
    let first = phase(&start, "m");
    s.begin_phase(first.clone()).await.unwrap();
    s.set_inventory(Inventory::default()).await.unwrap();
    assert!(matches!(
        s.begin_phase(phase(&start, "m")).await,
        Err(StoreError::PolicyChanged)
    ));
    s.settle_phases(
        settlement(&start, vec![phase_record(&start, &first, true)], NOW),
        vec![phase_completion(&first, true)],
    )
    .await
    .unwrap();
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn reported_coverage_belongs_to_originating_phase_not_selected_primary() {
    let (dir, s) = setup().await;
    let mut reported = local("m");
    reported.spec = PriceSpec {
        mode: PricingMode::Reported,
        reported_field: Some("cost".into()),
        token_rates: None,
        metric_rates: vec![],
    };
    s.create_price(reported).await.unwrap();
    s.create_price(local("review")).await.unwrap();
    s.create_price(local("image")).await.unwrap();
    let a = key(&s, "1").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let draft = phase(&start, "m");
    let review = phase(&start, "review");
    s.begin_phase(draft.clone()).await.unwrap();
    s.begin_phase(review.clone()).await.unwrap();
    let mut draft_part = phase_record(&start, &draft, false);
    draft_part.detail = json!({"cost_details":{"cost":0.1}});
    let mut draft_child = record(&start, detail());
    draft_child.model = "image".into();
    draft_child.pricing_revision = None;
    draft_child.additional = true;
    let mut review_child = draft_child.clone();
    review_child.execution_id = Uuid::new_v4();
    let draft_child_id = draft_child.execution_id;
    let review_child_id = review_child.execution_id;
    let mut draft_result = phase_completion(&draft, false);
    draft_result.additional_execution_ids.push(draft_child_id);
    let mut review_result = phase_completion(&review, true);
    review_result.additional_execution_ids.push(review_child_id);
    let delivery = settlement(
        &start,
        vec![
            draft_part,
            phase_record(&start, &review, true),
            draft_child,
            review_child,
        ],
        NOW,
    );
    let results = vec![draft_result, review_result];
    s.settle_phases(delivery.clone(), results.clone())
        .await
        .unwrap();
    s.settle_phases(delivery.clone(), results.clone())
        .await
        .unwrap();
    let mut wrong_origin = results;
    wrong_origin[0].additional_execution_ids = vec![review_child_id];
    wrong_origin[1].additional_execution_ids = vec![draft_child_id];
    assert!(matches!(
        s.settle_phases(delivery, wrong_origin).await,
        Err(StoreError::Conflict(_))
    ));
    let rows = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(
        rows.iter()
            .find(|r| r.execution_id == draft.execution_id)
            .unwrap()
            .billing_status,
        "charged"
    );
    assert_eq!(
        rows.iter()
            .find(|r| r.execution_id == draft_child_id)
            .unwrap()
            .billing_status,
        "covered_by_parent"
    );
    assert_eq!(
        rows.iter()
            .find(|r| r.execution_id == review_child_id)
            .unwrap()
            .billing_status,
        "charged"
    );
    assert_eq!(
        s.usage(a, None, None, NOW).await.unwrap().quota.used_usd,
        "0.10036400"
    );
    s.shutdown().await.unwrap();
    let db = rusqlite::Connection::open(dir.path().join("ledger.sqlite3")).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT phase_execution_id FROM execution_phase_children WHERE execution_id=?",
            [draft_child_id.to_string()],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        draft.execution_id.to_string()
    );
}

#[tokio::test]
async fn phase_settlement_validates_registered_identity_role_price_and_children() {
    let (_dir, s) = setup().await;
    s.create_price(local("m")).await.unwrap();
    s.create_price(local("review")).await.unwrap();
    let a = key(&s, "1").await;
    let legacy = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let mut changed = record(&legacy, detail());
    changed.model = "review".into();
    changed.pricing_revision = None;
    assert!(matches!(
        s.settle(settlement(&legacy, vec![changed], NOW)).await,
        Err(StoreError::Conflict(_))
    ));
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let draft = phase(&start, "m");
    let review = phase(&start, "review");
    s.begin_phase(draft.clone()).await.unwrap();
    s.begin_phase(review.clone()).await.unwrap();
    let delivery = settlement(
        &start,
        vec![
            phase_record(&start, &draft, false),
            phase_record(&start, &review, true),
        ],
        NOW,
    );
    let completions = vec![
        phase_completion(&draft, false),
        phase_completion(&review, true),
    ];
    for change in 0..8 {
        let mut bad = delivery.clone();
        let mut outcomes = completions.clone();
        match change {
            0 => bad.records[1].model = "m".into(),
            1 => bad.records[1].execution_id = Uuid::new_v4(),
            2 => bad.records[0].additional = false,
            3 => bad.records[1].pricing_revision = Some((999, 1)),
            4 => outcomes.push(outcomes[0].clone()),
            5 => outcomes[0].primary = true,
            6 => outcomes[1].terminal = false,
            7 => outcomes[0]
                .additional_execution_ids
                .push(review.execution_id),
            _ => unreachable!(),
        }
        assert!(
            matches!(
                s.settle_phases(bad, outcomes).await,
                Err(StoreError::Conflict(_))
            ),
            "case {change}"
        );
    }
    let mut child = record(&start, detail());
    child.additional = true;
    let mut with_child = delivery.clone();
    with_child.records.push(child.clone());
    let mut duplicate_child = completions.clone();
    duplicate_child[0]
        .additional_execution_ids
        .push(child.execution_id);
    duplicate_child[1]
        .additional_execution_ids
        .push(child.execution_id);
    assert!(matches!(
        s.settle_phases(with_child, duplicate_child).await,
        Err(StoreError::Conflict(_))
    ));
    let mut missing_child = completions.clone();
    missing_child[0]
        .additional_execution_ids
        .push(child.execution_id);
    assert!(matches!(
        s.settle_phases(delivery.clone(), missing_child).await,
        Err(StoreError::Conflict(_))
    ));
    let mut duplicate_record = delivery.clone();
    duplicate_record
        .records
        .push(duplicate_record.records[0].clone());
    assert!(matches!(
        s.settle_phases(duplicate_record, completions.clone()).await,
        Err(StoreError::Conflict(_))
    ));
    assert!(s.usage_records(a, None, 100).await.unwrap().is_empty());
    s.settle_phases(delivery, completions).await.unwrap();
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn phase_accounting_failure_keeps_all_ids_unknown_usage_and_origin_coverage_durable() {
    let (dir, s) = setup().await;
    let mut price = local("m");
    price.spec.token_rates.as_mut().unwrap().input_uncached = "92233720368.54775807".into();
    s.create_price(price).await.unwrap();
    let mut reported = local("review");
    reported.spec = PriceSpec {
        mode: PricingMode::Reported,
        reported_field: Some("cost".into()),
        token_rates: None,
        metric_rates: vec![],
    };
    s.create_price(reported).await.unwrap();
    let a = key(&s, "1").await;
    let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
    let draft = phase(&start, "m");
    let review = phase(&start, "review");
    let missing = phase(&start, "review");
    for p in [&draft, &review, &missing] {
        s.begin_phase(p.clone()).await.unwrap();
    }
    let mut huge = phase_record(&start, &draft, false);
    huge.detail = usage::parse_openai(
        &json!({"usage":{"prompt_tokens":i64::MAX,"completion_tokens":0,"total_tokens":i64::MAX}}),
    )
    .unwrap();
    huge.detail["authorization"] = json!("must-not-persist");
    let mut selected = phase_record(&start, &review, true);
    selected.detail = json!({"cost_details":{"cost":0.1}});
    let mut child = record(&start, json!({"image_count":1}));
    child.additional = true;
    child.model = "image".into();
    child.pricing_revision = None;
    let child_id = child.execution_id;
    let mut selected_result = phase_completion(&review, true);
    selected_result.additional_execution_ids.push(child_id);
    assert!(matches!(
        s.settle_phases(
            settlement(&start, vec![huge, selected, child], NOW),
            vec![phase_completion(&draft, false), selected_result]
        )
        .await,
        Err(StoreError::Accounting)
    ));
    s.shutdown().await.unwrap();
    let s = Store::open(dir.path().join("ledger.sqlite3")).unwrap();
    let rows = s.usage_records(a, None, 100).await.unwrap();
    assert_eq!(rows.len(), 4);
    assert!(!rows.iter().any(|r| r.execution_id == start.attempt_id));
    assert_eq!(
        rows.iter()
            .find(|r| r.execution_id == child_id)
            .unwrap()
            .billing_status,
        "covered_by_parent"
    );
    assert_eq!(
        rows.iter()
            .filter(|r| r.billing_status == "pending")
            .count(),
        3
    );
    let draft_part = rows
        .iter()
        .find(|r| r.execution_id == draft.execution_id)
        .unwrap();
    assert_eq!(
        draft_part.detail["token_breakdown"]["input"]["uncached_tokens"],
        i64::MAX
    );
    assert!(draft_part.detail.get("authorization").is_none());
    assert!(rows.iter().any(|r| r.execution_id == missing.execution_id));
    s.shutdown().await.unwrap();
}

#[tokio::test]
async fn canceled_phase_begin_legacy_settlement_recovers_registered_ids_not_parent() {
    let (_dir, s) = setup().await;
    s.create_price(local("m")).await.unwrap();
    s.create_price(local("review")).await.unwrap();
    for mixed_legacy_detail in [false, true] {
        let a = key(&s, "1").await;
        let start = attempt(&s, admit(&s, a, NOW).await, NOW).await;
        let first = phase(&start, "m");
        let second = phase(&start, "review");
        s.begin_phase(first.clone()).await.unwrap();
        s.begin_phase(second.clone()).await.unwrap();
        let mut parts = vec![];
        let mut child = record(&start, detail());
        child.additional = true;
        let child_id = child.execution_id;
        if mixed_legacy_detail {
            parts.push(record(&start, detail()));
            parts.push(child);
        }
        let delivery = settlement(&start, parts, NOW);
        s.settle(delivery.clone()).await.unwrap();
        s.settle(delivery).await.unwrap();
        let rows = s.usage_records(a, None, 100).await.unwrap();
        assert_eq!(rows.len(), if mixed_legacy_detail { 3 } else { 2 });
        assert!(!rows.iter().any(|r| r.execution_id == start.attempt_id));
        for p in [&first, &second] {
            assert_eq!(
                rows.iter()
                    .find(|r| r.execution_id == p.execution_id)
                    .unwrap()
                    .billing_status,
                "pending"
            );
        }
        if mixed_legacy_detail {
            assert_eq!(
                rows.iter()
                    .find(|r| r.execution_id == child_id)
                    .unwrap()
                    .billing_status,
                "charged"
            );
        }
        let summary = s.usage(a, None, None, NOW).await.unwrap();
        assert_eq!(summary.totals.attempts, 1);
        assert_eq!(summary.totals.requests, 1);
        assert_eq!(summary.unresolved_attempts, 1);
    }
    s.shutdown().await.unwrap();
}
