use oxyproxy_api::{
    core::{Admission, AdmissionRequest, AttemptStart, ResetCommand, Settlement, UsageRecord},
    store::{
        CredentialInfo, Inventory, KeyCreate, KeyPatch, PriceCreate, ProviderInfo, Store,
        StoreError,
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
