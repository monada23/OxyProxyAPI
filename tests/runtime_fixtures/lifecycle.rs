use chrono::{DateTime, Utc};
use oxyproxy_api::runtime::{
    discovery::{DiscoveredService, TxtOptions, apply_txt_records, build_txt_records},
    realtime::{CallAccess, CallClaim, CallOwner, CallRegistration, CallRoute, Calls},
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};
fn owner() -> CallOwner {
    CallOwner {
        principal: Arc::from("key-a"),
        provider: Arc::from("api-key"),
        client_secret_principal: Arc::from("secret-a"),
    }
}
fn registration(id: &str) -> CallRegistration {
    CallRegistration {
        call_id: id.into(),
        owner: owner(),
        route: CallRoute {
            credential_id: Arc::from("codex.json"),
            model: Arc::from("gpt-realtime"),
            session_id: Arc::from("session-a"),
            parent_session_id: Arc::from("parent-a"),
            context: None,
        },
        session: json!({"type":"realtime"}),
        ..Default::default()
    }
}
#[tokio::test]
async fn actual_call_identity_exclusive_sideband_ownership_and_expiry() {
    let initial = Utc::now();
    let seconds = Arc::new(AtomicI64::new(initial.timestamp()));
    let clock = seconds.clone();
    let calls = Arc::new(Calls::with_clock(
        0,
        Arc::new(move || DateTime::from_timestamp(clock.load(Ordering::Relaxed), 0).unwrap()),
    ));
    let call = calls
        .insert(registration("call_real-upstream-id"), initial)
        .await
        .unwrap();
    assert_eq!(call.id, "call_real-upstream-id");
    assert_eq!(call.route.credential_id.as_ref(), "codex.json");
    assert_eq!(call.route.parent_session_id.as_ref(), "parent-a");
    assert!(matches!(
        calls.claim(
            &call.id,
            CallAccess::Owner {
                principal: "key-b",
                provider: "api-key"
            },
            initial
        ),
        CallClaim::Forbidden
    ));
    assert!(matches!(
        calls.claim(
            &call.id,
            CallAccess::Owner {
                principal: "key-a",
                provider: "other"
            },
            initial
        ),
        CallClaim::Forbidden
    ));
    assert!(matches!(
        calls.claim(
            &call.id,
            CallAccess::ClientSecret {
                principal: "secret-b"
            },
            initial
        ),
        CallClaim::Forbidden
    ));
    let CallClaim::Acquired(lease) = calls.claim(
        &call.id,
        CallAccess::ClientSecret {
            principal: "secret-a",
        },
        initial,
    ) else {
        panic!("secret owner could not claim")
    };
    assert!(matches!(
        calls.claim(
            &call.id,
            CallAccess::Owner {
                principal: "key-a",
                provider: "api-key"
            },
            initial
        ),
        CallClaim::Busy
    ));
    let later = initial + chrono::Duration::hours(2);
    seconds.store(later.timestamp(), Ordering::Relaxed);
    assert_eq!(calls.cleanup(later).await.unwrap(), 0);
    drop(lease);
    assert!(
        calls
            .get(
                &call.id,
                CallAccess::Owner {
                    principal: "key-a",
                    provider: "api-key"
                },
                later + chrono::Duration::minutes(59)
            )
            .is_some()
    );
    assert_eq!(
        calls
            .cleanup(later + chrono::Duration::hours(1))
            .await
            .unwrap(),
        1
    );
    assert!(call.cancel.is_cancelled());
    assert!(
        calls
            .get(
                &call.id,
                CallAccess::Owner {
                    principal: "key-a",
                    provider: "api-key"
                },
                later
            )
            .is_none()
    );
}
#[tokio::test]
async fn stale_sideband_completion_cannot_remove_replacement_call() {
    let calls = Arc::new(Calls::new(0));
    let now = Utc::now();
    let first = calls.insert(registration("same-call"), now).await.unwrap();
    let CallClaim::Acquired(lease) = calls.claim(
        "same-call",
        CallAccess::Owner {
            principal: "key-a",
            provider: "api-key",
        },
        now,
    ) else {
        panic!("missing call")
    };
    let replacement = calls.insert(registration("same-call"), now).await.unwrap();
    assert!(first.cancel.is_cancelled());
    lease.complete().await.unwrap();
    assert!(!replacement.cancel.is_cancelled());
    assert!(Arc::ptr_eq(
        &calls
            .get(
                "same-call",
                CallAccess::Owner {
                    principal: "key-a",
                    provider: "api-key"
                },
                now
            )
            .unwrap(),
        &replacement
    ));
    calls.close().await.unwrap();
    assert!(replacement.cancel.is_cancelled());
    assert!(calls.insert(registration("bad/id"), now).await.is_err());
}
#[test]
fn discovery_draft_legacy_tokens_paths_and_wire_budgets() {
    let records = build_txt_records(&TxtOptions {
        path: "/gateway".into(),
        instance_id: "fixture".into(),
        ..Default::default()
    })
    .unwrap();
    assert!(records.iter().map(|record| record.len() + 1).sum::<usize>() <= 400);
    assert!(records.contains(&"auth_type=api_key".into()));
    assert!(records.contains(&"role=standalone".into()));
    let mut service = DiscoveredService::default();
    assert!(apply_txt_records(&mut service, &records));
    assert_eq!(service.endpoints["responses"], "/gateway/v1/responses");
    assert_eq!(service.auth_methods, ["api_key"]);
    assert_eq!(service.instance_id, "fixture");
    let legacy = [
        "version=1",
        "tls=0",
        "auth_required=true",
        "instance_id=older",
        "api_openai=/v1",
        "api_gemini=/v1beta",
        "protocols=responses,generate-content",
        "auth_methods=api_key",
    ]
    .map(str::to_owned);
    assert!(apply_txt_records(&mut service, &legacy));
    assert_eq!(
        service.endpoints["generate-content"],
        "/v1beta/models/{model}:generateContent"
    );
    assert!(service.path.is_empty());
    assert_eq!(service.instance_id, "older");
    for invalid in ["//authority", "/a/../b", "/a%2fb", "/a?query", "/a/"] {
        let options = TxtOptions {
            path: invalid.into(),
            ..Default::default()
        };
        assert!(build_txt_records(&options).is_err());
    }
    let records = [
        "txtvers=2",
        "version=1",
        "path=/",
        "tls=0",
        "auth=1",
        "auth_required=true",
        "api_openai=/v1",
    ]
    .map(str::to_owned);
    assert!(!apply_txt_records(&mut service, &records));
    let mut records = build_txt_records(&TxtOptions::default()).unwrap();
    records.extend([
        format!("custom={}", "a".repeat(240)),
        format!("other={}", "b".repeat(240)),
    ]);
    assert!(!apply_txt_records(&mut service, &records));
    let valid = [
        "txtvers=1",
        "path=/",
        "tls=0",
        "auth=1",
        "protocols=responses,responses,unknown",
        "auth_type=oauth,api_key,other",
        "id=first",
        "ID=second",
    ]
    .map(str::to_owned);
    assert!(apply_txt_records(&mut service, &valid));
    assert_eq!(service.instance_id, "first");
    assert_eq!(service.protocols, ["responses"]);
    assert_eq!(service.auth_methods, ["oauth", "api_key"]);
    assert_eq!(
        service.endpoints,
        BTreeMap::from([("responses".into(), "/v1/responses".into())])
    );
}

#[test]
fn discovery_duplicate_txt_budget_recovers_after_a_smaller_update() {
    let mut records = ["txtvers=1", "path=/", "tls=0", "auth=1"]
        .map(str::to_owned)
        .to_vec();
    records.extend(vec![format!("x={}", "a".repeat(199)); 2]);
    let mut service = DiscoveredService::default();
    let before = apply_txt_records(&mut service, &records);
    records.pop();
    let after = apply_txt_records(&mut service, &records);
    assert_eq!((before, after), (false, true));
    assert_eq!(service.raw_txt["x"], "a".repeat(199));
    assert_eq!(service.path, "/");
}
