use oxyproxy_api::runtime::{
    RuntimeError,
    backends::{Authority, LocalStore},
    credentials::Credentials,
};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[tokio::test]
async fn candidate_refresh_deletes_owned_fields_and_persists_before_publication() {
    let temp = tempfile::tempdir().unwrap();
    let authority = Arc::new(Authority::Local(
        LocalStore::open(temp.path().join("auth"), temp.path().join("config.yaml")).unwrap(),
    ));
    let store = Credentials::open_with_authority(authority).unwrap();
    store.save_authoritative("credential.json", &json!({"type":"meta", "access_token":"old", "dca_token":"dca", "dca_expire":77, "expired":1, "subs_tier_name":"stale", "priority":8, "unknown":{"keep":true}})).await.unwrap();
    let before = store.snapshot()[0].clone();
    let accepted = store
        .refresh_candidate(before.clone(), |before| async move {
            let mut candidate = (*before).clone();
            candidate.metadata.remove("expired");
            candidate.metadata.remove("subs_tier_name");
            candidate
                .metadata
                .insert("access_token".into(), json!("new"));
            Ok(candidate)
        })
        .await
        .unwrap();
    let disk: Value =
        serde_json::from_slice(&std::fs::read(temp.path().join("auth/credential.json")).unwrap())
            .unwrap();
    assert!(disk.get("expired").is_none());
    assert!(disk.get("subs_tier_name").is_none());
    assert_eq!(disk["access_token"], "new");
    assert_eq!(disk["dca_expire"], 77);
    assert_eq!(disk["priority"], 8);
    assert_eq!(disk["unknown"], json!({"keep":true}));
    assert_eq!(accepted.metadata["access_token"], "new");
    assert_eq!(accepted.generation, before.generation + 1);
    let calls = AtomicUsize::new(0);
    let adopted = store
        .refresh_candidate(before, |_| async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(RuntimeError::Invalid(
                "must not execute stale refresh".into(),
            ))
        })
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(adopted.generation, accepted.generation);
}

#[tokio::test]
async fn candidate_refresh_rejects_identity_replacement_and_concurrent_disk_changes() {
    let temp = tempfile::tempdir().unwrap();
    let store = Credentials::open(temp.path().to_path_buf()).unwrap();
    store
        .save(
            "credential.json",
            &json!({"type":"meta", "access_token":"old", "unknown":true}),
        )
        .unwrap();
    let before = store.snapshot()[0].clone();
    assert!(matches!(
        store
            .refresh_candidate(before.clone(), |before| async move {
                let mut candidate = (*before).clone();
                candidate.provider = Arc::from("codex");
                Ok(candidate)
            })
            .await,
        Err(RuntimeError::StaleCredential)
    ));
    let path = temp.path().join("credential.json");
    assert!(matches!(
        store
            .refresh_candidate(before, |before| async move {
                let mut candidate = (*before).clone();
                candidate
                    .metadata
                    .insert("access_token".into(), json!("refreshed"));
                std::fs::write(
                    path,
                    br#"{"type":"meta","access_token":"admin","unknown":true}"#,
                )?;
                Ok(candidate)
            })
            .await,
        Err(RuntimeError::StaleCredential)
    ));
    let disk: Value =
        serde_json::from_slice(&std::fs::read(temp.path().join("credential.json")).unwrap())
            .unwrap();
    assert_eq!(disk["access_token"], "admin");
}
