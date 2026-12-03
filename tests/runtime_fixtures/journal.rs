use oxyproxy_api::runtime::{
    backends::git::{GitConfig, GitStore},
    credentials::RefreshJournal,
};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn source_directory_claim_dispatched_rejection_and_terminal_ownership() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join(".codex-refresh");
    let journal = RefreshJournal::open(directory.clone()).unwrap();
    let key = "b".repeat(64);
    assert!(journal.claim(&key).await.unwrap());
    assert!(directory.join(&key).is_dir());
    assert!(!directory.join(&key).join("receipt").exists());
    assert_eq!(
        journal.read(&key).await.unwrap().unwrap(),
        b"{\"stage\":\"pending\"}"
    );
    journal.mark_dispatched(&key).await.unwrap();
    assert_eq!(
        journal.read(&key).await.unwrap().unwrap(),
        b"{\"stage\":\"dispatched\"}"
    );
    let restarted = RefreshJournal::open(directory.clone()).unwrap();
    assert!(!restarted.claim(&key).await.unwrap());
    assert!(restarted.release_before_send(&key).await.is_err());
    assert!(journal.complete(&key, b"not-json").await.is_err());
    journal.reject(&key, "invalid_grant").await.unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&journal.read(&key).await.unwrap().unwrap())
            .unwrap(),
        json!({"rejected":"invalid_grant"})
    );
    assert!(journal.release_before_send(&key).await.is_err());
    assert!(journal.mark_dispatched(&key).await.is_err());
    let other = "c".repeat(64);
    assert!(journal.claim(&other).await.unwrap());
    journal.mark_dispatched(&other).await.unwrap();
    journal.release_before_send(&other).await.unwrap();
    assert!(restarted.claim(&other).await.unwrap());
    let legacy = "d".repeat(64);
    std::fs::write(directory.join(&legacy), b"{\"stage\":\"pending\"}").unwrap();
    assert!(!journal.claim(&legacy).await.unwrap());
    assert_eq!(
        journal.read(&legacy).await.unwrap().unwrap(),
        b"{\"stage\":\"pending\"}"
    );
    assert!(journal.release_before_send(&legacy).await.is_err());
}

#[tokio::test]
async fn authoritative_git_journal_survives_disposable_mirror_and_never_replays() {
    let root = tempfile::tempdir().unwrap();
    let remote = root.path().join("remote.git");
    git2::Repository::init_bare(&remote).unwrap();
    let config = |name: &str| GitConfig {
        url: remote.to_string_lossy().into_owned(),
        username: String::new(),
        token: String::new(),
        branch: "main".into(),
        local_path: root.path().join(name),
    };
    let store = tokio::task::spawn_blocking({
        let config = config("one");
        move || GitStore::open(config)
    })
    .await
    .unwrap()
    .unwrap();
    let journal = Arc::new(RefreshJournal::from_git(store));
    let key = "e".repeat(64);
    assert!(journal.claim(&key).await.unwrap());
    journal.mark_dispatched(&key).await.unwrap();
    let second = tokio::task::spawn_blocking({
        let config = config("two");
        move || GitStore::open(config)
    })
    .await
    .unwrap()
    .unwrap();
    let second = RefreshJournal::from_git(second);
    assert!(!second.claim(&key).await.unwrap());
    assert_eq!(
        second.read(&key).await.unwrap().unwrap(),
        b"{\"stage\":\"dispatched\"}"
    );
    assert!(second.release_before_send(&key).await.is_err());
    journal
        .complete(
            &key,
            b"{\"value\":{\"access_token\":\"fixture\",\"refresh_token\":\"rotated\"}}",
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&second.read(&key).await.unwrap().unwrap())
            .unwrap()["value"]["refresh_token"],
        "rotated"
    );
    assert!(journal.complete(&key, b"{}").await.is_err());
    let repo = git2::Repository::open_bare(remote).unwrap();
    assert!(
        repo.find_reference(&format!("refs/tags/cliproxy-refresh/claim/{key}"))
            .is_ok()
    );
    assert!(
        repo.find_reference(&format!("refs/tags/cliproxy-refresh/receipt/{key}"))
            .is_ok()
    );
}
