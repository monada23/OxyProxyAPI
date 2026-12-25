use oxyproxy_api::runtime::kv::{KvLifecycle, configured_path, resolve_configured_path};
use std::{path::Path, sync::Arc, time::Duration};

#[test]
fn configured_kv_path_matches_auth_dir_and_explicit_path_rules() {
    assert_eq!(
        configured_path("  ", Path::new("/auth")),
        Path::new("/auth/kv.db")
    );
    assert_eq!(
        configured_path(" ./data/kv.db ", Path::new("/ignored")),
        Path::new("./data/kv.db")
    );
    assert_eq!(
        resolve_configured_path(" ./data/kv.db ", Path::new("/auth")).unwrap(),
        std::env::current_dir().unwrap().join("data/kv.db")
    );
}

#[test]
fn kv_lifecycle_reuses_same_configuration_and_keeps_old_handles_live() {
    let directory = tempfile::tempdir().unwrap();
    let first_path = directory.path().join("one.db");
    let second_path = directory.path().join("two.db");
    let lifecycle = Arc::new(KvLifecycle::new());
    let first = lifecycle.publish(Some(&first_path)).unwrap();
    let handle = lifecycle.handle();
    first.set("key", b"one", Default::default()).unwrap();
    assert!(Arc::ptr_eq(
        &first,
        &lifecycle.publish(Some(&first_path)).unwrap()
    ));

    let second = lifecycle.publish(Some(&second_path)).unwrap();
    assert!(!Arc::ptr_eq(&first, &second));
    assert!(Arc::ptr_eq(&handle.current().unwrap(), &second));
    assert_eq!(first.get("key").unwrap().as_deref(), Some(&b"one"[..]));
    assert_eq!(second.get("key").unwrap(), None);

    let memory = lifecycle.publish(None).unwrap();
    memory
        .set("ephemeral", b"value", Default::default())
        .unwrap();
    assert_eq!(
        lifecycle.publish(None).unwrap().get("ephemeral").unwrap(),
        Some(b"value".to_vec())
    );
    assert_eq!(lifecycle.publish(None).unwrap().path(), Path::new(""));
    assert_eq!(first.ttl("key").unwrap(), Some(Duration::ZERO));
}

#[tokio::test]
async fn enabled_open_failure_invalidates_managed_consumers_until_reconfigured() {
    use oxyproxy_api::{plugin::kv::KvService, providers::claude::ClaudeState};
    use tokio_util::sync::CancellationToken;

    let directory = tempfile::tempdir().unwrap();
    let lifecycle = Arc::new(KvLifecycle::new());
    lifecycle.publish(None).unwrap();
    let handle = lifecycle.handle();
    let plugin = KvService::Managed(handle.clone());
    let claude = ClaudeState::Managed(handle.clone());
    let invalid_parent = directory.path().join("not-a-directory");
    std::fs::write(&invalid_parent, b"file").unwrap();
    assert!(
        lifecycle
            .publish(Some(&invalid_parent.join("kv.db")))
            .is_err()
    );
    assert!(lifecycle.current().is_none());
    assert!(handle.current().is_err());
    let cancel = CancellationToken::new();
    assert!(plugin.get("key", &cancel).await.is_err());
    assert!(
        plugin
            .set(
                "key",
                bytes::Bytes::from_static(b"lost"),
                Default::default(),
                &cancel
            )
            .await
            .is_err()
    );
    assert!(claude.get("key", &cancel).await.is_err());
    assert!(
        claude
            .set(
                "key",
                bytes::Bytes::from_static(b"lost"),
                Duration::ZERO,
                false,
                &cancel
            )
            .await
            .is_err()
    );
    lifecycle.publish(None).unwrap();
    assert!(
        plugin
            .set(
                "key",
                bytes::Bytes::from_static(b"memory"),
                Default::default(),
                &cancel
            )
            .await
            .unwrap()
    );
    assert_eq!(
        claude.get("key", &cancel).await.unwrap().as_deref(),
        Some(&b"memory"[..])
    );
}
