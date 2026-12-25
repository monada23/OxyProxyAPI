use git2::{Index, IndexEntry, IndexTime, Oid, Repository, Signature};
use oxyproxy_api::runtime::{
    backends::{
        Authority,
        git::{GitConfig, GitStore},
    },
    credentials::Credentials,
};
use serde_json::json;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

fn config(remote: &Path, local_path: PathBuf) -> GitConfig {
    GitConfig {
        url: remote.to_string_lossy().into_owned(),
        username: String::new(),
        token: String::new(),
        branch: "main".into(),
        local_path,
    }
}

// CPA publishes a complete tree in a parentless commit, not an ancestral update.
fn peer_snapshot(remote: &Path, port: u16, token: &str) -> Oid {
    let repo = Repository::open_bare(remote).unwrap();
    let mut index = Index::new().unwrap();
    for (path, bytes) in [
        ("config/config.yaml", format!("port: {port}\n").into_bytes()),
        (
            "auths/seed.json",
            serde_json::to_vec(&json!({"type":"codex","access_token":token})).unwrap(),
        ),
    ] {
        index
            .add(&IndexEntry {
                ctime: IndexTime::new(0, 0),
                mtime: IndexTime::new(0, 0),
                dev: 0,
                ino: 0,
                mode: 0o100644,
                uid: 0,
                gid: 0,
                file_size: bytes.len().try_into().unwrap(),
                id: repo.blob(&bytes).unwrap(),
                flags: 0,
                flags_extended: 0,
                path: path.as_bytes().to_vec(),
            })
            .unwrap();
    }
    let tree = repo.find_tree(index.write_tree_to(&repo).unwrap()).unwrap();
    let signature = Signature::now("CPA peer", "peer@example.test").unwrap();
    let oid = repo
        .commit(None, &signature, &signature, "Peer snapshot", &tree, &[])
        .unwrap();
    repo.reference("refs/heads/main", oid, true, "Peer snapshot")
        .unwrap();
    oid
}

#[test]
fn parentless_peer_snapshot_survives_reopening_the_same_mirror() {
    let root = tempfile::tempdir().unwrap();
    let remote = root.path().join("remote.git");
    Repository::init_bare(&remote).unwrap();
    let local = root.path().join("mirror");
    let first = GitStore::open(config(&remote, local.clone())).unwrap();
    first.save_config(b"port: 8317\n").unwrap();
    first
        .save_auth("seed.json", &json!({"type":"codex","access_token":"old"}))
        .unwrap();
    drop(first);
    let replacement = peer_snapshot(&remote, 8320, "peer-token");
    let reopened = GitStore::open(config(&remote, local)).unwrap();
    let authority = Arc::new(Authority::Git(reopened.clone()));
    assert_eq!(authority.load_config(false).unwrap().unwrap().port(), 8320);
    let credentials = Credentials::open_with_authority(authority).unwrap();
    assert_eq!(
        credentials.snapshot()[0].metadata["access_token"],
        "peer-token"
    );
    let repo = Repository::open(&reopened.mirror.root).unwrap();
    assert_eq!(repo.head().unwrap().target(), Some(replacement));
    assert_eq!(repo.find_commit(replacement).unwrap().parent_count(), 0);
    assert_eq!(reopened.mirror.observed_config().unwrap(), b"port: 8320\n");
    assert_eq!(
        reopened.mirror.observed_auths()["seed.json"],
        std::fs::read(reopened.mirror.auth_dir.join("seed.json")).unwrap()
    );
}

#[test]
fn parentless_peer_snapshot_never_replaces_user_commits_or_dirty_paths() {
    let root = tempfile::tempdir().unwrap();
    let remote = root.path().join("remote.git");
    Repository::init_bare(&remote).unwrap();
    let seed = GitStore::open(config(&remote, root.path().join("seed"))).unwrap();
    seed.save_config(b"port: 8317\n").unwrap();
    seed.save_auth("seed.json", &json!({"type":"codex","access_token":"old"}))
        .unwrap();
    let user = GitStore::open(config(&remote, root.path().join("user"))).unwrap();
    let dirty = GitStore::open(config(&remote, root.path().join("dirty"))).unwrap();
    let repo = Repository::open(&user.mirror.root).unwrap();
    std::fs::write(user.mirror.root.join("user.txt"), b"user-owned").unwrap();
    let mut index = repo.index().unwrap();
    index.add_path(Path::new("user.txt")).unwrap();
    index.write().unwrap();
    let tree = repo.find_tree(index.write_tree().unwrap()).unwrap();
    let parent = repo.head().unwrap().peel_to_commit().unwrap();
    let signature = Signature::now("User", "user@example.test").unwrap();
    let user_tip = repo
        .commit(
            Some("HEAD"),
            &signature,
            &signature,
            "User commit",
            &tree,
            &[&parent],
        )
        .unwrap();
    std::fs::write(&dirty.mirror.config_path, b"port: 8399\n").unwrap();
    peer_snapshot(&remote, 8320, "peer-token");
    assert!(user.sync().is_err());
    assert!(dirty.sync().is_err());
    assert_eq!(repo.head().unwrap().target(), Some(user_tip));
    assert_eq!(
        std::fs::read(user.mirror.root.join("user.txt")).unwrap(),
        b"user-owned"
    );
    assert_eq!(
        std::fs::read(&dirty.mirror.config_path).unwrap(),
        b"port: 8399\n"
    );
    assert!(GitStore::open(config(&remote, user.mirror.root.clone())).is_err());
    assert!(GitStore::open(config(&remote, dirty.mirror.root.clone())).is_err());
    assert_eq!(repo.head().unwrap().target(), Some(user_tip));
    assert_eq!(
        std::fs::read(&dirty.mirror.config_path).unwrap(),
        b"port: 8399\n"
    );
}

#[tokio::test]
async fn two_credential_consumers_synchronize_before_save_refresh_and_delete() {
    let root = tempfile::tempdir().unwrap();
    let remote = root.path().join("remote.git");
    Repository::init_bare(&remote).unwrap();
    let one = GitStore::open(config(&remote, root.path().join("one"))).unwrap();
    one.save_config(b"port: 8317\n").unwrap();
    let first = Credentials::open_with_authority(Arc::new(Authority::Git(one.clone()))).unwrap();
    first
        .save_authoritative("left.json", &json!({"type":"codex","access_token":"left"}))
        .await
        .unwrap();
    first
        .save_authoritative(
            "right.json",
            &json!({"type":"codex","access_token":"right","unknown":{"keep":true}}),
        )
        .await
        .unwrap();
    let two = GitStore::open(config(&remote, root.path().join("two"))).unwrap();
    let authority = Arc::new(Authority::Git(two));
    let second = Credentials::open_with_authority(authority.clone()).unwrap();
    let right = second
        .snapshot()
        .iter()
        .find(|auth| auth.file_name.as_ref() == "right.json")
        .unwrap()
        .clone();
    first
        .save_authoritative(
            "left.json",
            &json!({"type":"codex","access_token":"left-new"}),
        )
        .await
        .unwrap();
    one.save_config(b"port: 8321\n").unwrap();
    let refreshed = second
        .refresh(right, |_| async { Ok(json!({"access_token":"right-new"})) })
        .await
        .unwrap();
    assert_eq!(refreshed.metadata["access_token"], "right-new");
    assert_eq!(refreshed.metadata["unknown"]["keep"], true);
    assert_eq!(authority.load_config(false).unwrap().unwrap().port(), 8321);
    assert_eq!(
        second
            .snapshot()
            .iter()
            .find(|auth| auth.file_name.as_ref() == "left.json")
            .unwrap()
            .metadata["access_token"],
        "left-new"
    );
    first.remove_authoritative("left.json").await.unwrap();
    let final_store = GitStore::open(config(&remote, root.path().join("final"))).unwrap();
    let final_credentials =
        Credentials::open_with_authority(Arc::new(Authority::Git(final_store))).unwrap();
    assert_eq!(final_credentials.snapshot().len(), 1);
    assert_eq!(
        final_credentials.snapshot()[0].metadata["access_token"],
        "right-new"
    );
}

#[tokio::test]
async fn watched_exact_bytes_and_tracked_removal_preserve_peer_changes_and_observations() {
    let root = tempfile::tempdir().unwrap();
    let remote = root.path().join("remote.git");
    Repository::init_bare(&remote).unwrap();
    let one = GitStore::open(config(&remote, root.path().join("one"))).unwrap();
    one.save_config(b"port: 8317\n").unwrap();
    one.save_auth_bytes(
        "watched.json",
        b"{\"type\":\"codex\",\"access_token\":\"old\"}",
    )
    .unwrap();
    let two = GitStore::open(config(&remote, root.path().join("two"))).unwrap();
    let baseline = one.mirror.observed_auths()["watched.json"].clone();
    let edited = b"{\n  \"type\": \"codex\", \"access_token\": \"new\", \"numeric\": 1.00\n}\n";
    std::fs::write(one.mirror.auth_dir.join("watched.json"), edited).unwrap();
    two.save_auth("peer.json", &json!({"type":"codex","access_token":"peer"}))
        .unwrap();
    one.persist_auth_file("watched.json", Some(&baseline), Some(edited))
        .unwrap();
    assert_eq!(one.mirror.observed_auths()["watched.json"], edited);
    assert!(one.mirror.auth_dir.join("peer.json").exists());
    let config_baseline = one.mirror.observed_config().unwrap();
    let raw_config = b"port: 8322\nremote-management:\n  secret-key: watched-secret\n";
    std::fs::write(&one.mirror.config_path, raw_config).unwrap();
    one.persist_config_file(Some(&config_baseline), raw_config)
        .unwrap();
    let prepared = std::fs::read(&one.mirror.config_path).unwrap();
    assert_ne!(prepared, raw_config);
    let parsed = oxyproxy_api::config::Config::parse_yaml(&prepared).unwrap();
    assert_eq!(parsed.port(), 8322);
    assert_eq!(one.mirror.observed_config().unwrap(), prepared);
    std::fs::remove_file(one.mirror.auth_dir.join("watched.json")).unwrap();
    let authority = Authority::Git(one.clone());
    two.save_auth("another.json", &json!({"type":"codex"}))
        .unwrap();
    assert!(authority.persist_watched_files().await.is_err());
    assert_eq!(one.mirror.observed_auths()["watched.json"], edited);
    assert!(!one.mirror.auth_dir.join("watched.json").exists());
    let reopened = GitStore::open(config(&remote, root.path().join("final"))).unwrap();
    assert_eq!(
        std::fs::read(reopened.mirror.auth_dir.join("watched.json")).unwrap(),
        edited
    );
    assert!(reopened.mirror.auth_dir.join("peer.json").exists());
    assert!(reopened.mirror.auth_dir.join("another.json").exists());
    assert_eq!(
        std::fs::read(&reopened.mirror.config_path).unwrap(),
        prepared
    );
    authority.delete_auth("watched.json").await.unwrap();
    one.persist_auth_file("watched.json", Some(edited), None)
        .unwrap();
    assert!(!one.mirror.observed_auths().contains_key("watched.json"));
    let deleted = GitStore::open(config(&remote, root.path().join("deleted"))).unwrap();
    assert!(!deleted.mirror.auth_dir.join("watched.json").exists());
    assert!(deleted.mirror.auth_dir.join("peer.json").exists());
    assert!(deleted.mirror.auth_dir.join("another.json").exists());
}

#[test]
fn watched_publication_rejects_stale_baseline_changed_bytes_and_staged_user_edits() {
    let root = tempfile::tempdir().unwrap();
    let remote = root.path().join("remote.git");
    Repository::init_bare(&remote).unwrap();
    let store = GitStore::open(config(&remote, root.path().join("mirror"))).unwrap();
    let old = b"{\"type\":\"codex\",\"access_token\":\"old\"}";
    let edited = b"{\"type\":\"codex\",\"access_token\":\"edited\"}";
    store.save_auth_bytes("watched.json", old).unwrap();
    let path = store.mirror.auth_dir.join("watched.json");
    std::fs::write(&path, edited).unwrap();
    assert!(
        store
            .persist_auth_file("watched.json", Some(b"wrong baseline"), Some(edited))
            .is_err()
    );
    assert!(
        store
            .persist_auth_file("watched.json", Some(old), Some(old))
            .is_err()
    );
    let repo = Repository::open(&store.mirror.root).unwrap();
    let mut index = repo.index().unwrap();
    index.add_path(Path::new("auths/watched.json")).unwrap();
    index.write().unwrap();
    let staged = index
        .get_path(Path::new("auths/watched.json"), 0)
        .unwrap()
        .id;
    assert!(
        store
            .persist_auth_file("watched.json", Some(old), Some(edited))
            .is_err()
    );
    assert_eq!(
        repo.index()
            .unwrap()
            .get_path(Path::new("auths/watched.json"), 0)
            .unwrap()
            .id,
        staged
    );
    assert_eq!(std::fs::read(&path).unwrap(), edited);
    std::fs::remove_file(&path).unwrap();
    assert!(store.delete_auth("watched.json").is_err());
    assert_eq!(
        repo.index()
            .unwrap()
            .get_path(Path::new("auths/watched.json"), 0)
            .unwrap()
            .id,
        staged
    );
    let reopened = GitStore::open(config(&remote, root.path().join("peer"))).unwrap();
    assert_eq!(
        std::fs::read(reopened.mirror.auth_dir.join("watched.json")).unwrap(),
        old
    );
}

#[tokio::test]
async fn startup_and_explicit_config_saves_publish_prepared_snapshots() {
    use oxyproxy_api::{runtime::backends::BackendConfig, transport::Transport};

    let root = tempfile::tempdir().unwrap();
    let remote = root.path().join("remote.git");
    Repository::init_bare(&remote).unwrap();
    let authority = Authority::open(
        BackendConfig::Git {
            url: remote.to_string_lossy().into_owned(),
            username: String::new(),
            token: String::new(),
            branch: "main".into(),
            local_path: root.path().join("mirror"),
        },
        Arc::new(Transport::new(Default::default()).unwrap()),
        Default::default(),
        Some(b"port: 8317\nremote-management:\n  secret-key: startup-secret\n"),
    )
    .await
    .unwrap()
    .unwrap();
    let initial = authority.load_config(false).unwrap().unwrap();
    assert_eq!(initial.port(), 8317);
    assert!(
        bcrypt::verify(
            "startup-secret",
            initial.value["remote-management"]["secret-key"]
                .as_str()
                .unwrap()
        )
        .unwrap()
    );
    let peer = GitStore::open(config(&remote, root.path().join("peer"))).unwrap();
    peer.save_config(b"port: 8320\n").unwrap();
    authority.save_config(b"port: 8330\n").await.unwrap();
    let saved = authority.load_config(false).unwrap().unwrap();
    assert_eq!(saved.port(), 8330);
    let reopened = GitStore::open(config(&remote, root.path().join("reopened"))).unwrap();
    assert_eq!(
        std::fs::read(authority.config_path()).unwrap(),
        std::fs::read(&reopened.mirror.config_path).unwrap()
    );
}
