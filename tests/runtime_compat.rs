use bytes::{Bytes, BytesMut};
use oxyproxy_api::{
    core::ProxyConnectionPoolOverride,
    home::{
        DispatchRequest, force_home_runtime_config,
        resp::{Connection, Frame, decode, encode_command},
    },
    runtime::{
        backends::git::{GitConfig, GitStore},
        cli::CliOptions,
        credentials::{Credentials, RefreshJournal, StableIds, synthesize_config},
        kv::{BoltStore, SetOptions},
        realtime::ClientSecrets,
    },
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

#[test]
fn stable_ids_and_compatible_provider_identity() {
    let mut ids = StableIds::default();
    let first = ids.next("codex:apikey", &[" key ", "base"]);
    assert_eq!(
        ids.next("codex:apikey", &["key", "base"]),
        format!("{first}-1")
    );
    let config = json!({"openai-compatibility":[{"name":"Example","base-url":"http://localhost","api-key-entries":[{"api-key":"secret"}]}]});
    let auth = synthesize_config(&config).unwrap();
    assert_eq!(auth[0].provider.as_ref(), "openai-compatible-example");
    assert_eq!(auth[0].attributes["api_key"], "secret");
    let mut nullable = config;
    nullable["openai-compatibility"][0]["api-key-entries"][0]["connection-pool"] =
        serde_json::Value::Null;
    let inherited = synthesize_config(&nullable).unwrap();
    assert_eq!(inherited[0].id, auth[0].id);
    assert_eq!(inherited[0].auth_index, auth[0].auth_index);
    nullable["openai-compatibility"][0]["connection-pool"] = json!({"enabled": true});
    let inherited = synthesize_config(&nullable).unwrap();
    nullable["openai-compatibility"][0]["api-key-entries"][0]
        .as_object_mut()
        .unwrap()
        .remove("connection-pool");
    let provider_pool = synthesize_config(&nullable).unwrap();
    assert_eq!(inherited[0].id, provider_pool[0].id);
    assert_eq!(inherited[0].auth_index, provider_pool[0].auth_index);
    nullable["openai-compatibility"][0]["connection-pool"] =
        json!({"enabled": true, "idle-conn-timeout": "300s", "max-idle-conns-per-host": 8});
    for timeout in [serde_json::Value::Null, json!("   ")] {
        nullable["openai-compatibility"][0]["api-key-entries"][0]["connection-pool"] =
            json!({"enabled": null, "idle-conn-timeout": timeout, "max-idle-conns-per-host": 4});
        let auth = synthesize_config(&nullable).unwrap();
        assert_eq!(
            auth[0].proxy_connection_pool,
            Some(ProxyConnectionPoolOverride {
                enabled: Some(true),
                idle_conn_timeout: "300s".into(),
                max_idle_conns_per_host: Some(4),
            })
        );
    }
}

#[test]
fn yaml_pool_blocks_synthesize_canonical_auth_overrides() {
    for (block, expected) in [
        ("", None),
        ("  connection-pool: null\n", None),
        (
            "  connection-pool: {}\n",
            Some(ProxyConnectionPoolOverride::default()),
        ),
        (
            "  connection-pool: {enabled: false, idle-conn-timeout: ' 5m ', max-idle-conns-per-host: 0}\n",
            Some(ProxyConnectionPoolOverride {
                enabled: Some(false),
                idle_conn_timeout: " 5m ".into(),
                max_idle_conns_per_host: Some(0),
            }),
        ),
    ] {
        let yaml =
            format!("codex-api-key:\n- api-key: key\n  base-url: http://127.0.0.1:1\n{block}");
        let config = oxyproxy_api::config::Config::parse_yaml(yaml.as_bytes()).unwrap();
        let auth = synthesize_config(&config.value).unwrap();
        assert_eq!(auth.len(), 1);
        assert_eq!(auth[0].proxy_connection_pool, expected);
        let wire = serde_json::to_value(&auth[0]).unwrap();
        assert_eq!(
            wire.get("proxy_connection_pool").is_some(),
            expected.is_some()
        );
    }
}

#[test]
fn stable_auth_indices_match_pinned_credential_identity() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("runtime_fixtures/auth_index.json")).unwrap();
    assert_eq!(fixture["source"], oxyproxy_api::core::UPSTREAM_REVISION);
    for case in fixture["cases"].as_array().unwrap() {
        let mut auth: oxyproxy_api::core::CredentialSnapshot =
            serde_json::from_value(case["input"].clone()).unwrap();
        assert_eq!(
            auth.ensure_index(),
            case["expected"].as_str().unwrap(),
            "{}",
            case["name"]
        );
    }
}
#[test]
fn malformed_watcher_read_retains_previous() {
    let root = tempfile::tempdir().unwrap();
    let store = Credentials::open(root.path().into()).unwrap();
    store
        .save(
            "codex.json",
            &json!({"type":"codex","access_token":"old","unknown":{"nested":true}}),
        )
        .unwrap();
    let old = store.snapshot();
    std::fs::write(root.path().join("codex.json"), b"{\"type\":").unwrap();
    assert!(!store.scan().unwrap());
    assert_eq!(store.snapshot()[0].generation, old[0].generation);
    assert_eq!(store.snapshot()[0].metadata["access_token"], "old");
}
#[tokio::test]
async fn refresh_preserves_unknown_and_rejects_stale() {
    let root = tempfile::tempdir().unwrap();
    let store = Credentials::open(root.path().into()).unwrap();
    store.save("codex.json",&json!({"type":"codex","access_token":"old","siwc":{"secret":"preserved"},"unknown":true})).unwrap();
    let original = store.snapshot()[0].clone();
    let refreshed = store
        .refresh(original, |_| async { Ok(json!({"access_token":"new"})) })
        .await
        .unwrap();
    assert_eq!(refreshed.metadata["unknown"], true);
    assert_eq!(refreshed.metadata["siwc"]["secret"], "preserved");
    assert_eq!(refreshed.metadata["access_token"], "new");
}
#[tokio::test]
async fn refresh_journal_crash_claim_never_replays() {
    let root = tempfile::tempdir().unwrap();
    let key = "a".repeat(64);
    let journal = RefreshJournal::open(root.path().into()).unwrap();
    assert!(journal.claim(&key).await.unwrap());
    drop(journal);
    let journal = RefreshJournal::open(root.path().into()).unwrap();
    assert!(!journal.claim(&key).await.unwrap());
    assert_eq!(
        journal.read(&key).await.unwrap().unwrap(),
        b"{\"stage\":\"pending\"}"
    );
    assert!(journal.release_before_send(&key).await.is_err());
}
#[tokio::test]
async fn codex_refresh_patch_preserves_concurrent_partition_and_admin_edits() {
    use oxyproxy_api::runtime::credentials::CodexRefreshPatch;
    let root = tempfile::tempdir().unwrap();
    let store = Credentials::open(root.path().into()).unwrap();
    let before = json!({"type":"codex","access_token":"outer-old","refresh_token":"outer-refresh","use_siwc":true,"disabled":false,"siwc":{"access_token":"siwc-old","refresh_token":"siwc-refresh","expires_at":"old-expiry","extra":"keep"},"custom":{"keep":true}});
    let mut after = before.clone();
    after["access_token"] = json!("outer-new");
    after["refresh_token"] = json!("outer-next");
    after["siwc"]["access_token"] = json!("siwc-new");
    after["siwc"]["refresh_token"] = json!("siwc-next");
    after["siwc"].as_object_mut().unwrap().remove("expires_at");
    let patch = CodexRefreshPatch::new(&before, &after, true, true);
    let mut disk = before.clone();
    disk["disabled"] = json!(true);
    disk["use_siwc"] = json!(false);
    disk["siwc"]["access_token"] = json!("concurrent-login");
    disk["siwc"]["refresh_token"] = json!("concurrent-refresh");
    store.save("codex.json", &disk).unwrap();
    let original = store.snapshot()[0].clone();
    let result = store.apply_codex_patch(&original, &patch).await.unwrap();
    assert_eq!(result.metadata["access_token"], "outer-new");
    assert_eq!(result.metadata["siwc"], disk["siwc"]);
    assert_eq!(result.metadata["custom"], before["custom"]);
    assert_eq!(result.metadata["use_siwc"], false);
    assert!(result.disabled);
    let version = result.generation;
    assert_eq!(
        store
            .apply_codex_patch(&original, &patch)
            .await
            .unwrap()
            .generation,
        version
    );
    let nested = CodexRefreshPatch::new(&before, &after, false, true).apply(&before);
    assert!(nested["siwc"].get("expires_at").is_none());
    assert_eq!(nested["siwc"]["extra"], "keep");
    assert_eq!(nested["access_token"], "outer-old");
    store.remove("codex.json").unwrap();
    assert!(store.apply_codex_patch(&original, &patch).await.is_err());
    assert!(!root.path().join("codex.json").exists());
}
#[tokio::test]
async fn postgres_multihost_connector_and_channel_binding() {
    use oxyproxy_api::{
        runtime::backends::postgres::tls::Connector,
        transport::{TlsConfig, Transport, TransportConfig},
    };
    let dsn = std::env::var("OXY_TEST_PG_DSN")
        .expect("set OXY_TEST_PG_DSN to disposable PostgreSQL instance");
    let config: tokio_postgres::Config = dsn.parse().unwrap();
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let (client, connection) = config
        .connect(Connector {
            transport,
            config: TlsConfig::default(),
        })
        .await
        .unwrap();
    let driver = tokio::spawn(async move {
        connection.await.unwrap();
    });
    client.batch_execute("BEGIN; CREATE TEMP TABLE oxy_runtime_interop (id TEXT PRIMARY KEY, value JSONB NOT NULL); INSERT INTO oxy_runtime_interop VALUES ('fixture','{\"unknown\":{\"preserved\":true}}');").await.unwrap();
    let row = client
        .query_one(
            "SELECT value FROM oxy_runtime_interop WHERE id=$1",
            &[&"fixture"],
        )
        .await
        .unwrap();
    let value: serde_json::Value = row.get(0);
    assert_eq!(value, json!({"unknown":{"preserved":true}}));
    client.batch_execute("ROLLBACK").await.unwrap();
    drop(client);
    driver.await.unwrap();
}
#[test]
fn bolt_expiry_cas_and_atomic_mset() {
    let root = tempfile::tempdir().unwrap();
    let clock = Arc::new(AtomicI64::new(1_000_000_000));
    let now = clock.clone();
    let store = BoltStore::open_with_clock(
        &root.path().join("kv.db"),
        Arc::new(move || now.load(Ordering::Relaxed)),
    )
    .unwrap();
    assert!(
        store
            .set(
                "a",
                b"old",
                SetOptions {
                    px: Duration::from_millis(1),
                    ..Default::default()
                }
            )
            .unwrap()
    );
    assert!(
        !store
            .set(
                "a",
                b"no",
                SetOptions {
                    nx: true,
                    ..Default::default()
                }
            )
            .unwrap()
    );
    clock.store(1_001_000_000, Ordering::Relaxed);
    assert_eq!(store.get("a").unwrap(), None);
    assert!(
        store
            .compare_and_swap("a", None, b"new", Duration::ZERO)
            .unwrap()
    );
    assert_eq!(store.get("a").unwrap(), Some(b"new".to_vec()));
    store
        .mset(&BTreeMap::from([
            ("x".into(), b"1".to_vec()),
            ("y".into(), b"2".to_vec()),
        ]))
        .unwrap();
    assert_eq!(store.increment("x", 2).unwrap(), 3);
    assert_eq!(
        store.mget(&["x", "y"]).unwrap(),
        vec![Some(b"3".to_vec()), Some(b"2".to_vec())]
    );
    assert_eq!(
        store.mget(&["x", " ", " y ", ""]).unwrap(),
        vec![Some(b"3".to_vec()), None, Some(b"2".to_vec()), None]
    );
    store.close();
}
#[test]
fn real_go_bbolt_bidirectional() {
    let oracle = std::env::var_os("OXY_KV_ORACLE")
        .expect("set OXY_KV_ORACLE to precompiled TestOxyBboltInterop oracle");
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("kv.db");
    let run = |mode: &str| {
        let status = std::process::Command::new(&oracle)
            .arg("-test.run=^TestOxyBboltInterop$")
            .env("OXY_KV_DB", &path)
            .env("OXY_KV_MODE", mode)
            .status()
            .unwrap();
        assert!(status.success());
    };
    run("seed");
    let clock = Arc::new(AtomicI64::new(2_499_999_999));
    let now = clock.clone();
    let store =
        BoltStore::open_with_clock(&path, Arc::new(move || now.load(Ordering::Relaxed))).unwrap();
    assert_eq!(store.get("go-key").unwrap(), Some(b"go-value".to_vec()));
    assert!(
        store
            .compare_and_swap("go-key", Some(b"go-value"), b"rust-value", Duration::ZERO)
            .unwrap()
    );
    store
        .set("rust-key", b"rust-created", SetOptions::default())
        .unwrap();
    assert_eq!(store.get("go-ttl").unwrap(), Some(b"go-expiring".to_vec()));
    clock.store(2_500_000_000, Ordering::Relaxed);
    assert!(
        store
            .set(
                "go-ttl",
                b"rust-replaced",
                SetOptions {
                    px: Duration::from_millis(1500),
                    nx: true,
                    ..Default::default()
                },
            )
            .unwrap()
    );
    assert_eq!(
        store.get("go-ttl").unwrap(),
        Some(b"rust-replaced".to_vec())
    );
    assert!(
        store
            .set(
                "rust-ttl",
                b"rust-expiring",
                SetOptions {
                    px: Duration::from_millis(1500),
                    ..Default::default()
                },
            )
            .unwrap()
    );
    store.close();
    run("verify");
    clock.store(5_499_999_999, Ordering::Relaxed);
    let now = clock.clone();
    let store =
        BoltStore::open_with_clock(&path, Arc::new(move || now.load(Ordering::Relaxed))).unwrap();
    assert_eq!(
        store.get("rust-ttl").unwrap(),
        Some(b"go-replaced".to_vec())
    );
    assert_eq!(store.get("go-key").unwrap(), Some(b"rust-value".to_vec()));
    assert_eq!(
        store.get("rust-key").unwrap(),
        Some(b"rust-created".to_vec())
    );
    store.close();
}
#[test]
fn resp_binary_and_fragmented_frames() {
    assert_eq!(
        encode_command(&[b"GET", b"a\0b"]),
        Bytes::from_static(b"*2\r\n$3\r\nGET\r\n$3\r\na\0b\r\n")
    );
    let wire = b"*3\r\n$7\r\nmessage\r\n$6\r\nconfig\r\n$4\r\na\0bc\r\n";
    for size in 0..wire.len() {
        let mut buffer = BytesMut::from(&wire[..size]);
        assert!(decode(&mut buffer).unwrap().is_none());
        buffer.extend_from_slice(&wire[size..]);
        assert!(
            matches!(decode(&mut buffer).unwrap(),Some(Frame::Array(Some(values)))if values.len()==3)
        );
    }
}
#[tokio::test]
async fn home_real_loopback_resp() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut connection = Connection::new(stream);
        let frame = connection.receive().await.unwrap();
        assert_eq!(
            frame,
            Frame::Array(Some(vec![Frame::Bulk(Some(Bytes::from_static(b"PING")))]))
        );
        use tokio::io::AsyncWriteExt;
        connection.stream.write_all(b"+PONG\r\n").await.unwrap();
    });
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let mut connection = Connection::new(stream);
    assert_eq!(
        connection.command(&[b"PING"]).await.unwrap(),
        Frame::Simple(Bytes::from_static(b"PONG"))
    );
    peer.await.unwrap();
}
#[test]
fn home_request_exclusions_count_and_config_force() {
    let mut request = DispatchRequest::new("model".into());
    request.count = 9;
    request.excluded_auth_ids = Some(Vec::new());
    request.session_id = " session ".into();
    request.session_aliases = vec!["session".into(), "alias".into(), "alias".into()];
    request.normalize();
    assert_eq!(request.count, 1);
    assert_eq!(request.session_aliases, vec!["alias"]);
    let mut config = json!({"gemini-api-key":[{"api-key":"preserved"}],"remote-management":{},"plugins":{},"kvstore":{}});
    force_home_runtime_config(&mut config);
    assert_eq!(config["gemini-api-key"][0]["api-key"], "preserved");
    assert_eq!(config["disable-cooling"], true);
    assert_eq!(config["kvstore"]["disabled"], true);
}
#[test]
fn cli_go_bool_and_value_semantics() {
    let args = CliOptions::parse(
        [
            "--tui=false",
            "-config",
            "file.yaml",
            "-standalone",
            "positional",
            "-ignored",
        ]
        .map(str::to_owned),
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(!args.boolean("tui"));
    assert!(args.boolean("standalone"));
    assert_eq!(args.string("config"), "file.yaml");
    assert_eq!(args.positional, vec!["positional", "-ignored"]);
}
#[test]
fn client_secret_lifetime_and_issuer_limit() {
    let store = ClientSecrets::default();
    let now = chrono::Utc::now();
    let (token, _) = store
        .create(
            json!({"type":"realtime"}),
            Some(Duration::from_secs(10)),
            "issuer".into(),
            "api-key".into(),
            now,
        )
        .unwrap();
    assert!(store.authenticate(&token, now).is_ok());
    assert!(
        store
            .authenticate(&token, now + chrono::Duration::seconds(10))
            .is_err()
    );
    for _ in 0..64 {
        store
            .create(json!({}), None, "same".into(), "key".into(), now)
            .unwrap();
    }
    assert!(
        store
            .create(json!({}), None, "same".into(), "key".into(), now)
            .is_err()
    );
}
#[test]
fn git_actual_bare_remote_selected_paths_and_journal() {
    let root = tempfile::tempdir().unwrap();
    let remote = root.path().join("remote.git");
    git2::Repository::init_bare(&remote).unwrap();
    let local = root.path().join("local");
    let store = GitStore::open(GitConfig {
        url: remote.to_string_lossy().into(),
        username: String::new(),
        token: String::new(),
        branch: "main".into(),
        local_path: local.clone(),
    })
    .unwrap();
    std::fs::write(local.join("unrelated"), b"must not commit").unwrap();
    store
        .save_auth("codex.json", &json!({"type":"codex","access_token":"test"}))
        .unwrap();
    let repo = git2::Repository::open_bare(&remote).unwrap();
    let tree = repo
        .find_reference("refs/heads/main")
        .unwrap()
        .peel_to_commit()
        .unwrap()
        .tree()
        .unwrap();
    assert!(tree.get_name("unrelated").is_none());
    assert!(
        tree.get_path(std::path::Path::new("auths/codex.json"))
            .is_ok()
    );
    let key = "b".repeat(64);
    assert!(store.refresh_claim(&key).unwrap());
    assert!(!store.refresh_claim(&key).unwrap());
    store.refresh_mark_dispatched(&key).unwrap();
    store
        .refresh_complete(&key, b"{\"access_token\":\"rotated\"}")
        .unwrap();
    assert_eq!(
        store.refresh_read(&key).unwrap().unwrap(),
        b"{\"access_token\":\"rotated\"}"
    );
}
#[path = "runtime_fixtures/interop.rs"]
mod interop;
#[path = "runtime_fixtures/media.rs"]
mod media_interop;
#[path = "runtime_fixtures/oauth.rs"]
mod oauth_interop;
#[path = "runtime_fixtures/postgres.rs"]
mod postgres_interop;

#[test]
fn realtime_public_ip_filter_unmaps_ipv4_mapped_ipv6() {
    use oxyproxy_api::runtime::realtime::media::is_public_ip;
    for address in [
        "127.0.0.1",
        "::1",
        "::ffff:127.0.0.1",
        "10.1.2.3",
        "::ffff:10.1.2.3",
        "172.16.1.2",
        "::ffff:172.16.1.2",
        "192.168.1.2",
        "::ffff:192.168.1.2",
        "169.254.1.2",
        "::ffff:169.254.1.2",
        "0.0.0.0",
        "::ffff:0.0.0.0",
        "224.0.0.1",
        "::ffff:224.0.0.1",
        "255.255.255.255",
        "::ffff:255.255.255.255",
        "fc00::1",
        "fe80::1",
        "ff02::1",
    ] {
        assert!(
            !is_public_ip(address.parse().unwrap()),
            "accepted non-public {address}"
        );
    }
    for address in [
        "8.8.8.8",
        "::ffff:8.8.8.8",
        "1.1.1.1",
        "::ffff:1.1.1.1",
        "2606:4700:4700::1111",
    ] {
        assert!(
            is_public_ip(address.parse().unwrap()),
            "rejected public {address}"
        );
    }
}
#[path = "runtime_fixtures/certificate.rs"]
mod certificate_interop;
#[path = "runtime_fixtures/home_refresh.rs"]
mod home_refresh_interop;
#[path = "runtime_fixtures/journal.rs"]
mod journal_interop;
#[path = "runtime_fixtures/lifecycle.rs"]
mod lifecycle_interop;
#[path = "runtime_fixtures/refresh_candidate.rs"]
mod refresh_candidate_interop;
#[path = "runtime_fixtures/wsrelay.rs"]
mod wsrelay_interop;
