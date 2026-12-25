use oxyproxy_api::{
    runtime::backends::postgres::PostgresStore,
    transport::{TlsConfig, Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::sync::Arc;
const SEED_CONFIG: &[u8] =
    b"port: 8317\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n";
const UPDATED_CONFIG: &[u8] =
    b"port: 8318\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n";

#[tokio::test]
async fn postgres_roundtrip_native_schema() {
    let dsn = std::env::var("OXY_TEST_PG_DSN")
        .expect("set OXY_TEST_PG_DSN to a disposable PostgreSQL 18 instance");
    let oracle = std::env::var_os("OXY_PG_ORACLE")
        .expect("set OXY_PG_ORACLE to the pinned TestOxyPostgresInterop binary");
    let schema = format!("oxy_runtime_{}", uuid::Uuid::new_v4().simple());
    let run_go = |mode: &str| {
        let status = std::process::Command::new(&oracle)
            .arg("-test.run=^TestOxyPostgresInterop$")
            .arg("-test.v")
            .env("OXY_TEST_PG_DSN", &dsn)
            .env("OXY_PG_SCHEMA", &schema)
            .env("OXY_PG_MODE", mode)
            .status()
            .unwrap();
        assert!(status.success(), "pinned Go PostgreSQL {mode} failed");
    };
    run_go("seed");
    let root = tempfile::tempdir().unwrap();
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let store = PostgresStore::connect(
        &dsn,
        schema.clone(),
        root.path().join("mirror"),
        TlsConfig::default(),
        transport.clone(),
    )
    .await
    .unwrap();
    store.bootstrap(None).await.unwrap();
    assert_eq!(
        std::fs::read(&store.mirror.config_path).unwrap(),
        SEED_CONFIG
    );
    let read_auth = || -> Value {
        serde_json::from_slice(&std::fs::read(store.mirror.auth_dir.join("codex.json")).unwrap())
            .unwrap()
    };
    assert_eq!(read_auth()["access_token"], "go-seeded");
    assert_eq!(read_auth()["unknown"]["keep"], true);
    let cooldowns = store.cooldowns().await.unwrap();
    assert_eq!(cooldowns.len(), 1);
    assert_eq!(cooldowns[0].2["reason"], "go-seeded");
    assert!(!cooldowns[0].3);
    assert_eq!(
        store.refresh_read(&"a".repeat(64)).await.unwrap().unwrap(),
        br#"{"value":{"access_token":"go-receipt"}}"#
    );
    let pending = "b".repeat(64);
    assert!(!store.refresh_claim(&pending).await.unwrap());
    assert!(store.refresh_release_before_send(&pending).await.is_err());
    assert_eq!(
        store.refresh_read(&pending).await.unwrap().unwrap(),
        br#"{"stage":"pending"}"#
    );
    store.save_config(UPDATED_CONFIG).await.unwrap();
    // Validation must precede publication, so a rejected write cannot poison the authority.
    assert!(store.save_config(b"port: [\n").await.is_err());
    let mut auth = read_auth();
    auth["access_token"] = json!("rust-updated");
    store.save_auth("codex.json", &auth).await.unwrap();
    let mut cooldown = cooldowns[0].2.clone();
    cooldown["reason"] = json!("rust-updated");
    cooldown["updated_at"] = json!("2026-12-03T01:00:00Z");
    store
        .save_cooldown("codex.json", "m", &cooldown, false)
        .await
        .unwrap();
    let key = "c".repeat(64);
    assert!(store.refresh_claim(&key).await.unwrap());
    store.refresh_mark_dispatched(&key).await.unwrap();
    store
        .refresh_complete(&key, br#"{"value":{"access_token":"rust-receipt"}}"#)
        .await
        .unwrap();
    assert!(store.refresh_release_before_send(&key).await.is_err());
    run_go("verify");
    store.bootstrap(None).await.unwrap();
    assert_eq!(read_auth()["access_token"], "go-final");
    assert_eq!(read_auth()["unknown"]["keep"], true);
    assert_eq!(store.load_cooldown_state().await.unwrap().len(), 1);
    let peer = PostgresStore::connect(
        &dsn,
        schema.clone(),
        root.path().join("peer"),
        TlsConfig::default(),
        transport.clone(),
    )
    .await
    .unwrap();
    let credentials =
        oxyproxy_api::runtime::credentials::Credentials::open_with_authority(Arc::new(
            oxyproxy_api::runtime::backends::Authority::Postgres(store.clone()),
        ))
        .unwrap();
    assert!(
        credentials
            .save("no-local-bypass.json", &json!({"type":"codex"}))
            .is_err()
    );
    let original = credentials
        .snapshot()
        .iter()
        .find(|auth| auth.file_name.as_ref() == "codex.json")
        .unwrap()
        .clone();
    credentials
        .refresh(original, |_| async {
            Ok(json!({"access_token":"authoritative-refresh"}))
        })
        .await
        .unwrap();
    peer.bootstrap(None).await.unwrap();
    let remote: Value =
        serde_json::from_slice(&std::fs::read(peer.mirror.auth_dir.join("codex.json")).unwrap())
            .unwrap();
    assert_eq!(remote["access_token"], "authoritative-refresh");
    assert_eq!(remote["unknown"]["keep"], true);
    let mut newer = cooldown.clone();
    newer["updated_at"] = json!("2026-12-04T01:00:00Z");
    newer["reason"] = json!("peer-newer");
    peer.save_cooldown_state(std::slice::from_ref(&newer))
        .await
        .unwrap();
    store.save_cooldown_state(&[]).await.unwrap();
    assert_eq!(
        store.load_cooldown_state().await.unwrap()[0]["reason"],
        "peer-newer"
    );
    store
        .save_cooldown_state(std::slice::from_ref(&cooldown))
        .await
        .unwrap();
    assert_eq!(
        store.load_cooldown_state().await.unwrap()[0]["reason"],
        "peer-newer"
    );
    store.save_cooldown_state(&[]).await.unwrap();
    assert!(store.load_cooldown_state().await.unwrap().is_empty());
    peer.save_cooldown_state(&[cooldown]).await.unwrap();
    assert!(store.load_cooldown_state().await.unwrap().is_empty());
    drop(peer);
    store
        .save_cooldown("codex.json", "deleted", &json!({}), true)
        .await
        .unwrap();
    assert!(
        store
            .cooldowns()
            .await
            .unwrap()
            .iter()
            .any(|row| row.1 == "deleted" && row.3)
    );
    let config: tokio_postgres::Config = dsn.parse().unwrap();
    let (client, connection) = config
        .connect(oxyproxy_api::runtime::backends::postgres::tls::Connector {
            transport,
            config: TlsConfig::default(),
        })
        .await
        .unwrap();
    let driver = tokio::spawn(async move {
        connection.await.unwrap();
    });
    client
        .batch_execute(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
    drop(store);
    drop(client);
    driver.await.unwrap();
}

#[tokio::test]
async fn postgres_raw_upload_and_config_publication_recovery_are_independent_of_mirror_install() {
    let dsn = std::env::var("OXY_TEST_PG_DSN")
        .expect("set OXY_TEST_PG_DSN to a disposable PostgreSQL 18 instance");
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let config: tokio_postgres::Config = dsn.parse().unwrap();
    let connector = || oxyproxy_api::runtime::backends::postgres::tls::Connector {
        transport: transport.clone(),
        config: TlsConfig::default(),
    };
    let (writer, connection) = config.connect(connector()).await.unwrap();
    let writer_driver = tokio::spawn(async move {
        connection.await.unwrap();
    });
    let writer_pid: i32 = writer
        .query_one("SELECT pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);
    let (mut peer, connection) = config.connect(connector()).await.unwrap();
    let peer_driver = tokio::spawn(async move {
        connection.await.unwrap();
    });
    let version: i32 = peer
        .query_one("SELECT current_setting('server_version_num')::int", &[])
        .await
        .unwrap()
        .get(0);
    assert!(
        version >= 180000,
        "PostgreSQL 18 is required for this integration regression"
    );
    let schema = format!("oxy_mirror_{}", uuid::Uuid::new_v4().simple());
    let root = tempfile::tempdir().unwrap();
    let store =
        PostgresStore::from_plain_client(writer, schema.clone(), root.path().join("mirror"))
            .await
            .unwrap();
    store.bootstrap(Some(SEED_CONFIG)).await.unwrap();
    let authority = oxyproxy_api::runtime::backends::Authority::Postgres(store.clone());
    let raw = b"{\n  \"type\": \"codex\", \"access_token\": \"raw\", \"number\": 1.00\n}\n";
    authority.save_auth_bytes("raw.json", raw).await.unwrap();
    assert_eq!(
        std::fs::read(store.mirror.auth_dir.join("raw.json")).unwrap(),
        raw
    );
    let remote: Value = peer
        .query_one(
            &format!(
                "SELECT content FROM {} WHERE id='raw.json'",
                store.table("auth_store")
            ),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(remote["access_token"], "raw");
    // Hold the row until SQL is demonstrably waiting, then edit the mirror in flight.
    let tx = peer.transaction().await.unwrap();
    tx.query_one(
        &format!(
            "SELECT content FROM {} WHERE id='config' FOR UPDATE",
            store.table("config_store")
        ),
        &[],
    )
    .await
    .unwrap();
    let saving_store = store.clone();
    let saving = tokio::spawn(async move { saving_store.save_config(UPDATED_CONFIG).await });
    let mut waiting = false;
    for _ in 0..100 {
        waiting = tx
            .query_one(
                "SELECT cardinality(pg_blocking_pids($1)) > 0",
                &[&writer_pid],
            )
            .await
            .unwrap()
            .get(0);
        if waiting {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        waiting,
        "configuration writer never reached the blocked SQL update"
    );
    let concurrent = b"port: 8319\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n";
    std::fs::write(&store.mirror.config_path, concurrent).unwrap();
    tx.commit().await.unwrap();
    assert!(saving.await.unwrap().is_err());
    assert_eq!(
        std::fs::read(&store.mirror.config_path).unwrap(),
        concurrent
    );
    store.save_config(concurrent).await.unwrap();
    let remote: String = peer
        .query_one(
            &format!(
                "SELECT content FROM {} WHERE id='config'",
                store.table("config_store")
            ),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(remote.as_bytes(), concurrent);
    // A nondeterministic column collation must not weaken the byte-exact config CAS.
    peer.batch_execute(&format!("CREATE COLLATION \"{schema}\".casefold (provider=icu,locale='und-u-ks-level2',deterministic=false); ALTER TABLE {} ALTER COLUMN content TYPE TEXT COLLATE \"{schema}\".casefold", store.table("config_store"))).await.unwrap();
    let lower = b"port: 8317\napi-keys: [sk-a]\nserver: {server-id: aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa}\n";
    store.save_config(lower).await.unwrap();
    let upper = std::str::from_utf8(lower).unwrap().replace("sk-a", "sk-A");
    peer.execute(
        &format!(
            "UPDATE {} SET content=$1 WHERE id='config'",
            store.table("config_store")
        ),
        &[&upper],
    )
    .await
    .unwrap();
    assert!(store.save_config(SEED_CONFIG).await.is_err());
    assert_eq!(std::fs::read(&store.mirror.config_path).unwrap(), lower);
    let winner: String = peer
        .query_one(
            &format!(
                "SELECT content FROM {} WHERE id='config'",
                store.table("config_store")
            ),
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(winner, upper);
    drop(authority);
    drop(store);
    writer_driver.await.unwrap();
    peer.batch_execute(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
    drop(peer);
    peer_driver.await.unwrap();
}

#[tokio::test]
async fn postgres_watched_configuration_applies_and_shutdown_finishes_during_publication() {
    use oxyproxy_api::{
        config::Config,
        runtime::{
            assembly::{Application, ApplicationOptions},
            backends::BackendConfig,
        },
    };
    use std::time::Duration;

    let dsn = std::env::var("OXY_TEST_PG_DSN")
        .expect("set OXY_TEST_PG_DSN to a disposable PostgreSQL 18 instance");
    let root = tempfile::tempdir().unwrap();
    let schema = format!("oxy_reload_{}", uuid::Uuid::new_v4().simple());
    let app = Application::open(
        Config::parse_yaml(SEED_CONFIG).unwrap(),
        BackendConfig::Postgres {
            dsn: dsn.clone(),
            schema: schema.clone(),
            local_path: root.path().join("mirror"),
        },
        ApplicationOptions {
            seed: Some(SEED_CONFIG.to_vec()),
            local_model: true,
            log_directory: Some(root.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let config: tokio_postgres::Config = dsn.parse().unwrap();
    let (mut peer, connection) = config
        .connect(oxyproxy_api::runtime::backends::postgres::tls::Connector {
            transport,
            config: TlsConfig::default(),
        })
        .await
        .unwrap();
    let driver = tokio::spawn(async move {
        connection.await.unwrap();
    });
    let tx = peer.transaction().await.unwrap();
    tx.query_one(
        &format!("SELECT content FROM \"{schema}\".config_store WHERE id='config' FOR UPDATE"),
        &[],
    )
    .await
    .unwrap();
    std::fs::write(
        app.authority.as_ref().unwrap().config_path(),
        UPDATED_CONFIG,
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(2), app.reload())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(app.config.read().unwrap().value["port"], 8318);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let waiting: bool = tx.query_one(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE cardinality(pg_blocking_pids(pid)) > 0 AND position($1 in query) > 0)",
                &[&schema],
            ).await.unwrap().get(0);
            if waiting { break; }
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), app.shutdown())
        .await
        .unwrap()
        .unwrap();
    tx.commit().await.unwrap();
    drop(app);
    peer.batch_execute(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
    drop(peer);
    driver.await.unwrap();
}
