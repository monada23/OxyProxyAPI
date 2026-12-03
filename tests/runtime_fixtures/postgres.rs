use oxyproxy_api::{
    runtime::backends::postgres::PostgresStore,
    transport::{TlsConfig, Transport, TransportConfig},
};
use serde_json::{Value, json};
use std::sync::Arc;
#[tokio::test]
#[ignore = "requires disposable PostgreSQL OXY_TEST_PG_DSN; invoke explicitly with --ignored"]
async fn postgres_roundtrip_native_schema() {
    let dsn = std::env::var("OXY_TEST_PG_DSN")
        .expect("set OXY_TEST_PG_DSN to a disposable PostgreSQL instance");
    let config: tokio_postgres::Config = dsn.parse().unwrap();
    let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
    let schema = format!("oxy_runtime_{}", uuid::Uuid::new_v4().simple());
    let root = tempfile::tempdir().unwrap();
    let store = PostgresStore::connect(
        &dsn,
        schema.clone(),
        root.path().join("mirror"),
        TlsConfig::default(),
        transport.clone(),
    )
    .await
    .unwrap();
    store.bootstrap(Some(b"port: 8317\n")).await.unwrap();
    store.save_config(b"port: 8318\n").await.unwrap();
    let auth = json!({"type":"codex","access_token":"test-only","unknown":{"keep":true}});
    store.save_auth("codex.json", &auth).await.unwrap();
    let cooldown = json!({"next_retry_after":"2026-12-03T12:00:00Z","generation":7});
    store
        .save_cooldown("codex.json", "m", &cooldown, true)
        .await
        .unwrap();
    let key = "c".repeat(64);
    assert!(store.refresh_claim(&key).await.unwrap());
    assert!(!store.refresh_claim(&key).await.unwrap());
    assert_eq!(
        store.refresh_read(&key).await.unwrap().unwrap(),
        br#"{"stage":"pending"}"#
    );
    store.refresh_mark_dispatched(&key).await.unwrap();
    assert_eq!(
        store.refresh_read(&key).await.unwrap().unwrap(),
        br#"{"stage":"dispatched"}"#
    );
    let receipt = br#"{"value":{"access_token":"next"}}"#;
    store.refresh_complete(&key, receipt).await.unwrap();
    assert_eq!(store.refresh_read(&key).await.unwrap().unwrap(), receipt);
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
    let row = client
        .query_one(
            &format!("SELECT content FROM \"{schema}\".config_store WHERE id='config'"),
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "port: 8318\n");
    let row = client
        .query_one(
            &format!("SELECT content FROM \"{schema}\".auth_store WHERE id='codex.json'"),
            &[],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, Value>(0), auth);
    let row=client.query_one(&format!("SELECT content,deleted FROM \"{schema}\".cooldown_store WHERE auth_id='codex.json' AND model='m'"),&[]).await.unwrap();
    assert_eq!(row.get::<_, Value>(0), cooldown);
    assert!(row.get::<_, bool>(1));
    let row = client
        .query_one(
            &format!("SELECT receipt FROM \"{schema}\".auth_store_refresh_journal WHERE id=$1"),
            &[&key],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, Vec<u8>>(0), receipt);
    client
        .execute(
            &format!("UPDATE \"{schema}\".auth_store SET content=$1 WHERE id='codex.json'"),
            &[&json!({"type":"codex","access_token":"external","unknown":{"keep":true}})],
        )
        .await
        .unwrap();
    store.bootstrap(None).await.unwrap();
    let value: Value =
        serde_json::from_slice(&std::fs::read(store.mirror.auth_dir.join("codex.json")).unwrap())
            .unwrap();
    assert_eq!(value["access_token"], "external");
    assert_eq!(value["unknown"]["keep"], true);
    client
        .batch_execute(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .await
        .unwrap();
    drop(store);
    drop(client);
    driver.await.unwrap();
}
