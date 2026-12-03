use oxyproxy_api::config::{Config, ConfigManager, ConfigWriteError};
use std::fs;

#[test]
fn parses_presence_precedence_and_v8_group_inheritance() {
    let fixture = include_bytes!("fixtures/config/presence.yaml");
    let config = Config::parse_yaml(fixture).expect("fixture config");
    let expected: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/config/presence.expected.json"))
            .expect("Go fixture");
    for (field, value) in expected.as_object().expect("fixture object") {
        assert_eq!(config.get(field), Some(value), "{field}");
    }
}

#[test]
fn manager_keeps_stream_suffix_and_enforces_strong_etag() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("config.yaml");
    fs::write(
        &path,
        b"# head\nserver:\n  port: 8317 # keep\n---\nopaque: byte-exact\n",
    )
    .expect("seed config");
    let manager = ConfigManager::open(&path).expect("open config");
    let initial = manager.snapshot().expect("snapshot");
    let updated = manager
        .edit(
            Some(&initial.etag),
            "server/port",
            Some(&serde_json::Value::from(8318)),
            false,
        )
        .expect("edit");
    let bytes = fs::read(&path).expect("read config");
    assert!(String::from_utf8_lossy(&bytes).contains("opaque: byte-exact"));
    assert!(String::from_utf8_lossy(&bytes).contains("port: 8318 # keep"));
    assert_eq!(
        updated
            .config
            .get("port")
            .and_then(serde_json::Value::as_i64),
        Some(8318)
    );
    assert!(matches!(
        manager.replace(Some(&initial.etag), b"port: 9000\n"),
        Err(ConfigWriteError::PreconditionFailed)
    ));
}
