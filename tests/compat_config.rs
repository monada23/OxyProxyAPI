use oxyproxy_api::config::{Config, ConfigManager, ConfigWriteError};
use std::fs;

#[test]
fn panel_repository_defaults_preserve_explicit_v8_and_legacy_sources() {
    let fork = "https://github.com/monada23/OxyProxyAPI-WebUI";
    let upstream = "https://github.com/router-for-me/Cli-Proxy-API-Management-Center";
    let custom = "https://github.com/example/custom-panel";
    for yaml in [
        "{}",
        "management: {panel-github-repository: ' '}",
        "remote-management: {panel-github-repository: ' '}",
    ] {
        let config = Config::parse_yaml(yaml.as_bytes()).expect(yaml);
        assert_eq!(
            config.value["remote-management"]["panel-github-repository"],
            fork
        );
    }
    for source in [upstream, custom] {
        for section in ["management", "remote-management"] {
            let yaml = format!("{section}: {{panel-github-repository: ' {source} '}}");
            let config = Config::parse_yaml(yaml.as_bytes()).unwrap();
            assert_eq!(
                config.value["remote-management"]["panel-github-repository"],
                source
            );
        }
    }
    for (selected, expected) in [(custom, custom), (" ", fork)] {
        let yaml = format!(
            "remote-management: {{panel-github-repository: '{upstream}'}}\nmanagement: {{panel-github-repository: '{selected}'}}\n"
        );
        let config = Config::parse_yaml(yaml.as_bytes()).unwrap();
        assert_eq!(
            config.value["remote-management"]["panel-github-repository"],
            expected
        );
    }
}

#[test]
fn parses_presence_precedence_and_v8_group_inheritance() {
    let fixture = include_bytes!("fixtures/config/presence.yaml");
    let config = Config::parse_yaml(fixture).expect("fixture config");
    let expected: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/config/presence.expected.json"))
            .expect("Go fixture");
    assert_runtime_projection(&config.value, &expected, "config");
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

#[derive(serde::Deserialize)]
struct UploadOracle {
    source: String,
    cases: Vec<UploadCase>,
}

#[derive(serde::Deserialize)]
struct UploadCase {
    name: String,
    input: String,
    parse_ok: bool,
    prepare_ok: bool,
    prepared: Option<String>,
}

fn decoded_text(bytes: &[u8]) -> String {
    if bytes.starts_with(&[0xff, 0xfe]) || bytes.starts_with(&[0xfe, 0xff]) {
        let little = bytes[0] == 0xff;
        String::from_utf16(
            &bytes[2..]
                .chunks_exact(2)
                .map(|pair| {
                    if little {
                        u16::from_le_bytes([pair[0], pair[1]])
                    } else {
                        u16::from_be_bytes([pair[0], pair[1]])
                    }
                })
                .collect::<Vec<_>>(),
        )
        .expect("fixture UTF16")
    } else {
        String::from_utf8(
            bytes
                .strip_prefix(&[0xef, 0xbb, 0xbf])
                .unwrap_or(bytes)
                .to_vec(),
        )
        .expect("fixture UTF8")
    }
}

#[test]
fn pinned_upload_oracle_covers_source_graph_and_encoding() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let oracles: Vec<UploadOracle> = [
        include_str!("fixtures/compat/config/upload.json"),
        include_str!("fixtures/compat/config/folded.json"),
    ]
    .into_iter()
    .map(|fixture| serde_json::from_str(fixture).expect("Go oracle"))
    .collect();
    let oracle = UploadOracle {
        source: oracles[0].source.clone(),
        cases: oracles
            .into_iter()
            .flat_map(|oracle| oracle.cases)
            .collect(),
    };
    assert_eq!(oracle.source, "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd");
    // Environment expansion is tested in a child process so no test mutates global environment.
    if std::env::var_os("OXY_CONFIG_EXPORT_SECRET").is_none() {
        let status = std::process::Command::new(std::env::current_exe().expect("test executable"))
            .args([
                "--exact",
                "pinned_upload_oracle_covers_source_graph_and_encoding",
                "--nocapture",
            ])
            .env("OXY_CONFIG_EXPORT_SECRET", "upload-plaintext-secret")
            .status()
            .expect("oracle child");
        assert!(status.success());
        return;
    }
    for case in oracle.cases {
        let input = STANDARD.decode(&case.input).expect("fixture input");
        if !case.parse_ok {
            assert!(
                Config::document_value(&input).is_err(),
                "{}: invalid source graph accepted",
                case.name
            );
        }
        let result = Config::prepare_upload(&input);
        assert_eq!(
            result.is_ok(),
            case.prepare_ok,
            "{}: {:?}",
            case.name,
            result.as_ref().err()
        );
        let Ok(prepared) = result else {
            continue;
        };
        let expected = STANDARD
            .decode(case.prepared.expect("successful Go snapshot"))
            .expect("fixture snapshot");
        let original_text = decoded_text(&input);
        let actual_text = decoded_text(&prepared);
        let expected_text = decoded_text(&expected);
        if input.starts_with(&[0xff, 0xfe]) || input.starts_with(&[0xfe, 0xff]) {
            assert_eq!(&prepared[..2], &input[..2], "{}: UTF16 BOM", case.name);
        } else if input.starts_with(&[0xef, 0xbb, 0xbf]) {
            assert!(
                prepared.starts_with(&[0xef, 0xbb, 0xbf]),
                "{}: UTF8 BOM",
                case.name
            );
        }
        if let Some(suffix) = expected_text.find("--- # retained") {
            assert!(
                actual_text.ends_with(&expected_text[suffix..]),
                "{}: retained suffix",
                case.name
            );
        }
        if let Some(suffix) = expected_text.find("... # keep end") {
            assert!(
                actual_text.ends_with(&expected_text[suffix..]),
                "{}: explicit end suffix",
                case.name
            );
        }
        let mut actual_value = Config::document_value(&prepared).expect("prepared mapping");
        let mut expected_value = Config::document_value(&expected).expect("Go prepared mapping");
        let actual_id = actual_value["server"]["server-id"]
            .as_str()
            .expect("source server ID")
            .to_owned();
        let expected_id = expected_value["server"]["server-id"]
            .as_str()
            .expect("Go source server ID")
            .to_owned();
        assert_eq!(
            actual_id,
            uuid::Uuid::parse_str(&actual_id).expect("UUID").to_string(),
            "{}: canonical UUID",
            case.name
        );
        let original = Config::document_value(&input).expect("original mapping");
        if original["server"]["server-id"]
            .as_str()
            .is_some_and(|id| !id.trim().is_empty())
        {
            assert_eq!(actual_id, expected_id, "{}: explicit UUID", case.name);
        } else {
            assert_eq!(
                uuid::Uuid::parse_str(&actual_id)
                    .expect("UUID")
                    .get_version_num(),
                4
            );
        }
        actual_value["server"]["server-id"] = serde_json::Value::Null;
        expected_value["server"]["server-id"] = serde_json::Value::Null;
        for section in ["management", "remote-management"] {
            let expected_hash = expected_value
                .get(section)
                .and_then(|section| section.get("secret-key"))
                .and_then(serde_json::Value::as_str);
            if expected_hash.is_some_and(|value| value.starts_with("$2")) {
                let actual_hash = actual_value[section]["secret-key"]
                    .as_str()
                    .expect("hashed management secret");
                let original_secret = original
                    .get(section)
                    .and_then(|section| section.get("secret-key"))
                    .and_then(serde_json::Value::as_str);
                if let Some(secret) =
                    original_secret.filter(|secret| !secret.starts_with("$2a$10$AAAAAAAA"))
                {
                    assert!(
                        bcrypt::verify(secret, actual_hash).expect("bcrypt verification"),
                        "{}: wrong password hash",
                        case.name
                    );
                    assert!(
                        actual_hash.starts_with("$2a$10$"),
                        "{}: Go default cost/version",
                        case.name
                    );
                }
                actual_value[section]["secret-key"] = serde_json::Value::Null;
                expected_value[section]["secret-key"] = serde_json::Value::Null;
            }
        }
        assert_eq!(
            actual_value, expected_value,
            "{}: publication changed unrelated settings\n{original_text}\n{actual_text}",
            case.name
        );
        assert_eq!(
            Config::prepare_upload(&prepared).expect("settled upload"),
            prepared,
            "{}: settled bytes changed",
            case.name
        );
    }
}

#[test]
fn edits_preserve_flow_alias_comments_suffix_and_encoding() {
    for raw in [
        "# head\nserver: {port: 8317} # inline\n... # end\n# archive\n---\r\nother: unchanged\r\n",
        "# head\ndefaults: &settings {port: 8317}\nserver: *settings\nother: *settings\n---\narchive: unchanged\n",
        "# head\nserver: &settings {port: 8317}\nother: *settings\n---\narchive: unchanged\n",
        "# head\rserver:\r  port: 8317 # inline\r---\rarchive: unchanged\r",
        "key: &key server\n*key: {port: 8317}\n---\narchive: unchanged\n",
    ] {
        for little in [None, Some(true), Some(false)] {
            let bytes = if let Some(little) = little {
                let mut bytes = if little {
                    vec![0xff, 0xfe]
                } else {
                    vec![0xfe, 0xff]
                };
                for unit in raw.encode_utf16() {
                    bytes.extend_from_slice(&if little {
                        unit.to_le_bytes()
                    } else {
                        unit.to_be_bytes()
                    });
                }
                bytes
            } else {
                raw.as_bytes().to_vec()
            };
            let directory = tempfile::tempdir().expect("tempdir");
            let path = directory.path().join("config.yaml");
            fs::write(&path, &bytes).expect("seed");
            let manager = ConfigManager::open(&path).expect("manager");
            assert_eq!(
                &*manager.snapshot().expect("GET snapshot").bytes,
                bytes,
                "GET must not migrate"
            );
            let updated = manager
                .edit(None, "server/port", Some(&serde_json::json!(8318)), false)
                .expect("source edit");
            assert_eq!(updated.config.port(), 8318);
            let text = decoded_text(&updated.bytes);
            assert!(text.contains("# head") || text.contains("key: &key"));
            let suffix = raw.find("...").or_else(|| raw.find("---")).expect("suffix");
            assert!(text.ends_with(&raw[suffix..]));
            let document = Config::document_value(&updated.bytes).expect("edited document");
            if let Some(other) = document.get("other") {
                assert_eq!(other["port"], 8317, "alias source mutated");
            }
        }
    }
}

#[test]
fn save_cannot_orphan_plaintext_and_rejection_preserves_cas_snapshot() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("config.yaml");
    let original = b"management: {secret-key: upload-plaintext-secret}\n---\nAuthorization: \"Bearer \\x75pload-plaintext-secret\"\n";
    fs::write(&path, original).expect("seed");
    let manager = ConfigManager::open(&path).expect("manager");
    let before = manager.snapshot().expect("snapshot");
    let hash = bcrypt::hash("upload-plaintext-secret", 4).expect("hash");
    assert!(
        manager
            .edit(
                Some(&before.etag),
                "management/secret-key",
                Some(&serde_json::Value::String(hash)),
                false
            )
            .is_err()
    );
    assert!(
        manager
            .replace(
                Some(&before.etag),
                b"---\nAuthorization: upload-plaintext-secret\n"
            )
            .is_err()
    );
    let encoded = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        "upload-plaintext-secret",
    );
    let archived = format!(
        "management: {{secret-key: ''}}\n# backup: !!binary |-\n# {}\n# {}\n",
        &encoded[..12],
        &encoded[12..]
    );
    assert!(
        manager
            .replace(Some(&before.etag), archived.as_bytes())
            .is_err()
    );
    assert_eq!(
        &*manager.snapshot().expect("unchanged snapshot").bytes,
        original
    );
    let updated = manager
        .edit(
            Some(&before.etag),
            "server/host",
            Some(&serde_json::json!("localhost")),
            false,
        )
        .expect("unrelated edit retains evidence");
    assert!(Config::prepare_upload(&updated.bytes).is_err());
    assert!(matches!(
        manager.replace(Some(&before.etag), b"port: 9000\n"),
        Err(ConfigWriteError::PreconditionFailed)
    ));
    manager
        .replace(Some(&updated.etag), b"port: 9000\n")
        .expect("remove secret and copy together");
}

#[test]
fn repairing_an_invalid_tail_cannot_erase_secret_identity() {
    for tail in [
        "---\ninvalid: [\n",
        "---\ncopy: !!binary invalid-base64\n",
        "---\n<<: {nested: {x: one, x: two}}\nnested: safe\n",
    ] {
        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("config.yaml");
        fs::write(&path, b"port: 8317\n").expect("initial config");
        let manager = ConfigManager::open(&path).expect("manager");
        let original = format!(
            "management: {{secret-key: upload-plaintext-secret}}\ncopy: upload-plaintext-secret\n{tail}"
        );
        fs::write(&path, original.as_bytes()).expect("external invalid edit");
        assert!(
            manager
                .replace(None, b"copy: upload-plaintext-secret\n")
                .is_err()
        );
        assert_eq!(
            fs::read(&path).expect("unchanged input"),
            original.as_bytes()
        );
        manager
            .replace(None, b"port: 8318\n")
            .expect("repair removes all plaintext");
    }
}

#[derive(serde::Deserialize)]
struct OptionalOracle {
    source: String,
    cases: Vec<OptionalCase>,
}

#[derive(serde::Deserialize)]
struct OptionalCase {
    name: String,
    input: String,
    required: String,
    optional: String,
    runtime: Option<serde_json::Value>,
}

fn assert_runtime_projection(actual: &serde_json::Value, expected: &serde_json::Value, path: &str) {
    match expected {
        serde_json::Value::Object(fields) => {
            assert!(actual.is_object(), "{path}: expected object, got {actual}");
            for (name, value) in fields {
                assert_runtime_projection(&actual[name], value, &format!("{path}.{name}"));
            }
        }
        serde_json::Value::Array(items) => {
            let actual = actual
                .as_array()
                .unwrap_or_else(|| panic!("{path}: expected array"));
            assert_eq!(actual.len(), items.len(), "{path}: array length");
            for (index, value) in items.iter().enumerate() {
                assert_runtime_projection(&actual[index], value, &format!("{path}[{index}]"));
            }
        }
        _ => assert_eq!(actual, expected, "{path}"),
    }
}

#[test]
fn optional_upload_uses_pinned_startup_error_classification_and_runtime_values() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    for fixture in [
        include_str!("fixtures/compat/config/optional.json"),
        include_str!("fixtures/compat/config/typed.json"),
    ] {
        let oracle: OptionalOracle = serde_json::from_str(fixture).expect("Go config oracle");
        assert_eq!(oracle.source, "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd");
        for case in oracle.cases {
            let input = STANDARD.decode(case.input).expect("fixture input");
            for (optional, expected) in [(false, &case.required), (true, &case.optional)] {
                let result = Config::prepare_upload_optional(&input, optional);
                let actual = match &result {
                    Ok(None) => "standby",
                    Ok(Some(_)) => "prepared",
                    Err(_) => "error",
                };
                assert_eq!(
                    actual, expected,
                    "{} optional={optional}: {result:?}",
                    case.name
                );
                if let Ok(Some(prepared)) = result {
                    assert_eq!(
                        Config::prepare_upload(&prepared).expect("settled publication"),
                        prepared,
                        "{}: idempotence",
                        case.name
                    );
                }
            }
            assert_eq!(
                Config::prepare_upload(&input).is_ok(),
                case.required == "prepared",
                "{}: strict wrapper",
                case.name
            );
            if let Some(expected) = case.runtime {
                let config = Config::parse_yaml(&input)
                    .unwrap_or_else(|error| panic!("{}: runtime parse: {error}", case.name));
                assert_runtime_projection(&config.value, &expected, &case.name);
            }
        }
    }
}

#[test]
fn optional_upload_never_turns_runtime_or_plaintext_safety_failures_into_standby() {
    for raw in [
        "trusted-proxies: [localhost]\n",
        "credentials: {in-flight: {stale-after: 5s}}\n",
        "server: {kv-store: {thought-signature-ttl: 1500ms}}\n",
        "oauth: {providers: {antigravity: {refresh-mode: invalid}}}\n",
        "management: {secret-key: plain-secret}\n---\ncopy: plain-secret\n",
        "port: 1\n---\nmanagement: {secret-key: []}\n",
    ] {
        assert!(
            Config::prepare_upload_optional(raw.as_bytes(), true).is_err(),
            "{raw}"
        );
    }
    for raw in [
        "",
        "port: [",
        "server: {server-id: invalid}\n",
        "gemini-api-key: [{weight: '1'}]\n",
        "server: {port: wrong}\n",
    ] {
        assert_eq!(
            Config::prepare_upload_optional(raw.as_bytes(), true).expect("optional decode"),
            None,
            "{raw}"
        );
        assert!(
            Config::prepare_upload(raw.as_bytes()).is_err(),
            "strict upload: {raw}"
        );
    }
}
