use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::{fmt, str};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("configuration is empty")]
    Empty,
    #[error("configuration text is not valid UTF-8 or UTF-16")]
    InvalidEncoding,
    #[error("invalid YAML: {0}")]
    InvalidYaml(String),
    #[error("configuration document must be a mapping")]
    NotMapping,
    #[error("invalid configuration: {0}")]
    InvalidConfig(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// Parsed first-document settings, normalized to the upstream runtime's flat keys.
/// Unknown sections are retained in `value` so provider-specific settings round-trip.
#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    pub value: Value,
    source_hash: String,
}

impl Config {
    pub fn parse_yaml(bytes: &[u8]) -> Result<Self, ConfigError> {
        let mut value = Self::document_value(bytes)?;
        normalize_v8(&mut value)?;
        apply_defaults(&mut value);
        Ok(Self {
            value,
            source_hash: hash(bytes),
        })
    }
    pub fn document_value(bytes: &[u8]) -> Result<Value, ConfigError> {
        let text = decode_yaml(bytes)?;
        let mut documents: Vec<Value> = serde_saphyr::from_multiple(&text)
            .map_err(|error| ConfigError::InvalidYaml(error.to_string()))?;
        let value = documents.drain(..).next().ok_or(ConfigError::Empty)?;
        if !value.is_object() {
            return Err(ConfigError::NotMapping);
        }
        Ok(value)
    }

    pub fn get(&self, path: &str) -> Option<&Value> {
        get_path(&self.value, &path.split('.').collect::<Vec<_>>())
    }

    pub fn port(&self) -> u16 {
        self.get("port")
            .and_then(Value::as_u64)
            .and_then(|port| u16::try_from(port).ok())
            .unwrap_or(0)
    }

    pub fn host(&self) -> &str {
        self.get("host").and_then(Value::as_str).unwrap_or("")
    }

    pub fn auth_dir(&self) -> &str {
        self.get("auth-dir")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .unwrap_or("~/.cli-proxy-api")
    }

    pub fn source_hash(&self) -> &str {
        &self.source_hash
    }
}

pub(super) fn decode_yaml(bytes: &[u8]) -> Result<String, ConfigError> {
    if let Some(data) = bytes.strip_prefix(&[0xef, 0xbb, 0xbf]) {
        return String::from_utf8(data.to_vec()).map_err(|_| ConfigError::InvalidEncoding);
    }
    if let Some(data) = bytes.strip_prefix(&[0xff, 0xfe]) {
        return decode_utf16(data, true);
    }
    if let Some(data) = bytes.strip_prefix(&[0xfe, 0xff]) {
        return decode_utf16(data, false);
    }
    String::from_utf8(bytes.to_vec()).map_err(|_| ConfigError::InvalidEncoding)
}

fn decode_utf16(bytes: &[u8], little_endian: bool) -> Result<String, ConfigError> {
    if bytes.len() % 2 != 0 {
        return Err(ConfigError::InvalidEncoding);
    }
    let units = bytes.chunks_exact(2).map(|pair| {
        if little_endian {
            u16::from_le_bytes([pair[0], pair[1]])
        } else {
            u16::from_be_bytes([pair[0], pair[1]])
        }
    });
    char::decode_utf16(units)
        .map(|decoded| decoded.map_err(|_| ConfigError::InvalidEncoding))
        .collect()
}

fn hash(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(64);
    for byte in digest {
        use fmt::Write;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn get_path<'a>(value: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter()
        .try_fold(value, |current, key| current.as_object()?.get(*key))
}

fn set_path(root: &mut Value, path: &[&str], value: Value) {
    if path.is_empty() {
        *root = value;
        return;
    }
    if !root.is_object() {
        *root = Value::Object(Map::new());
    }
    let object = root.as_object_mut().expect("object set above");
    if path.len() == 1 {
        object.insert(path[0].to_owned(), value);
        return;
    }
    let child = object
        .entry(path[0])
        .or_insert_with(|| Value::Object(Map::new()));
    set_path(child, &path[1..], value);
}

fn remove_path(root: &mut Value, path: &[&str]) {
    if path.is_empty() {
        return;
    }
    let Some(object) = root.as_object_mut() else {
        return;
    };
    if path.len() == 1 {
        object.remove(path[0]);
        return;
    }
    if let Some(child) = object.get_mut(path[0]) {
        remove_path(child, &path[1..]);
    }
}

fn move_v8_path(root: &mut Value, legacy: &str, v8: &str) {
    let old: Vec<_> = legacy.split('.').collect();
    let new: Vec<_> = v8.split('.').collect();
    if let Some(value) = get_path(root, &new).cloned() {
        set_path(root, &old, value);
    }
}

fn normalize_v8(root: &mut Value) -> Result<(), ConfigError> {
    let upstream_groups = if root.get("api-keys").is_some_and(Value::is_object) {
        root.as_object_mut().unwrap().remove("api-keys")
    } else {
        None
    };
    let v8_paths = [
        ("host", "server.host"),
        ("port", "server.port"),
        ("max-request-body-bytes", "server.max-request-body-bytes"),
        ("trusted-proxies", "server.trusted-proxies"),
        ("github-token", "server.github-token"),
        ("tls", "server.tls"),
        ("shutdown-timeout", "server.shutdown-timeout"),
        ("commercial-mode", "server.commercial-mode"),
        ("discovery", "server.discovery"),
        ("kv-store", "server.kv-store"),
        ("remote-management", "management"),
        ("api-keys", "access.api-keys"),
        ("credential-concurrency", "credentials.concurrency"),
        ("credential-in-flight", "credentials.in-flight"),
        ("force-model-prefix", "routing.force-model-prefix"),
        ("request-retry", "routing.retry.request-retry"),
        (
            "max-retry-credentials",
            "routing.retry.max-retry-credentials",
        ),
        ("max-retry-interval", "routing.retry.max-retry-interval"),
        ("disable-cooling", "routing.cooldown.disable-cooling"),
        (
            "save-cooldown-status",
            "routing.cooldown.save-cooldown-status",
        ),
        (
            "transient-error-cooldown-seconds",
            "routing.cooldown.transient-error-cooldown-seconds",
        ),
        ("proxy-url", "requests.proxy-url"),
        (
            "tls-handshake-timeout-seconds",
            "requests.tls-handshake-timeout-seconds",
        ),
        ("passthrough-headers", "requests.passthrough-headers"),
        (
            "nonstream-keepalive-interval",
            "requests.nonstream-keepalive-interval",
        ),
        ("streaming", "requests.streaming"),
        ("payload", "requests.payload"),
        ("response-compression", "server.response-compression"),
        ("auth-dir", "oauth.auth-dir"),
        (
            "auth-auto-refresh-workers",
            "oauth.auth-auto-refresh-workers",
        ),
        ("oauth-model-alias", "oauth.model-alias"),
        ("oauth-excluded-models", "oauth.excluded-models"),
        ("oauth-request-scoped-errors", "oauth.request-scoped-errors"),
        ("oauth-settings", "oauth.settings"),
        ("ws-auth", "oauth.providers.aistudio.ws-auth"),
        ("codex", "oauth.providers.codex"),
        (
            "codex-header-defaults",
            "oauth.providers.codex.header-defaults",
        ),
        ("claude", "upstream.claude"),
        ("claude-header-defaults", "upstream.claude.header-defaults"),
        ("antigravity", "oauth.providers.antigravity"),
        ("devin", "oauth.providers.devin"),
        ("xai", "upstream.xai"),
        (
            "disable-image-generation",
            "multimedia.disable-image-generation",
        ),
        (
            "gpt-image-2-base-model",
            "multimedia.gpt-image-2-base-model",
        ),
        (
            "video-result-auth-cache-ttl",
            "multimedia.video-result-auth-cache-ttl",
        ),
        ("debug", "observability.logs.debug"),
        ("logging-to-file", "observability.logs.logging-to-file"),
        (
            "logs-max-total-size-mb",
            "observability.logs.logs-max-total-size-mb",
        ),
        ("request-log", "observability.logs.request-log"),
        (
            "error-logs-max-files",
            "observability.logs.error-logs-max-files",
        ),
        (
            "usage-statistics-enabled",
            "observability.usage.usage-statistics-enabled",
        ),
        (
            "redis-usage-queue-retention-seconds",
            "observability.usage.redis-usage-queue-retention-seconds",
        ),
        ("pprof", "observability.pprof"),
    ];
    for (legacy, current) in v8_paths {
        move_v8_path(root, legacy, current);
    }
    for (legacy, current) in [
        (
            "client.codex.optimize-multi-agent-v2",
            "oauth.providers.codex.optimize-multi-agent-v2",
        ),
        (
            "client.codex.optimize-multi-agent-v2",
            "providers.codex.optimize-multi-agent-v2",
        ),
        (
            "client.codex.optimize-multi-agent-v2",
            "codex.optimize-multi-agent-v2",
        ),
        (
            "client.codex.optimize-multi-agent-v2",
            "client.codex.optimize-multi-agent-v2",
        ),
        (
            "codex.disable-codex-cloaking",
            "upstream.codex.disable-codex-cloaking",
        ),
        (
            "codex.stream-bootstrap-buffering",
            "upstream.codex.stream-bootstrap-buffering",
        ),
        (
            "codex.stream-bootstrap-timeout",
            "upstream.codex.stream-bootstrap-timeout",
        ),
        (
            "codex.orphan-delegation-compatibility",
            "upstream.codex.orphan-delegation-compatibility",
        ),
        (
            "codex.model-level-cooling",
            "upstream.codex.model-level-cooling",
        ),
        (
            "codex.response-steering",
            "upstream.codex.response-steering",
        ),
        (
            "codex.upstream-request-compression",
            "upstream.codex.upstream-request-compression",
        ),
        (
            "codex.upstream-request-compression-min-bytes",
            "upstream.codex.upstream-request-compression-min-bytes",
        ),
        (
            "codex.websocket-compression",
            "upstream.codex.websocket-compression",
        ),
        (
            "claude.oauth-include-create-api-key",
            "oauth.providers.claude.oauth-include-create-api-key",
        ),
        ("xai.inject-x-search", "upstream.xai.inject-x-search"),
    ] {
        move_v8_path(root, legacy, current);
    }
    for (legacy, current) in [
        ("claude", "oauth.providers.claude"),
        ("claude", "oauth.providers.claude.claude-code"),
        ("xai", "oauth.providers.xai"),
    ] {
        if let Some(Value::Object(fields)) =
            get_path(root, &current.split('.').collect::<Vec<_>>()).cloned()
        {
            for (key, value) in fields {
                set_path(root, &[legacy, key.as_str()], value);
            }
        }
    }
    for (legacy, provider) in [
        ("gemini-api-key", "gemini"),
        ("interactions-api-key", "interactions"),
        ("vertex-api-key", "vertex"),
        ("codex-api-key", "codex"),
        ("claude-api-key", "claude"),
        ("xai-api-key", "xai"),
        ("meta-api-key", "meta"),
        ("openai-compatibility", "openai-compatibility"),
    ] {
        if let Some(groups) = upstream_groups
            .as_ref()
            .and_then(|groups| groups.get(provider))
        {
            let expanded = expand_groups(groups, provider)?;
            set_path(root, &[legacy], expanded);
        }
    }
    Ok(())
}

fn expand_groups(groups: &Value, provider: &str) -> Result<Value, ConfigError> {
    let groups = groups
        .as_array()
        .ok_or_else(|| ConfigError::InvalidConfig(format!("api-keys.{provider} must be a list")))?;
    let mut result = Vec::new();
    let shared = [
        "priority",
        "prefix",
        "proxy-url",
        "headers",
        "models",
        "excluded-models",
        "disable-cooling",
        "request-retry",
        "request-scoped-errors",
        "connection-pool",
    ];
    for (group_index, group) in groups.iter().enumerate() {
        let group = group.as_object().ok_or_else(|| {
            ConfigError::InvalidConfig(format!(
                "api-keys.{provider}[{group_index}] must be a mapping"
            ))
        })?;
        let keys = group.get("keys").and_then(Value::as_array).ok_or_else(|| {
            ConfigError::InvalidConfig(format!(
                "api-keys.{provider}[{group_index}].keys must be a list"
            ))
        })?;
        if provider == "openai-compatibility" {
            let mut item = group.clone();
            item.remove("keys");
            item.remove("auth_index");
            item.remove("auth-index");
            let mut entries = keys.clone();
            for entry in &mut entries {
                if let Some(entry) = entry.as_object_mut() {
                    entry.remove("auth_index");
                    entry.remove("auth-index");
                }
            }
            item.insert("api-key-entries".to_owned(), Value::Array(entries));
            result.push(Value::Object(item));
            continue;
        }
        for field in group.keys() {
            if field != "name"
                && field != "base-url"
                && field != "keys"
                && !shared.contains(&field.as_str())
                && !((provider == "gemini" || provider == "interactions")
                    && field == "allow-vertex-signatures")
            {
                return Err(ConfigError::InvalidConfig(format!(
                    "api-keys.{provider}: unsupported group field {field}"
                )));
            }
        }
        for key in keys {
            let key = key.as_object().ok_or_else(|| {
                ConfigError::InvalidConfig(format!("api-keys.{provider} key must be a mapping"))
            })?;
            if key.contains_key("base-url") {
                return Err(ConfigError::InvalidConfig(format!(
                    "api-keys.{provider}: base-url belongs to the group"
                )));
            }
            let mut expanded = Map::new();
            for (field, value) in group {
                if field == "base-url"
                    || shared.contains(&field.as_str())
                    || ((provider == "gemini" || provider == "interactions")
                        && field == "allow-vertex-signatures")
                {
                    expanded.insert(field.clone(), value.clone());
                }
            }
            for (field, value) in key {
                if field == "auth_index" || field == "auth-index" || value.is_null() {
                    continue;
                }
                if field == "connection-pool" {
                    if let (Some(base), Some(override_value)) =
                        (expanded.get(field), value.as_object())
                    {
                        if let (Some(base), Some(override_value)) =
                            (base.as_object(), Some(override_value))
                        {
                            let mut merged = base.clone();
                            for (subkey, subvalue) in override_value {
                                if !subvalue.is_null() {
                                    merged.insert(subkey.clone(), subvalue.clone());
                                }
                            }
                            expanded.insert(field.clone(), Value::Object(merged));
                            continue;
                        }
                    }
                }
                expanded.insert(field.clone(), value.clone());
            }
            result.push(Value::Object(expanded));
        }
    }
    Ok(Value::Array(result))
}

fn apply_defaults(root: &mut Value) {
    for (path, value) in [
        ("error-logs-max-files", Value::from(10)),
        ("redis-usage-queue-retention-seconds", Value::from(60)),
        ("ws-auth", Value::Bool(true)),
        ("pprof.addr", Value::String("127.0.0.1:8316".into())),
        (
            "discovery.service-type",
            Value::String("_ai-gateway._tcp".into()),
        ),
        (
            "remote-management.panel-github-repository",
            Value::String(
                "https://github.com/router-for-me/Cli-Proxy-API-Management-Center".into(),
            ),
        ),
        ("plugins.dir", Value::String("plugins".into())),
    ] {
        let parts = path.split('.').collect::<Vec<_>>();
        if get_path(root, &parts).is_none() {
            set_path(root, &parts, value);
        }
    }
    if let Some(retention) =
        get_path(root, &["redis-usage-queue-retention-seconds"]).and_then(Value::as_i64)
    {
        if retention <= 0 {
            set_path(
                root,
                &["redis-usage-queue-retention-seconds"],
                Value::from(60),
            );
        } else if retention > 3600 {
            set_path(
                root,
                &["redis-usage-queue-retention-seconds"],
                Value::from(3600),
            );
        }
    }
    if let Some(retries) = get_path(root, &["max-retry-credentials"]).and_then(Value::as_i64) {
        if retries < 0 {
            set_path(root, &["max-retry-credentials"], Value::from(0));
        }
    }
    if get_path(root, &["discovery", "subtypes"])
        .and_then(Value::as_array)
        .is_none_or(Vec::is_empty)
    {
        set_path(
            root,
            &["discovery", "subtypes"],
            serde_json::json!([
                "_chat-completions",
                "_responses",
                "_messages",
                "_generate-content",
                "_interactions"
            ]),
        );
    }
    if get_path(root, &["plugins", "configs"]).is_none() {
        set_path(root, &["plugins", "configs"], Value::Object(Map::new()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_full_stream_and_applies_v8_precedence_and_group_inheritance() {
        let config = Config::parse_yaml(
            br#"request-retry: 4
routing:
  retry:
    request-retry: 0
api-keys:
  gemini:
    - name: team
      base-url: https://example.invalid
      connection-pool: { enabled: true, max-idle: 8 }
      keys:
        - api-key: one
          connection-pool: { max-idle: 3 }
---
opaque: retained
"#,
        )
        .unwrap();
        assert_eq!(config.get("request-retry"), Some(&Value::from(0)));
        assert_eq!(
            config.get("gemini-api-key").unwrap()[0]["connection-pool"]["enabled"],
            true
        );
        assert_eq!(
            config.get("gemini-api-key").unwrap()[0]["connection-pool"]["max-idle"],
            3
        );
    }

    #[test]
    fn explicit_false_and_empty_values_survive_presence_based_defaults() {
        let config = Config::parse_yaml(b"ws-auth: false\nplugins:\n  configs: {}\n").unwrap();
        assert_eq!(config.get("ws-auth"), Some(&Value::Bool(false)));
        assert_eq!(
            config.get("plugins.configs"),
            Some(&Value::Object(Map::new()))
        );
    }
}
