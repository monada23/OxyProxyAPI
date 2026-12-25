use super::validation::{sanitize, validate_runtime};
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
    #[error("{0}")]
    InvalidRuntime(String),
    #[error("read-only configuration field: {0}")]
    ReadOnlyField(&'static str),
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
        let value = runtime_value(super::stream::Stream::parse(bytes)?.first_runtime_value()?)?;
        Ok(Self {
            value,
            source_hash: hash(bytes),
        })
    }

    // A v0 setter mutates one field of the handler's current config before the watcher reloads.
    pub(crate) fn with_saved_setting(&self, path: &str, value: Value, saved: &Config) -> Self {
        let mut view = self.clone();
        let parts: Vec<_> = path.trim_start_matches('/').split('/').collect();
        set_path(&mut view.value, &parts, value);
        view.source_hash.clone_from(&saved.source_hash);
        view
    }

    pub(super) fn set_source_hash(&mut self, bytes: &[u8]) {
        self.source_hash = hash(bytes);
    }
    pub fn document_value(bytes: &[u8]) -> Result<Value, ConfigError> {
        super::stream::Stream::parse(bytes)?.first_value()
    }

    /// Project only the first document's identity; keep disk bytes and their ETag untouched.
    pub fn project_server_id(
        bytes: &[u8],
        fallback: &str,
    ) -> Result<(Vec<u8>, String), ConfigError> {
        super::stream::project_server_id(bytes, fallback)
    }

    /// A temporary v8 view; its ETag remains the hash of the original disk bytes.
    pub fn project_v8_layout(bytes: &[u8], path: &[String]) -> Result<Vec<u8>, ConfigError> {
        super::stream::project_v8_layout(bytes, path)
    }

    pub fn edit_v8_management(
        original: &[u8],
        path: &[String],
        value: Option<&Value>,
        merge: bool,
    ) -> Result<Vec<u8>, ConfigError> {
        let projected = Self::project_v8_layout(original, path)?;
        let before = Self::document_value(&projected)?;
        let mut target = Some(&before);
        let mut delete_depth = path.len().min(1);
        for (depth, key) in path.iter().enumerate() {
            if key.is_empty() {
                return Err(ConfigError::InvalidConfig("invalid_path".into()));
            }
            target = match target {
                Some(Value::Object(fields)) => {
                    if fields.len() > 1 {
                        delete_depth = depth + 1;
                    }
                    fields.get(key)
                }
                None if value.is_some() => None,
                _ => {
                    return Err(ConfigError::InvalidConfig(
                        if value.is_none() {
                            "not_found"
                        } else {
                            "invalid_path"
                        }
                        .into(),
                    ));
                }
            };
        }
        if value.is_none() && target.is_none() {
            return Err(ConfigError::InvalidConfig("not_found".into()));
        }
        let update = value.cloned().map(|mut value| {
            if path.is_empty() {
                normalize_layout_aliases(&mut value);
            }
            value
        });
        let mut edited = if merge && let Some(update) = update.as_ref() {
            super::stream::patch_v8(projected, path, target.unwrap_or(&Value::Null), update)?
        } else {
            let path = if value.is_none() {
                &path[..delete_depth]
            } else {
                path
            };
            Self::edit_management(&projected, path, update.as_ref(), false)?
        };
        let mut after = Self::document_value(&edited)?;
        validate_read_only_revisions(&before, &after)?;
        if value.is_some() && preserve_turn_secrets(&before, &mut after) {
            let path = [
                "oauth",
                "providers",
                "codex",
                "live-media-relay",
                "ice-servers",
            ]
            .map(str::to_owned);
            edited =
                Self::edit_management(&edited, &path, after.pointer(TURN_SERVERS_PATH), false)?;
        }
        let bytes = Self::prepare_v8_management(&edited)?;
        super::stream::validate_v8_save(original, &bytes)?;
        Ok(bytes)
    }

    // CPA's v0 handlers merge runtime defaults into the document, unlike v8 tree edits.
    pub(crate) fn render_legacy_save(
        &self,
        bytes: Vec<u8>,
        grouped: bool,
    ) -> Result<Vec<u8>, ConfigError> {
        let document = Self::document_value(&bytes)?;
        let mut additions = Value::Object(Map::new());
        for (legacy, current) in super::typed::paths("paths") {
            if !matches!(
                legacy,
                "request-retry"
                    | "disable-cooling"
                    | "ws-auth"
                    | "redis-usage-queue-retention-seconds"
                    | "discovery.service-type"
                    | "discovery.subtypes"
            ) && !legacy.starts_with("credential-concurrency.")
                && !legacy.starts_with("credential-in-flight.")
            {
                continue;
            }
            let path = if grouped { current } else { legacy };
            let parts: Vec<_> = path.split('.').collect();
            if get_path(&document, &parts).is_some() {
                continue;
            }
            let Some(value) = self.get(legacy) else {
                continue;
            };
            if value.is_null()
                || value == false && legacy != "disable-cooling"
                || value.as_i64() == Some(0) && legacy != "request-retry"
            {
                continue;
            }
            let value = if let Some(field) = legacy.strip_prefix("credential-concurrency.")
                && super::typed::SOURCE["schema"]["fields"]["credential-concurrency"]["fields"]
                    [field]["kind"]
                    == "duration"
                && let Some(ns) = value.as_i64()
            {
                Value::from(crate::runtime::cli::format_duration(ns))
            } else {
                value.clone()
            };
            set_path(&mut additions, &parts, value);
        }
        if additions.as_object().is_some_and(Map::is_empty) && grouped {
            return Ok(bytes);
        }
        let bytes = super::stream::patch_v8(bytes, &[], &document, &additions)?;
        super::stream::block_collections(bytes)
    }

    pub fn prepare_v8_management(bytes: &[u8]) -> Result<Vec<u8>, ConfigError> {
        super::stream::prepare_v8_management(bytes)
    }

    /// YAML replaces the stream, without JSON's omitted TURN-secret restoration.
    pub fn replace_v8_management(
        original: &[u8],
        replacement: &[u8],
    ) -> Result<Vec<u8>, ConfigError> {
        let projected = Self::project_v8_layout(original, &[])?;
        let mut replacement_value = Self::document_value(replacement)?;
        normalize_layout_aliases(&mut replacement_value);
        validate_read_only_revisions(&Self::document_value(&projected)?, &replacement_value)?;
        let bytes = Self::prepare_v8_management(replacement)?;
        super::stream::validate_v8_save(original, &bytes)?;
        Ok(bytes)
    }

    /// Allocate or canonicalize the identity for a committed v8 management snapshot only.
    pub fn ensure_management_server_id(bytes: &[u8]) -> Result<Vec<u8>, ConfigError> {
        super::stream::ensure_management_server_id(bytes)
    }

    /// Remove runtime-only upstream key markers from the first document without re-encoding the stream.
    pub fn strip_auth_indexes(bytes: &[u8]) -> Result<Vec<u8>, ConfigError> {
        super::stream::strip_auth_indexes(bytes).map(|bytes| bytes.into_owned())
    }

    /// Apply a management path update and remove runtime-only upstream key markers before persistence.
    pub fn edit_management(
        bytes: &[u8],
        path: &[String],
        value: Option<&Value>,
        merge: bool,
    ) -> Result<Vec<u8>, ConfigError> {
        let edited = super::stream::edit(bytes, path, value, merge)?;
        match super::stream::strip_auth_indexes(&edited)? {
            std::borrow::Cow::Borrowed(_) => Ok(edited),
            std::borrow::Cow::Owned(bytes) => Ok(bytes),
        }
    }

    /// Return the validated, source-safe snapshot to publish to a remote store.
    /// This required variant never treats malformed or empty input as standby.
    pub fn prepare_upload(bytes: &[u8]) -> Result<Vec<u8>, ConfigError> {
        super::stream::prepare_upload(bytes)
    }

    /// Optional standby is limited to startup decoding failures, never runtime or upload safety failures.
    pub fn prepare_upload_optional(
        bytes: &[u8],
        optional: bool,
    ) -> Result<Option<Vec<u8>>, ConfigError> {
        super::stream::prepare_upload_optional(bytes, optional)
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

const TURN_SERVERS_PATH: &str = "/oauth/providers/codex/live-media-relay/ice-servers";

fn validate_read_only_revisions(before: &Value, after: &Value) -> Result<(), ConfigError> {
    for (field, path) in [
        (
            "credentials/concurrency/lifecycle-config-revision",
            "/credentials/concurrency/lifecycle-config-revision",
        ),
        (
            "credentials/concurrency/observation-barrier-revision",
            "/credentials/concurrency/observation-barrier-revision",
        ),
        ("plugins/auth-revision", "/plugins/auth-revision"),
    ] {
        if before.pointer(path).unwrap_or(&Value::Null)
            != after.pointer(path).unwrap_or(&Value::Null)
        {
            return Err(ConfigError::ReadOnlyField(field));
        }
    }
    Ok(())
}

fn preserve_turn_secrets(before: &Value, after: &mut Value) -> bool {
    let Some(previous) = before.pointer(TURN_SERVERS_PATH).and_then(Value::as_array) else {
        return false;
    };
    let Some(next) = after
        .pointer_mut(TURN_SERVERS_PATH)
        .and_then(Value::as_array_mut)
    else {
        return false;
    };
    let mut matched = vec![false; previous.len()];
    let mut changed = false;
    for server in next {
        let Some(urls) = server
            .get("urls")
            .and_then(Value::as_array)
            .filter(|urls| urls.iter().all(Value::is_string))
        else {
            continue;
        };
        let Some((index, old)) = previous.iter().enumerate().find(|(index, old)| {
            !matched[*index] && old.get("urls").and_then(Value::as_array) == Some(urls)
        }) else {
            continue;
        };
        matched[index] = true;
        for name in ["username", "credential"] {
            if server.get(name).is_none()
                && let Some(secret) = old.get(name)
            {
                server[name] = secret.clone();
                changed = true;
            }
        }
    }
    changed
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

fn move_v8_path(root: &mut Value, legacy: &str, v8: &str) {
    let old: Vec<_> = legacy.split('.').collect();
    let new: Vec<_> = v8.split('.').collect();
    if let Some(value) = get_path(root, &new).cloned() {
        set_path(root, &old, value);
    }
}

fn runtime_value(root: Value) -> Result<Value, ConfigError> {
    let mut root = startup_value(root)?;
    validate_runtime(&mut root)?;
    super::validation::resolve_plugins(&mut root)?;
    if let Some(secret) = root["remote-management"]["secret-key"]
        .as_str()
        .filter(|secret| !secret.is_empty() && !super::stream::looks_like_bcrypt(secret))
    {
        let hashed = bcrypt::hash_with_result(secret, 10)
            .map_err(|_| ConfigError::InvalidConfig("could not hash remote management key".into()))?
            .format_for_version(bcrypt::Version::TwoA);
        root["remote-management"]["secret-key"] = Value::from(hashed);
    }
    sanitize(&mut root);
    Ok(root)
}

pub(super) fn startup_value(mut root: Value) -> Result<Value, ConfigError> {
    if let Some(version) = root.get("config-version")
        && version.as_i64() != Some(8)
    {
        return Err(ConfigError::InvalidConfig(
            "unsupported config-version (expected 8)".into(),
        ));
    }
    for current in super::typed::paths("paths")
        .map(|(_, current)| current)
        .chain(super::typed::paths("aliases").map(|(old, _)| old))
        .chain([
            "management.secret-key",
            "server.server-id",
            "routing.retry.request-retry",
            "oauth.providers.claude.header-defaults.user-agent",
            "upstream.claude.header-defaults.user-agent",
        ])
    {
        let parts: Vec<_> = current.split('.').collect();
        for length in 1..parts.len() {
            let Some(parent) = get_path(&root, &parts[..length]) else {
                break;
            };
            if parent.is_null()
                && ((length == 1 && parts[0] == "routing")
                    || parts[..length] == ["oauth", "providers", "claude"])
            {
                break;
            }
            if !parent.is_object() {
                return Err(ConfigError::InvalidConfig(format!(
                    "{} must be a mapping",
                    parts[..length].join(".")
                )));
            }
        }
    }
    if let Some(id) = get_path(&root, &["server", "server-id"]).filter(|id| !id.is_null()) {
        let id = id
            .as_str()
            .ok_or_else(|| {
                ConfigError::InvalidConfig("server.server-id must be a UUID string".into())
            })?
            .trim();
        if !id.is_empty()
            && (id.len() != 36 || uuid::Uuid::parse_str(id).map_or(true, |id| id.is_nil()))
        {
            return Err(ConfigError::InvalidConfig(
                "server.server-id must be a nonzero hyphenated UUID".into(),
            ));
        }
    }
    let parts = ["codex", "live-media-relay"];
    if get_path(
        &root,
        &[
            "oauth",
            "providers",
            "codex",
            "live-media-relay",
            "disable-private-remote-ips",
        ],
    )
    .is_none()
        && let Some(relay) = get_path(&root, &parts)
    {
        if relay.get("allow-private-remote-ips").is_some()
            && relay.get("disable-private-remote-ips").is_some()
        {
            return Err(ConfigError::InvalidConfig(
                "live-media-relay cannot set both private-IP settings".into(),
            ));
        }
        if let Some(allow) = relay.get("allow-private-remote-ips") {
            let mut allow = allow.clone();
            super::typed::decode(
                &mut allow,
                &serde_json::json!({"kind":"bool"}),
                &Value::Bool(false),
                "allow-private-remote-ips",
            )?;
            let mut target = parts.to_vec();
            target.push("disable-private-remote-ips");
            set_path(
                &mut root,
                &target,
                Value::Bool(!allow.as_bool().expect("decoded bool")),
            );
        }
    }
    normalize_v8(&mut root)?;
    for family in [
        "gemini-api-key",
        "interactions-api-key",
        "claude-api-key",
        "vertex-api-key",
        "codex-api-key",
        "xai-api-key",
        "meta-api-key",
        "openai-compatibility",
    ] {
        let Some(keys) = root.get(family).and_then(Value::as_array) else {
            continue;
        };
        for key in keys {
            let entries = if family == "openai-compatibility" {
                key.get("api-key-entries")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .unwrap_or_default()
            } else {
                std::slice::from_ref(key)
            };
            for key in entries {
                if let Some(weight) = key.get("weight")
                    && !weight.as_i64().is_some_and(|weight| weight <= 1_000_000)
                {
                    return Err(ConfigError::InvalidConfig(format!(
                        "{family}.weight must be an integer not exceeding 1000000"
                    )));
                }
            }
        }
    }
    let concurrency = [
        ("cpa-heartbeat-timeout", 3_000_000_000i64),
        ("cpa-cancel-bound", 5_000_000_000),
        ("reclaim-grace", 5_000_000_000),
        ("cleanup-interval", 5_000_000_000),
        ("release-flush-interval", 250_000_000),
        ("release-max-backoff", 2_000_000_000),
        ("busy-retry-min", 250_000_000),
        ("busy-retry-max", 1_000_000_000),
        ("max-limit", 1_000_000),
    ];
    let mut defaults = super::typed::zero(&super::typed::SOURCE["schema"]);
    apply_defaults(&mut defaults);
    for (field, default) in concurrency {
        if root
            .get("credential-concurrency")
            .and_then(|c| c.get(field))
            .is_none()
        {
            set_path(
                &mut defaults,
                &["credential-concurrency", field],
                Value::from(default),
            );
        }
    }
    super::typed::decode(
        &mut root,
        &super::typed::SOURCE["schema"],
        &defaults,
        "config",
    )?;
    for field in ["catalog", "codex-catalog", "devin-catalog"] {
        let source = root["models"][field].as_str().unwrap_or("");
        if !source.is_empty()
            && !std::path::Path::new(source).is_absolute()
            && !url::Url::parse(source).ok().is_some_and(|url| {
                matches!(url.scheme(), "http" | "https") && url.host_str().is_some()
            })
        {
            return Err(ConfigError::InvalidConfig(format!(
                "models.{field} must be an http(s) URL or an absolute path"
            )));
        }
    }
    Ok(root)
}

fn normalize_v8(root: &mut Value) -> Result<(), ConfigError> {
    let upstream_groups = if root.get("api-keys").is_some_and(Value::is_object) {
        root.as_object_mut().unwrap().remove("api-keys")
    } else {
        None
    };
    for (old, current) in super::typed::paths("aliases") {
        let old: Vec<_> = old.split('.').collect();
        let current: Vec<_> = current.split('.').collect();
        if get_path(root, &current).is_none()
            && let Some(value) = get_path(root, &old).cloned()
        {
            set_path(root, &current, value);
        }
        delete_path(root, &old);
    }
    for (old, current) in super::typed::paths("shared") {
        let old: Vec<_> = old.split('.').collect();
        let current: Vec<_> = current.split('.').collect();
        if let Some(value) = get_path(root, &old) {
            if !value.is_null() && !value.is_object() {
                return Err(ConfigError::InvalidConfig(format!(
                    "{} must be a mapping",
                    old.join(".")
                )));
            }
            if (value.is_null() || value.as_object().is_some_and(Map::is_empty))
                && get_path(root, &current).is_none()
            {
                set_path(root, &current, Value::Object(Map::new()));
            }
        }
    }
    for (legacy, current) in super::typed::paths("paths") {
        move_v8_path(root, legacy, current);
    }
    for (legacy, provider) in KEY_FAMILIES {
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

pub(super) const KEY_FAMILIES: [(&str, &str); 8] = [
    ("gemini-api-key", "gemini"),
    ("interactions-api-key", "interactions"),
    ("vertex-api-key", "vertex"),
    ("codex-api-key", "codex"),
    ("claude-api-key", "claude"),
    ("xai-api-key", "xai"),
    ("meta-api-key", "meta"),
    ("openai-compatibility", "openai-compatibility"),
];

const GROUP_FIELDS: [&str; 10] = [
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

pub(super) fn group_legacy_keys(keys: &Value, provider: &str) -> Value {
    Value::Array(
        keys.as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(index, entry)| {
                let mut key = entry.as_object().cloned().unwrap_or_default();
                if provider == "openai-compatibility" {
                    let entries = key
                        .remove("api-key-entries")
                        .unwrap_or_else(|| Value::Array(Vec::new()));
                    key.insert("keys".into(), entries);
                    return Value::Object(key);
                }
                let mut group = Map::new();
                group.insert(
                    "name".into(),
                    Value::String(format!("{provider}-{}", index + 1)),
                );
                let fields: Vec<_> = key
                    .keys()
                    .filter(|field| {
                        field.as_str() == "base-url"
                            || GROUP_FIELDS.contains(&field.as_str())
                            || (matches!(provider, "gemini" | "interactions")
                                && field.as_str() == "allow-vertex-signatures")
                    })
                    .cloned()
                    .collect();
                for field in fields {
                    group.insert(
                        field.clone(),
                        key.remove(&field).expect("existing group field"),
                    );
                }
                group.insert("keys".into(), Value::Array(vec![Value::Object(key)]));
                Value::Object(group)
            })
            .collect(),
    )
}

fn delete_layout_path(root: &mut Value, path: &[&str]) {
    let Some(fields) = root.as_object_mut() else {
        return;
    };
    if path.len() == 1 {
        fields.remove(path[0]);
    } else if let Some(child) = fields.get_mut(path[0]) {
        delete_layout_path(child, &path[1..]);
        if child.as_object().is_some_and(Map::is_empty) {
            fields.remove(path[0]);
        }
    }
}

pub(super) fn normalize_layout_aliases(root: &mut Value) {
    for (old, _) in super::typed::paths("shared") {
        let parts: Vec<_> = old.split('.').collect();
        if get_path(root, &parts).is_some_and(Value::is_null) {
            for (alias, current) in super::typed::paths("aliases") {
                if alias.starts_with(&format!("{old}."))
                    && get_path(root, &current.split('.').collect::<Vec<_>>()).is_none()
                {
                    set_path(root, &current.split('.').collect::<Vec<_>>(), Value::Null);
                }
            }
            delete_layout_path(root, &parts);
            for (_, current) in super::typed::paths("paths") {
                if current.starts_with(&format!("{old}."))
                    && get_path(root, &current.split('.').collect::<Vec<_>>()).is_none()
                {
                    set_path(root, &current.split('.').collect::<Vec<_>>(), Value::Null);
                }
            }
        }
    }
    for (old, current) in super::typed::paths("aliases") {
        let old: Vec<_> = old.split('.').collect();
        let current: Vec<_> = current.split('.').collect();
        if let Some(value) = get_path(root, &old).cloned() {
            if get_path(root, &current).is_none() {
                set_path(root, &current, value);
            }
            delete_layout_path(root, &old);
        }
    }
    for (old, current) in super::typed::paths("shared") {
        let old: Vec<_> = old.split('.').collect();
        let current: Vec<_> = current.split('.').collect();
        if get_path(root, &old)
            .is_some_and(|value| value.is_null() || value.as_object().is_some_and(Map::is_empty))
        {
            if get_path(root, &current).is_none() {
                set_path(root, &current, Value::Object(Map::new()));
            }
            delete_layout_path(root, &old);
        }
    }
}

fn expand_groups(groups: &Value, provider: &str) -> Result<Value, ConfigError> {
    let groups = groups
        .as_array()
        .ok_or_else(|| ConfigError::InvalidConfig(format!("api-keys.{provider} must be a list")))?;
    let mut result = Vec::new();
    let shared = GROUP_FIELDS;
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
        for (key_index, key) in keys.iter().enumerate() {
            if let Some(weight) = key.get("weight") {
                let weight = weight.as_i64().ok_or_else(|| {
                    ConfigError::InvalidConfig(format!(
                        "api-keys.{provider}.keys[{key_index}].weight: weight must be an integer"
                    ))
                })?;
                if weight > 1_000_000 {
                    return Err(ConfigError::InvalidConfig(format!(
                        "api-keys.{provider}.keys[{key_index}].weight: weight must not exceed 1000000"
                    )));
                }
            }
        }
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
        ("pprof.addr", Value::from("127.0.0.1:8316")),
        ("discovery.service-type", Value::from("_ai-gateway._tcp")),
        (
            "discovery.subtypes",
            serde_json::json!([
                "_chat-completions",
                "_responses",
                "_messages",
                "_generate-content",
                "_interactions"
            ]),
        ),
        (
            "remote-management.panel-github-repository",
            Value::from("https://github.com/router-for-me/Cli-Proxy-API-Management-Center"),
        ),
        (
            "credential-in-flight",
            serde_json::json!({"snapshot-interval":"2s","stale-after":"10s","max-part-bytes":262144,"max-part-count":64,"max-revision-bytes":16777216,"max-aggregate-groups":100000,"max-details":10000,"max-string-bytes":256,"staging-retention":"1m"}),
        ),
        ("plugins.dir", Value::from("plugins")),
        ("plugins.configs", Value::Object(Map::new())),
        ("claude.session-date-pin-days", Value::from(7)),
    ] {
        set_path(root, &path.split('.').collect::<Vec<_>>(), value);
    }
}

fn delete_path(root: &mut Value, path: &[&str]) {
    if let Some(object) = root.as_object_mut() {
        if path.len() == 1 {
            object.remove(path[0]);
        } else if let Some(child) = object.get_mut(path[0]) {
            delete_path(child, &path[1..]);
        }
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
    fn management_config_keeps_values_until_runtime_parse_applies_defaults() {
        let initial = Config::parse_yaml(b"max-retry-credentials: 3\n").unwrap();
        let saved = Config::parse_yaml(b"max-retry-credentials: -2\n").unwrap();
        let view = initial.with_saved_setting("/max-retry-credentials", Value::from(-2), &saved);
        assert_eq!(view.get("max-retry-credentials"), Some(&Value::from(-2)));
        assert_eq!(view.source_hash(), saved.source_hash());
        assert_eq!(saved.get("max-retry-credentials"), Some(&Value::from(0)));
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
