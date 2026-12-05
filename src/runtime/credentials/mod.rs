pub mod journal;
mod management;
use super::{Result, RuntimeError, atomic_write, private_directory, secure_options};
use crate::core::CredentialSnapshot;
pub use journal::{FileJournal, RefreshJournal};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Mutex as AsyncMutex, watch};
use tokio_util::sync::CancellationToken;

#[derive(Default)]
pub struct StableIds {
    counters: HashMap<String, usize>,
}
impl StableIds {
    pub fn next(&mut self, kind: &str, parts: &[&str]) -> String {
        let mut digest = Sha256::new();
        digest.update(kind.as_bytes());
        for part in parts {
            digest.update([0]);
            digest.update(part.trim().as_bytes());
        }
        let digest = format!("{:x}", digest.finalize());
        let key = format!("{kind}:{}", &digest[..12]);
        let count = self.counters.entry(key.clone()).or_default();
        let id = if *count == 0 {
            key
        } else {
            format!("{key}-{count}")
        };
        *count += 1;
        id
    }
}

pub fn validate_file_name(name: &str) -> Result<()> {
    let path = Path::new(name);
    if name.trim().is_empty()
        || path.is_absolute()
        || name.contains('\\')
        || path
            .components()
            .any(|part| !matches!(part, Component::Normal(_)))
    {
        return Err(RuntimeError::Invalid("invalid credential file name".into()));
    }
    Ok(())
}

fn scalar(value: &Value, name: &str) -> String {
    match &value[name] {
        Value::String(text) => text.trim().to_owned(),
        Value::Number(number) => number.to_string(),
        _ => String::new(),
    }
}

fn populate(auth: &mut CredentialSnapshot, value: &Value, oauth: bool) -> Result<()> {
    auth.priority = scalar(value, "priority").parse().unwrap_or_default();
    auth.weight = match value.get("weight") {
        None | Some(Value::Null) => 1,
        Some(weight) => {
            let number = weight
                .as_i64()
                .or_else(|| weight.as_str().and_then(|text| text.parse().ok()))
                .ok_or_else(|| RuntimeError::Invalid("invalid credential weight".into()))?;
            u32::try_from(number.max(0))
                .map_err(|_| RuntimeError::Invalid("credential weight out of range".into()))?
        }
    };
    auth.disabled = value["disabled"].as_bool().unwrap_or(false);
    auth.status = Arc::from(if auth.disabled { "disabled" } else { "active" });
    auth.prefix =
        Arc::from(scalar(value, if oauth { "prefix" } else { "prefix" }).trim_matches('/'));
    if auth.prefix.contains('/') {
        auth.prefix = Arc::from("");
    }
    auth.proxy_url = Arc::from(scalar(value, if oauth { "proxy_url" } else { "proxy-url" }));
    auth.attributes.insert(
        "auth_kind".into(),
        if oauth { "oauth" } else { "apikey" }.into(),
    );
    if let Some(headers) = value["headers"].as_object() {
        for (key, value) in headers {
            if let Some(value) = value.as_str() {
                if !key.trim().is_empty() && !value.trim().is_empty() {
                    auth.attributes
                        .insert(format!("header:{}", key.trim()), value.trim().into());
                }
            }
        }
    }
    for name in [
        "note",
        "base_url",
        "domain",
        "plan_type",
        "fingerprint_profile",
        "oauth_provider",
        "portal",
    ] {
        let content = scalar(value, name);
        if !content.is_empty() {
            auth.attributes.insert(name.into(), content);
        }
    }
    for (config_key, attr) in [
        ("base-url", "base_url"),
        ("fingerprint-profile", "fingerprint_profile"),
        ("websockets", "websockets"),
        ("alpha-search", "codex_alpha_search"),
        ("disable-codex-cloaking", "disable_codex_cloaking"),
        ("openapi", "openapi"),
        ("openapi-location", "openapi_location"),
        ("interactions", "interactions"),
        ("allow-vertex-signatures", "allow_vertex_signatures"),
        ("rebuild-mid-system-message", "rebuild_mid_system_message"),
        ("native-tool-search", "native_tool_search"),
    ] {
        if let Some(value) = value.get(config_key) {
            if !value.is_null() {
                auth.attributes.insert(
                    attr.into(),
                    value
                        .as_str()
                        .map(str::to_owned)
                        .unwrap_or_else(|| value.to_string()),
                );
            }
        }
    }
    let excluded = value
        .get(if oauth {
            "excluded_models"
        } else {
            "excluded-models"
        })
        .and_then(Value::as_array);
    if let Some(excluded) = excluded {
        let mut rules: Vec<String> = excluded
            .iter()
            .filter_map(Value::as_str)
            .map(|text| text.trim().to_lowercase())
            .filter(|text| !text.is_empty())
            .collect();
        rules.sort();
        rules.dedup();
        if !rules.is_empty() {
            auth.attributes
                .insert("excluded_models".into(), rules.join(","));
        }
    }
    if let Some(models) = value["models"].as_array() {
        auth.models = models
            .iter()
            .filter_map(|model| {
                model
                    .as_str()
                    .or_else(|| model["alias"].as_str().filter(|alias| !alias.is_empty()))
                    .or_else(|| model["name"].as_str())
            })
            .map(Arc::from)
            .collect();
        auth.metadata
            .insert("models".into(), Value::Array(models.clone()));
    }
    for (key, destination) in [
        ("disable-cooling", "disable_cooling"),
        ("request-retry", "request_retry"),
        ("request-scoped-errors", "request_scoped_errors"),
        ("connection-pool", "connection_pool"),
    ] {
        if let Some(value) = value.get(key) {
            auth.metadata.insert(destination.into(), value.clone());
        }
    }
    Ok(())
}

pub fn synthesize_file(
    auth_dir: &Path,
    path: &Path,
    bytes: &[u8],
) -> Result<Option<CredentialSnapshot>> {
    let value: Value = serde_json::from_slice(bytes)?;
    let object = value
        .as_object()
        .ok_or_else(|| RuntimeError::Invalid("credential must be an object".into()))?;
    let provider = scalar(&value, "type").to_lowercase();
    if provider.is_empty() || provider == "gemini" || provider == "gemini-cli" {
        return Ok(None);
    }
    let relative = path
        .strip_prefix(auth_dir)
        .unwrap_or(path)
        .to_string_lossy()
        .replace('\\', "/");
    let mut auth = CredentialSnapshot {
        id: Arc::from(relative),
        provider: Arc::from(provider.as_str()),
        file_name: Arc::from(
            path.file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .as_ref(),
        ),
        label: Arc::from(
            value["email"]
                .as_str()
                .filter(|text| !text.is_empty())
                .unwrap_or(&provider),
        ),
        metadata: object
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        ..Default::default()
    };
    for name in ["path", "source"] {
        auth.attributes
            .insert(name.into(), path.to_string_lossy().into());
    }
    auth.attributes
        .insert("source_backend".into(), "file".into());
    populate(&mut auth, &value, true)?;
    auth.attributes.insert(
        "source_sha256".into(),
        format!("{:x}", Sha256::digest(bytes)),
    );
    if provider == "codex" && !auth.attributes.contains_key("plan_type") {
        use base64::Engine;
        if let Some(token) = value["id_token"]
            .as_str()
            .and_then(|token| token.split('.').nth(1))
        {
            let plan = base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(token)
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
                .and_then(|claims| {
                    claims["https://api.openai.com/auth"]["chatgpt_plan_type"]
                        .as_str()
                        .map(str::to_owned)
                })
                .unwrap_or_else(|| "free".into());
            auth.attributes.insert("plan_type".into(), plan);
        }
    }
    auth.ensure_index();
    Ok(Some(auth))
}

pub fn synthesize_relay(channel_id: &str) -> Option<CredentialSnapshot> {
    if channel_id.is_empty() || !channel_id.to_ascii_lowercase().starts_with("aistudio-") {
        return None;
    }
    let mut auth = CredentialSnapshot {
        id: Arc::from(channel_id),
        provider: Arc::from("aistudio"),
        label: Arc::from(channel_id),
        status: Arc::from("active"),
        attributes: BTreeMap::from([("runtime_only".into(), "true".into())]),
        metadata: BTreeMap::from([("email".into(), Value::String(channel_id.into()))]),
        ..Default::default()
    };
    auth.ensure_index();
    Some(auth)
}

fn pool_id(pool: Option<&Value>) -> Option<String> {
    pool.filter(|value| value.is_object()).map(|pool| {
        format!(
            "pool:{}\0{}\0{}",
            pool["enabled"]
                .as_bool()
                .map(|value| value.to_string())
                .unwrap_or_default(),
            scalar(pool, "idle-conn-timeout"),
            scalar(pool, "max-idle-conns-per-host")
        )
    })
}

pub fn synthesize_config(config: &Value) -> Result<Vec<CredentialSnapshot>> {
    let mut ids = StableIds::default();
    let mut out = Vec::new();
    for (field, provider, source) in [
        ("gemini-api-key", "gemini", "gemini"),
        (
            "interactions-api-key",
            "gemini-interactions",
            "interactions",
        ),
        ("claude-api-key", "claude", "claude"),
        ("codex-api-key", "codex", "codex"),
        ("xai-api-key", "xai", "xai"),
        ("meta-api-key", "meta", "meta"),
        ("vertex-api-key", "vertex", "vertex-apikey"),
    ] {
        let Some(entries) = config[field].as_array() else {
            continue;
        };
        for (index, value) in entries.iter().enumerate() {
            let key = scalar(value, "api-key");
            let base = scalar(value, "base-url");
            let proxy = scalar(value, "proxy-url");
            let prefix = scalar(value, "prefix");
            if key.is_empty() && base.is_empty() && provider != "vertex" {
                continue;
            }
            let mut headers = BTreeMap::new();
            if let Some(values) = value["headers"].as_object() {
                for (key, value) in values {
                    if let Some(value) = value.as_str() {
                        headers.insert(key.as_str(), value);
                    }
                }
            }
            let headers: String = headers
                .into_iter()
                .map(|(key, value)| format!("{key}\0{value}\0"))
                .collect();
            let mut parts = if provider == "vertex" {
                vec![key.as_str(), base.as_str(), proxy.as_str()]
            } else {
                vec![
                    key.as_str(),
                    base.as_str(),
                    proxy.as_str(),
                    prefix.as_str(),
                    headers.as_str(),
                ]
            };
            let pool = pool_id(value.get("connection-pool"));
            if let Some(pool) = &pool {
                parts.push(pool);
            }
            let id = ids.next(&format!("{provider}:apikey"), &parts);
            let token = id.split_once(':').unwrap().1;
            let mut auth = CredentialSnapshot {
                id: Arc::from(id.as_str()),
                provider: Arc::from(provider),
                label: Arc::from(format!("{provider}-apikey")),
                ..Default::default()
            };
            auth.attributes
                .insert("source".into(), format!("config:{source}[{token}]"));
            auth.attributes
                .insert("config_index".into(), index.to_string());
            if !key.is_empty() {
                auth.attributes.insert("api_key".into(), key);
            }
            populate(&mut auth, value, false)?;
            auth.ensure_index();
            out.push(auth);
        }
    }
    if let Some(providers) = config["openai-compatibility"].as_array() {
        for (index, provider) in providers.iter().enumerate() {
            if provider["disabled"].as_bool().unwrap_or(false) {
                continue;
            }
            let name = scalar(provider, "name");
            let normalized = if name.is_empty() {
                "openai-compatibility".into()
            } else {
                name.to_lowercase()
            };
            let base = scalar(provider, "base-url");
            let empty = serde_json::json!({});
            let entries: Vec<&Value> = provider["api-key-entries"]
                .as_array()
                .filter(|entries| !entries.is_empty())
                .map(|entries| entries.iter().collect())
                .unwrap_or_else(|| vec![&empty]);
            for entry in entries {
                let key = scalar(entry, "api-key");
                let proxy = scalar(entry, "proxy-url");
                let mut effective = provider.clone();
                if let Some(entry) = entry.as_object() {
                    for (key, value) in entry {
                        if key == "connection-pool" {
                            if value.is_null() {
                                continue;
                            }
                            let mut pool = effective[key].as_object().cloned().unwrap_or_default();
                            if let Some(overrides) = value.as_object() {
                                pool.extend(
                                    overrides
                                        .iter()
                                        .map(|(key, value)| (key.clone(), value.clone())),
                                );
                            }
                            effective[key] = Value::Object(pool);
                        } else {
                            effective[key] = value.clone();
                        }
                    }
                }
                let pool = pool_id(effective.get("connection-pool"));
                let mut parts = if std::ptr::eq(entry, &empty) {
                    vec![base.as_str()]
                } else {
                    vec![key.as_str(), base.as_str(), proxy.as_str()]
                };
                if let Some(pool) = &pool {
                    parts.push(pool);
                }
                let id = ids.next(&format!("openai-compatibility:{normalized}"), &parts);
                let identity = if normalized == "openai-compatibility"
                    || normalized.starts_with("openai-compatible-")
                {
                    normalized.clone()
                } else {
                    format!("openai-compatible-{normalized}")
                };
                let mut auth = CredentialSnapshot {
                    id: Arc::from(id.as_str()),
                    provider: Arc::from(identity),
                    label: Arc::from(name.as_str()),
                    ..Default::default()
                };
                populate(&mut auth, &effective, false)?;
                auth.attributes.insert(
                    "source".into(),
                    format!("config:{normalized}[{}]", id.rsplit(':').next().unwrap()),
                );
                auth.attributes
                    .insert("config_index".into(), index.to_string());
                auth.attributes.insert("compat_name".into(), name.clone());
                auth.attributes
                    .insert("provider_key".into(), auth.provider.to_string());
                auth.attributes.insert("base_url".into(), base.clone());
                if !key.is_empty() {
                    auth.attributes.insert("api_key".into(), key);
                }
                auth.ensure_index();
                out.push(auth);
            }
        }
    }
    Ok(out)
}

const CODEX_OUTER_KEYS: &[&str] = &[
    "id_token",
    "access_token",
    "refresh_token",
    "account_id",
    "last_refresh",
    "email",
    "expired",
    "plan_type",
];
const CODEX_SIWC_KEYS: &[&str] = &[
    "access_token",
    "refresh_token",
    "id_token",
    "client_id",
    "device_id",
    "expired",
    "expires_at",
    "earliest_refresh_at",
    "last_refresh",
    "scope",
    "scopes",
];

#[derive(Clone, Debug)]
pub struct CodexRefreshPatch {
    outer: Option<CodexPartitionPatch>,
    siwc: Option<CodexPartitionPatch>,
}
#[derive(Clone, Debug)]
struct CodexPartitionPatch {
    before: Value,
    disk_before: Option<Value>,
    after: Value,
}
impl CodexPartitionPatch {
    fn new(before: &Value, disk_before: Option<&Value>, after: &Value, keys: &[&str]) -> Self {
        let fields = |value: &Value| {
            Value::Object(
                keys.iter()
                    .filter_map(|key| {
                        value
                            .get(*key)
                            .map(|value| ((*key).to_owned(), value.clone()))
                    })
                    .collect(),
            )
        };
        Self {
            before: fields(before),
            disk_before: disk_before
                .filter(|value| value.as_object().is_some_and(|map| !map.is_empty()))
                .map(fields),
            after: fields(after),
        }
    }
    fn baseline<'a>(&'a self, disk: &Value) -> Option<&'a Value> {
        let same = |value: &Value| {
            [
                "access_token",
                "refresh_token",
                "id_token",
                "account_id",
                "client_id",
                "device_id",
            ]
            .iter()
            .all(|key| disk.get(*key) == value.get(*key))
        };
        self.disk_before
            .as_ref()
            .filter(|value| same(value))
            .or_else(|| same(&self.before).then_some(&self.before))
            .or_else(|| same(&self.after).then_some(&self.after))
    }
    fn apply(&self, disk: &mut Value) -> bool {
        let Some(before) = self.baseline(disk) else {
            return false;
        };
        if !disk.is_object() {
            *disk = Value::Object(Default::default());
        }
        let target = disk.as_object_mut().expect("credential object initialized");
        for (key, value) in self
            .after
            .as_object()
            .expect("partition contains selected fields")
        {
            if before.get(key) != Some(value) {
                target.insert(key.clone(), value.clone());
            }
        }
        for key in ["expires_at", "earliest_refresh_at"] {
            if before.get(key).is_some() && self.after.get(key).is_none() {
                target.remove(key);
            }
        }
        true
    }
}
impl CodexRefreshPatch {
    pub fn new(before: &Value, after: &Value, outer: bool, siwc: bool) -> Self {
        Self::with_disk_baseline(before, None, after, outer, siwc)
    }
    pub fn with_disk_baseline(
        before: &Value,
        disk_before: Option<&Value>,
        after: &Value,
        outer: bool,
        siwc: bool,
    ) -> Self {
        Self {
            outer: outer
                .then(|| CodexPartitionPatch::new(before, disk_before, after, CODEX_OUTER_KEYS)),
            siwc: siwc.then(|| {
                CodexPartitionPatch::new(
                    &before["siwc"],
                    disk_before.and_then(|value| value.get("siwc")),
                    &after["siwc"],
                    CODEX_SIWC_KEYS,
                )
            }),
        }
    }
    pub fn refreshed_outer(&self) -> bool {
        self.outer.is_some()
    }
    pub fn refreshed_siwc(&self) -> bool {
        self.siwc.is_some()
    }
    pub fn apply(&self, disk: &Value) -> Value {
        let mut merged = disk.clone();
        if let Some(patch) = &self.outer {
            patch.apply(&mut merged);
        }
        if let Some(patch) = &self.siwc {
            let mut nested = merged.get("siwc").cloned().unwrap_or(Value::Null);
            if patch.apply(&mut nested) {
                merged["siwc"] = nested;
            }
        }
        merged
    }
}

pub struct Credentials {
    directory: PathBuf,
    files: Mutex<BTreeMap<PathBuf, Arc<CredentialSnapshot>>>,
    refresh_gates: Mutex<HashMap<Arc<str>, Arc<AsyncMutex<()>>>>,
    snapshots: watch::Sender<Arc<[Arc<CredentialSnapshot>]>>,
    authority: Option<Arc<super::backends::Authority>>,
}
impl Credentials {
    pub fn open(directory: PathBuf) -> Result<Self> {
        private_directory(&directory)?;
        let (snapshots, _) = watch::channel(Arc::from([]));
        let store = Self {
            directory,
            files: Mutex::new(BTreeMap::new()),
            refresh_gates: Mutex::new(HashMap::new()),
            snapshots,
            authority: None,
        };
        store.scan()?;
        Ok(store)
    }
    pub fn open_with_authority(authority: Arc<super::backends::Authority>) -> Result<Self> {
        let mut store = Self::open(authority.auth_dir().to_path_buf())?;
        store.authority = Some(authority);
        Ok(store)
    }
    pub async fn save_authoritative(&self, name: &str, value: &Value) -> Result<()> {
        if let Some(authority) = &self.authority {
            authority.save_auth(name, value).await?;
            self.scan()?;
            Ok(())
        } else {
            self.save(name, value)
        }
    }
    pub async fn remove_authoritative(&self, name: &str) -> Result<()> {
        if let Some(authority) = &self.authority {
            authority.delete_auth(name).await?;
            self.scan()?;
            Ok(())
        } else {
            self.remove(name)
        }
    }
    pub fn directory(&self) -> &Path {
        &self.directory
    }
    pub fn subscribe(&self) -> watch::Receiver<Arc<[Arc<CredentialSnapshot>]>> {
        self.snapshots.subscribe()
    }
    pub fn snapshot(&self) -> Arc<[Arc<CredentialSnapshot>]> {
        self.snapshots.borrow().clone()
    }
    pub fn scan(&self) -> Result<bool> {
        let entries = match std::fs::read_dir(&self.directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                private_directory(&self.directory)?;
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        let mut files = self
            .files
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let mut seen = HashSet::new();
        let mut changed = false;
        for entry in entries {
            let entry = entry?;
            let path = entry.path();
            if !entry.file_type()?.is_file()
                || !path
                    .extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
            {
                continue;
            }
            seen.insert(path.clone());
            let Ok(bytes) = std::fs::read(&path) else {
                continue;
            };
            let Ok(auth) = synthesize_file(&self.directory, &path, &bytes) else {
                continue;
            };
            match auth {
                Some(mut auth) => {
                    let previous = files.get(&path);
                    if previous.is_some_and(|previous| {
                        previous.attributes.get("source_sha256")
                            == auth.attributes.get("source_sha256")
                    }) {
                        continue;
                    }
                    auth.generation = previous.map_or(1, |auth| auth.generation + 1);
                    auth.credential_version = auth.generation;
                    auth.registration_epoch = previous.map_or(1, |auth| auth.registration_epoch);
                    files.insert(path, Arc::new(auth));
                    changed = true;
                }
                None => {
                    changed |= files.remove(&path).is_some();
                }
            }
        }
        let before = files.len();
        files.retain(|path, _| seen.contains(path));
        changed |= files.len() != before;
        if changed {
            self.snapshots
                .send_replace(files.values().cloned().collect());
        }
        Ok(changed)
    }
    pub async fn watch(
        self: Arc<Self>,
        interval: Duration,
        cancel: CancellationToken,
    ) -> Result<()> {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! { _ = cancel.cancelled() => return Ok(()), _ = ticker.tick() => { let store = self.clone(); tokio::task::spawn_blocking(move || store.scan()).await??; } }
        }
    }
    pub fn save(&self, name: &str, value: &Value) -> Result<()> {
        if self.authority.is_some() {
            return Err(RuntimeError::Invalid(
                "authoritative credentials require async persistence".into(),
            ));
        }
        validate_file_name(name)?;
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
        let path = self.directory.join(name);
        let bytes = serde_json::to_vec(value)?;
        atomic_write(&path, &bytes)?;
        self.scan()?;
        Ok(())
    }
    pub fn remove(&self, name: &str) -> Result<()> {
        if self.authority.is_some() {
            return Err(RuntimeError::Invalid(
                "authoritative credentials require async persistence".into(),
            ));
        }
        validate_file_name(name)?;
        std::fs::remove_file(self.directory.join(name))?;
        self.scan()?;
        Ok(())
    }
    pub async fn apply_codex_patch(
        &self,
        name: &str,
        patch: &CodexRefreshPatch,
    ) -> Result<Arc<CredentialSnapshot>> {
        validate_file_name(name)?;
        let path = self.directory.join(name);
        let lock = secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(path.with_extension("json.lock"))?;
        let lock = tokio::task::spawn_blocking(move || {
            lock.lock()?;
            Ok::<_, std::io::Error>(lock)
        })
        .await??;
        let bytes = std::fs::read(&path)?;
        let disk: Value = serde_json::from_slice(&bytes)?;
        if disk["type"].as_str() != Some("codex") {
            return Err(RuntimeError::StaleCredential);
        }
        let merged = patch.apply(&disk);
        if merged != disk || self.authority.is_some() {
            self.save_authoritative(name, &merged).await?;
        }
        self.scan()?;
        let result = self
            .files
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(&path)
            .cloned()
            .ok_or(RuntimeError::StaleCredential);
        drop(lock);
        result
    }
    pub async fn refresh<F, Fut>(
        &self,
        original: Arc<CredentialSnapshot>,
        refresh: F,
    ) -> Result<Arc<CredentialSnapshot>>
    where
        F: FnOnce(Arc<CredentialSnapshot>) -> Fut,
        Fut: Future<Output = Result<Value>>,
    {
        self.refresh_update(original, |auth| async move {
            let value = refresh(auth).await?;
            let updates = value
                .as_object()
                .ok_or_else(|| RuntimeError::Invalid("refresh result must be an object".into()))?
                .clone();
            Ok((updates, Vec::new()))
        })
        .await
    }
    /// Applies a provider candidate's metadata delta without discarding unknown disk fields.
    pub async fn refresh_candidate<F, Fut>(
        &self,
        original: Arc<CredentialSnapshot>,
        refresh: F,
    ) -> Result<Arc<CredentialSnapshot>>
    where
        F: FnOnce(Arc<CredentialSnapshot>) -> Fut,
        Fut: Future<Output = Result<CredentialSnapshot>>,
    {
        self.refresh_update(original, |before| async move {
            let candidate = refresh(before.clone()).await?;
            if candidate.id != before.id
                || candidate.provider != before.provider
                || candidate.file_name != before.file_name
            {
                return Err(RuntimeError::StaleCredential);
            }
            let removed = before
                .metadata
                .keys()
                .filter(|key| !candidate.metadata.contains_key(*key))
                .cloned()
                .collect();
            let updates = candidate
                .metadata
                .into_iter()
                .filter(|(key, value)| before.metadata.get(key) != Some(value))
                .collect();
            Ok((updates, removed))
        })
        .await
    }
    async fn refresh_update<F, Fut>(
        &self,
        original: Arc<CredentialSnapshot>,
        refresh: F,
    ) -> Result<Arc<CredentialSnapshot>>
    where
        F: FnOnce(Arc<CredentialSnapshot>) -> Fut,
        Fut: Future<Output = Result<(serde_json::Map<String, Value>, Vec<String>)>>,
    {
        validate_file_name(&original.file_name)?;
        let gate = self
            .refresh_gates
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .entry(original.id.clone())
            .or_default()
            .clone();
        let _guard = gate.lock().await;
        let path = self.directory.join(original.file_name.as_ref());
        let lock_path = path.with_extension("json.lock");
        let lock = secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(lock_path)?;
        let lock = tokio::task::spawn_blocking(move || {
            lock.lock()?;
            Ok::<_, std::io::Error>(lock)
        })
        .await??;
        let bytes = std::fs::read(&path)?;
        let digest = format!("{:x}", Sha256::digest(&bytes));
        if original.attributes.get("source_sha256") != Some(&digest) {
            self.scan()?;
            return self
                .files
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .get(&path)
                .cloned()
                .ok_or(RuntimeError::StaleCredential);
        }
        let (updates, removed) = refresh(original.clone()).await?;
        let latest = std::fs::read(&path)?;
        if Sha256::digest(&latest) != Sha256::digest(&bytes) {
            return Err(RuntimeError::StaleCredential);
        }
        let mut merged: Value = serde_json::from_slice(&latest)?;
        let target = merged
            .as_object_mut()
            .ok_or_else(|| RuntimeError::Invalid("credential must be an object".into()))?;
        for key in removed {
            target.remove(&key);
        }
        for (key, value) in updates {
            target.insert(key, value);
        }
        self.save_authoritative(&original.file_name, &merged)
            .await?;
        drop(lock);
        self.scan()?;
        self.files
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(&path)
            .cloned()
            .ok_or(RuntimeError::StaleCredential)
    }
}
