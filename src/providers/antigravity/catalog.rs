use super::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashSet};

const TTL: Duration = Duration::from_secs(3 * 3600);
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "camelCase")]
pub struct CatalogSnapshot {
    pub scope: String,
    pub registration: String,
    pub route_fingerprint: String,
    pub models: BTreeMap<String, String>,
    pub thinking_groups: BTreeMap<String, BTreeMap<String, i64>>,
    pub thinking_web_search: BTreeMap<String, bool>,
    pub deprecated_reroutes: BTreeMap<String, String>,
    pub deprecated_enums: BTreeMap<String, String>,
    pub adaptive_thinking_model_ids: BTreeSet<String>,
    pub thought_circulation_model_ids: BTreeSet<String>,
    pub deferred_tool_loading_model_ids: BTreeSet<String>,
    pub mid_conversation_developer_instructions_model_ids: BTreeSet<String>,
    pub model_thinking_levels: BTreeMap<String, String>,
    pub tiered_model_ids: Option<Value>,
    pub aicode_experiences: BTreeMap<String, String>,
    pub aicode_surface_config: Option<Value>,
    pub aicode_user_tier: String,
    pub aicode_user_tier_endpoint: String,
    pub aicode_experiment_flags: BTreeMap<String, bool>,
    pub aicode_flags_loaded: bool,
    pub aicode_endpoint: String,
    #[serde(default)]
    pub descriptors: BTreeMap<String, Value>,
}
#[derive(Clone, Debug)]
pub struct ModelSelection {
    pub id: String,
    pub model_enum: String,
    pub max_output_tokens: i64,
    pub web_search: bool,
    pub snapshot: Option<Arc<CatalogSnapshot>>,
}
struct Entry {
    owner: (u64, u64, u64),
    route: String,
    until: Instant,
    snapshot: Arc<CatalogSnapshot>,
}
#[derive(Default)]
pub(super) struct CatalogState {
    pub(super) owners: HashMap<Arc<str>, (u64, u64, u64)>,
    snapshots: HashMap<Arc<str>, Entry>,
    failures: HashMap<Arc<str>, ProbeFailure>,
    probing: HashSet<(Arc<str>, (u64, u64, u64), String)>,
}
struct ProbeFailure {
    owner: (u64, u64, u64),
    route: String,
    count: u32,
    last: Instant,
    retry: Instant,
}
struct ProbeReservation {
    state: Arc<Mutex<CatalogState>>,
    key: (Arc<str>, (u64, u64, u64), String),
}
impl Drop for ProbeReservation {
    fn drop(&mut self) {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .probing
            .remove(&self.key);
    }
}
fn version(credential: &CredentialSnapshot) -> (u64, u64, u64) {
    (
        credential.registration_epoch,
        credential.generation,
        credential.credential_version,
    )
}
fn unavailable(value: &Value) -> bool {
    [
        "disabled",
        "isInternal",
        "is_internal",
        "internal",
        "internalOnly",
        "internal_only",
    ]
    .iter()
    .any(|key| value.get(key).is_some_and(|v| !v.is_null() && *v != false))
        || [
            "authorized",
            "available",
            "enabled",
            "isEnabled",
            "is_enabled",
            "public",
            "isPublic",
            "is_public",
        ]
        .iter()
        .any(|key| value.get(key).is_some_and(|v| !v.is_null() && *v != true))
        || value["visibility"].as_str().is_some_and(|v| {
            !v.trim().is_empty()
                && !matches!(v.trim().to_uppercase().as_str(), "PUBLIC" | "AUTHORIZED")
        })
}
fn valid_level(level: &str) -> bool {
    matches!(
        level,
        "minimal" | "low" | "medium" | "high" | "xhigh" | "max"
    )
}
impl CatalogSnapshot {
    pub fn from_available_models(raw: &[u8]) -> Result<Self, ExecutionError> {
        let value = antigravity::parse_request(raw)
            .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
        if !value.is_object() {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid Antigravity catalog",
            ));
        }
        let mut out = Self::default();
        let models = value.get("models").filter(|v| !v.is_null());
        if models.is_some_and(|v| !v.is_object() || v.as_object().is_some_and(|v| v.len() > 1024)) {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid Antigravity models",
            ));
        }
        let search = value.get("webSearchModelIds").filter(|v| !v.is_null());
        if search.is_some_and(|v| {
            !v.is_array()
                || v.as_array()
                    .is_some_and(|v| v.len() > 1024 || v.iter().any(|v| !v.is_string()))
        }) {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid Antigravity search models",
            ));
        }
        let denied: HashSet<String> = models
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter(|(_, v)| unavailable(v))
            .map(|(id, _)| id.trim().to_lowercase())
            .collect();
        for (id, model) in models.and_then(Value::as_object).into_iter().flatten() {
            if denied.contains(&id.trim().to_lowercase()) || id.is_empty() || id.len() > 256 {
                continue;
            }
            out.descriptors.insert(id.clone(), model.clone());
            if let Some(model_enum) = model["model"]
                .as_str()
                .filter(|v| !v.trim().is_empty() && v.len() <= 256)
            {
                out.models.insert(id.clone(), model_enum.to_owned());
            }
            for (key, set) in [
                (
                    "supportsAdaptiveThinking",
                    &mut out.adaptive_thinking_model_ids,
                ),
                (
                    "supportsThoughtCirculation",
                    &mut out.thought_circulation_model_ids,
                ),
                (
                    "supportsDeferredToolLoading",
                    &mut out.deferred_tool_loading_model_ids,
                ),
                (
                    "supportsMidConversationDeveloperInstructions",
                    &mut out.mid_conversation_developer_instructions_model_ids,
                ),
            ] {
                if model[key] == true {
                    set.insert(id.trim().to_lowercase());
                }
            }
            if model["supports_mid_conversation_developer_instructions"] == true {
                out.mid_conversation_developer_instructions_model_ids
                    .insert(id.trim().to_lowercase());
            }
        }
        for (group, value) in value["groupedModels"].as_object().into_iter().flatten() {
            if group.is_empty() || group.len() >= 256 {
                continue;
            }
            for member in value["supportedThinkingLevels"]
                .as_array()
                .into_iter()
                .flatten()
            {
                let level = member["thinkingSuffix"]
                    .as_str()
                    .unwrap_or("")
                    .to_lowercase();
                let id = format!("{group}-{level}");
                if !valid_level(&level) || id.len() > 256 || denied.contains(&id.to_lowercase()) {
                    continue;
                }
                if let Some(model) = models.and_then(|v| v.get(&id)).filter(|v| v.is_object()) {
                    out.thinking_groups
                        .entry(group.clone())
                        .or_default()
                        .insert(
                            level,
                            model["maxOutputTokens"].as_i64().unwrap_or_default().max(0),
                        );
                    if search
                        .and_then(Value::as_array)
                        .is_some_and(|v| v.iter().any(|v| v == &id))
                    {
                        out.thinking_web_search.insert(id, true);
                    }
                }
            }
        }
        let deprecated = value
            .get("deprecatedModelIds")
            .or_else(|| value.get("deprecated_model_ids"))
            .filter(|v| !v.is_null());
        if deprecated
            .is_some_and(|v| !v.is_object() || v.as_object().is_some_and(|v| v.len() > 1024))
        {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid Antigravity deprecated models",
            ));
        }
        for (id, entry) in deprecated.and_then(Value::as_object).into_iter().flatten() {
            let target = entry
                .get("newModelId")
                .or_else(|| entry.get("new_model_id"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if target.is_empty() || target.len() > 256 || target.eq_ignore_ascii_case(id.trim()) {
                continue;
            }
            out.deprecated_reroutes
                .insert(id.trim().to_lowercase(), target.to_owned());
            if let Some(model_enum) = entry
                .get("newModelEnum")
                .or_else(|| entry.get("new_model_enum"))
                .and_then(Value::as_str)
                .filter(|v| !v.trim().is_empty() && v.len() <= 256)
            {
                out.deprecated_enums
                    .insert(id.trim().to_lowercase(), model_enum.trim().to_owned());
            }
        }
        out.tiered_model_ids = value
            .get("tieredModelIds")
            .or_else(|| value.get("tiered_model_ids"))
            .cloned();
        Ok(out)
    }
    pub fn select(self: &Arc<Self>, model: &str, level: &str) -> ModelSelection {
        let mut id = model.to_owned();
        let mut model_enum = String::new();
        let mut visited = HashSet::new();
        visited.insert(model.to_lowercase());
        while let Some(target) = self.deprecated_reroutes.get(&id.trim().to_lowercase()) {
            if !visited.insert(target.to_lowercase()) {
                id = model.to_owned();
                model_enum.clear();
                break;
            }
            model_enum = self
                .deprecated_enums
                .get(&id.trim().to_lowercase())
                .cloned()
                .unwrap_or_default();
            id = target.clone();
        }
        if let Some(value) = self.models.get(&id) {
            model_enum = value.clone();
        }
        let mut max_output_tokens = 0;
        if valid_level(level) {
            let mut group = id.as_str();
            if !self.thinking_groups.contains_key(group) {
                while let Some((prefix, suffix)) = group.rsplit_once('-') {
                    if valid_level(suffix)
                        && self
                            .thinking_groups
                            .get(prefix)
                            .is_some_and(|levels| levels.contains_key(suffix))
                    {
                        group = prefix;
                        break;
                    }
                    group = prefix;
                }
            }
            if let Some(limit) = self
                .thinking_groups
                .get(group)
                .and_then(|levels| levels.get(level))
                .copied()
                .filter(|v| *v > 0)
            {
                let target = format!("{group}-{level}");
                if let Some(value) = self.models.get(&target) {
                    id = target;
                    model_enum = value.clone();
                    max_output_tokens = limit;
                }
            }
        }
        ModelSelection {
            web_search: self.thinking_web_search.get(&id) == Some(&true),
            id,
            model_enum,
            max_output_tokens,
            snapshot: Some(self.clone()),
        }
    }
}
impl AntigravityProvider {
    pub(super) fn catalog_route(&self, credential: &CredentialSnapshot) -> String {
        format!(
            "{:x}",
            Sha256::digest(
                format!(
                    "{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}",
                    base_url(credential),
                    credential.proxy_url,
                    credential
                        .attributes
                        .get("user_agent")
                        .map(String::as_str)
                        .unwrap_or(""),
                    meta(credential, "refresh_token"),
                    self.config
                        .pointer("/antigravity/aicode-endpoint-mode")
                        .and_then(Value::as_str)
                        .unwrap_or("v1internal"),
                    meta(credential, "project_id"),
                    meta(credential, "aicode_base_url"),
                    self.config
                        .get("proxy-url")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                )
                .as_bytes()
            )
        )
    }
    pub fn reconcile_catalog_owners(&self, credentials: &[Arc<CredentialSnapshot>]) {
        let mut state = self
            .model_catalogs
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        state.owners = credentials
            .iter()
            .filter(|credential| {
                credential.provider.as_ref() == "antigravity" && !credential.disabled
            })
            .map(|credential| (credential.id.clone(), version(credential)))
            .collect();
        let owners = state.owners.clone();
        state
            .snapshots
            .retain(|id, entry| owners.get(id) == Some(&entry.owner));
        state
            .failures
            .retain(|id, entry| owners.get(id) == Some(&entry.owner));
    }
    pub async fn install_catalog(
        &self,
        credential: &CredentialSnapshot,
        snapshot: CatalogSnapshot,
    ) -> Result<bool, ExecutionError> {
        if self.home.is_some()
            || self
                .config
                .pointer("/home/enabled")
                .and_then(Value::as_bool)
                == Some(true)
        {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "Home owns Antigravity catalog publication",
            ));
        }
        let route = self.catalog_route(credential);
        if self
            .model_catalogs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .owners
            .get(&credential.id)
            != Some(&version(credential))
        {
            return Ok(false);
        }
        self.persist_catalog(credential, &snapshot).await?;
        let mut state = self
            .model_catalogs
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if state.owners.get(&credential.id) != Some(&version(credential)) {
            return Ok(false);
        }
        if state.snapshots.len() >= 4096 && !state.snapshots.contains_key(&credential.id) {
            if let Some(oldest) = state
                .snapshots
                .iter()
                .min_by_key(|(_, entry)| entry.until)
                .map(|(id, _)| id.clone())
            {
                state.snapshots.remove(&oldest);
            }
        }
        state.snapshots.insert(
            credential.id.clone(),
            Entry {
                owner: version(credential),
                route,
                until: Instant::now() + TTL,
                snapshot: Arc::new(snapshot),
            },
        );
        Ok(true)
    }
    pub async fn select_model(
        &self,
        credential: &CredentialSnapshot,
        model: &str,
        level: &str,
        cancel: &CancellationToken,
    ) -> Result<ModelSelection, ExecutionError> {
        let snapshot = if let Some(home) = &self.home {
            let scope = credential
                .attributes
                .get("antigravity_model_enum_scope")
                .map(String::as_str)
                .unwrap_or("");
            if scope.is_empty() {
                None
            } else {
                let key = format!(
                    "antigravity:model-enums:v1:{:x}:{scope}",
                    Sha256::digest(credential.id.as_bytes())
                );
                match home
                    .kv_get(&key, cancel)
                    .await
                    .map_err(|e| failure(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?
                {
                    Some(bytes) if bytes.len() <= 2 << 20 => {
                        let snapshot: CatalogSnapshot = serde_json::from_slice(&bytes)
                            .map_err(|e| failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
                        (snapshot.scope == scope).then(|| Arc::new(snapshot))
                    }
                    _ => None,
                }
            }
        } else {
            self.require_local_authority()?;
            let route = self.catalog_route(credential);
            let cached = {
                self.model_catalogs
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .snapshots
                    .get(&credential.id)
                    .filter(|entry| {
                        entry.owner == version(credential)
                            && entry.route == route
                            && entry.until > Instant::now()
                    })
                    .map(|entry| entry.snapshot.clone())
            };
            match cached {
                Some(snapshot) => Some(snapshot),
                None => self.load_catalog(credential).await?,
            }
        };
        Ok(snapshot.map_or_else(
            || ModelSelection {
                id: model.to_owned(),
                model_enum: String::new(),
                max_output_tokens: 0,
                web_search: false,
                snapshot: None,
            },
            |snapshot| snapshot.select(model, level),
        ))
    }
    pub async fn discover_catalog(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<CatalogSnapshot, ExecutionError> {
        self.require_local_authority()?;
        if self.home.is_some() {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "Home owns Antigravity catalog discovery",
            ));
        }
        let credential = self.access_credential(credential, cancel.clone()).await?;
        let project = meta(&credential, "project_id");
        let body = if project.is_empty() {
            json!({})
        } else {
            json!({"project":project})
        };
        let value = self
            .control(
                &credential,
                &format!("{}/v1internal:fetchAvailableModels", base_url(&credential)),
                Method::POST,
                body,
                &cancel,
            )
            .await?;
        let mut snapshot = CatalogSnapshot::from_available_models(&codec::encode(&value))?;
        match self.probe_aicode(&credential, &mut snapshot, &cancel).await {
            Ok(()) => {}
            Err(error) if matches!(error.status.as_u16(), 401 | 403 | 429) => return Err(error),
            Err(_) => {}
        }
        Ok(snapshot)
    }
    pub async fn refresh_catalog(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<bool, ExecutionError> {
        let owner = version(&credential);
        let route = self.catalog_route(&credential);
        let key = (credential.id.clone(), owner, route.clone());
        {
            let mut state = self
                .model_catalogs
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if state.owners.get(&credential.id) != Some(&owner)
                || state.probing.contains(&key)
                || state.failures.get(&credential.id).is_some_and(|failure| {
                    failure.owner == owner
                        && failure.route == route
                        && failure.retry > Instant::now()
                })
            {
                return Ok(false);
            }
            state.probing.insert(key.clone());
        }
        let _reservation = ProbeReservation {
            state: self.model_catalogs.clone(),
            key,
        };
        match self
            .discover_catalog(credential.clone(), cancel.clone())
            .await
        {
            Ok(snapshot) => {
                let installed = self.install_catalog(&credential, snapshot).await?;
                if installed {
                    self.model_catalogs
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .failures
                        .remove(&credential.id);
                }
                Ok(installed)
            }
            Err(error) => {
                if !cancel.is_cancelled() {
                    let mut random = [0; 8];
                    getrandom::fill(&mut random)
                        .map_err(|e| failure(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
                    let now = Instant::now();
                    let mut state = self
                        .model_catalogs
                        .lock()
                        .unwrap_or_else(|p| p.into_inner());
                    if state.owners.get(&credential.id) == Some(&owner) {
                        let count = state
                            .failures
                            .get(&credential.id)
                            .filter(|previous| {
                                previous.owner == owner
                                    && previous.route == route
                                    && now.duration_since(previous.last) <= TTL * 2
                            })
                            .map_or(1, |previous| (previous.count + 1).min(5));
                        let base = if matches!(error.status.as_u16(), 401 | 403) {
                            300
                        } else {
                            60
                        };
                        let cap = if error.status == StatusCode::FORBIDDEN {
                            3600
                        } else {
                            1800
                        };
                        let window = (2u64 * base * (1 << (count - 1))).min(cap);
                        let half = window * 1000 / 2;
                        state.failures.insert(
                            credential.id.clone(),
                            ProbeFailure {
                                owner,
                                route,
                                count,
                                last: now,
                                retry: now
                                    + Duration::from_millis(
                                        half + u64::from_ne_bytes(random) % (half + 1),
                                    ),
                            },
                        );
                    }
                }
                Err(error)
            }
        }
    }
    pub fn catalog_refresh_delay(&self, credential: &CredentialSnapshot) -> Duration {
        let state = self
            .model_catalogs
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let now = Instant::now();
        if let Some(failure) = state.failures.get(&credential.id).filter(|failure| {
            failure.owner == version(credential) && failure.route == self.catalog_route(credential)
        }) {
            return failure.retry.saturating_duration_since(now);
        }
        state
            .snapshots
            .get(&credential.id)
            .filter(|entry| {
                entry.owner == version(credential) && entry.route == self.catalog_route(credential)
            })
            .map_or(Duration::ZERO, |entry| {
                entry.until.saturating_duration_since(now)
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn declared_group_variants_and_cycle_safe_deprecation() {
        let snapshot = Arc::new(CatalogSnapshot::from_available_models(br#"{"models":{"gemini-high":{"model":"HIGH","maxOutputTokens":8192},"gemini-low":{"model":"LOW","maxOutputTokens":2048},"hidden":{"model":"DENIED","authorized":false}},"groupedModels":{"gemini":{"supportedThinkingLevels":[{"thinkingSuffix":"high"},{"thinkingSuffix":"low"}]}},"webSearchModelIds":["gemini-high"],"deprecatedModelIds":{"old":{"newModelId":"gemini-low"}}}"#).unwrap());
        let selected = snapshot.select("old", "high");
        assert_eq!(
            (
                selected.id.as_str(),
                selected.model_enum.as_str(),
                selected.max_output_tokens,
                selected.web_search
            ),
            ("gemini-high", "HIGH", 8192, true)
        );
        assert!(!snapshot.models.contains_key("hidden"));
        assert_eq!(snapshot.select("other-high", "low").id, "other-high");
    }
}
