use super::*;
use crate::runtime::command_line::AuthData;
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};

impl Application {
    pub(super) fn management_plugin_files(
        &self,
        state: &Publication,
        config: &Value,
    ) -> Result<Vec<(String, PathBuf, Value)>> {
        let mut files = Vec::new();
        for (id, path, item) in plugin_files(config)? {
            if let Some((detached_path, detached_digest)) = state.detached_plugins.get(&id) {
                let digest: [u8; 32] = Sha256::digest(std::fs::read(&path)?).into();
                if detached_path == &path && detached_digest == &digest {
                    continue;
                }
            }
            files.push((id, path, item));
        }
        if config["plugins"]["enabled"] == true {
            for plugin in &state.loaded {
                let id = plugin.adapter.native.id();
                let item = &config["plugins"]["configs"][id];
                if item["enabled"] == true
                    && !super::super::plugin_store::desired_version(&item["store"]).is_empty()
                    && !files.iter().any(|(selected, _, _)| selected == id)
                {
                    files.push((id.to_owned(), plugin.path.clone(), item.clone()));
                }
            }
            files.sort_by(|a, b| {
                b.2["priority"]
                    .as_i64()
                    .unwrap_or(0)
                    .cmp(&a.2["priority"].as_i64().unwrap_or(0))
                    .then_with(|| a.0.cmp(&b.0))
            });
        }
        Ok(files)
    }
    pub(super) fn management_plugin_sources_current(
        &self,
        state: &Publication,
        config: &Value,
    ) -> Result<bool> {
        let files = self.management_plugin_files(state, config)?;
        if files.len() != state.loaded.len() {
            return Ok(false);
        }
        for (id, path, item) in files {
            if !state.loaded.iter().any(|plugin| {
                plugin.adapter.is_active()
                    && plugin.adapter.native.id() == id
                    && plugin.path == path
                    && plugin.config == item
            }) {
                return Ok(false);
            }
        }
        Ok(true)
    }
    pub async fn management_auth_plugin(&self, provider: &str) -> Option<Arc<PluginAdapter>> {
        if self.home.is_some() || self.current_home().is_some() {
            return None;
        }
        let provider = provider.trim();
        self.management_plugin_snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .find(|plugin| {
                plugin.adapter.is_active()
                    && plugin
                        .auth_providers
                        .iter()
                        .any(|id| id.eq_ignore_ascii_case(provider))
            })
            .map(|plugin| plugin.adapter.clone())
    }

    pub(crate) fn management_plugin_has_multiple_auth_portals(
        &self,
        adapter: &PluginAdapter,
    ) -> bool {
        self.management_plugin_snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|plugin| {
                std::ptr::eq(plugin.adapter.as_ref(), adapter) && plugin.multi_auth_portal
            })
    }

    pub fn management_host_summary(&self) -> Value {
        let config = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner());
        self.plugin_host_summary(&config.value)
    }
    pub async fn management_reset_quota(&self, id: &str) -> Result<Option<Vec<Arc<str>>>> {
        if self.home.is_some() || self.current_home().is_some() {
            return Ok(None);
        }
        let Some((models, _)) = self.scheduler.reset_auth_quota(id, &self.registry, false) else {
            return Ok(None);
        };
        if boolean(
            &self
                .config
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .value,
            "save-cooldown-status",
        ) {
            if let Some(authority) = &self.authority {
                let records = self
                    .scheduler
                    .cooldown_state(Instant::now(), chrono::Utc::now());
                authority.save_cooldown_state(&records).await?;
            }
        }
        Ok(Some(models))
    }

    pub(crate) async fn save_host_auth_runtime(&self, name: &str, value: &Value) -> Result<()> {
        let _save = self.host_auth_save.lock().await;
        let files = self
            .credentials
            .as_ref()
            .ok_or_else(|| invalid("auth manager unavailable"))?;
        let _directory = files.directory_gate.read().await;
        let directory = host_auth_path(&files.directory())?;
        let path = directory.join(name);
        let bytes = serde_json::to_vec(value)?;
        let plugins = self
            .management_plugin_snapshot
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let state = Publication {
            loaded: plugins,
            ..Default::default()
        };
        let config = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let parsed = self
            .parse_management_file(
                &state,
                &path,
                &bytes,
                value["type"].as_str().unwrap_or(""),
                &config.value,
            )
            .await?;
        let mut parsed = match parsed {
            Some(parsed) => parsed,
            None => vec![credentials::synthesize_host_file(
                &directory, &path, &bytes,
            )?],
        };
        let current = self.scheduler.credentials();
        if parsed.len() == 1 {
            let record = &mut parsed[0];
            if record.id.as_ref() == name || record.id.is_empty() {
                if let Some(previous) = current
                    .iter()
                    .filter(|credential| {
                        host_auth_matches_path(credential, &path)
                            && !credential
                                .attributes
                                .get("plugin_virtual")
                                .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
                            && !credential
                                .attributes
                                .get("runtime_only")
                                .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
                    })
                    .max_by_key(|credential| credential.id.as_ref() != name)
                {
                    record.id = previous.id.clone();
                }
            }
        }
        let now = chrono::Utc::now();
        let mut next_ids = BTreeSet::new();
        for record in &mut parsed {
            record.created_at = Some(now);
            record.updated_at = Some(now);
            next_ids.insert(record.id.clone());
            if let Some(previous) = current.iter().find(|credential| credential.id == record.id) {
                record.created_at = previous.created_at.or(record.created_at);
                record.auth_index = previous.auth_index.clone();
                if record.models.is_empty() && record.provider == previous.provider {
                    record.models = previous.models.clone();
                }
                credentials::preserve_refresh_lifecycle(previous, record);
                record.registration_epoch = previous.registration_epoch;
                record.generation = previous
                    .generation
                    .checked_add(u64::from(!same_credential(record, previous)))
                    .ok_or_else(|| invalid("credential generation overflow"))?;
                record.credential_version = previous
                    .credential_version
                    .checked_add(u64::from(!credentials::same_grant(record, previous)))
                    .ok_or_else(|| invalid("credential version overflow"))?;
            } else {
                record.generation = record.generation.max(1);
                record.credential_version = record.credential_version.max(1);
            }
        }
        files.save_authoritative_locked(name, value).await?;
        for record in &parsed {
            self.registry.unregister(&record.id);
        }
        for record in parsed {
            self.scheduler.register(Arc::new(record)).map_err(invalid)?;
        }
        for previous in current.iter().filter(|credential| {
            host_auth_matches_path(credential, &path)
                && !credential
                    .attributes
                    .get("runtime_only")
                    .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
                && !next_ids.contains(&credential.id)
        }) {
            self.scheduler.remove(&previous.id);
            self.registry.unregister(&previous.id);
        }
        self.scheduler.project_registry();
        self.host_auth_revision.fetch_add(1, Ordering::Release);
        Ok(())
    }

    async fn parse_management_file(
        &self,
        state: &Publication,
        path: &Path,
        bytes: &[u8],
        provider: &str,
        config: &Value,
    ) -> Result<Option<Vec<CredentialSnapshot>>> {
        let mut source: Value = serde_json::from_slice(bytes)?;
        credentials::normalize_metadata(&mut source);
        let provider = provider.trim().to_lowercase();
        let provider = if provider == "gemini" {
            "gemini-cli"
        } else {
            &provider
        };
        let owner = state.loaded.iter().find(|plugin| {
            plugin.adapter.is_active()
                && plugin
                    .auth_providers
                    .iter()
                    .any(|id| id.eq_ignore_ascii_case(provider))
        });
        let hint = ["oauth_provider", "portal"]
            .into_iter()
            .filter_map(|key| source[key].as_str())
            .map(str::trim)
            .find(|hint| !hint.is_empty())
            .unwrap_or("")
            .to_lowercase();
        let target = if !provider.is_empty()
            && !hint.is_empty()
            && state.loaded.iter().any(|plugin| {
                plugin.adapter.is_active()
                    && plugin
                        .auth_providers
                        .iter()
                        .any(|id| id.eq_ignore_ascii_case(&hint))
                    && owner.is_none_or(|owner| Arc::ptr_eq(&owner.adapter, &plugin.adapter))
            }) {
            hint.as_str()
        } else {
            provider
        };
        for plugin in state
            .loaded
            .iter()
            .filter(|plugin| {
                plugin.adapter.is_active()
                    && (target.is_empty()
                        || plugin
                            .auth_providers
                            .iter()
                            .any(|id| id.eq_ignore_ascii_case(target)))
            })
            .take(if target.is_empty() { usize::MAX } else { 1 })
        {
            let identifiers = plugin
                .adapter
                .invoke(self.stop.child_token(), "auth.identifier", json!({}))
                .await
                .map_err(invalid)?;
            let identifiers = identifiers["identifier"]
                .as_str()
                .into_iter()
                .chain(
                    identifiers["identifiers"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(Value::as_str),
                )
                .chain(
                    identifiers["entries"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|entry| entry["identifier"].as_str()),
                )
                .flat_map(|id| id.split(','))
                .map(|id| id.trim().to_lowercase())
                .filter(|id| !id.is_empty())
                .collect::<Vec<_>>();
            let primary = identifiers.first().map(String::as_str).unwrap_or("");
            let portal = [hint.as_str(), provider]
                .into_iter()
                .find(|candidate| identifiers.iter().any(|id| id == candidate))
                .unwrap_or(primary);
            let request_provider = if provider.is_empty() {
                portal
            } else {
                provider
            };
            let response = plugin.adapter.invoke(self.stop.child_token(), "auth.parse", json!({"Provider":request_provider,"Path":path.to_string_lossy(),"FileName":path.file_name().unwrap_or_default().to_string_lossy(),"RawJSON":STANDARD.encode(bytes),"Host":self.plugin_host_summary(config)})).await.map_err(|error| { plugin.adapter.report_failure(&error); invalid(error) })?;
            if response["Handled"].as_bool() != Some(true) {
                continue;
            }
            let records = if let Some(records) = response["Auths"]
                .as_array()
                .filter(|records| !records.is_empty())
            {
                serde_json::from_value::<Vec<AuthData>>(json!(records))?
            } else {
                let data: AuthData = serde_json::from_value(
                    response
                        .get("Auth")
                        .filter(|auth| !auth.is_null())
                        .cloned()
                        .unwrap_or_else(|| json!({})),
                )?;
                if management_plugin_auth_has_data(&data) {
                    vec![data]
                } else {
                    Vec::new()
                }
            };
            let plural = records.len() > 1;
            let mut output = Vec::with_capacity(records.len());
            for (ordinal, record) in records.into_iter().enumerate() {
                let mut auth = decode_plugin_auth_data(record, request_provider)?;
                if !plural {
                    for (key, value) in source.as_object().into_iter().flatten() {
                        auth.metadata
                            .entry(key.clone())
                            .or_insert_with(|| value.clone());
                    }
                }
                if !auth.attributes.contains_key("plugin_model_aliases") {
                    if let Some(aliases) = auth
                        .attributes
                        .get("model_aliases")
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                        .and_then(|value| value.as_array().cloned())
                        .filter(|aliases| !aliases.is_empty())
                    {
                        auth.attributes.insert(
                            "plugin_model_aliases".into(),
                            Value::Array(aliases).to_string(),
                        );
                    }
                }
                auth.attributes
                    .insert("auth_plugin_id".into(), plugin.adapter.native.id().into());
                auth.attributes.insert(
                    "auth_plugin_instance".into(),
                    plugin.adapter.native.instance_id().to_string(),
                );
                let explicit_portal = auth
                    .attributes
                    .get("oauth_provider")
                    .map(String::as_str)
                    .filter(|hint| !hint.is_empty())
                    .unwrap_or(&hint);
                let effective_portal = if explicit_portal.is_empty() {
                    portal
                } else {
                    explicit_portal
                };
                if !effective_portal.is_empty()
                    && (!explicit_portal.is_empty()
                        || plugin.multi_auth_portal
                        || auth.provider.as_ref() != effective_portal)
                {
                    let effective_portal = effective_portal.to_owned();
                    auth.metadata
                        .insert("oauth_provider".into(), json!(effective_portal));
                    auth.attributes
                        .insert("oauth_provider".into(), effective_portal);
                }
                if source["disabled"].as_bool() == Some(true) {
                    auth.disabled = true;
                    auth.status = Arc::from("disabled");
                    auth.metadata.insert("disabled".into(), json!(true));
                }
                for key in ["priority", "weight", "excluded_models"] {
                    if let Some(value) = source.get(key) {
                        auth.metadata.insert(key.into(), value.clone());
                    }
                }
                if let Some(value) = source
                    .get("model_aliases")
                    .or_else(|| source.get("model-aliases"))
                {
                    auth.metadata.insert("model_aliases".into(), value.clone());
                }
                if let Some(priority) = source.get("priority") {
                    auth.priority = priority
                        .as_i64()
                        .or_else(|| priority.as_str().and_then(|value| value.parse().ok()))
                        .unwrap_or(0);
                }
                if let Some(rules) = source["excluded_models"].as_array() {
                    auth.attributes.insert(
                        "excluded_models".into(),
                        rules
                            .iter()
                            .filter_map(Value::as_str)
                            .collect::<Vec<_>>()
                            .join(","),
                    );
                }
                if auth.proxy_url.is_empty() {
                    auth.proxy_url = Arc::from(source["proxy_url"].as_str().unwrap_or("").trim());
                }
                if auth.prefix.is_empty() {
                    auth.prefix = Arc::from(
                        source["prefix"]
                            .as_str()
                            .unwrap_or("")
                            .trim()
                            .trim_matches('/'),
                    );
                }
                if let Some(headers) = source["headers"].as_object() {
                    for (name, value) in headers {
                        if let Some(value) = value.as_str() {
                            auth.attributes
                                .insert(format!("header:{name}"), value.into());
                        }
                    }
                }
                let name = path.file_name().unwrap_or_default().to_string_lossy();
                if auth.id.is_empty() {
                    auth.id = Arc::from(name.as_ref());
                }
                if auth.file_name.is_empty() {
                    auth.file_name = Arc::from(name.as_ref());
                }
                for key in ["path", "source"] {
                    auth.attributes
                        .insert(key.into(), path.to_string_lossy().into_owned());
                }
                auth.attributes
                    .insert("source_backend".into(), "file".into());
                auth.attributes.insert(
                    "source_sha256".into(),
                    format!("{:x}", sha2::Sha256::digest(bytes)),
                );
                if plural {
                    auth.attributes
                        .insert("virtual_source".into(), path.to_string_lossy().into_owned());
                    auth.attributes
                        .insert("plugin_virtual".into(), "true".into());
                    auth.attributes.insert(
                        "auth_index_seed".into(),
                        format!(
                            "{}|{}|{}|{}",
                            auth.provider,
                            path.to_string_lossy(),
                            auth.id,
                            ordinal
                        ),
                    );
                }
                auth.ensure_index();
                output.push(auth);
            }
            return Ok(Some(output));
        }
        Ok(None)
    }

    pub async fn validate_management_auth_file(
        &self,
        name: &str,
        bytes: &[u8],
        v8: bool,
    ) -> Result<()> {
        let value: Value = serde_json::from_slice(bytes)?;
        if !value.is_object() {
            return Err(RuntimeError::Invalid(
                "invalid auth file: credential must be an object".into(),
            ));
        }
        let state = self.publication.lock().await;
        if v8 {
            let provider = value["type"].as_str().unwrap_or("");
            let config = self
                .config
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            let path = self
                .credentials
                .as_ref()
                .ok_or_else(|| RuntimeError::Invalid("auth manager unavailable".into()))?
                .directory()
                .join(name);
            if let Some(auths) = self
                .parse_management_file(&state, &path, bytes, provider, &config.value)
                .await?
            {
                Scheduler::default()
                    .replace(auths.into_iter().map(Arc::new).collect())
                    .map_err(invalid)?;
            }
        }
        Ok(())
    }

    pub(super) async fn synthesize_plugin_auth_files(
        &self,
        state: &Publication,
        credentials: &mut Vec<CredentialSnapshot>,
        config: &Value,
    ) -> Result<()> {
        if self.home.is_some() || self.current_home().is_some() {
            return Ok(());
        }
        let Some(files) = &self.credentials else {
            return Ok(());
        };
        let mut paths = std::fs::read_dir(files.directory())?
            .filter_map(|entry| entry.ok())
            .filter(|entry| {
                entry
                    .path()
                    .extension()
                    .is_some_and(|extension| extension.eq_ignore_ascii_case("json"))
            })
            .map(|entry| entry.path())
            .collect::<Vec<_>>();
        paths.sort();
        for path in paths {
            let Ok(bytes) = std::fs::read(&path) else {
                continue;
            };
            let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
                continue;
            };
            let provider = value["type"].as_str().unwrap_or("");
            if let Ok(Some(auths)) = self
                .parse_management_file(state, &path, &bytes, provider, config)
                .await
            {
                credentials.retain(|auth| {
                    auth.attributes
                        .get("path")
                        .is_none_or(|source| Path::new(source) != path)
                });
                credentials.extend(auths);
            }
        }
        Ok(())
    }
}

fn host_auth_path(path: &Path) -> Result<PathBuf> {
    let mut normalized = PathBuf::new();
    for component in std::path::absolute(path)?.components() {
        match component {
            std::path::Component::ParentDir => {
                normalized.pop();
            }
            component => normalized.push(component.as_os_str()),
        }
    }
    Ok(normalized)
}

fn host_auth_matches_path(auth: &CredentialSnapshot, path: &Path) -> bool {
    ["path", "source", "virtual_source"]
        .into_iter()
        .filter_map(|key| auth.attributes.get(key))
        .filter(|source| !source.trim().is_empty())
        .any(|source| {
            host_auth_path(Path::new(source.trim())).is_ok_and(|source| {
                if cfg!(windows) {
                    source.as_os_str().eq_ignore_ascii_case(path.as_os_str())
                } else {
                    source == path
                }
            })
        })
        || (auth
            .attributes
            .get("path")
            .is_none_or(|source| source.trim().is_empty())
            && path.file_name().is_some_and(|name| {
                name.to_string_lossy()
                    .eq_ignore_ascii_case(auth.file_name.trim())
            }))
}

fn management_plugin_auth_has_data(data: &AuthData) -> bool {
    [
        &data.provider,
        &data.id,
        &data.file_name,
        &data.label,
        &data.prefix,
        &data.proxy_url,
    ]
    .into_iter()
    .any(|value| !value.trim().is_empty())
        || data.disabled
        || !data.storage_json.iter().all(u8::is_ascii_whitespace)
        || data
            .metadata
            .as_ref()
            .is_some_and(|metadata| !metadata.is_empty())
        || data
            .attributes
            .as_ref()
            .is_some_and(|attributes| !attributes.is_empty())
        || data
            .next_refresh_after
            .as_deref()
            .is_some_and(|time| time != "0001-01-01T00:00:00Z")
}

pub(crate) fn decode_management_plugin_auth(
    record: &Value,
    provider: &str,
) -> Result<CredentialSnapshot> {
    decode_plugin_auth_data(serde_json::from_value(record.clone())?, provider)
}

fn decode_plugin_auth_data(data: AuthData, provider: &str) -> Result<CredentialSnapshot> {
    let mut metadata = if data.storage_json.iter().all(u8::is_ascii_whitespace) {
        BTreeMap::new()
    } else {
        serde_json::from_slice::<Option<BTreeMap<String, Value>>>(&data.storage_json)?
            .unwrap_or_default()
    };
    let portal = ["oauth_provider", "portal"]
        .into_iter()
        .find_map(|key| {
            [
                data.attributes
                    .as_ref()
                    .and_then(|attributes| attributes.get(key))
                    .map(String::as_str),
                data.metadata
                    .as_ref()
                    .and_then(|metadata| metadata.get(key))
                    .and_then(Value::as_str),
            ]
            .into_iter()
            .flatten()
            .map(str::trim)
            .find(|value| !value.is_empty())
        })
        .or_else(|| {
            ["oauth_provider", "portal"].into_iter().find_map(|key| {
                metadata
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
            })
        })
        .map(str::to_lowercase);
    if let Some(extra) = data.metadata {
        metadata.extend(extra);
    }
    let provider = if data.provider.trim().is_empty() {
        provider
    } else {
        &data.provider
    }
    .trim()
    .to_lowercase();
    if provider.is_empty() {
        return Err(invalid("auth provider returned auth without provider"));
    }
    metadata.insert("type".into(), json!(provider));
    let mut auth = CredentialSnapshot {
        id: Arc::from(data.id.trim()),
        provider: Arc::from(provider.as_str()),
        file_name: Arc::from(data.file_name.trim()),
        label: Arc::from(data.label.trim()),
        prefix: Arc::from(data.prefix.trim()),
        proxy_url: Arc::from(data.proxy_url.trim()),
        disabled: data.disabled,
        attributes: data.attributes.unwrap_or_default(),
        metadata,
        ..Default::default()
    };
    if let Some(portal) = portal {
        auth.metadata.insert("oauth_provider".into(), json!(portal));
        auth.attributes.insert("oauth_provider".into(), portal);
    }
    if let Some(time) = data.next_refresh_after.as_deref() {
        let time = chrono::DateTime::parse_from_rfc3339(time).map_err(invalid)?;
        if (time.timestamp(), time.timestamp_subsec_nanos()) != (-62_135_596_800, 0) {
            auth.attributes
                .insert("next_refresh_after".into(), time.to_rfc3339());
        }
    }
    auth.status = Arc::from(if auth.disabled { "disabled" } else { "active" });
    Ok(auth)
}
