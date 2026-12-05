use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};

impl Application {
    pub(super) fn management_plugin_sources_current(
        &self,
        state: &Publication,
        config: &Value,
    ) -> Result<bool> {
        let files = plugin_files(config)?;
        if files.len() != state.loaded.len() {
            return Ok(false);
        }
        for (id, path, item) in files {
            let digest: [u8; 32] = Sha256::digest(std::fs::read(&path)?).into();
            if !state.loaded.iter().any(|plugin| {
                plugin.adapter.is_active()
                    && plugin.adapter.native.id() == id
                    && plugin.path == path
                    && plugin.config == item
                    && plugin.library_digest == digest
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
        self.publication
            .lock()
            .await
            .loaded
            .iter()
            .rev()
            .find(|plugin| {
                plugin.adapter.is_active()
                    && plugin
                        .auth_providers
                        .iter()
                        .any(|id| id.eq_ignore_ascii_case(provider))
            })
            .map(|plugin| plugin.adapter.clone())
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
        let Some(mut models) = self.scheduler.reset_auth_quota(id) else {
            return Ok(None);
        };
        if models.is_empty() {
            if let Some((_, registered)) = self.registry.models_for_credential(id) {
                models.extend(registered.iter().map(|model| model.id.clone()));
            }
        }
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

    async fn parse_management_file(
        &self,
        state: &Publication,
        path: &Path,
        bytes: &[u8],
        provider: &str,
        config: &Value,
    ) -> Result<Option<Vec<CredentialSnapshot>>> {
        let source: Value = serde_json::from_slice(bytes)?;
        let hint = source["oauth_provider"]
            .as_str()
            .or_else(|| source["portal"].as_str())
            .unwrap_or("");
        let provider = if !hint.is_empty()
            && state.loaded.iter().any(|plugin| {
                plugin.adapter.is_active()
                    && plugin
                        .auth_providers
                        .iter()
                        .any(|id| id.eq_ignore_ascii_case(hint))
            }) {
            hint
        } else {
            provider
        };
        for plugin in state.loaded.iter().rev().filter(|plugin| {
            plugin.adapter.is_active()
                && (provider.is_empty()
                    || plugin
                        .auth_providers
                        .iter()
                        .any(|id| id.eq_ignore_ascii_case(provider)))
        }) {
            let response = plugin.adapter.invoke(self.stop.child_token(), "auth.parse", json!({"Provider":provider,"Path":path.to_string_lossy(),"FileName":path.file_name().unwrap_or_default().to_string_lossy(),"RawJSON":STANDARD.encode(bytes),"Host":self.plugin_host_summary(config)})).await.map_err(|error| { plugin.adapter.report_failure(&error); invalid(error) })?;
            if response["Handled"].as_bool() != Some(true) {
                continue;
            }
            let records = response["Auths"]
                .as_array()
                .filter(|records| !records.is_empty())
                .cloned()
                .unwrap_or_else(|| vec![response["Auth"].clone()]);
            let plural = records.len() > 1;
            let mut output = Vec::with_capacity(records.len());
            for (ordinal, record) in records.into_iter().enumerate() {
                if record.is_null() {
                    continue;
                }
                let mut auth = decode_management_plugin_auth(&record, provider)?;
                auth.attributes
                    .insert("auth_plugin_id".into(), plugin.adapter.native.id().into());
                auth.attributes.insert(
                    "auth_plugin_instance".into(),
                    plugin.adapter.native.instance_id().to_string(),
                );
                if !provider.is_empty() && (auth.provider.as_ref() != provider || !hint.is_empty())
                {
                    auth.attributes
                        .entry("oauth_provider".into())
                        .or_insert_with(|| provider.into());
                    auth.metadata
                        .entry("oauth_provider".into())
                        .or_insert_with(|| json!(provider));
                }
                if source["disabled"].as_bool() == Some(true) {
                    auth.disabled = true;
                    auth.status = Arc::from("disabled");
                    auth.metadata.insert("disabled".into(), json!(true));
                }
                for key in ["priority", "weight", "excluded_models", "model_aliases"] {
                    if let Some(value) = source.get(key) {
                        auth.metadata.insert(key.into(), value.clone());
                    }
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
                    auth.proxy_url = Arc::from(source["proxy_url"].as_str().unwrap_or(""));
                }
                if auth.prefix.is_empty() {
                    auth.prefix =
                        Arc::from(source["prefix"].as_str().unwrap_or("").trim_matches('/'));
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
            let provider = value["type"].as_str().unwrap_or("unknown");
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
            if let Some(auths) = self
                .parse_management_file(state, &path, &bytes, provider, config)
                .await?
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

pub(crate) fn decode_management_plugin_auth(
    record: &Value,
    provider: &str,
) -> Result<CredentialSnapshot> {
    let mut metadata = record["StorageJSON"]
        .as_str()
        .filter(|encoded| !encoded.is_empty())
        .map(|encoded| STANDARD.decode(encoded).map_err(invalid))
        .transpose()?
        .map(|bytes| serde_json::from_slice::<BTreeMap<String, Value>>(&bytes))
        .transpose()?
        .unwrap_or_default();
    if let Some(extra) = record["Metadata"].as_object() {
        metadata.extend(
            extra
                .iter()
                .map(|(key, value)| (key.clone(), value.clone())),
        );
    }
    let provider = record["Provider"]
        .as_str()
        .filter(|provider| !provider.is_empty())
        .unwrap_or(provider);
    if provider.trim().is_empty() {
        return Err(invalid("auth provider returned auth without provider"));
    }
    metadata.insert("type".into(), json!(provider));
    let mut auth = CredentialSnapshot {
        id: Arc::from(record["ID"].as_str().unwrap_or("")),
        provider: Arc::from(provider),
        file_name: Arc::from(record["FileName"].as_str().unwrap_or("")),
        label: Arc::from(record["Label"].as_str().unwrap_or(provider)),
        prefix: Arc::from(record["Prefix"].as_str().unwrap_or("")),
        proxy_url: Arc::from(record["ProxyURL"].as_str().unwrap_or("")),
        disabled: record["Disabled"].as_bool().unwrap_or(false),
        attributes: record
            .get("Attributes")
            .filter(|value| !value.is_null())
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()?
            .unwrap_or_default(),
        metadata,
        ..Default::default()
    };
    auth.status = Arc::from(if auth.disabled { "disabled" } else { "active" });
    Ok(auth)
}
