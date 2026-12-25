use super::*;

pub struct ManagementPlugin {
    pub adapter: Arc<PluginAdapter>,
    pub priority: i64,
    pub(crate) management: Option<Arc<crate::http::legacy::plugin_http::ManagementRegistration>>,
}

impl Application {
    pub async fn management_plugins(&self) -> Vec<ManagementPlugin> {
        self.management_plugin_snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .map(|plugin| ManagementPlugin {
                adapter: plugin.adapter.clone(),
                priority: plugin.priority,
                management: plugin.management.clone(),
            })
            .collect()
    }

    pub async fn management_plugin_busy(&self, id: &str) -> bool {
        let state = self.publication.lock().await;
        state
            .loaded
            .iter()
            .chain(&state.retired)
            .any(|plugin| plugin.adapter.native.id() == id && !plugin.adapter.native.is_closed())
    }

    pub async fn management_unload_plugin(&self, id: &str) -> bool {
        let _gate = self.reload_gate.lock().await;
        if self.home.is_some() || self.current_home().is_some() {
            return false;
        }
        let config = {
            let mut state = self.publication.lock().await;
            let mut found = false;
            for plugin in state.loaded.iter().chain(&state.retired) {
                if plugin.adapter.native.id() == id {
                    found = true;
                    plugin.adapter.native.shutdown();
                }
            }
            if !found {
                return false;
            }
            if let Some(plugin) = state
                .loaded
                .iter()
                .chain(state.retired.iter().filter(|plugin| plugin.needs_recovery))
                .find(|plugin| plugin.adapter.native.id() == id)
            {
                let source = (plugin.path.clone(), plugin.library_digest);
                state.detached_plugins.insert(id.to_owned(), source);
            }
            state
                .loaded
                .retain(|plugin| plugin.adapter.native.id() != id);
            state
                .retired
                .retain(|plugin| plugin.adapter.native.id() != id);
            *self
                .management_plugin_snapshot
                .write()
                .unwrap_or_else(|e| e.into_inner()) = state.loaded.clone();
            state.source_config.clone()
        };
        // Rebuild registrations from survivors, never rediscover the file before unlink.
        if let Some(config) = config {
            if let Err(error) = self.publish_runtime(config, None, false).await {
                tracing::warn!(plugin = id, %error, "plugin detach publication failed");
                return false;
            }
        }
        true
    }

    pub async fn management_save_plugin_config(
        self: &Arc<Self>,
        id: &str,
        value: Option<&Value>,
        merge: bool,
    ) -> Result<()> {
        if self.home.is_some() || self.current_home().is_some() {
            return Err(invalid("local management disabled in Home mode"));
        }
        let manager = self
            .config_manager
            .as_ref()
            .ok_or_else(|| invalid("configuration authority unavailable"))?;
        let current = manager.snapshot().map_err(invalid)?;
        let path = vec!["plugins".into(), "configs".into(), id.into()];
        let mut bytes = current.bytes.to_vec();
        if merge {
            let object = value
                .and_then(Value::as_object)
                .ok_or_else(|| invalid("plugin config must be a mapping"))?;
            if !current.config.value["plugins"]["configs"][id].is_object() {
                bytes = Config::edit_management(&bytes, &path, Some(&json!({})), false)
                    .map_err(invalid)?;
            }
            let mut keys: Vec<_> = object.keys().collect();
            keys.sort();
            for key in keys {
                let mut field = path.clone();
                field.push(key.clone());
                let value = &object[key];
                bytes = Config::edit_management(
                    &bytes,
                    &field,
                    (!value.is_null()).then_some(value),
                    false,
                )
                .map_err(invalid)?;
            }
        } else {
            bytes = Config::edit_management(&bytes, &path, value, false).map_err(invalid)?;
        }
        self.management_commit_config(Some(&current.etag), &bytes)
            .await
            .map_err(invalid)?;
        Ok(())
    }

    pub fn management_plugin_host(&self) -> Value {
        self.plugin_host_summary(&self.config.read().unwrap_or_else(|e| e.into_inner()).value)
    }
}
