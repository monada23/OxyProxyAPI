use super::*;

pub struct ManagementPlugin {
    pub adapter: Arc<PluginAdapter>,
    pub priority: i64,
}

impl Application {
    pub async fn management_plugins(&self) -> Vec<ManagementPlugin> {
        self.publication
            .lock()
            .await
            .loaded
            .iter()
            .map(|plugin| ManagementPlugin {
                adapter: plugin.adapter.clone(),
                priority: plugin.config["priority"].as_i64().unwrap_or(0),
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

    pub async fn management_save_plugin_config(
        &self,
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
        self.management_close_retired_plugin(id).await;
        Ok(())
    }

    pub async fn management_close_retired_plugin(&self, id: &str) {
        let plugins: Vec<_> = self
            .publication
            .lock()
            .await
            .retired
            .iter()
            .filter(|plugin| plugin.adapter.native.id() == id)
            .map(|plugin| plugin.adapter.clone())
            .collect();
        for plugin in plugins {
            if !plugin.native.is_closed() {
                let _ = plugin
                    .invoke(self.stop.child_token(), "plugin.quiesce", json!({}))
                    .await;
                let _ = plugin
                    .invoke(self.stop.child_token(), "plugin.shutdown", json!({}))
                    .await;
                plugin.native.shutdown();
            }
        }
    }

    pub fn management_plugin_host(&self) -> Value {
        self.plugin_host_summary(&self.config.read().unwrap_or_else(|e| e.into_inner()).value)
    }
}
