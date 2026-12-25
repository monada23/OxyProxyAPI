use super::Application;
use crate::config::{Config, ConfigSnapshot, ConfigWriteError};
use std::{io, sync::Arc};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::{assembly::ApplicationOptions, backends::BackendConfig};
    use std::time::Duration;

    #[tokio::test]
    async fn management_reads_keep_the_saved_values_until_runtime_publication() {
        let root = tempfile::tempdir().unwrap();
        let auth_dir = root.path().join("auth");
        let path = root.path().join("config.yaml");
        let bytes = b"port: 8317\nmax-retry-credentials: 2\n";
        std::fs::write(&path, bytes).unwrap();
        let app = Application::open(
            Config::parse_yaml(bytes).unwrap(),
            BackendConfig::Local {
                auth_dir,
                config_path: path,
            },
            ApplicationOptions {
                local_model: true,
                watch_interval: Duration::from_secs(3600),
                log_directory: Some(root.path().join("logs")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let current = app.config_manager.as_ref().unwrap().snapshot().unwrap();
        let updated = Config::edit_management(
            &current.bytes,
            &["max-retry-credentials".into()],
            Some(&serde_json::json!(-2)),
            false,
        )
        .unwrap();
        let reload = app.reload_gate.lock().await;
        let committed = app
            .commit_management_update(
                Some(&current.etag),
                &updated,
                Some((
                    &current.config,
                    "/max-retry-credentials",
                    serde_json::json!(-2),
                )),
            )
            .await
            .unwrap();
        assert_eq!(
            app.management_config_for(&committed.etag)
                .get("max-retry-credentials"),
            Some(&serde_json::json!(-2))
        );
        drop(reload);
        app.tasks.join().await.unwrap();
        assert_eq!(
            app.management_config_for(&committed.etag)
                .get("max-retry-credentials"),
            Some(&serde_json::json!(0))
        );
        let reload = app.reload_gate.lock().await;
        let replacement = Config::edit_v8_management(
            &updated,
            &["observability".into(), "logs".into(), "debug".into()],
            Some(&serde_json::json!(true)),
            false,
        )
        .unwrap();
        let replaced = app
            .management_commit_config(Some(&committed.etag), &replacement)
            .await
            .unwrap();
        let view = app.management_config_for(&replaced.etag);
        assert_eq!(
            view.get("max-retry-credentials"),
            Some(&serde_json::json!(0))
        );
        assert_eq!(view.get("debug"), Some(&serde_json::json!(true)));
        drop(reload);
        app.tasks.join().await.unwrap();
        app.shutdown().await.unwrap();
    }
}

impl Application {
    pub async fn management_commit_config(
        self: &Arc<Self>,
        expected_etag: Option<&str>,
        bytes: &[u8],
    ) -> Result<ConfigSnapshot, ConfigWriteError> {
        self.commit_management_update(expected_etag, bytes, None)
            .await
    }

    pub(crate) async fn commit_management_update(
        self: &Arc<Self>,
        expected_etag: Option<&str>,
        bytes: &[u8],
        setting: Option<(&Config, &str, serde_json::Value)>,
    ) -> Result<ConfigSnapshot, ConfigWriteError> {
        let gate = self.management_config_gate.lock().await;
        let authority = self.authority.as_ref().ok_or_else(|| {
            ConfigWriteError::Io(io::Error::other("configuration authority unavailable"))
        })?;
        let manager = self.config_manager.as_ref().ok_or_else(|| {
            ConfigWriteError::Io(io::Error::other("configuration manager unavailable"))
        })?;
        let committed = if matches!(
            authority.as_ref(),
            crate::runtime::backends::Authority::Local(_)
        ) {
            manager.replace(expected_etag, bytes)?
        } else {
            let current = manager.validate_replace(expected_etag, bytes)?;
            authority
                .replace_management_config(&current.bytes, bytes)
                .await
                .map_err(|error| ConfigWriteError::Io(io::Error::other(error.to_string())))?;
            manager.snapshot()?
        };
        *self
            .management_config
            .write()
            .unwrap_or_else(|error| error.into_inner()) = Some(Arc::new(match setting {
            Some((previous, path, value)) => {
                previous.with_saved_setting(path, value, &committed.config)
            }
            None => committed.config.clone(),
        }));
        let app = self.clone();
        let etag = committed.etag.clone();
        self.tasks.spawn(async move {
            let _gate = tokio::select! {
                biased;
                _ = app.plugin_apply_stop.cancelled() => return Ok(()),
                gate = app.reload_gate.lock() => gate,
            };
            if app.plugin_apply_stop.is_cancelled() {
                return Ok(());
            }
            // A later successful save supersedes this independent reload snapshot.
            let manager = app.config_manager.as_ref().expect("management authority");
            let snapshot = match manager.file_snapshot() {
                Ok(snapshot) if snapshot.etag == etag => snapshot,
                Ok(_) => return Ok(()),
                Err(error) => {
                    tracing::warn!(%error, "saved management configuration could not be read");
                    return Ok(());
                }
            };
            let config = Config::parse_yaml(&snapshot.bytes).map_err(super::invalid)?;
            let accepted = app
                .config
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            if let Err(error) = app.publish(Arc::new(config)).await {
                let state = app.publication.lock().await;
                let accepted = Arc::new(accepted.value.clone());
                for plugin in state.loaded.iter().chain(&state.retired) {
                    plugin.services.config.publish(accepted.clone());
                }
                tracing::warn!(%error, "saved management configuration could not be adopted");
            }
            Ok(())
        });
        drop(gate);
        Ok(committed)
    }
}
