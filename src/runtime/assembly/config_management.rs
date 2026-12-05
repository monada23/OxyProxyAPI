use super::Application;
use crate::config::{ConfigSnapshot, ConfigWriteError};
use std::io;

impl Application {
    pub async fn management_commit_config(
        &self,
        expected_etag: Option<&str>,
        bytes: &[u8],
    ) -> Result<ConfigSnapshot, ConfigWriteError> {
        let gate = self.reload_gate.lock().await;
        let authority = self.authority.as_ref().ok_or_else(|| {
            ConfigWriteError::Io(io::Error::other("configuration authority unavailable"))
        })?;
        let manager = self.config_manager.as_ref().ok_or_else(|| {
            ConfigWriteError::Io(io::Error::other("configuration manager unavailable"))
        })?;
        manager.validate_replace(expected_etag, bytes)?;
        authority
            .save_config(bytes)
            .await
            .map_err(|error| ConfigWriteError::Io(io::Error::other(error.to_string())))?;
        let committed = manager.snapshot()?;
        drop(gate);
        self.reload()
            .await
            .map_err(|error| ConfigWriteError::Io(io::Error::other(error.to_string())))?;
        Ok(committed)
    }
}
