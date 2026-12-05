use super::*;

impl Credentials {
    pub async fn save_bytes_authoritative(&self, name: &str, bytes: &[u8]) -> Result<()> {
        validate_file_name(name)?;
        let value: Value = serde_json::from_slice(bytes)?;
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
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
        if let Some(authority) = &self.authority {
            authority.save_auth_bytes(name, bytes).await?;
        } else {
            atomic_write(&path, bytes)?;
        }
        self.scan()?;
        drop(lock);
        Ok(())
    }

    pub async fn remove_management_authoritative(&self, name: &str) -> Result<()> {
        validate_file_name(name)?;
        let lock = secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(self.directory.join(name).with_extension("json.lock"))?;
        let lock = tokio::task::spawn_blocking(move || {
            lock.lock()?;
            Ok::<_, std::io::Error>(lock)
        })
        .await??;
        self.remove_authoritative(name).await?;
        drop(lock);
        Ok(())
    }

    /// Rechecks the source under the refresh/file locks before a management mutation.
    pub async fn mutate_authoritative<F>(
        &self,
        original: Arc<CredentialSnapshot>,
        mutation: F,
    ) -> Result<Arc<CredentialSnapshot>>
    where
        F: FnOnce(&mut Value) -> Result<()>,
    {
        validate_file_name(&original.file_name)?;
        let gate = self
            .refresh_gates
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .entry(original.id.clone())
            .or_default()
            .clone();
        let _guard = gate.lock().await;
        let path = self.directory.join(original.file_name.as_ref());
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
        let digest = format!("{:x}", Sha256::digest(&bytes));
        if original
            .attributes
            .get("source_sha256")
            .is_some_and(|expected| expected != &digest)
        {
            return Err(RuntimeError::StaleCredential);
        }
        let mut value: Value = serde_json::from_slice(&bytes)?;
        mutation(&mut value)?;
        self.save_authoritative(&original.file_name, &value).await?;
        drop(lock);
        self.snapshot()
            .iter()
            .find(|auth| auth.file_name == original.file_name)
            .cloned()
            .ok_or(RuntimeError::StaleCredential)
    }
}
