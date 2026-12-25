use super::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Deserialize, Serialize)]
struct PersistedCatalog {
    credential_id: Arc<str>,
    owner: (u64, u64, u64),
    route: String,
    snapshot: catalog::CatalogSnapshot,
}
impl AntigravityProvider {
    fn catalog_key(&self, credential: &CredentialSnapshot) -> String {
        format!(
            "antigravity:account-catalog:v1:{:x}",
            Sha256::digest(
                format!(
                    "{}\0{}\0{}\0{}\0{}",
                    credential.id,
                    credential.registration_epoch,
                    credential.generation,
                    credential.credential_version,
                    self.catalog_route(credential)
                )
                .as_bytes()
            )
        )
    }
    pub(super) async fn persist_catalog(
        &self,
        credential: &CredentialSnapshot,
        snapshot: &catalog::CatalogSnapshot,
    ) -> Result<(), ExecutionError> {
        let Some(store) = &self.local_kv else {
            return Ok(());
        };
        let store = store.local().map_err(storage)?.expect("local catalog KV");
        let key = self.catalog_key(credential);
        let bytes = serde_json::to_vec(&PersistedCatalog {
            credential_id: credential.id.clone(),
            owner: (
                credential.registration_epoch,
                credential.generation,
                credential.credential_version,
            ),
            route: self.catalog_route(credential),
            snapshot: snapshot.clone(),
        })
        .map_err(storage)?;
        tokio::task::spawn_blocking(move || {
            store.set(
                &key,
                &bytes,
                crate::runtime::kv::SetOptions {
                    ex: Duration::from_secs(3 * 3600),
                    ..Default::default()
                },
            )
        })
        .await
        .map_err(storage)?
        .map_err(storage)?;
        Ok(())
    }
    pub(super) async fn load_catalog(
        &self,
        credential: &CredentialSnapshot,
    ) -> Result<Option<Arc<catalog::CatalogSnapshot>>, ExecutionError> {
        let Some(store) = &self.local_kv else {
            return Ok(None);
        };
        let store = store.local().map_err(storage)?.expect("local catalog KV");
        let key = self.catalog_key(credential);
        let raw = tokio::task::spawn_blocking(move || store.get(&key))
            .await
            .map_err(storage)?
            .map_err(storage)?;
        let Some(raw) = raw else { return Ok(None) };
        let cached: PersistedCatalog = serde_json::from_slice(&raw).map_err(storage)?;
        let owner = (
            credential.registration_epoch,
            credential.generation,
            credential.credential_version,
        );
        let current = self
            .model_catalogs
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .owners
            .get(&credential.id)
            .copied();
        Ok((current == Some(owner)
            && cached.owner == owner
            && cached.credential_id == credential.id
            && cached.route == self.catalog_route(credential))
        .then(|| Arc::new(cached.snapshot)))
    }
    pub async fn available_catalog(
        &self,
        credential: &CredentialSnapshot,
        cancel: &CancellationToken,
    ) -> Result<Option<Arc<catalog::CatalogSnapshot>>, ExecutionError> {
        Ok(self
            .select_model(credential, "", "", cancel)
            .await?
            .snapshot)
    }
}
fn storage(error: impl std::fmt::Display) -> ExecutionError {
    failure(
        StatusCode::SERVICE_UNAVAILABLE,
        format!("Antigravity catalog storage unavailable: {error}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn catalog_survives_provider_restart_but_not_owner_or_route_changes() {
        let directory =
            std::env::temp_dir().join(format!("oxy-ag-catalog-{}", uuid::Uuid::new_v4()));
        let store =
            Arc::new(crate::runtime::kv::BoltStore::open(&directory.join("kv.db")).unwrap());
        let transport =
            Arc::new(Transport::new(crate::transport::TransportConfig::default()).unwrap());
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        let provider = AntigravityProvider::new(
            transport.clone(),
            None,
            Arc::new(json!({})),
            catalogs.clone(),
            None,
        )
        .with_local_kv(store.clone());
        let mut credential = CredentialSnapshot::default();
        credential.id = "catalog-owner".into();
        credential.provider = "antigravity".into();
        credential.registration_epoch = 1;
        let credential = Arc::new(credential);
        provider.reconcile_catalog_owners(&[credential.clone()]);
        let snapshot = catalog::CatalogSnapshot::from_available_models(
            br#"{"models":{"private-model":{"model":"MODEL_PRIVATE","displayName":"Private"}}}"#,
        )
        .unwrap();
        assert!(
            provider
                .install_catalog(&credential, snapshot)
                .await
                .unwrap()
        );
        drop(provider);
        let provider =
            AntigravityProvider::new(transport, None, Arc::new(json!({})), catalogs, None)
                .with_local_kv(store.clone());
        provider.reconcile_catalog_owners(&[credential.clone()]);
        let snapshot = provider
            .available_catalog(&credential, &CancellationToken::new())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            snapshot.models.get("private-model").map(String::as_str),
            Some("MODEL_PRIVATE")
        );
        assert_eq!(
            snapshot.descriptors["private-model"]["displayName"],
            "Private"
        );
        let mut other = (*credential).clone();
        other.proxy_url = "http://changed-proxy.test".into();
        assert!(
            provider
                .available_catalog(&other, &CancellationToken::new())
                .await
                .unwrap()
                .is_none()
        );
        other = (*credential).clone();
        other.registration_epoch += 1;
        provider.reconcile_catalog_owners(&[Arc::new(other.clone())]);
        assert!(
            !provider
                .install_catalog(&credential, catalog::CatalogSnapshot::default())
                .await
                .unwrap()
        );
        assert!(
            provider
                .available_catalog(&other, &CancellationToken::new())
                .await
                .unwrap()
                .is_none()
        );
        drop(provider);
        drop(store);
        std::fs::remove_dir_all(directory).unwrap();
    }
}
