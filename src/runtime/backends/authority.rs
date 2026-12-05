use super::{
    BackendConfig, LocalStore,
    git::{GitConfig, GitStore},
    postgres::PostgresStore,
    s3::{S3Config, S3Store},
};
use crate::{
    runtime::{Result, RuntimeError, credentials::RefreshJournal},
    transport::{TlsConfig, Transport},
};
use serde_json::Value;
use std::{path::Path, sync::Arc};

pub enum Authority {
    Local(LocalStore),
    Postgres(Arc<PostgresStore>),
    S3(Arc<S3Store>),
    Git(Arc<GitStore>),
}
impl Authority {
    /// Home owns its configuration and credentials; it must not open a local store.
    pub async fn open(
        config: BackendConfig,
        transport: Arc<Transport>,
        tls: TlsConfig,
        seed: Option<&[u8]>,
    ) -> Result<Option<Self>> {
        Self::open_optional(config, transport, tls, seed, false).await
    }
    pub async fn open_optional(
        config: BackendConfig,
        transport: Arc<Transport>,
        tls: TlsConfig,
        seed: Option<&[u8]>,
        optional: bool,
    ) -> Result<Option<Self>> {
        let authority = match config {
            BackendConfig::Home => return Ok(None),
            BackendConfig::Local {
                auth_dir,
                config_path,
            } => Self::Local(LocalStore::open(auth_dir, config_path)?),
            BackendConfig::Postgres {
                dsn,
                schema,
                local_path,
            } => {
                let store =
                    PostgresStore::connect(&dsn, schema, local_path, tls, transport).await?;
                store.bootstrap_optional(seed, optional).await?;
                Self::Postgres(store)
            }
            BackendConfig::S3 {
                endpoint,
                bucket,
                access_key,
                secret_key,
                region,
                prefix,
                local_path,
                path_style,
            } => {
                let store = Arc::new(S3Store::new(
                    S3Config {
                        endpoint,
                        bucket,
                        access_key,
                        secret_key,
                        region,
                        prefix,
                        local_path,
                        path_style,
                    },
                    transport,
                )?);
                store.bootstrap_optional(seed, optional).await?;
                Self::S3(store)
            }
            BackendConfig::Git {
                url,
                username,
                token,
                branch,
                local_path,
            } => {
                let store = tokio::task::spawn_blocking(move || {
                    GitStore::open(GitConfig {
                        url,
                        username,
                        token,
                        branch,
                        local_path,
                    })
                })
                .await??;
                let input = match std::fs::read(&store.mirror.config_path) {
                    Ok(bytes) => bytes,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        seed.unwrap_or_default().to_vec()
                    }
                    Err(error) if optional && error.kind() == std::io::ErrorKind::IsADirectory => {
                        Vec::new()
                    }
                    Err(error) => return Err(error.into()),
                };
                let prepared = crate::config::Config::prepare_upload_optional(&input, optional)
                    .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
                if let Some(prepared) = prepared {
                    if prepared != input || !store.mirror.config_path.is_file() {
                        let writer = store.clone();
                        tokio::task::spawn_blocking(move || writer.save_config(&prepared))
                            .await??;
                    }
                }
                Self::Git(store)
            }
        };
        Ok(Some(authority))
    }
    pub fn auth_dir(&self) -> &Path {
        match self {
            Self::Local(store) => &store.auth_dir,
            Self::Postgres(store) => &store.mirror.auth_dir,
            Self::S3(store) => &store.mirror.auth_dir,
            Self::Git(store) => &store.mirror.auth_dir,
        }
    }
    pub fn config_path(&self) -> &Path {
        match self {
            Self::Local(store) => &store.config_path,
            Self::Postgres(store) => &store.mirror.config_path,
            Self::S3(store) => &store.mirror.config_path,
            Self::Git(store) => &store.mirror.config_path,
        }
    }
    /// None is cloud standby: no valid snapshot exists and no listener may start.
    pub fn load_config(&self, optional: bool) -> Result<Option<crate::config::Config>> {
        let bytes = match std::fs::read(self.config_path()) {
            Ok(bytes) => bytes,
            Err(error)
                if optional
                    && matches!(
                        error.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::IsADirectory
                    ) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        if crate::config::Config::prepare_upload_optional(&bytes, optional)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?
            .is_none()
        {
            return Ok(None);
        }
        crate::config::Config::parse_yaml(&bytes)
            .map(Some)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))
    }
    pub async fn load_cooldown_state(&self) -> Result<Vec<Value>> {
        match self {
            Self::Postgres(store) => store.load_cooldown_state().await,
            _ => {
                let root = self.auth_dir().to_path_buf();
                tokio::task::spawn_blocking(move || super::cooldown::load(&root)).await?
            }
        }
    }
    pub async fn save_cooldown_state(&self, records: &[Value]) -> Result<()> {
        match self {
            Self::Postgres(store) => store.save_cooldown_state(records).await,
            _ => {
                let root = self.auth_dir().to_path_buf();
                let records = records.to_vec();
                tokio::task::spawn_blocking(move || super::cooldown::save(&root, &records)).await?
            }
        }
    }
    pub fn refresh_journal(&self) -> Result<RefreshJournal> {
        match self {
            Self::Local(store) => RefreshJournal::open(store.auth_dir.join(".codex-refresh")),
            Self::Postgres(store) => Ok(RefreshJournal::from_postgres(store.clone())),
            Self::S3(store) => Ok(RefreshJournal::from_s3(store.clone())),
            Self::Git(store) => Ok(RefreshJournal::from_git(store.clone())),
        }
    }
    pub async fn save_config(&self, bytes: &[u8]) -> Result<()> {
        match self {
            Self::Local(store) => store.save_config(bytes),
            Self::Postgres(store) => store.save_config(bytes).await,
            Self::S3(store) => store.save_config(bytes).await,
            Self::Git(store) => {
                let store = store.clone();
                let bytes = bytes.to_vec();
                tokio::task::spawn_blocking(move || store.save_config(&bytes)).await?
            }
        }
    }
    pub async fn save_auth(&self, name: &str, value: &Value) -> Result<()> {
        match self {
            Self::Local(store) => store.save(name, value).map(|_| ()),
            Self::Postgres(store) => store.save_auth(name, value).await,
            Self::S3(store) => store.save_auth(name, value).await,
            Self::Git(store) => {
                let store = store.clone();
                let name = name.to_owned();
                let value = value.clone();
                tokio::task::spawn_blocking(move || store.save_auth(&name, &value)).await?
            }
        }
    }
    pub async fn save_auth_bytes(&self, name: &str, bytes: &[u8]) -> Result<()> {
        super::validate_file_name(name)?;
        let value: Value = serde_json::from_slice(bytes)?;
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
        match self {
            Self::Local(store) => crate::runtime::atomic_write(&store.auth_dir().join(name), bytes),
            Self::Postgres(store) => store.save_auth(name, &value).await,
            Self::S3(store) => store.save_auth_bytes(name, bytes).await,
            Self::Git(store) => {
                let store = store.clone();
                let name = name.to_owned();
                let bytes = bytes.to_vec();
                tokio::task::spawn_blocking(move || store.save_auth_bytes(&name, &bytes)).await?
            }
        }
    }
    pub async fn delete_auth(&self, name: &str) -> Result<()> {
        match self {
            Self::Local(store) => store.delete(name),
            Self::Postgres(store) => store.delete_auth(name).await,
            Self::S3(store) => store.delete_auth(name).await,
            Self::Git(store) => {
                let store = store.clone();
                let name = name.to_owned();
                tokio::task::spawn_blocking(move || store.delete_auth(&name)).await?
            }
        }
    }
}
