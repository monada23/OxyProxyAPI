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
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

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
            } => {
                let store = LocalStore::open(auth_dir, config_path)?;
                Self::Local(store)
            }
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
                let writer = store.clone();
                let seed = seed.map(<[u8]>::to_vec);
                tokio::task::spawn_blocking(move || {
                    writer.bootstrap_optional(seed.as_deref(), optional)
                })
                .await??;
                Self::Git(store)
            }
        };
        Ok(Some(authority))
    }
    pub fn auth_dir(&self) -> PathBuf {
        match self {
            Self::Local(store) => store.auth_dir(),
            Self::Postgres(store) => store.mirror.auth_dir.clone(),
            Self::S3(store) => store.mirror.auth_dir.clone(),
            Self::Git(store) => store.mirror.auth_dir.clone(),
        }
    }
    pub(crate) fn auth_directory(&self) -> Arc<std::sync::RwLock<PathBuf>> {
        match self {
            Self::Local(store) => store.auth_dir.clone(),
            _ => Arc::new(std::sync::RwLock::new(self.auth_dir())),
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
        if matches!(self, Self::Local(_)) {
            return crate::config::ConfigManager::prepare_startup(self.config_path(), optional)
                .map_err(|error| RuntimeError::Invalid(error.to_string()));
        }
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
                let root = self.auth_dir();
                tokio::task::spawn_blocking(move || super::cooldown::load(&root)).await?
            }
        }
    }
    pub async fn save_cooldown_state(&self, records: &[Value]) -> Result<()> {
        match self {
            Self::Postgres(store) => store.save_cooldown_state(records).await,
            _ => {
                let root = self.auth_dir();
                let records = records.to_vec();
                tokio::task::spawn_blocking(move || super::cooldown::save(&root, &records)).await?
            }
        }
    }
    pub fn refresh_journal(&self) -> Result<RefreshJournal> {
        match self {
            Self::Local(store) => RefreshJournal::open(store.auth_dir().join(".codex-refresh")),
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
    pub async fn replace_management_config(&self, expected: &[u8], bytes: &[u8]) -> Result<()> {
        match self {
            Self::Git(store) => {
                let store = store.clone();
                let expected = expected.to_vec();
                let bytes = bytes.to_vec();
                tokio::task::spawn_blocking(move || {
                    store.replace_management_config(&expected, &bytes)
                })
                .await?
            }
            _ => self.save_config(bytes).await,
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
        match self {
            Self::Local(store) => {
                let value: Value = serde_json::from_slice(bytes)?;
                if !value.is_object() {
                    return Err(RuntimeError::Invalid("credential must be an object".into()));
                }
                let directory = store.auth_dir.read().unwrap_or_else(|p| p.into_inner());
                crate::runtime::atomic_write(&directory.join(name), bytes)
            }
            Self::Postgres(store) => store.save_auth_bytes(name, bytes).await,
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
    /// Publish only filesystem edits, not files installed by this authority.
    pub async fn persist_watched_files(&self) -> Result<()> {
        let mirror = match self {
            Self::Local(_) => return Ok(()),
            Self::Postgres(store) => &store.mirror,
            Self::S3(store) => &store.mirror,
            Self::Git(store) => &store.mirror,
        };
        let mut failure = None;
        if let Some(bytes) = mirror.config_snapshot()? {
            let expected = mirror.observed_config();
            if expected.as_deref() != Some(bytes.as_slice()) {
                let result = match self {
                    Self::Postgres(store) => store.persist_config_file(&bytes).await,
                    Self::S3(store) => store.persist_config_file(&bytes).await,
                    Self::Git(store) => {
                        let store = store.clone();
                        tokio::task::spawn_blocking(move || {
                            store.persist_config_file(expected.as_deref(), &bytes)
                        })
                        .await?
                    }
                    Self::Local(_) => unreachable!(),
                };
                if let Err(error) = result {
                    failure = Some(error);
                }
            }
        }
        let observed = mirror.observed_auths();
        let current = mirror.auth_snapshot()?;
        for name in observed
            .keys()
            .chain(current.keys())
            .collect::<std::collections::BTreeSet<_>>()
        {
            let expected = observed.get(name).map(Vec::as_slice);
            let bytes = current.get(name).map(Vec::as_slice);
            if expected == bytes {
                continue;
            }
            // Match credential scanning: a partial or malformed edit is not publishable.
            if let Some(bytes) = bytes {
                if !serde_json::from_slice::<Value>(bytes).is_ok_and(|value| value.is_object()) {
                    continue;
                }
            }
            let result = match self {
                Self::Postgres(store) => store.persist_auth_file(name, expected, bytes).await,
                Self::S3(store) => store.persist_auth_file(name, expected, bytes).await,
                Self::Git(store) => {
                    let store = store.clone();
                    let name = name.clone();
                    let expected = expected.map(<[u8]>::to_vec);
                    let bytes = bytes.map(<[u8]>::to_vec);
                    tokio::task::spawn_blocking(move || {
                        store.persist_auth_file(&name, expected.as_deref(), bytes.as_deref())
                    })
                    .await?
                }
                Self::Local(_) => unreachable!(),
            };
            if let Err(error) = result {
                failure = Some(error);
            }
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}
