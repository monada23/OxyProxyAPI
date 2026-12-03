pub mod git;
pub mod postgres;
pub mod s3;

use super::credentials::validate_file_name;
use super::{Result, RuntimeError, atomic_write, private_directory};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Mutex,
};

#[derive(Clone, Debug)]
pub enum BackendConfig {
    Home,
    Postgres {
        dsn: String,
        schema: String,
        local_path: PathBuf,
    },
    S3 {
        endpoint: String,
        bucket: String,
        access_key: String,
        secret_key: String,
        region: String,
        prefix: String,
        local_path: PathBuf,
        path_style: bool,
    },
    Git {
        url: String,
        username: String,
        token: String,
        branch: String,
        local_path: PathBuf,
    },
    Local {
        auth_dir: PathBuf,
        config_path: PathBuf,
    },
}
impl BackendConfig {
    pub fn from_environment(home: bool, auth_dir: PathBuf, config_path: PathBuf) -> Self {
        let lookup = |name: &str| {
            std::env::var(name)
                .ok()
                .or_else(|| std::env::var(name.to_ascii_lowercase()).ok())
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        if home {
            return Self::Home;
        }
        if let Some(dsn) = lookup("PGSTORE_DSN") {
            return Self::Postgres {
                dsn,
                schema: lookup("PGSTORE_SCHEMA").unwrap_or_default(),
                local_path: lookup("PGSTORE_LOCAL_PATH")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from("pgstore")),
            };
        }
        if let Some(endpoint) = lookup("OBJECTSTORE_ENDPOINT") {
            return Self::S3 {
                endpoint,
                bucket: lookup("OBJECTSTORE_BUCKET").unwrap_or_default(),
                access_key: lookup("OBJECTSTORE_ACCESS_KEY").unwrap_or_default(),
                secret_key: lookup("OBJECTSTORE_SECRET_KEY").unwrap_or_default(),
                region: lookup("OBJECTSTORE_REGION").unwrap_or_default(),
                prefix: lookup("OBJECTSTORE_PREFIX").unwrap_or_default(),
                local_path: lookup("OBJECTSTORE_LOCAL_PATH")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from("objectstore")),
                path_style: lookup("OBJECTSTORE_PATH_STYLE")
                    .is_some_and(|value| value.eq_ignore_ascii_case("true")),
            };
        }
        if let Some(url) = lookup("GITSTORE_GIT_URL") {
            return Self::Git {
                url,
                username: lookup("GITSTORE_GIT_USERNAME").unwrap_or_default(),
                token: lookup("GITSTORE_GIT_TOKEN").unwrap_or_default(),
                branch: lookup("GITSTORE_GIT_BRANCH").unwrap_or_default(),
                local_path: lookup("GITSTORE_LOCAL_PATH")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| PathBuf::from("gitstore")),
            };
        }
        Self::Local {
            auth_dir,
            config_path,
        }
    }
}

pub struct Mirror {
    pub root: PathBuf,
    pub config_path: PathBuf,
    pub auth_dir: PathBuf,
    pub(super) config_seen: Mutex<Option<Vec<u8>>>,
}
impl Mirror {
    pub fn open(root: PathBuf) -> Result<Self> {
        private_directory(&root.join("config"))?;
        private_directory(&root.join("auths"))?;
        Ok(Self {
            config_path: root.join("config/config.yaml"),
            auth_dir: root.join("auths"),
            root,
            config_seen: Mutex::new(None),
        })
    }
    pub fn install_config(&self, bytes: &[u8]) -> Result<()> {
        crate::config::Config::parse_yaml(bytes)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        atomic_write(&self.config_path, bytes)?;
        *self
            .config_seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = Some(bytes.to_vec());
        Ok(())
    }
    pub fn observed_config(&self) -> Option<Vec<u8>> {
        self.config_seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }
    pub fn install_auths(&self, auths: BTreeMap<String, Value>) -> Result<()> {
        for (name, value) in &auths {
            validate_file_name(name)?;
            if !value.is_object() {
                return Err(RuntimeError::Invalid(
                    "remote credential is not an object".into(),
                ));
            }
        }
        for (name, value) in &auths {
            atomic_write(&self.auth_dir.join(name), &serde_json::to_vec(value)?)?;
        }
        for entry in std::fs::read_dir(&self.auth_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if entry.file_type()?.is_file()
                && name.to_ascii_lowercase().ends_with(".json")
                && !auths.contains_key(&name)
            {
                std::fs::remove_file(entry.path())?;
            }
        }
        Ok(())
    }
    pub fn auth_path(&self, name: &str) -> Result<PathBuf> {
        validate_file_name(name)?;
        Ok(self.auth_dir.join(name))
    }
}

pub struct LocalStore {
    pub auth_dir: PathBuf,
    pub config_path: PathBuf,
}
impl LocalStore {
    pub fn open(auth_dir: PathBuf, config_path: PathBuf) -> Result<Self> {
        private_directory(&auth_dir)?;
        Ok(Self {
            auth_dir,
            config_path,
        })
    }
    pub fn save(&self, name: &str, value: &Value) -> Result<PathBuf> {
        validate_file_name(name)?;
        let path = self.auth_dir.join(name);
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
        atomic_write(&path, &serde_json::to_vec(value)?)?;
        Ok(path)
    }
    pub fn delete(&self, name: &str) -> Result<()> {
        validate_file_name(name)?;
        std::fs::remove_file(self.auth_dir.join(name))?;
        Ok(())
    }
    pub fn save_config(&self, bytes: &[u8]) -> Result<()> {
        crate::config::Config::parse_yaml(bytes)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        atomic_write(&self.config_path, bytes)
    }
    pub fn auth_dir(&self) -> &Path {
        &self.auth_dir
    }
}
