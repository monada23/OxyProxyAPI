mod authority;
mod cooldown;
pub use authority::Authority;

pub mod git;
pub mod postgres;
pub mod s3;

use super::credentials::validate_file_name;
use super::{Result, RuntimeError, atomic_write, private_directory};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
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
        Self::from_values(home, auth_dir, config_path, |name| std::env::var(name).ok())
    }

    pub fn from_values(
        home: bool,
        auth_dir: PathBuf,
        config_path: PathBuf,
        value: impl Fn(&str) -> Option<String>,
    ) -> Self {
        let lookup = |name: &str| {
            value(name)
                .filter(|value| !value.trim().is_empty())
                .or_else(|| value(&name.to_ascii_lowercase()))
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        if home {
            return Self::Home;
        }
        let writable = lookup("WRITABLE_PATH")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        if let Some(dsn) = lookup("PGSTORE_DSN") {
            return Self::Postgres {
                dsn,
                schema: lookup("PGSTORE_SCHEMA").unwrap_or_default(),
                local_path: lookup("PGSTORE_LOCAL_PATH")
                    .map(PathBuf::from)
                    .unwrap_or_else(|| writable.clone())
                    .join("pgstore"),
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
                    .unwrap_or_else(|| writable.clone())
                    .join("objectstore"),
                path_style: lookup("OBJECTSTORE_PATH_STYLE")
                    .is_none_or(|value| value.eq_ignore_ascii_case("true")),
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
                    .unwrap_or(writable)
                    .join("gitstore"),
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
    auth_seen: Mutex<BTreeMap<String, Vec<u8>>>,
    pub(super) auth_gate: tokio::sync::Mutex<()>,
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
            auth_seen: Mutex::new(BTreeMap::new()),
            auth_gate: tokio::sync::Mutex::new(()),
        })
    }
    pub fn config_snapshot(&self) -> Result<Option<Vec<u8>>> {
        match std::fs::read(&self.config_path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
    pub fn install_config_if_unchanged(&self, bytes: &[u8], expected: Option<&[u8]>) -> Result<()> {
        self.install_snapshot_if_unchanged(bytes, expected, false)
    }
    pub(super) fn install_snapshot_if_unchanged(
        &self,
        bytes: &[u8],
        expected: Option<&[u8]>,
        optional: bool,
    ) -> Result<()> {
        crate::config::Config::prepare_upload_optional(bytes, optional)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        let mut name = self
            .config_path
            .file_name()
            .unwrap_or_default()
            .to_os_string();
        name.push(".oxyproxy.lock");
        let lock = super::secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(self.config_path.with_file_name(name))?;
        lock.lock()?;
        let current = self.config_snapshot()?;
        if current.as_deref() != expected && current.as_deref() != Some(bytes) {
            return Err(RuntimeError::Storage(
                "local configuration changed during synchronization".into(),
            ));
        }
        self.install_snapshot(bytes)
    }
    pub fn install_config(&self, bytes: &[u8]) -> Result<()> {
        crate::config::Config::parse_yaml(bytes)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        self.install_snapshot(bytes)
    }
    fn install_snapshot(&self, bytes: &[u8]) -> Result<()> {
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
        let auths = auths
            .into_iter()
            .map(|(name, value)| {
                if !value.is_object() {
                    return Err(RuntimeError::Invalid(
                        "remote credential is not an object".into(),
                    ));
                }
                Ok((name, serde_json::to_vec(&value)?))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        self.install_auth_bytes(auths)
    }
    pub fn install_auth_bytes(&self, auths: BTreeMap<String, Vec<u8>>) -> Result<()> {
        for name in auths.keys() {
            validate_file_name(name)?;
        }
        for (name, bytes) in &auths {
            atomic_write(&self.auth_dir.join(name), bytes)?;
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
        *self
            .auth_seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = auths;
        Ok(())
    }
    pub fn auth_snapshot(&self) -> Result<BTreeMap<String, Vec<u8>>> {
        let mut auths = BTreeMap::new();
        for entry in std::fs::read_dir(&self.auth_dir)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().into_owned();
            if entry.file_type()?.is_file() && name.to_ascii_lowercase().ends_with(".json") {
                validate_file_name(&name)?;
                match std::fs::read(entry.path()) {
                    Ok(bytes) => {
                        auths.insert(name, bytes);
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Ok(auths)
    }
    pub fn observed_auths(&self) -> BTreeMap<String, Vec<u8>> {
        self.auth_seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }
    pub(super) fn replace_observed_auths(&self, auths: BTreeMap<String, Vec<u8>>) {
        *self
            .auth_seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = auths;
    }
    pub(super) fn auth_is_observed(&self, name: &str, expected: Option<&[u8]>) -> bool {
        self.auth_seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(name)
            .map(Vec::as_slice)
            == expected
    }
    pub fn record_auth(&self, name: &str, bytes: &[u8]) {
        self.auth_seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(name.into(), bytes.to_vec());
    }
    pub fn forget_auth(&self, name: &str) {
        self.auth_seen
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(name);
    }
    pub(super) fn auth_file_snapshot(&self, name: &str) -> Result<Option<Vec<u8>>> {
        match std::fs::read(self.auth_path(name)?) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
    pub(super) fn install_auth_if_unchanged(
        &self,
        name: &str,
        bytes: Option<&[u8]>,
        expected: Option<&[u8]>,
    ) -> Result<()> {
        let current = self.auth_file_snapshot(name)?;
        if current.as_deref() != expected && current.as_deref() != bytes {
            return Err(RuntimeError::Storage(
                "local credential changed during synchronization".into(),
            ));
        }
        let path = self.auth_path(name)?;
        match bytes {
            Some(bytes) => atomic_write(&path, bytes),
            None => match std::fs::remove_file(path) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error.into()),
            },
        }
    }
    pub fn auth_path(&self, name: &str) -> Result<PathBuf> {
        validate_file_name(name)?;
        Ok(self.auth_dir.join(name))
    }
}

pub struct LocalStore {
    pub(crate) auth_dir: Arc<RwLock<PathBuf>>,
    pub config_path: PathBuf,
}
impl LocalStore {
    pub fn open(auth_dir: PathBuf, config_path: PathBuf) -> Result<Self> {
        private_directory(&auth_dir)?;
        let store = Self {
            auth_dir: Arc::new(RwLock::new(auth_dir)),
            config_path,
        };
        Ok(store)
    }
    pub fn save(&self, name: &str, value: &Value) -> Result<PathBuf> {
        validate_file_name(name)?;
        let directory = self.auth_dir.read().unwrap_or_else(|p| p.into_inner());
        let path = directory.join(name);
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
        atomic_write(&path, &serde_json::to_vec(value)?)?;
        Ok(path)
    }
    pub fn delete(&self, name: &str) -> Result<()> {
        validate_file_name(name)?;
        let directory = self.auth_dir.read().unwrap_or_else(|p| p.into_inner());
        std::fs::remove_file(directory.join(name))?;
        Ok(())
    }
    pub fn save_config(&self, bytes: &[u8]) -> Result<()> {
        crate::config::Config::parse_yaml(bytes)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        atomic_write(&self.config_path, bytes)
    }
    pub fn auth_dir(&self) -> PathBuf {
        self.auth_dir.read().unwrap_or_else(|p| p.into_inner()).clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mirror_synchronization_preserves_intervening_user_edits() {
        let root = tempfile::tempdir().unwrap();
        let mirror = Mirror::open(root.path().into()).unwrap();
        mirror.install_config(b"port: 8317\n").unwrap();
        let before = mirror.config_snapshot().unwrap();
        std::fs::write(&mirror.config_path, b"port: 8319\n").unwrap();
        assert!(
            mirror
                .install_config_if_unchanged(b"port: 8318\n", before.as_deref())
                .is_err()
        );
        assert_eq!(std::fs::read(&mirror.config_path).unwrap(), b"port: 8319\n");
        mirror
            .install_config_if_unchanged(b"port: 8319\n", before.as_deref())
            .unwrap();
        assert_eq!(mirror.observed_config().unwrap(), b"port: 8319\n");
    }
    #[tokio::test]
    async fn home_does_not_create_a_local_authority() {
        let transport =
            std::sync::Arc::new(crate::transport::Transport::new(Default::default()).unwrap());
        assert!(
            Authority::open(BackendConfig::Home, transport, Default::default(), None)
                .await
                .unwrap()
                .is_none()
        );
    }
}
