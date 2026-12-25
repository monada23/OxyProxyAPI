use super::BoltStore;
use crate::runtime::{Result, RuntimeError};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
};

pub struct KvLifecycle {
    active: RwLock<KvState>,
}

enum KvState {
    Unconfigured,
    Ready(Option<PathBuf>, Arc<BoltStore>),
    Unavailable(String),
}

impl Default for KvLifecycle {
    fn default() -> Self {
        Self::new()
    }
}

impl KvLifecycle {
    pub fn new() -> Self {
        Self {
            active: RwLock::new(KvState::Unconfigured),
        }
    }

    pub fn publish(&self, path: Option<&Path>) -> Result<Arc<BoltStore>> {
        let path = path.map(Path::to_owned);
        let mut active = self.active.write().unwrap_or_else(|e| e.into_inner());
        if let KvState::Ready(current_path, store) = &*active
            && *current_path == path
        {
            return Ok(store.clone());
        }
        let opened = match &path {
            Some(path) => BoltStore::open(path),
            None => BoltStore::open_in_memory(),
        };
        let store = match opened {
            Ok(store) => Arc::new(store),
            Err(error) => {
                *active = KvState::Unavailable(error.to_string());
                return Err(error);
            }
        };
        *active = KvState::Ready(path, store.clone());
        Ok(store)
    }

    pub fn current(&self) -> Option<Arc<BoltStore>> {
        match &*self.active.read().unwrap_or_else(|e| e.into_inner()) {
            KvState::Ready(_, store) => Some(store.clone()),
            _ => None,
        }
    }

    pub fn publish_unavailable(&self, error: &RuntimeError) {
        *self.active.write().unwrap_or_else(|e| e.into_inner()) =
            KvState::Unavailable(error.to_string());
    }

    pub fn current_result(&self) -> Result<Arc<BoltStore>> {
        match &*self.active.read().unwrap_or_else(|e| e.into_inner()) {
            KvState::Ready(_, store) => Ok(store.clone()),
            KvState::Unavailable(error) => Err(RuntimeError::Storage(format!(
                "local KV store unavailable: {error}"
            ))),
            KvState::Unconfigured => {
                Err(RuntimeError::Storage("KV store is not configured".into()))
            }
        }
    }

    pub fn handle(self: &Arc<Self>) -> KvStoreHandle {
        KvStoreHandle(self.clone())
    }
}

#[derive(Clone)]
pub struct KvStoreHandle(Arc<KvLifecycle>);

impl KvStoreHandle {
    pub fn current(&self) -> Result<Arc<BoltStore>> {
        self.0.current_result()
    }
}

pub fn configured_path(raw: &str, auth_dir: &Path) -> PathBuf {
    let raw = raw.trim();
    if raw.is_empty() {
        auth_dir.join("kv.db")
    } else {
        PathBuf::from(raw)
    }
}

pub fn resolve_configured_path(raw: &str, auth_dir: &Path) -> Result<PathBuf> {
    let configured = configured_path(raw, auth_dir);
    let value = configured.to_string_lossy().into_owned();
    let mut path = if value.starts_with('~') {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("USERPROFILE").map(PathBuf::from))
            .ok_or_else(|| RuntimeError::Invalid("cannot resolve KV path home directory".into()))?;
        let remainder = value
            .trim_start_matches('~')
            .trim_start_matches(|c| c == '/' || c == '\\');
        if remainder.is_empty() {
            home
        } else {
            home.join(remainder.replace('\\', "/"))
        }
    } else {
        configured
    };
    if !path.is_absolute() {
        path = std::env::current_dir()?.join(path);
    }
    Ok(path.components().collect())
}
