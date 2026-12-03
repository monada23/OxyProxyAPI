use crate::runtime::{
    Result, RuntimeError, atomic_write,
    backends::{git::GitStore, postgres::PostgresStore, s3::S3Store},
    private_directory,
};
use serde_json::{Value, json};
use std::{
    collections::HashSet,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

pub enum RefreshJournal {
    File(Arc<FileJournal>),
    Postgres(Arc<PostgresStore>),
    S3(Arc<S3Store>),
    Git(Arc<GitStore>),
}
impl RefreshJournal {
    /// `directory` is the resolved auth-dir's `.codex-refresh` directory.
    pub fn open(directory: PathBuf) -> Result<Self> {
        private_directory(&directory)?;
        Ok(Self::File(Arc::new(FileJournal {
            directory,
            owned: Mutex::new(HashSet::new()),
        })))
    }
    pub fn from_postgres(store: Arc<PostgresStore>) -> Self {
        Self::Postgres(store)
    }
    pub fn from_s3(store: Arc<S3Store>) -> Self {
        Self::S3(store)
    }
    pub fn from_git(store: Arc<GitStore>) -> Self {
        Self::Git(store)
    }
    pub async fn claim(&self, key: &str) -> Result<bool> {
        match self {
            Self::File(journal) => {
                let journal = journal.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || journal.claim(&key)).await?
            }
            Self::Postgres(store) => store.refresh_claim(key).await,
            Self::S3(store) => store.refresh_claim(key).await,
            Self::Git(store) => {
                let store = store.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || store.refresh_claim(&key)).await?
            }
        }
    }
    pub async fn read(&self, key: &str) -> Result<Option<Vec<u8>>> {
        match self {
            Self::File(journal) => {
                let journal = journal.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || journal.read(&key)).await?
            }
            Self::Postgres(store) => store.refresh_read(key).await,
            Self::S3(store) => store.refresh_read(key).await,
            Self::Git(store) => {
                let store = store.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || store.refresh_read(&key)).await?
            }
        }
    }
    pub async fn mark_dispatched(&self, key: &str) -> Result<()> {
        match self {
            Self::File(journal) => {
                let journal = journal.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || {
                    journal.write(&key, b"{\"stage\":\"dispatched\"}", false)
                })
                .await?
            }
            Self::Postgres(store) => store.refresh_mark_dispatched(key).await,
            Self::S3(store) => store.refresh_mark_dispatched(key).await,
            Self::Git(store) => {
                let store = store.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || store.refresh_mark_dispatched(&key)).await?
            }
        }
    }
    pub async fn complete(&self, key: &str, receipt: &[u8]) -> Result<()> {
        let value: Value = serde_json::from_slice(receipt)?;
        if !value.is_object() {
            return Err(RuntimeError::Invalid(
                "refresh receipt must be an object".into(),
            ));
        }
        match self {
            Self::File(journal) => {
                let journal = journal.clone();
                let key = key.to_owned();
                let receipt = receipt.to_vec();
                tokio::task::spawn_blocking(move || journal.write(&key, &receipt, true)).await?
            }
            Self::Postgres(store) => store.refresh_complete(key, receipt).await,
            Self::S3(store) => store.refresh_complete(key, receipt).await,
            Self::Git(store) => {
                let store = store.clone();
                let key = key.to_owned();
                let receipt = receipt.to_vec();
                tokio::task::spawn_blocking(move || store.refresh_complete(&key, &receipt)).await?
            }
        }
    }
    pub async fn reject(&self, key: &str, code: &str) -> Result<()> {
        let normalized = code.to_ascii_lowercase();
        let code = [
            "refresh_token_reused",
            "refresh_token_expired",
            "refresh_token_invalidated",
            "token_revoked",
            "invalid_grant",
            "invalid_client",
        ]
        .into_iter()
        .find(|code| normalized.contains(code))
        .unwrap_or("401 unauthorized");
        self.complete(key, &serde_json::to_vec(&json!({"rejected":code}))?)
            .await
    }
    /// Caller guarantees the token endpoint received no request bytes; never infer this from a generic I/O error.
    pub async fn release_before_send(&self, key: &str) -> Result<()> {
        match self {
            Self::File(journal) => {
                let journal = journal.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || journal.release(&key)).await?
            }
            Self::Postgres(store) => store.refresh_release_before_send(key).await,
            Self::S3(store) => store.refresh_release_before_send(key).await,
            Self::Git(store) => {
                let store = store.clone();
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || store.refresh_release_before_send(&key)).await?
            }
        }
    }
}

pub struct FileJournal {
    directory: PathBuf,
    owned: Mutex<HashSet<String>>,
}
fn sync_directory(path: &Path) -> Result<()> {
    #[cfg(not(windows))]
    std::fs::File::open(path)?.sync_all()?;
    #[cfg(windows)]
    let _ = path;
    Ok(())
}
impl FileJournal {
    fn path(&self, key: &str) -> Result<PathBuf> {
        if key.len() != 64 || !key.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(RuntimeError::Invalid("invalid refresh journal key".into()));
        }
        Ok(self.directory.join(key))
    }
    fn claim(&self, key: &str) -> Result<bool> {
        let path = self.path(key)?;
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => return Ok(false),
            Err(error) => return Err(error.into()),
        }
        let synced = (|| {
            let canonical = path.canonicalize()?;
            let mut directory = canonical.as_path();
            loop {
                sync_directory(directory)?;
                let Some(parent) = directory.parent() else {
                    break;
                };
                directory = parent;
            }
            Ok::<_, RuntimeError>(())
        })();
        if let Err(error) = synced {
            std::fs::remove_dir(&path)?;
            sync_directory(&self.directory)?;
            return Err(error);
        }
        self.owned
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(key.into());
        Ok(true)
    }
    fn read(&self, key: &str) -> Result<Option<Vec<u8>>> {
        let path = self.path(key)?;
        match std::fs::metadata(&path) {
            Ok(metadata) if metadata.is_dir() => match std::fs::read(path.join("receipt")) {
                Ok(bytes) => Ok(Some(bytes)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                    Ok(Some(b"{\"stage\":\"pending\"}".to_vec()))
                }
                Err(error) => Err(error.into()),
            },
            // Read older Rust leaf claims without rewriting or freeing their unresolved grants.
            Ok(_) => Ok(Some(std::fs::read(path)?)),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }
    fn write(&self, key: &str, receipt: &[u8], terminal: bool) -> Result<()> {
        let mut owned = self.owned.lock().unwrap_or_else(|p| p.into_inner());
        if !owned.contains(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
        let path = self.path(key)?;
        let current = self
            .read(key)?
            .ok_or_else(|| RuntimeError::Storage("refresh claim disappeared".into()))?;
        let value: Value = serde_json::from_slice(&current)?;
        if terminal && value["stage"].as_str() != Some("dispatched") {
            return Err(RuntimeError::Storage(
                "refresh claim was not dispatched".into(),
            ));
        }
        if !terminal && value["stage"].as_str() != Some("pending") {
            return Err(RuntimeError::Storage(
                "refresh claim already dispatched or completed".into(),
            ));
        }
        atomic_write(&path.join("receipt"), receipt)?;
        if terminal {
            owned.remove(key);
        }
        Ok(())
    }
    fn release(&self, key: &str) -> Result<()> {
        let mut owned = self.owned.lock().unwrap_or_else(|p| p.into_inner());
        if !owned.contains(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
        let path = self.path(key)?;
        let value: Value = serde_json::from_slice(
            &self
                .read(key)?
                .ok_or_else(|| RuntimeError::Storage("refresh claim disappeared".into()))?,
        )?;
        if !matches!(value["stage"].as_str(), Some("pending" | "dispatched")) {
            return Err(RuntimeError::Storage(
                "refresh claim already completed".into(),
            ));
        }
        if value["stage"] == "dispatched" {
            std::fs::remove_file(path.join("receipt"))?;
            sync_directory(&path)?;
        }
        std::fs::remove_dir(path)?;
        sync_directory(&self.directory)?;
        owned.remove(key);
        Ok(())
    }
}
