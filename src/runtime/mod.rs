pub mod backends;
pub mod cli;
pub mod credentials;
pub mod discovery;
pub mod kv;
pub mod modes;
pub mod oauth;
pub mod realtime;
pub mod tui;
pub mod wsrelay;

use std::{
    fs::{File, OpenOptions},
    path::{Path, PathBuf},
    sync::Mutex,
};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error("{0}")]
    Invalid(String),
    #[error("runtime I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("credential JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("storage: {0}")]
    Storage(String),
    #[error("runtime task: {0}")]
    Task(#[from] tokio::task::JoinError),
    #[error("credential changed during refresh")]
    StaleCredential,
}

pub type Result<T> = std::result::Result<T, RuntimeError>;

pub struct InstanceLock {
    _file: File,
    pub path: PathBuf,
}
impl InstanceLock {
    pub fn acquire(database: &Path) -> Result<Self> {
        let path = database.with_extension("sqlite3.lock");
        let file = secure_options()
            .create(true)
            .read(true)
            .write(true)
            .open(&path)?;
        file.try_lock().map_err(|error| {
            RuntimeError::Storage(format!("state directory already locked: {error}"))
        })?;
        Ok(Self { _file: file, path })
    }
}

pub(crate) fn secure_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
}

pub(crate) fn private_directory(path: &Path) -> Result<()> {
    std::fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

pub(crate) fn atomic_write(path: &Path, data: &[u8]) -> Result<()> {
    use std::io::Write;
    let parent = path
        .parent()
        .ok_or_else(|| RuntimeError::Invalid("path has no parent".into()))?;
    private_directory(parent)?;
    let temporary = parent.join(format!(
        ".{}.{}.tmp",
        path.file_name().unwrap_or_default().to_string_lossy(),
        uuid::Uuid::new_v4()
    ));
    let result = (|| {
        let mut file = secure_options()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(data)?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(temporary);
    }
    result
}

pub struct RuntimeTasks {
    pub cancel: CancellationToken,
    tasks: Mutex<JoinSet<Result<()>>>,
}
impl Default for RuntimeTasks {
    fn default() -> Self {
        Self {
            cancel: CancellationToken::new(),
            tasks: Mutex::new(JoinSet::new()),
        }
    }
}
impl RuntimeTasks {
    pub fn spawn(&self, task: impl Future<Output = Result<()>> + Send + 'static) {
        self.tasks
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .spawn(task);
    }
    pub async fn shutdown(self) -> Result<()> {
        self.cancel.cancel();
        let mut tasks = self
            .tasks
            .into_inner()
            .unwrap_or_else(|poison| poison.into_inner());
        let mut failure = None;
        while let Some(result) = tasks.join_next().await {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    failure.get_or_insert(error);
                }
                Err(error) => {
                    failure.get_or_insert(error.into());
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}
