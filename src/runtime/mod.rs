pub mod assembly;
pub mod backends;
pub mod cli;
pub mod command_line;
pub mod credentials;
pub mod discovery;
pub mod home_plugins;
pub mod http;
pub mod kv;
pub mod management_token;
pub mod modes;
pub mod oauth;
pub mod plugin_store;
pub mod process;
pub mod realtime;
pub mod redis_output;
pub mod server;
pub mod tui;
pub mod tunnel;
pub mod usage_output;
pub mod usage_publication;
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
    #[error("{0}")]
    Discovery(String),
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
    services: Mutex<JoinSet<Result<()>>>,
    pub(crate) service_stop: CancellationToken,
    shutdown: tokio::sync::Mutex<Option<std::result::Result<(), String>>>,
}
impl Default for RuntimeTasks {
    fn default() -> Self {
        Self {
            cancel: CancellationToken::new(),
            tasks: Mutex::new(JoinSet::new()),
            services: Mutex::new(JoinSet::new()),
            service_stop: CancellationToken::new(),
            shutdown: tokio::sync::Mutex::new(None),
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
    pub fn spawn_service(&self, task: impl Future<Output = Result<()>> + Send + 'static) {
        self.services
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .spawn(task);
    }
    pub async fn shutdown(&self) -> Result<()> {
        let mut completed = self.shutdown.lock().await;
        if let Some(result) = completed.as_ref() {
            return result.clone().map_err(RuntimeError::Invalid);
        }
        self.cancel.cancel();
        let execution = self.join().await;
        self.service_stop.cancel();
        let mut services =
            std::mem::take(&mut *self.services.lock().unwrap_or_else(|e| e.into_inner()));
        let mut failure = execution.err();
        while let Some(result) = services.join_next().await {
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
        *completed = Some(
            failure
                .as_ref()
                .map_or(Ok(()), |error| Err(error.to_string())),
        );
        failure.map_or(Ok(()), Err)
    }
    pub async fn join(&self) -> Result<()> {
        let mut failure = None;
        loop {
            let mut tasks =
                std::mem::take(&mut *self.tasks.lock().unwrap_or_else(|e| e.into_inner()));
            if tasks.is_empty() {
                break;
            }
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
        }
        failure.map_or(Ok(()), Err)
    }
}
