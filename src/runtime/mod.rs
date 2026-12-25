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
    path::Path,
    sync::Mutex,
};
use tokio::{sync::Mutex as AsyncMutex, task::JoinSet};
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
    #[error("{0}")]
    PluginStoreManifestInvalid(String),
    #[error("{0}")]
    PluginStoreLoadedLocked(String),
    #[error("GitHub API rate limited; retry after {}", .retry_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))]
    PluginStoreRateLimit {
        retry_at: chrono::DateTime<chrono::Utc>,
    },
}

pub type Result<T> = std::result::Result<T, RuntimeError>;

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

#[derive(Default)]
struct TaskShutdown {
    completed: Option<std::result::Result<(), String>>,
    failure: Option<RuntimeError>,
}

pub struct RuntimeTasks {
    pub cancel: CancellationToken,
    tasks: Mutex<JoinSet<Result<()>>>,
    joining: AsyncMutex<Option<RuntimeError>>,
    services: Mutex<JoinSet<Result<()>>>,
    pub(crate) service_stop: CancellationToken,
    shutdown: AsyncMutex<TaskShutdown>,
}
impl Default for RuntimeTasks {
    fn default() -> Self {
        Self {
            cancel: CancellationToken::new(),
            tasks: Mutex::new(JoinSet::new()),
            joining: AsyncMutex::new(None),
            services: Mutex::new(JoinSet::new()),
            service_stop: CancellationToken::new(),
            shutdown: AsyncMutex::new(TaskShutdown::default()),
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
        let mut shutdown = self.shutdown.lock().await;
        if let Some(result) = shutdown.completed.as_ref() {
            return result.clone().map_err(RuntimeError::Invalid);
        }
        self.cancel.cancel();
        if let Err(error) = self.join().await {
            shutdown.failure.get_or_insert(error);
        }
        self.service_stop.cancel();
        while let Some(result) = std::future::poll_fn(|cx| {
            self.services
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .poll_join_next(cx)
        })
        .await
        {
            match result {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    shutdown.failure.get_or_insert(error);
                }
                Err(error) => {
                    shutdown.failure.get_or_insert(error.into());
                }
            }
        }
        let failure = shutdown.failure.take();
        shutdown.completed = Some(
            failure
                .as_ref()
                .map_or(Ok(()), |error| Err(error.to_string())),
        );
        failure.map_or(Ok(()), Err)
    }
    pub async fn join(&self) -> Result<()> {
        let mut failure = self.joining.lock().await;
        // Keep task ownership in the runtime when a bounded drain stops waiting.
        while let Some(result) = std::future::poll_fn(|cx| {
            self.tasks
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .poll_join_next(cx)
        })
        .await
        {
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
        failure.take().map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Arc, time::Duration};
    use tokio::sync::{Barrier, oneshot};

    #[tokio::test(start_paused = true)]
    async fn cancelled_shutdown_preserves_execution_completion() {
        let tasks = RuntimeTasks::default();
        let cancelled = tasks.cancel.clone();
        let completing = Arc::new(Barrier::new(2));
        let callback = completing.clone();
        let (release, released) = oneshot::channel();
        let (complete, mut completed) = oneshot::channel();
        tasks.spawn(async move {
            cancelled.cancelled().await;
            callback.wait().await;
            released.await.unwrap();
            complete.send(()).unwrap();
            Ok(())
        });

        let bound = Duration::from_millis(50);
        let started = tokio::time::Instant::now();
        let resumed = tasks.shutdown();
        tokio::pin!(resumed);
        {
            let draining = tokio::time::timeout(bound, tasks.shutdown());
            tokio::pin!(draining);
            tokio::select! {
                biased;
                _ = &mut draining => panic!("drain ended before the completion callback"),
                _ = completing.wait() => {}
            }
            assert!(futures_util::poll!(&mut resumed).is_pending());
            assert!(draining.await.is_err());
            assert_eq!(started.elapsed(), bound);
            assert_eq!(
                completed.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            );
            assert!(!tasks.service_stop.is_cancelled());
        }

        release.send(()).unwrap();
        completed.await.unwrap();
        resumed.await.unwrap();
        assert!(tasks.service_stop.is_cancelled());
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_shutdown_preserves_service_completion() {
        let tasks = RuntimeTasks::default();
        tasks.spawn(async { Err(RuntimeError::Invalid("execution failed".into())) });
        let cancelled = tasks.service_stop.clone();
        let completing = Arc::new(Barrier::new(2));
        let callback = completing.clone();
        let (release, released) = oneshot::channel();
        let (complete, mut completed) = oneshot::channel();
        tasks.spawn_service(async move {
            cancelled.cancelled().await;
            callback.wait().await;
            released.await.unwrap();
            complete.send(()).unwrap();
            Ok(())
        });

        {
            let draining = tokio::time::timeout(Duration::from_millis(50), tasks.shutdown());
            tokio::pin!(draining);
            tokio::select! {
                biased;
                _ = &mut draining => panic!("drain ended before service completion"),
                _ = completing.wait() => {}
            }
            assert!(draining.await.is_err());
            assert_eq!(
                completed.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            );
        }

        release.send(()).unwrap();
        completed.await.unwrap();
        let failure = tasks.shutdown().await.unwrap_err().to_string();
        assert_eq!(failure, "execution failed");
        assert_eq!(tasks.shutdown().await.unwrap_err().to_string(), failure);
    }

    #[tokio::test]
    async fn cancelled_execution_join_transfers_waiter() {
        let tasks = RuntimeTasks::default();
        let (release, released) = oneshot::channel();
        tasks.spawn(async move {
            released.await.unwrap();
            Ok(())
        });
        let resumed = tasks.join();
        tokio::pin!(resumed);
        {
            let first = tasks.join();
            tokio::pin!(first);
            assert!(futures_util::poll!(&mut first).is_pending());
            assert!(futures_util::poll!(&mut resumed).is_pending());
        }
        release.send(()).unwrap();
        resumed.await.unwrap();
    }
}
