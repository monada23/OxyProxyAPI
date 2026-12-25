mod access;
mod html_entities;
// MIT: request logging behavior ported from CLIProxyAPI 1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd.
mod app;
mod capture;
mod diagnostics;
mod files;
mod format;
pub mod tracing;

pub(crate) use access::RequestId;
pub use access::{
    AccessLog, CPA_TRACE_ID_HEADER, FormattedAccessLog, RequestLogState, format_access_log,
    format_cpa_trace_id, is_ai_api_path,
};
pub use app::{
    AppEntry, AppLogHook, AppLogHookGuard, AppLogger, HomeAppForwarder, format_app_entry,
    resolve_log_directory,
};
pub use capture::{AttemptCapture, RequestCapture, RequestInfo, UpstreamRequest};
pub(crate) use diagnostics::sanitize_renewal_message;
pub use diagnostics::{
    hide_api_key, mask_header, mask_query, redact_credential_secrets, safe_diagnostic,
    safe_error_diagnostic, summarize_error_body,
};
pub use files::{
    ErrorLogFile, LogRead, LogReadError, LogReader, enforce_size_limit, short_request_id,
};
pub(crate) use format::header_values;

use crate::home::HomeClient;
use std::{
    io,
    path::PathBuf,
    sync::{Arc, RwLock},
};

#[derive(Clone, Debug)]
pub struct LoggingConfig {
    pub request_log: bool,
    pub commercial_mode: bool,
    pub error_logs_max_files: usize,
    pub logs_max_total_size_mb: u64,
    pub directory: PathBuf,
    pub version: String,
}

pub struct Logger {
    config: RwLock<LoggingConfig>,
    home: RwLock<Option<Arc<HomeClient>>>,
}

impl Logger {
    pub fn new(config: LoggingConfig) -> Self {
        Self {
            config: RwLock::new(config),
            home: RwLock::new(None),
        }
    }
    pub fn configure(&self, config: LoggingConfig) {
        *self.config.write().unwrap_or_else(|e| e.into_inner()) = config;
    }
    /// A configured Home remains authoritative while disconnected; never fall back to disk.
    pub fn set_home(&self, home: Option<Arc<HomeClient>>) {
        *self.home.write().unwrap_or_else(|e| e.into_inner()) = home;
    }
    pub fn begin(&self, info: RequestInfo) -> io::Result<Option<Arc<RequestCapture>>> {
        let config = self
            .config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if config.commercial_mode || !capture::should_log(&info) {
            return Ok(None);
        }
        Ok(Some(Arc::new(RequestCapture::new(config, info))))
    }
    pub async fn finish(&self, capture: &Arc<RequestCapture>) -> io::Result<Option<PathBuf>> {
        let Some(mut snapshot) = capture.take() else {
            return Ok(None);
        };
        let config = self
            .config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let captured_full = snapshot.config.request_log;
        if config.commercial_mode || (!config.request_log && captured_full) {
            return Ok(None);
        }
        if !captured_full && config.request_log {
            snapshot.attempts.clear();
            snapshot.omitted = 0;
        }
        snapshot.config.request_log = config.request_log;
        snapshot.config.error_logs_max_files = config.error_logs_max_files;
        if !snapshot.should_write() {
            return Ok(None);
        }
        let home = self.home.read().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(home) = home {
            if !snapshot.config.request_log || !home.heartbeat_ok() {
                return Ok(None);
            }
            let payload = tokio::task::spawn_blocking(move || -> io::Result<Vec<u8>> {
                let mut text = Vec::new();
                format::write_log(&mut text, &snapshot)?;
                let mut payload = serde_json::Map::new();
                if !snapshot.info.headers.is_empty() {
                    // Home requires the original authentication headers, unlike the human-readable log.
                    payload.insert(
                        "headers".into(),
                        serde_json::to_value(format::header_values(&snapshot.info.headers))
                            .map_err(io::Error::other)?,
                    );
                }
                if !snapshot.info.request_id.trim().is_empty() {
                    payload.insert("request_id".into(), snapshot.info.request_id.trim().into());
                }
                if !text.is_empty() {
                    payload.insert(
                        "request_log".into(),
                        String::from_utf8_lossy(&text).as_ref().into(),
                    );
                }
                serde_json::to_vec(&payload).map_err(io::Error::other)
            })
            .await
            .map_err(io::Error::other)??;
            home.push(
                "request-log",
                &payload,
                &tokio_util::sync::CancellationToken::new(),
            )
            .await
            .map_err(io::Error::other)?;
            return Ok(None);
        }
        tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&snapshot.config.directory)?;
            let error =
                !snapshot.config.request_log || (snapshot.status >= 400 && snapshot.status != 499);
            let filename = files::filename(
                &snapshot.info.url,
                &snapshot.info.request_id,
                chrono::Local::now(),
                error,
            );
            let (mut file, path) = files::create_unique(&snapshot.config.directory, &filename)?;
            format::write_log(&mut file, &snapshot)?;
            drop(file);
            if !snapshot.config.request_log {
                files::cleanup_errors(
                    &snapshot.config.directory,
                    snapshot.config.error_logs_max_files,
                )?;
            }
            Ok(Some(path))
        })
        .await
        .map_err(io::Error::other)?
    }
    pub fn reader(&self, logging_to_file: bool) -> LogReader {
        let config = self.config.read().unwrap_or_else(|e| e.into_inner());
        LogReader::new(
            config.directory.clone(),
            config.request_log,
            logging_to_file,
        )
    }
    pub fn start_cleaner(
        self: &Arc<Self>,
        app_logger: Arc<AppLogger>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let logger = Arc::clone(self);
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = interval.tick() => {
                        let maximum = logger.config.read().unwrap_or_else(|e| e.into_inner()).logs_max_total_size_mb;
                        if maximum > 0 {
                            let app_logger = app_logger.clone();
                            let result = tokio::task::spawn_blocking(move || app_logger.cleanup()).await;
                            match result {
                                Ok(Ok(_)) => {},
                                Ok(Err(error)) => ::tracing::warn!(%error, "request log cleanup failed"),
                                Err(error) => ::tracing::warn!(%error, "request log cleanup worker failed"),
                            }
                        }
                    }
                }
            }
        })
    }
}
