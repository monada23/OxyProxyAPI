use super::{files::enforce_size_limit, short_request_id};
use crate::home::HomeClient;
use chrono::{DateTime, Local, Utc};
use serde_json::Value;
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{sync::mpsc, task::JoinHandle};
use tokio_util::sync::CancellationToken;

pub struct AppEntry<'a> {
    pub timestamp: DateTime<Utc>,
    pub level: &'a str,
    pub message: &'a str,
    pub request_id: &'a str,
    pub caller: Option<(&'a str, u32)>,
    pub fields: &'a BTreeMap<String, Value>,
}
pub(super) const FIELD_ORDER: &[&str] = &[
    "provider",
    "model",
    "plugin_id",
    "plugin_name",
    "source_id",
    "version",
    "active_version",
    "retired_version",
    "overwritten",
    "mode",
    "budget",
    "level",
    "original_mode",
    "original_value",
    "min",
    "max",
    "clamped_to",
    "error",
    "credential",
    "auth_id",
    "auth_index",
    "connection",
    "proxy_scheme",
    "remote_transport",
    "operation",
    "upstream_host",
    "reused",
    "was_idle",
    "idle_time",
    "media_session_id",
    "call_id",
    "peer",
    "state",
    "reason",
];
const QUOTED: &[&str] = &[
    "candidate_model",
    "effective_model",
    "steps",
    "credential",
    "auth_id",
    "auth_index",
    "upstream_host",
    "operation",
    "connection",
    "proxy_scheme",
    "remote_transport",
    "media_session_id",
    "call_id",
    "peer",
    "state",
    "reason",
];
pub(super) const PLAN_FIELDS: &[&str] = &[
    "tier",
    "source",
    "pattern",
    "steps",
    "intent",
    "decision",
    "candidate_model",
    "effective_model",
    "anchor_cap_vector",
    "hydra_scores",
    "scores_status",
    "drift_distance",
    "escalate_threshold",
    "turns_since_anchor",
    "current_skip_window",
    "skip_turns",
    "advance",
    "retry_reason",
    "http_status",
    "result_status",
    "fallback",
    "attempts",
    "elapsed_ms",
];
fn value_string(value: &Value) -> String {
    match value {
        Value::String(value) => value.clone(),
        Value::Null => "<nil>".into(),
        Value::Array(values) => format!(
            "[{}]",
            values
                .iter()
                .map(value_string)
                .collect::<Vec<_>>()
                .join(" ")
        ),
        Value::Object(values) => format!(
            "map[{}]",
            values
                .iter()
                .map(|(k, v)| format!("{k}:{}", value_string(v)))
                .collect::<Vec<_>>()
                .join(" ")
        ),
        _ => value.to_string(),
    }
}
pub fn format_app_entry(entry: &AppEntry<'_>) -> String {
    let level = if entry.level == "warning" {
        "warn"
    } else {
        entry.level
    };
    let id = if entry.request_id.is_empty() {
        "--------"
    } else {
        short_request_id(entry.request_id)
    };
    let mut result = format!(
        "[{}] [{id}] [{level:<5}] ",
        entry
            .timestamp
            .with_timezone(&Local)
            .format("%Y-%m-%d %H:%M:%S")
    );
    if let Some((path, line)) = entry.caller {
        result.push_str(&format!(
            "[{}:{line}] ",
            Path::new(path)
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
        ));
    }
    result.push_str(entry.message.trim_end_matches(['\r', '\n']));
    for key in FIELD_ORDER
        .iter()
        .copied()
        .chain(
            if entry
                .fields
                .get("plugin_id")
                .is_some_and(|v| !value_string(v).trim().is_empty())
            {
                ["path", "active_path", "retired_path"].as_slice()
            } else {
                &[]
            }
            .iter()
            .copied(),
        )
        .chain(
            if entry.fields.get("operation").and_then(Value::as_str) == Some("copilot_plan") {
                PLAN_FIELDS
            } else {
                &[]
            }
            .iter()
            .copied(),
        )
    {
        if let Some(value) = entry.fields.get(key) {
            result.push(' ');
            result.push_str(key);
            result.push('=');
            if QUOTED.contains(&key) && value.is_string() {
                result.push_str(&value.to_string());
            } else {
                result.push_str(&value_string(value));
            }
        }
    }
    result.push('\n');
    result
}

/// Writable path has priority; otherwise source falls back to auth-dir only if ./logs is not writable.
pub fn resolve_log_directory(writable_path: Option<&Path>, auth_directory: &Path) -> PathBuf {
    if let Some(path) = writable_path.filter(|path| !path.as_os_str().is_empty()) {
        let mut directory = PathBuf::new();
        for component in path.join("logs").components() {
            match component {
                Component::CurDir => {}
                Component::ParentDir if directory.file_name().is_some_and(|name| name != "..") => {
                    directory.pop();
                }
                Component::ParentDir if directory.has_root() => {}
                component => directory.push(component.as_os_str()),
            }
        }
        return directory;
    }
    let logs = PathBuf::from("logs");
    let test = logs.join(format!(".writable-{}", uuid::Uuid::new_v4()));
    if OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&test)
        .is_ok()
    {
        let _ = fs::remove_file(test);
        logs
    } else if !auth_directory.as_os_str().is_empty() {
        auth_directory.join("logs")
    } else {
        logs
    }
}

pub struct AppLogHook {
    lines: Mutex<VecDeque<String>>,
}
impl AppLogHook {
    const CAPACITY: usize = 2000;

    pub fn drain(&self) -> Vec<String> {
        self.lines
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect()
    }

    fn capture(&self, bytes: &[u8]) {
        let line = String::from_utf8_lossy(bytes)
            .trim_end_matches(['\r', '\n'])
            .to_owned();
        let mut lines = self.lines.lock().unwrap_or_else(|e| e.into_inner());
        if lines.len() == Self::CAPACITY {
            lines.pop_front();
        }
        lines.push_back(line);
    }
}

pub struct AppLogHookGuard {
    logger: Arc<AppLogger>,
    hook: Arc<AppLogHook>,
}
impl Drop for AppLogHookGuard {
    fn drop(&mut self) {
        let mut current = self
            .logger
            .tui_hook
            .write()
            .unwrap_or_else(|e| e.into_inner());
        if current
            .as_ref()
            .is_some_and(|hook| Arc::ptr_eq(hook, &self.hook))
        {
            *current = None;
        }
    }
}

pub struct AppLogger {
    state: Mutex<AppState>,
    pub home: Arc<HomeAppForwarder>,
    tui_hook: RwLock<Option<Arc<AppLogHook>>>,
}
struct AppState {
    directory: PathBuf,
    file: Option<File>,
    to_file: bool,
    max_bytes: u64,
}
impl AppLogger {
    pub fn new(
        directory: PathBuf,
        to_file: bool,
        max_total_size_mb: u64,
        home: Arc<HomeAppForwarder>,
    ) -> io::Result<Self> {
        let file = if to_file {
            fs::create_dir_all(&directory)?;
            Some(open_app_file(&directory.join("main.log"))?)
        } else {
            None
        };
        Ok(Self {
            state: Mutex::new(AppState {
                directory,
                file,
                to_file,
                max_bytes: max_total_size_mb.saturating_mul(1024 * 1024),
            }),
            home,
            tui_hook: RwLock::new(None),
        })
    }
    pub fn install_tui_hook(self: &Arc<Self>) -> (Arc<AppLogHook>, AppLogHookGuard) {
        let hook = Arc::new(AppLogHook {
            lines: Mutex::new(VecDeque::with_capacity(AppLogHook::CAPACITY)),
        });
        *self.tui_hook.write().unwrap_or_else(|e| e.into_inner()) = Some(hook.clone());
        let guard = AppLogHookGuard {
            logger: self.clone(),
            hook: hook.clone(),
        };
        (hook, guard)
    }
    pub fn configure(
        &self,
        directory: PathBuf,
        to_file: bool,
        max_total_size_mb: u64,
    ) -> io::Result<()> {
        let file = if to_file {
            fs::create_dir_all(&directory)?;
            Some(open_app_file(&directory.join("main.log"))?)
        } else {
            None
        };
        *self.state.lock().unwrap_or_else(|e| e.into_inner()) = AppState {
            directory,
            file,
            to_file,
            max_bytes: max_total_size_mb.saturating_mul(1024 * 1024),
        };
        Ok(())
    }
    pub fn emit(&self, entry: &AppEntry<'_>) -> io::Result<()> {
        let line = format_app_entry(entry);
        let result = self.write_line(line.as_bytes());
        self.home.enqueue(entry, line);
        result
    }
    pub fn write_line(&self, bytes: &[u8]) -> io::Result<()> {
        let hook = self
            .tui_hook
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(hook) = &hook {
            hook.capture(bytes);
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.to_file {
            if hook.is_some() {
                return Ok(());
            }
            return io::stdout().lock().write_all(bytes);
        }
        if bytes.len() > 10 << 20 {
            return Err(io::Error::other("write length exceeds maximum file size"));
        }
        if state.file.is_none() {
            state.file = Some(open_app_file(&state.directory.join("main.log"))?);
        }
        let size = state.file.as_ref().expect("file enabled").metadata()?.len();
        if size + bytes.len() as u64 > 10 << 20 {
            state.file.take();
            let source = state.directory.join("main.log");
            let name = format!("main-{}.log", Local::now().format("%Y-%m-%dT%H-%M-%S%.3f"));
            fs::rename(&source, state.directory.join(name))?;
            state.file = Some(open_app_file(&source)?);
        }
        state.file.as_mut().expect("file open").write_all(bytes)
    }
    pub fn cleanup(&self) -> io::Result<usize> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        enforce_size_limit(
            &state.directory,
            state.max_bytes,
            state.to_file.then_some(Path::new("main.log")),
        )
    }
}
fn open_app_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}
impl Write for &AppLogger {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.write_line(bytes)?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        let suppress_stdout = self
            .tui_hook
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(file) = &mut state.file {
            file.flush()
        } else if state.to_file {
            Err(io::Error::other("application log file is unavailable"))
        } else if suppress_stdout {
            Ok(())
        } else {
            io::stdout().flush()
        }
    }
}

pub struct HomeAppForwarder {
    owner: Mutex<Option<Arc<HomeClient>>>,
    enabled: AtomicBool,
    queue: mpsc::Sender<AppPayload>,
    cancel: CancellationToken,
    worker: Mutex<Option<JoinHandle<()>>>,
}
struct AppPayload {
    owner: Arc<HomeClient>,
    bytes: Vec<u8>,
}
impl HomeAppForwarder {
    /// Must be created inside the application's existing Tokio runtime.
    pub fn start(queue_size: usize) -> Arc<Self> {
        let (queue, mut receiver) =
            mpsc::channel::<AppPayload>(if queue_size == 0 { 1024 } else { queue_size });
        let forwarder = Arc::new(Self {
            owner: Mutex::new(None),
            enabled: AtomicBool::new(false),
            queue,
            cancel: CancellationToken::new(),
            worker: Mutex::new(None),
        });
        let weak = Arc::downgrade(&forwarder);
        let cancel = forwarder.cancel.clone();
        let worker = tokio::spawn(async move {
            loop {
                let payload = tokio::select! { biased; _ = cancel.cancelled() => break, payload = receiver.recv() => match payload { Some(payload) => payload, None => break } };
                let Some(forwarder) = weak.upgrade() else {
                    break;
                };
                let current = forwarder
                    .owner
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                if !forwarder.enabled.load(Ordering::Acquire)
                    || current
                        .as_ref()
                        .is_none_or(|owner| !Arc::ptr_eq(owner, &payload.owner))
                    || !payload.owner.heartbeat_ok()
                {
                    continue;
                }
                if let Err(error) = payload.owner.push("app-log", &payload.bytes, &cancel).await {
                    let message = error.to_string().to_lowercase();
                    if ["unsupported key", "unknown command", "unsupported command"]
                        .iter()
                        .any(|p| message.contains(p))
                    {
                        let owner = forwarder.owner.lock().unwrap_or_else(|e| e.into_inner());
                        if owner
                            .as_ref()
                            .is_some_and(|owner| Arc::ptr_eq(owner, &payload.owner))
                        {
                            forwarder.enabled.store(false, Ordering::Release);
                        }
                    }
                }
            }
        });
        *forwarder.worker.lock().unwrap_or_else(|e| e.into_inner()) = Some(worker);
        forwarder
    }
    pub fn bind(&self, owner: Arc<HomeClient>) {
        *self.owner.lock().unwrap_or_else(|e| e.into_inner()) = Some(owner);
        self.enabled.store(true, Ordering::Release);
    }
    pub fn deactivate(&self, client: &Arc<HomeClient>) {
        let mut owner = self.owner.lock().unwrap_or_else(|e| e.into_inner());
        if owner
            .as_ref()
            .is_some_and(|owner| Arc::ptr_eq(owner, client))
        {
            owner.take();
            self.enabled.store(false, Ordering::Release);
        }
    }
    pub fn enqueue(&self, entry: &AppEntry<'_>, line: String) {
        if !self.enabled.load(Ordering::Acquire)
            || self.cancel.is_cancelled()
            || line.trim().is_empty()
        {
            return;
        }
        let owner = self.owner.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let Some(owner) = owner.filter(|owner| owner.heartbeat_ok()) else {
            return;
        };
        let mut payload = serde_json::json!({"line":line,"level":entry.level,"timestamp":super::format::timestamp(entry.timestamp)});
        let id = entry.request_id.trim();
        if !id.is_empty() && id != "--------" {
            payload["request_id"] = id.into();
        }
        if let Ok(bytes) = serde_json::to_vec(&payload) {
            let _ = self.queue.try_send(AppPayload { owner, bytes });
        }
    }
    pub async fn stop(&self) {
        self.enabled.store(false, Ordering::Release);
        self.cancel.cancel();
        let worker = self.worker.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(worker) = worker {
            let _ = worker.await;
        }
    }
}
impl Drop for HomeAppForwarder {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
