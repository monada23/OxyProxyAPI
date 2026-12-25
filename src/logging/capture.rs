use super::LoggingConfig;
use chrono::{DateTime, Utc};
use http::HeaderMap;
use std::{
    fmt,
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

pub const MAX_DEFERRED_REQUEST_BYTES: usize = 32 << 20;
pub const MAX_DEFERRED_RESPONSE_BYTES: usize = 64 << 10;
pub const MAX_TOTAL_DEFERRED_RESPONSE_BYTES: usize = 512 << 10;
pub const MAX_DEFERRED_HEADER_BYTES: usize = 16 << 10;
pub const MAX_DEFERRED_ATTEMPTS: usize = 16;
const MEMORY_BYTES: usize = 1 << 20;

#[derive(Clone)]
pub struct RequestInfo {
    pub url: String,
    pub method: String,
    pub headers: HeaderMap,
    pub request_id: String,
    pub timestamp: DateTime<Utc>,
    pub matched_route: bool,
    pub deferred_capture_disabled: bool,
    pub content_length: Option<u64>,
    pub decoded_body_limit: usize,
}
impl fmt::Debug for RequestInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestInfo")
            .field("request_id", &self.request_id)
            .finish_non_exhaustive()
    }
}
impl RequestInfo {
    pub fn new(url: String, method: String, headers: HeaderMap, request_id: String) -> Self {
        let content_length = headers
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse().ok());
        Self {
            url,
            method,
            headers,
            request_id,
            timestamp: Utc::now(),
            matched_route: true,
            deferred_capture_disabled: false,
            content_length,
            decoded_body_limit: MAX_DEFERRED_REQUEST_BYTES,
        }
    }
}
pub struct UpstreamRequest<'a> {
    pub url: &'a str,
    pub method: &'a str,
    pub headers: &'a HeaderMap,
    pub body: &'a [u8],
    pub provider: &'a str,
    pub auth_id: &'a str,
    pub auth_label: &'a str,
    pub auth_type: &'a str,
    pub auth_value: &'a str,
}

pub(crate) fn should_log(info: &RequestInfo) -> bool {
    let path = info.url.split('?').next().unwrap_or(&info.url);
    !["/v0/management", "/v8/management", "/management"]
        .iter()
        .any(|p| path.starts_with(p))
        && (info.method != "GET"
            || (["/v1/responses", "/backend-api/codex/responses"].contains(&path)
                && info
                    .headers
                    .get("upgrade")
                    .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"))))
}

pub(crate) struct SpoolDirectory {
    path: PathBuf,
    created: std::cell::Cell<bool>,
}

pub(crate) struct Body {
    storage: Storage,
    memory_limit: usize,
    pub len: usize,
    pub truncated: bool,
    pub trailing: usize,
}
enum Storage {
    Memory(Vec<u8>),
    Spool { file: File, path: PathBuf },
}
impl Default for Body {
    fn default() -> Self {
        Self {
            storage: Storage::Memory(Vec::new()),
            memory_limit: MEMORY_BYTES,
            len: 0,
            truncated: false,
            trailing: 0,
        }
    }
}
impl Body {
    pub fn append(
        &mut self,
        bytes: &[u8],
        directory: &SpoolDirectory,
        limit: usize,
    ) -> io::Result<()> {
        let remaining = limit.saturating_sub(self.len);
        self.truncated |= bytes.len() > remaining;
        let bytes = &bytes[..bytes.len().min(remaining)];
        if bytes.is_empty() {
            return Ok(());
        }
        if self.len + bytes.len() > self.memory_limit
            && let Storage::Memory(memory) = &self.storage
        {
            if let Some(parent) = directory.path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&directory.path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
            directory.created.set(true);
            let path = directory
                .path
                .join(format!("{}.part", uuid::Uuid::new_v4()));
            let mut options = OpenOptions::new();
            options.create_new(true).write(true).read(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&path)?;
            if let Err(error) = file.write_all(memory) {
                let _ = std::fs::remove_file(&path);
                return Err(error);
            }
            self.storage = Storage::Spool { file, path };
        }
        match &mut self.storage {
            Storage::Memory(memory) => memory.extend_from_slice(bytes),
            Storage::Spool { file, .. } => file.write_all(bytes)?,
        }
        self.len += bytes.len();
        let trailing = bytes.iter().rev().take_while(|b| **b == b'\n').count();
        self.trailing = if trailing == bytes.len() {
            self.trailing + trailing
        } else {
            trailing
        };
        Ok(())
    }
    pub fn copy(&self, writer: &mut dyn Write) -> io::Result<()> {
        match &self.storage {
            Storage::Memory(memory) => writer.write_all(memory),
            Storage::Spool { path, .. } => {
                io::copy(&mut File::open(path)?, writer)?;
                Ok(())
            }
        }
    }
    pub fn reader(&self) -> io::Result<Box<dyn Read + '_>> {
        match &self.storage {
            Storage::Memory(memory) => Ok(Box::new(io::Cursor::new(memory))),
            Storage::Spool { path, .. } => Ok(Box::new(File::open(path)?)),
        }
    }
    pub fn bytes(&self) -> io::Result<Vec<u8>> {
        let mut out = Vec::with_capacity(self.len);
        self.copy(&mut out)?;
        Ok(out)
    }
}
impl Drop for Body {
    fn drop(&mut self) {
        if let Storage::Spool { file, path } =
            std::mem::replace(&mut self.storage, Storage::Memory(Vec::new()))
        {
            drop(file);
            let _ = std::fs::remove_file(path);
        }
    }
}

pub(crate) struct Attempt {
    pub request: Body,
    pub response: Body,
    pub headers: Vec<(String, String)>,
    pub headers_recorded: bool,
    pub headers_truncated: bool,
    pub status: u16,
    pub timestamp: Option<DateTime<Utc>>,
    pub previous_event: bool,
    pub has_error: bool,
    pub websocket: bool,
    pub generation: u64,
    pub request_bytes: usize,
}
impl Attempt {
    fn pending(&self) -> bool {
        self.timestamp.is_none() && !self.has_error
    }
}

pub(crate) struct Snapshot {
    pub config: LoggingConfig,
    pub info: RequestInfo,
    pub directory: SpoolDirectory,
    pub request: Body,
    pub response: Body,
    pub request_read: u64,
    pub request_complete: bool,
    pub status: u16,
    pub headers: HeaderMap,
    pub attempts: Vec<Attempt>,
    pub omitted: usize,
    pub diagnostics: Vec<String>,
    pub diagnostics_truncated: bool,
    pub api_errors: Vec<(u16, String)>,
    pub panicked: bool,
    pub actionable_error: bool,
    pub downstream_ws: Body,
    pub upstream_ws: Body,
    pub redactions: Vec<Vec<u8>>,
    pub request_bytes: usize,
    pub response_bytes: usize,
    pub next_generation: u64,
    pub first_response_at: Option<DateTime<Utc>>,
    pub downstream_first_at: Option<DateTime<Utc>>,
    pub streaming: bool,
}
impl Snapshot {
    pub fn should_write(&self) -> bool {
        if !self.panicked
            && !self.info.matched_route
            && self.status == 404
            && self.api_errors.is_empty()
            && self.attempts.is_empty()
            && self.upstream_ws.len == 0
        {
            return false;
        }
        self.config.request_log
            || self.panicked
            || (self.status >= 400 && self.status != 499)
            || self.actionable_error
    }
}
impl Drop for Snapshot {
    fn drop(&mut self) {
        self.attempts.clear();
        drop(std::mem::take(&mut self.request));
        drop(std::mem::take(&mut self.response));
        drop(std::mem::take(&mut self.downstream_ws));
        drop(std::mem::take(&mut self.upstream_ws));
        if self.directory.created.get() {
            let _ = std::fs::remove_dir_all(&self.directory.path);
        }
    }
}

pub struct RequestCapture {
    state: Mutex<Option<Snapshot>>,
    finish_deferred: AtomicBool,
}
impl fmt::Debug for RequestCapture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestCapture")
            .field("closed", &self.is_closed())
            .finish_non_exhaustive()
    }
}
#[derive(Clone)]
pub struct AttemptCapture {
    capture: Arc<RequestCapture>,
    index: usize,
    generation: u64,
}
impl fmt::Debug for AttemptCapture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AttemptCapture")
            .field("index", &self.index)
            .finish_non_exhaustive()
    }
}
impl RequestCapture {
    pub(crate) fn new(config: LoggingConfig, mut info: RequestInfo) -> Self {
        info.url = super::mask_query(&info.url);
        let directory = config
            .directory
            .join(format!("request-log-parts-{}", uuid::Uuid::new_v4()));
        Self {
            finish_deferred: AtomicBool::new(false),
            state: Mutex::new(Some(Snapshot {
                config,
                info,
                directory: SpoolDirectory {
                    path: directory,
                    created: std::cell::Cell::new(false),
                },
                request: Body::default(),
                response: Body::default(),
                request_read: 0,
                request_complete: false,
                status: 200,
                headers: HeaderMap::new(),
                attempts: Vec::new(),
                omitted: 0,
                diagnostics: Vec::new(),
                diagnostics_truncated: false,
                api_errors: Vec::new(),
                panicked: false,
                actionable_error: false,
                downstream_ws: Body::default(),
                upstream_ws: Body::default(),
                redactions: Vec::new(),
                request_bytes: 0,
                response_bytes: 0,
                next_generation: 0,
                first_response_at: None,
                downstream_first_at: None,
                streaming: false,
            })),
        }
    }
    pub fn is_closed(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none()
    }
    pub fn close(&self) {
        self.take();
    }
    /// The downstream websocket owns finalization across all of its execution turns.
    pub fn defer_finish(&self) {
        self.finish_deferred.store(true, Ordering::Release);
    }
    pub fn release_deferred_finish(&self) {
        self.finish_deferred.store(false, Ordering::Release);
    }
    pub(crate) fn take(&self) -> Option<Snapshot> {
        if self.finish_deferred.load(Ordering::Acquire) {
            return None;
        }
        self.state.lock().unwrap_or_else(|e| e.into_inner()).take()
    }
    pub fn add_redaction(&self, secret: &str) {
        if secret.is_empty() {
            return;
        }
        if let Some(state) = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            if !state
                .redactions
                .iter()
                .any(|value| value == secret.as_bytes())
            {
                state.redactions.push(secret.as_bytes().to_vec());
            }
        }
    }
    /// Tee consumed bytes only. This never reads or drains the incoming body itself.
    pub fn append_request_chunk(&self, bytes: &[u8]) -> io::Result<()> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(state) = guard.as_mut() else {
            return Ok(());
        };
        state.request_read = state.request_read.saturating_add(bytes.len() as u64);
        let multipart = state
            .info
            .headers
            .get("content-type")
            .is_some_and(|v| v.as_bytes().starts_with(b"multipart/form-data"));
        let websocket = state
            .info
            .headers
            .get("upgrade")
            .is_some_and(|v| v.as_bytes().eq_ignore_ascii_case(b"websocket"));
        if !state.config.request_log && (multipart || websocket) {
            return Ok(());
        }
        state.request.append(
            bytes,
            &state.directory,
            if state.config.request_log {
                usize::MAX
            } else {
                MAX_DEFERRED_REQUEST_BYTES
            },
        )
    }
    pub fn request_body_complete(&self) {
        if let Some(state) = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            state.request_complete = true;
        }
    }
    pub fn response_metadata(&self, status: u16, headers: &HeaderMap) {
        if let Some(state) = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            state.status = status;
            state.headers = headers.clone();
            state.streaming |= headers
                .get("content-type")
                .is_some_and(|value| value.as_bytes().starts_with(b"text/event-stream"));
        }
    }
    pub fn append_response_chunk(&self, bytes: &[u8]) -> io::Result<()> {
        if self.finish_deferred.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(state) = guard.as_mut() else {
            return Ok(());
        };
        if !bytes.is_empty() {
            state.downstream_first_at.get_or_insert_with(Utc::now);
        }
        if !state.config.request_log
            && (state.status < 400 || state.status == 499)
            && !state.actionable_error
        {
            return Ok(());
        }
        state.response.append(bytes, &state.directory, usize::MAX)
    }
    pub fn mark_panicked(&self) {
        if let Some(state) = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            state.panicked = true;
        }
    }
    pub fn record_api_error(&self, status: u16, message: &str, client_cancellation: bool) {
        if let Some(state) = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            state.actionable_error |= !client_cancellation;
            state.api_errors.push((status, message.to_owned()));
        }
    }
    pub fn record_api_request(
        self: &Arc<Self>,
        info: UpstreamRequest<'_>,
    ) -> io::Result<Option<AttemptCapture>> {
        self.record_request(info, false, false)
    }
    pub fn record_api_websocket_request(
        self: &Arc<Self>,
        info: UpstreamRequest<'_>,
    ) -> io::Result<Option<AttemptCapture>> {
        self.record_request(info, true, false)
    }
    pub fn set_streaming(&self, streaming: bool) {
        if let Some(state) = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut()
        {
            state.streaming = streaming;
        }
    }
    pub fn record_websocket_upgrade_rejection(
        self: &Arc<Self>,
        info: UpstreamRequest<'_>,
        status: u16,
        headers: &HeaderMap,
        body: &[u8],
    ) -> io::Result<Option<AttemptCapture>> {
        let attempt = self.record_request(info, false, true)?;
        if let Some(attempt) = &attempt {
            attempt.response_metadata(status, headers)?;
            attempt.append_response_chunk(body)?;
        }
        Ok(attempt)
    }
    fn record_request(
        self: &Arc<Self>,
        info: UpstreamRequest<'_>,
        websocket: bool,
        replace: bool,
    ) -> io::Result<Option<AttemptCapture>> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(state) = guard.as_mut() else {
            return Ok(None);
        };
        let full = state.config.request_log;
        if !full && state.info.deferred_capture_disabled {
            return Ok(None);
        }
        if replace
            && !full
            && state.omitted == 0
            && state.attempts.last().is_some_and(Attempt::pending)
        {
            let previous = state.attempts.pop().expect("pending attempt");
            state.request_bytes -= previous.request_bytes;
        }
        if !full && state.attempts.len() >= MAX_DEFERRED_ATTEMPTS {
            state.omitted += 1;
            return Ok(None);
        }
        let index = state.attempts.len();
        let length = if full {
            info.body.len()
        } else {
            info.body
                .len()
                .min(MAX_DEFERRED_REQUEST_BYTES.saturating_sub(state.request_bytes))
        };
        let generation = state.next_generation;
        state.next_generation = state.next_generation.wrapping_add(1);
        let mut request = Body::default();
        if full {
            request.memory_limit = 0;
        }
        let target = if websocket && full {
            if state.upstream_ws.len > 0 {
                state
                    .upstream_ws
                    .append(b"\n", &state.directory, usize::MAX)?;
            }
            &mut state.upstream_ws
        } else {
            &mut request
        };
        let intro = super::format::request_intro(index + 1, &info, websocket && full, Utc::now());
        target.append(intro.as_bytes(), &state.directory, usize::MAX)?;
        if info.body.is_empty() {
            target.append(b"<empty>", &state.directory, usize::MAX)?;
        } else {
            target.append(&info.body[..length], &state.directory, usize::MAX)?;
            if length < info.body.len() {
                target.append(
                    format!("\n[API REQUEST BODY TRUNCATED: captured first {length} bytes]")
                        .as_bytes(),
                    &state.directory,
                    usize::MAX,
                )?;
            }
        }
        target.append(
            if websocket && full { b"\n" } else { b"\n\n" },
            &state.directory,
            usize::MAX,
        )?;
        state.request_bytes += length;
        let mut response = Body::default();
        if full {
            response.memory_limit = 0;
        }
        state.attempts.push(Attempt {
            request,
            response,
            headers: Vec::new(),
            headers_recorded: false,
            headers_truncated: false,
            status: 0,
            timestamp: None,
            previous_event: false,
            has_error: false,
            websocket: websocket && full,
            generation,
            request_bytes: length,
        });
        Ok(Some(AttemptCapture {
            capture: Arc::clone(self),
            index,
            generation,
        }))
    }
    pub fn latest_attempt(self: &Arc<Self>) -> Option<AttemptCapture> {
        let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let state = guard.as_ref()?;
        if state.omitted != 0 {
            return None;
        }
        let index = state.attempts.len().checked_sub(1)?;
        Some(AttemptCapture {
            capture: Arc::clone(self),
            index,
            generation: state.attempts[index].generation,
        })
    }
    pub fn websocket_event(&self, event: &str, payload: &[u8]) -> io::Result<()> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(state) = guard.as_mut() else {
            return Ok(());
        };
        if !state.config.request_log {
            return Ok(());
        }
        append_timeline(&mut state.downstream_ws, &state.directory, event, payload)
    }
    pub fn first_response_at(&self) -> Option<DateTime<Utc>> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .and_then(|s| s.first_response_at)
    }
}
fn append_timeline(
    body: &mut Body,
    directory: &SpoolDirectory,
    event: &str,
    payload: &[u8],
) -> io::Result<()> {
    if body.len > 0 {
        body.append(b"\n", directory, usize::MAX)?;
    }
    body.append(
        format!(
            "Timestamp: {}\nEvent: {event}\n",
            super::format::timestamp(Utc::now())
        )
        .as_bytes(),
        directory,
        usize::MAX,
    )?;
    body.append(payload.trim_ascii(), directory, usize::MAX)?;
    body.append(b"\n", directory, usize::MAX)
}
impl AttemptCapture {
    fn with(&self, work: impl FnOnce(&mut Snapshot, usize) -> io::Result<()>) -> io::Result<()> {
        let mut guard = self.capture.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(state) = guard.as_mut() else {
            return Ok(());
        };
        if state
            .attempts
            .get(self.index)
            .is_none_or(|a| a.generation != self.generation)
        {
            return Ok(());
        }
        work(state, self.index)
    }
    pub fn response_metadata(&self, status: u16, headers: &HeaderMap) -> io::Result<()> {
        self.with(|state, index| {
            let full = state.config.request_log;
            let budget = if full {
                usize::MAX
            } else {
                MAX_DEFERRED_HEADER_BYTES
                    .min(MAX_TOTAL_DEFERRED_RESPONSE_BYTES.saturating_sub(state.response_bytes))
            };
            let attempt = &mut state.attempts[index];
            let time = *attempt.timestamp.get_or_insert_with(Utc::now);
            state.first_response_at.get_or_insert(time);
            if attempt.status == 0 {
                attempt.status = status;
            }
            if !attempt.headers_recorded {
                let (values, used, truncated) = super::format::bounded_headers(
                    headers,
                    budget,
                    if full { usize::MAX } else { 64 },
                );
                attempt.headers = values;
                attempt.headers_truncated = truncated;
                attempt.headers_recorded = true;
                state.response_bytes += used;
            }
            if attempt.websocket {
                let mut text = format!("Status: {status}\nHeaders:\n");
                super::format::write_header_pairs(&mut text, &attempt.headers, false);
                append_timeline(
                    &mut state.upstream_ws,
                    &state.directory,
                    "api.websocket.handshake",
                    text.as_bytes(),
                )?;
            }
            Ok(())
        })
    }
    pub fn append_response_chunk(&self, bytes: &[u8]) -> io::Result<()> {
        self.append_response(bytes.trim_ascii(), true)
    }
    pub fn append_response_bytes(&self, bytes: &[u8]) -> io::Result<()> {
        self.append_response(bytes, false)
    }
    fn append_response(&self, bytes: &[u8], framed: bool) -> io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        self.with(|state, index| {
            let attempt = &mut state.attempts[index];
            let time = *attempt.timestamp.get_or_insert_with(Utc::now);
            state.first_response_at.get_or_insert(time);
            if attempt.websocket {
                return append_timeline(
                    &mut state.upstream_ws,
                    &state.directory,
                    "api.websocket.response",
                    bytes,
                );
            }
            let full = state.config.request_log;
            let remaining = if full {
                usize::MAX
            } else {
                MAX_DEFERRED_RESPONSE_BYTES
                    .saturating_sub(attempt.response.len)
                    .min(MAX_TOTAL_DEFERRED_RESPONSE_BYTES.saturating_sub(state.response_bytes))
            };
            if remaining == 0 {
                attempt.response.truncated = true;
                return Ok(());
            }
            let before = attempt.response.len;
            let limit = before.saturating_add(remaining);
            if framed && before > 0 {
                let separator: &[u8] = if attempt.previous_event && bytes.starts_with(b"data:") {
                    b"\n"
                } else {
                    b"\n\n"
                };
                if separator.len() >= remaining {
                    attempt.response.truncated = true;
                    return Ok(());
                }
                attempt
                    .response
                    .append(separator, &state.directory, limit)?;
            }
            attempt.response.append(bytes, &state.directory, limit)?;
            state.response_bytes += attempt.response.len - before;
            attempt.previous_event =
                framed && bytes.starts_with(b"event:") && !attempt.response.truncated;
            Ok(())
        })
    }
    pub fn record_error(&self, message: &str) -> io::Result<()> {
        self.with(|state, index| {
            state.attempts[index].has_error = true;
            if state.diagnostics.len() == 32 {
                state.diagnostics_truncated = true;
                return Ok(());
            }
            let diagnostic = super::safe_diagnostic(message);
            if !diagnostic.is_empty() {
                state.diagnostics.push(diagnostic);
            }
            Ok(())
        })
    }
    pub fn websocket_event(&self, event: &str, payload: &[u8]) -> io::Result<()> {
        self.with(|state, _| {
            if !state.config.request_log {
                return Ok(());
            }
            append_timeline(&mut state.upstream_ws, &state.directory, event, payload)
        })
    }
}

#[cfg(test)]
mod spool_tests {
    use super::*;

    #[test]
    fn spool_creation_state_survives_body_replacement() {
        let temp = tempfile::tempdir().unwrap();
        let directory = SpoolDirectory {
            path: temp.path().join("parts"),
            created: std::cell::Cell::new(false),
        };
        let mut body = Body::default();
        body.append(b"small", &directory, usize::MAX).unwrap();
        assert_eq!(directory.created.get(), false);
        body.memory_limit = 4;
        body.append(b"spilled", &directory, usize::MAX).unwrap();
        let mut captured = Vec::new();
        body.copy(&mut captured).unwrap();
        assert_eq!(captured, b"smallspilled");
        drop(body);
        assert!(directory.created.get());
    }
}
