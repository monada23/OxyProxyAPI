pub mod adapters;
pub mod body_patch;
mod callbacks;
pub mod executor;
pub mod interceptors;
pub mod scheduler;
mod loader;
use callbacks::CallbackRegistry;
pub use callbacks::CallbackScope;
pub use interceptors::{
    AfterAuthCapture, AfterAuthResult, CompletionOutcome, InterceptTermination, RequestCompletion,
    RequestInterceptors, STREAM_CHUNK_HEADER_INIT_INDEX, StreamChunkHistory,
    StreamChunkInterceptRequest, StreamChunkInterceptResponse, StreamInterception,
};

pub mod stream;
mod translation;
pub use translation::{TranslationHooks, TranslationInput};
pub mod kv;
pub mod services;
pub use services::{ConfigService, ExecutionFuture, HostServices, ScopedExecutor};

use std::{
    collections::HashMap,
    ffi::{CStr, CString, c_char, c_void},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    ptr,
    sync::{
        Arc, Condvar, LazyLock, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use libloading::Library;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use tokio_util::sync::CancellationToken;

pub const ABI_VERSION: u32 = 1;
pub const RPC_SCHEMA_VERSION: u32 = 11;
const MAX_RPC_BYTES: usize = 64 * 1024 * 1024;

type HostCall =
    unsafe extern "C" fn(*mut c_void, *const c_char, *const u8, usize, *mut Buffer) -> i32;
type HostFree = unsafe extern "C" fn(*mut c_void, usize);
type PluginCall = unsafe extern "C" fn(*const c_char, *const u8, usize, *mut Buffer) -> i32;
type PluginFree = unsafe extern "C" fn(*mut c_void, usize);
type PluginShutdown = unsafe extern "C" fn();
type PluginInit = unsafe extern "C" fn(*const HostApi, *mut PluginApi) -> i32;

#[repr(C)]
#[derive(Default)]
struct Buffer {
    ptr: *mut u8,
    len: usize,
}

#[repr(C)]
struct HostApi {
    abi_version: u32,
    host_ctx: *mut c_void,
    call: HostCall,
    free_buffer: HostFree,
}
unsafe impl Send for HostApi {}
unsafe impl Sync for HostApi {}
#[repr(C)]
#[derive(Default)]
struct PluginApi {
    abi_version: u32,
    call: Option<PluginCall>,
    free_buffer: Option<PluginFree>,
    shutdown: Option<PluginShutdown>,
}

#[derive(Debug, Error)]
pub enum PluginError {
    #[error("native plugin load failed: {0}")]
    Load(String),
    #[error("plugin ABI {0} is not supported")]
    Abi(u32),
    #[error("plugin returned an incomplete function table")]
    IncompleteApi,
    #[error("plugin call failed: {0}")]
    Call(String),
    #[error(transparent)]
    Rpc(#[from] RpcError),
    #[error("plugin JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("plugin client is closed")]
    Closed,
    #[error("plugin execution task failed: {0}")]
    Join(String),
    #[error("plugin host callback panicked")]
    CallbackPanic,
}

#[derive(Clone, Debug)]
pub struct HostCallContext {
    pub plugin_id: Arc<str>,
    pub instance_id: usize,
    pub callback_id: Option<String>,
    pub cancellation: CancellationToken,
    pub request_context: Option<Arc<crate::core::RequestContext>>,
}
pub type HostDispatcher =
    dyn Fn(HostCallContext, &str, &[u8]) -> Result<Vec<u8>, String> + Send + Sync + 'static;

#[derive(Default)]
struct Invocation {
    cancellation: CancellationToken,
    changed: Condvar,
    state: Mutex<bool>,
    request_context: Mutex<Option<Arc<crate::core::RequestContext>>>,
}
impl Invocation {
    fn cancel(&self) {
        self.cancellation.cancel();
        if let Ok(mut done) = self.state.lock() {
            *done = true;
            self.changed.notify_all();
        }
    }
    fn done(&self) -> bool {
        self.cancellation.is_cancelled() || self.state.lock().map(|done| *done).unwrap_or(true)
    }
    fn wait(&self, timeout: Option<Duration>) -> bool {
        let Ok(mut done) = self.state.lock() else {
            return true;
        };
        if *done || self.cancellation.is_cancelled() {
            return true;
        }
        if let Some(timeout) = timeout {
            let Ok((done, _)) = self
                .changed
                .wait_timeout_while(done, timeout, |done| !*done)
            else {
                return true;
            };
            *done || self.cancellation.is_cancelled()
        } else {
            self.changed
                .wait_while(done, |done| !*done)
                .map(|done| *done || self.cancellation.is_cancelled())
                .unwrap_or(true)
        }
    }
}

struct HostContext {
    plugin_id: Arc<str>,
    dispatcher: Arc<HostDispatcher>,
    callbacks: Arc<CallbackRegistry>,
    allocations: Mutex<HashMap<usize, Box<[u8]>>>,
    closed: AtomicBool,
    _host_api: Box<HostApi>,
}
static NEXT_CONTEXT: AtomicUsize = AtomicUsize::new(1);
static CONTEXTS: LazyLock<Mutex<HashMap<usize, Arc<HostContext>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static RESIDENT_LIBRARIES: LazyLock<Mutex<Vec<Arc<Library>>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

struct NativeInner {
    id: Arc<str>,
    api: PluginApi,
    context_id: usize,
    context: Arc<HostContext>,
    _library: Arc<Library>,
    services: Mutex<Option<std::sync::Weak<services::HostServices>>>,
    closed: AtomicBool,
}
#[derive(Clone)]
pub struct NativePlugin {
    inner: Arc<NativeInner>,
}

impl NativePlugin {
    pub fn load(
        id: impl Into<Arc<str>>,
        path: impl AsRef<Path>,
        dispatcher: Arc<HostDispatcher>,
    ) -> Result<Self, PluginError> {
        let library = loader::load_image(path.as_ref())?;
        let init: PluginInit = unsafe {
            *library
                .get::<PluginInit>(b"cliproxy_plugin_init\0")
                .map_err(|err| PluginError::Load(err.to_string()))?
        };
        let id = id.into();
        let context_id = NEXT_CONTEXT.fetch_add(1, Ordering::Relaxed);
        let host_api = Box::new(HostApi {
            abi_version: ABI_VERSION,
            host_ctx: context_id as *mut c_void,
            call: host_call,
            free_buffer: host_free,
        });
        let context = Arc::new(HostContext {
            plugin_id: id.clone(),
            dispatcher,
            callbacks: Arc::new(CallbackRegistry::default()),
            allocations: Mutex::new(HashMap::new()),
            closed: AtomicBool::new(false),
            _host_api: host_api,
        });
        CONTEXTS
            .lock()
            .map_err(|_| PluginError::Load("callback registry poisoned".into()))?
            .insert(context_id, context.clone());
        RESIDENT_LIBRARIES
            .lock()
            .map_err(|_| PluginError::Load("library registry poisoned".into()))?
            .push(library.clone());
        let mut api = PluginApi::default();
        let rc = catch_unwind(AssertUnwindSafe(|| unsafe {
            init(&*context._host_api, &mut api)
        }))
        .map_err(|_| PluginError::Load("plugin init panicked across ABI".into()))?;
        if rc != 0 {
            context.closed.store(true, Ordering::Release);
            return Err(PluginError::Load(format!(
                "cliproxy_plugin_init returned {rc}"
            )));
        }
        if api.abi_version != ABI_VERSION {
            context.closed.store(true, Ordering::Release);
            return Err(PluginError::Abi(api.abi_version));
        }
        if api.call.is_none() || api.free_buffer.is_none() {
            context.closed.store(true, Ordering::Release);
            return Err(PluginError::IncompleteApi);
        }
        Ok(Self {
            inner: Arc::new(NativeInner {
                id,
                api,
                context_id,
                context,
                _library: library,
                closed: AtomicBool::new(false),
                services: Mutex::new(None),
            }),
        })
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    pub fn id(&self) -> &str {
        &self.inner.id
    }
    pub fn instance_id(&self) -> usize {
        self.inner.context_id
    }

    pub fn open_callback(
        &self,
        cancellation: CancellationToken,
    ) -> Result<CallbackScope, PluginError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(PluginError::Closed);
        }
        self.inner.context.callbacks.open(cancellation)
    }

    pub async fn call(
        &self,
        cancellation: CancellationToken,
        method: &str,
        request: &[u8],
    ) -> Result<Vec<u8>, PluginError> {
        let scope = self.open_callback(cancellation)?;
        self.call_in_scope(scope, method, request).await
    }

    async fn call_in_scope(
        &self,
        scope: CallbackScope,
        method: &str,
        request: &[u8],
    ) -> Result<Vec<u8>, PluginError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(PluginError::Closed);
        }
        if request.len() > MAX_RPC_BYTES {
            return Err(PluginError::Call("request exceeds size limit".into()));
        }
        let method = CString::new(method).map_err(|err| PluginError::Call(err.to_string()))?;
        let input = request.to_vec();
        let call = self.inner.api.call.ok_or(PluginError::IncompleteApi)?;
        let free = self
            .inner
            .api
            .free_buffer
            .ok_or(PluginError::IncompleteApi)?;
        struct CancelOnDrop {
            token: CancellationToken,
            finished: bool,
        }
        impl Drop for CancelOnDrop {
            fn drop(&mut self) {
                if !self.finished {
                    self.token.cancel();
                }
            }
        }
        let mut guard = CancelOnDrop {
            token: scope.cancellation(),
            finished: false,
        };
        let inner = self.inner.clone();
        let result = tokio::task::spawn_blocking(move || {
            let _scope = scope;
            let _inner = inner;
            unsafe { invoke_plugin(call, free, &method, &input) }
        })
        .await
        .map_err(|err| PluginError::Join(err.to_string()));
        guard.finished = true;
        result?
    }

    pub async fn rpc<T: for<'de> Deserialize<'de>>(
        &self,
        cancellation: CancellationToken,
        method: &str,
        request: &impl Serialize,
    ) -> Result<T, PluginError> {
        let scope = self.open_callback(cancellation)?;
        self.rpc_with_scope(&scope, method, request).await
    }

    pub async fn rpc_with_scope<T: for<'de> Deserialize<'de>>(
        &self,
        scope: &CallbackScope,
        method: &str,
        request: &impl Serialize,
    ) -> Result<T, PluginError> {
        if !scope.belongs_to(&self.inner.context.callbacks) {
            return Err(PluginError::Call(
                "callback scope belongs to another plugin instance".into(),
            ));
        }
        let mut request = serde_json::to_value(request)?;
        if let Some(object) = request.as_object_mut() {
            object.insert("host_callback_id".into(), Value::String(scope.id().into()));
        }
        let response = self
            .call_in_scope(scope.clone(), method, &serde_json::to_vec(&request)?)
            .await?;
        let envelope: RpcEnvelope = serde_json::from_slice(&response)?;
        if !envelope.ok {
            return Err(envelope
                .error
                .unwrap_or_else(|| RpcError {
                    code: "plugin_error".into(),
                    message: "plugin returned an error".into(),
                    ..RpcError::default()
                })
                .into());
        }
        serde_json::from_value(envelope.result.unwrap_or(Value::Null)).map_err(PluginError::Json)
    }

    pub async fn register(
        &self,
        cancellation: CancellationToken,
        config_yaml: &[u8],
    ) -> Result<PluginRegistration, PluginError> {
        use base64::{Engine, engine::general_purpose::STANDARD};
        #[derive(Serialize)]
        struct Request {
            schema_version: u32,
            multi_auth_providers: bool,
            config_yaml: String,
        }
        let mut registration: PluginRegistration = self
            .rpc(
                cancellation,
                "plugin.register",
                &Request {
                    schema_version: RPC_SCHEMA_VERSION,
                    multi_auth_providers: true,
                    config_yaml: STANDARD.encode(config_yaml),
                },
            )
            .await?;
        if registration.schema_version > RPC_SCHEMA_VERSION {
            return Err(PluginError::Call(format!(
                "unsupported RPC schema {}",
                registration.schema_version
            )));
        }
        if registration.schema_version == 0 {
            registration.schema_version = 1;
        }
        Ok(registration)
    }

    /// Installs concrete owner-scoped host services and unload cleanup.
    pub fn bind_services(&self, services: &Arc<services::HostServices>) {
        *self
            .inner
            .services
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Arc::downgrade(services));
    }
    pub fn shutdown(&self) {
        if !self.inner.closed.swap(true, Ordering::AcqRel) {
            if let Some(services) = self
                .inner
                .services
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .and_then(std::sync::Weak::upgrade)
            {
                services.close_instance(self);
            }
            self.inner.context.closed.store(true, Ordering::Release);
            self.inner.context.callbacks.close();
            if let Some(shutdown) = self.inner.api.shutdown {
                let _ = catch_unwind(AssertUnwindSafe(|| unsafe { shutdown() }));
            }
        }
    }
}

#[derive(Deserialize)]
struct RpcEnvelope {
    ok: bool,
    #[serde(default)]
    result: Option<Value>,
    #[serde(default)]
    error: Option<RpcError>,
}
#[derive(Clone, Debug, Default, Deserialize, Serialize, Error)]
#[error("plugin RPC failed ({code}): {message}")]
pub struct RpcError {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub retryable: bool,
    #[serde(default)]
    pub http_status: u16,
    #[serde(default)]
    pub retry_after_seconds: Option<u64>,
    #[serde(default)]
    pub credential_scoped: bool,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PluginRegistration {
    #[serde(default)]
    pub schema_version: u32,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub capabilities: Value,
}

unsafe fn invoke_plugin(
    call: PluginCall,
    free: PluginFree,
    method: &CStr,
    request: &[u8],
) -> Result<Vec<u8>, PluginError> {
    let mut response = Buffer::default();
    let ptr = if request.is_empty() {
        ptr::null()
    } else {
        request.as_ptr()
    };
    let rc = catch_unwind(AssertUnwindSafe(|| unsafe {
        call(method.as_ptr(), ptr, request.len(), &mut response)
    }))
    .map_err(|_| PluginError::CallbackPanic)?;
    let output = if response.ptr.is_null() {
        Vec::new()
    } else if response.len > MAX_RPC_BYTES {
        Vec::new()
    } else {
        unsafe { std::slice::from_raw_parts(response.ptr, response.len) }.to_vec()
    };
    if !response.ptr.is_null() {
        let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
            free(response.ptr.cast(), response.len)
        }));
    }
    if response.len > MAX_RPC_BYTES {
        return Err(PluginError::Call("response exceeds size limit".into()));
    }
    if response.ptr.is_null() && response.len != 0 {
        return Err(PluginError::Call(
            "plugin returned a null buffer with nonzero length".into(),
        ));
    }
    if rc != 0 {
        if serde_json::from_slice::<RpcEnvelope>(&output).is_ok_and(|envelope| !envelope.ok) {
            return Ok(output);
        }
        return Err(PluginError::Call(format!(
            "plugin call returned {rc}: {}",
            String::from_utf8_lossy(&output)
        )));
    }
    Ok(output)
}

unsafe extern "C" fn host_call(
    host_ctx: *mut c_void,
    method: *const c_char,
    request: *const u8,
    len: usize,
    response: *mut Buffer,
) -> i32 {
    if response.is_null()
        || method.is_null()
        || len > MAX_RPC_BYTES
        || (len > 0 && request.is_null())
    {
        return 1;
    }
    unsafe {
        *response = Buffer::default();
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        let context_id = host_ctx as usize;
        let context = CONTEXTS.lock().ok()?.get(&context_id).cloned()?;
        if context.closed.load(Ordering::Acquire) {
            return Some(Err("plugin instance is closed".to_string()));
        }
        let method = unsafe { CStr::from_ptr(method) }.to_str().ok()?;
        let body = if len == 0 {
            &[][..]
        } else {
            unsafe { std::slice::from_raw_parts(request, len) }
        };
        let resolved = match context.callbacks.resolve(body) {
            Ok(invocation) => invocation,
            Err(error) => return Some(Err(error)),
        };
        if method == "host.context.done" || method == "host.context.wait" {
            let invocation = resolved.as_ref().map(|(_, invocation)| invocation.clone());
            let exists = invocation.is_some();
            let done = if let Some(invocation) = invocation {
                if method == "host.context.done" {
                    invocation.done()
                } else {
                    let request = serde_json::from_slice::<Value>(body).ok()?;
                    let millis = request
                        .get("timeout_ms")
                        .and_then(Value::as_i64)
                        .unwrap_or(0);
                    if millis < 0 {
                        return Some(Err("timeout_ms must be non-negative".into()));
                    }
                    invocation.wait((millis > 0).then(|| Duration::from_millis(millis as u64)))
                }
            } else {
                true
            };
            let mut result = serde_json::json!({"done":done});
            if done {
                result["reason"] = Value::String(if exists { "canceled" } else { "closed" }.into());
                result["error"] = Value::String(
                    if exists {
                        "context canceled"
                    } else {
                        "host callback context is closed"
                    }
                    .into(),
                );
            } else if method == "host.context.wait" {
                result["timed_out"] = Value::Bool(true);
            }
            return Some(Ok(serde_json::to_vec(
                &serde_json::json!({"ok":true,"result":result}),
            )
            .ok()?));
        }
        let callback_id = resolved.as_ref().map(|(id, _)| id.clone());
        if serde_json::from_slice::<Value>(body)
            .ok()
            .and_then(|body| {
                body.get("host_callback_id")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .is_some_and(|id| !id.is_empty())
            && resolved.is_none()
        {
            return Some(Err(
                "host callback context is closed or belongs to another instance".into(),
            ));
        }
        let resolved_context = resolved
            .as_ref()
            .and_then(|(_, invocation)| invocation.request_context.lock().ok()?.clone());
        let cancellation = resolved.map_or_else(CancellationToken::new, |(_, invocation)| {
            invocation.cancellation.clone()
        });
        Some((context.dispatcher)(
            HostCallContext {
                plugin_id: context.plugin_id.clone(),
                instance_id: context_id,
                callback_id,
                cancellation,
                request_context: resolved_context,
            },
            method,
            body,
        ))
    }));
    let Some(result) = result.ok().flatten() else {
        return 1;
    };
    let (bytes, status) = match result {
        Ok(bytes) => (bytes, 0),
        Err(message) => (json_error("host_callback_error", &message), 1),
    };
    if bytes.len() > MAX_RPC_BYTES {
        return 1;
    }
    if bytes.is_empty() {
        return status;
    }
    let mut boxed = bytes.into_boxed_slice();
    let ptr = boxed.as_mut_ptr();
    let len = boxed.len();
    let context_id = host_ctx as usize;
    let Ok(contexts) = CONTEXTS.lock() else {
        return 1;
    };
    let Some(context) = contexts.get(&context_id) else {
        return 1;
    };
    let Ok(mut allocations) = context.allocations.lock() else {
        return 1;
    };
    allocations.insert(ptr as usize, boxed);
    unsafe {
        *response = Buffer { ptr, len };
    }
    status
}

unsafe extern "C" fn host_free(ptr: *mut c_void, _len: usize) {
    if ptr.is_null() {
        return;
    }
    if let Ok(contexts) = CONTEXTS.lock() {
        for context in contexts.values() {
            if let Ok(mut allocations) = context.allocations.lock() {
                if allocations.remove(&(ptr as usize)).is_some() {
                    return;
                }
            }
        }
    }
}

pub fn json_error(code: &str, message: &str) -> Vec<u8> {
    serde_json::to_vec(
        &serde_json::json!({"ok": false, "error": {"code": code, "message": message}}),
    )
    .unwrap_or_default()
}
