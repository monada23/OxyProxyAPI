pub mod adapters;
pub mod body_patch;
mod callbacks;
pub(crate) mod config_digest;
pub mod executor;
pub mod interceptors;
mod loader;
pub mod scheduler;
use callbacks::CallbackRegistry;
pub use callbacks::CallbackScope;
pub use interceptors::{
    AfterAuthCapture, AfterAuthResult, CompletionOutcome, InterceptTermination, RequestCompletion,
    RequestInterceptors, STREAM_CHUNK_HEADER_INIT_INDEX, StreamChunkHistory,
    StreamChunkInterceptRequest, StreamChunkInterceptResponse, StreamInterception,
};

pub mod stream;
mod thinking;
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
        Arc, Condvar, LazyLock, Mutex, OnceLock,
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
const MAX_RPC_BYTES: usize = isize::MAX as usize;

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
    pub http_proxy: Option<Arc<str>>,
    model_stream_lifetimes: Option<(CancellationToken, CancellationToken)>,
}
pub type HostDispatcher =
    dyn Fn(HostCallContext, &str, &[u8]) -> Result<Vec<u8>, String> + Send + Sync + 'static;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ContextDone {
    Canceled,
    Closed,
}

struct Invocation {
    parent: CancellationToken,
    cancellation: CancellationToken,
    changed: Condvar,
    closed: Mutex<Option<ContextDone>>,
    stream_lifetime: OnceLock<CancellationToken>,
    request_context: Mutex<Option<Arc<crate::core::RequestContext>>>,
    http_proxy: Mutex<Option<Arc<str>>>,
}
impl Invocation {
    fn close(&self) {
        let mut closed = self.closed.lock().unwrap_or_else(|e| e.into_inner());
        if closed.is_none() {
            *closed = Some(self.status(*closed).unwrap_or(ContextDone::Closed));
        }
        self.cancellation.cancel();
        if let Some(stream_lifetime) = self.stream_lifetime.get() {
            stream_lifetime.cancel();
        }
        self.changed.notify_all();
    }
    fn model_stream_lifetime(&self) -> CancellationToken {
        let closed = self.closed.lock().unwrap_or_else(|e| e.into_inner());
        let lifetime = self.stream_lifetime.get_or_init(CancellationToken::new);
        if closed.is_some() {
            lifetime.cancel();
        }
        lifetime.clone()
    }
    fn wake(&self) {
        let _closed = self.closed.lock().unwrap_or_else(|e| e.into_inner());
        self.changed.notify_all();
    }
    fn status(&self, closed: Option<ContextDone>) -> Option<ContextDone> {
        if self.parent.is_cancelled() {
            Some(ContextDone::Canceled)
        } else {
            closed.or_else(|| {
                self.cancellation
                    .is_cancelled()
                    .then_some(ContextDone::Canceled)
            })
        }
    }
    fn done(&self) -> Option<ContextDone> {
        self.status(*self.closed.lock().unwrap_or_else(|e| e.into_inner()))
    }
    fn wait(&self, timeout: Option<Duration>) -> Option<ContextDone> {
        let closed = self.closed.lock().unwrap_or_else(|e| e.into_inner());
        let pending = |closed: &mut Option<ContextDone>| self.status(*closed).is_none();
        let closed = if let Some(timeout) = timeout {
            self.changed
                .wait_timeout_while(closed, timeout, pending)
                .unwrap_or_else(|e| e.into_inner())
                .0
        } else {
            self.changed
                .wait_while(closed, pending)
                .unwrap_or_else(|e| e.into_inner())
        };
        self.status(*closed)
    }
}

struct HostContext {
    plugin_id: Arc<str>,
    dispatcher: Arc<HostDispatcher>,
    callbacks: Arc<CallbackRegistry>,
    allocations: Mutex<HashMap<usize, Box<[u8]>>>,
    closed: AtomicBool,
    model_stream_lifetime: CancellationToken,
    _host_api: Box<HostApi>,
}
static NEXT_CONTEXT: AtomicUsize = AtomicUsize::new(1);
static CONTEXTS: LazyLock<Mutex<HashMap<usize, Arc<HostContext>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));
static RESIDENT_LIBRARIES: LazyLock<Mutex<Vec<Arc<Library>>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

struct NativeInner {
    calls: Mutex<NativeCalls>,
    lifecycle: Arc<tokio::sync::Mutex<()>>,
    id: Arc<str>,
    api: PluginApi,
    context_id: usize,
    context: Arc<HostContext>,
    _library: Arc<Library>,
    services: Mutex<Option<std::sync::Weak<services::HostServices>>>,
    closed: AtomicBool,
    shutdown_complete: CancellationToken,
}

#[derive(Default)]
struct NativeCalls {
    active: usize,
    shutdown_pending: bool,
}

struct NativeCallGuard(Arc<NativeInner>);
impl Drop for NativeCallGuard {
    fn drop(&mut self) {
        let shutdown = {
            let mut calls = self.0.calls.lock().unwrap_or_else(|e| e.into_inner());
            calls.active -= 1;
            calls.active == 0 && std::mem::take(&mut calls.shutdown_pending)
        };
        if shutdown {
            self.0.shutdown_abi();
        }
    }
}

impl NativeInner {
    fn shutdown_abi(&self) {
        if let Some(shutdown) = self.api.shutdown {
            let _ = catch_unwind(AssertUnwindSafe(|| unsafe { shutdown() }));
        }
        self.shutdown_complete.cancel();
    }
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
            model_stream_lifetime: CancellationToken::new(),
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
                calls: Mutex::new(NativeCalls::default()),
                lifecycle: Arc::new(tokio::sync::Mutex::new(())),
                id,
                api,
                context_id,
                context,
                _library: library,
                closed: AtomicBool::new(false),
                shutdown_complete: CancellationToken::new(),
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
        let _calls = self.inner.calls.lock().unwrap_or_else(|e| e.into_inner());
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
        if scope.cancellation().is_cancelled() {
            return Err(PluginError::Call("context canceled".into()));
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
        let lifecycle = if matches!(
            method.to_bytes(),
            b"plugin.register" | b"plugin.reconfigure" | b"plugin.quiesce" | b"plugin.shutdown"
        ) {
            Some(self.inner.lifecycle.clone().lock_owned().await)
        } else {
            None
        };
        let active_call = {
            let mut calls = self.inner.calls.lock().unwrap_or_else(|e| e.into_inner());
            if self.inner.closed.load(Ordering::Acquire) {
                return Err(PluginError::Closed);
            }
            calls.active += 1;
            NativeCallGuard(self.inner.clone())
        };
        let result = tokio::task::spawn_blocking(move || {
            // Physical lifecycle ownership survives a cancelled async waiter.
            let _lifecycle = lifecycle;
            let _active_call = active_call;
            if scope.cancellation().is_cancelled() {
                return Err(PluginError::Call("context canceled".into()));
            }
            let _scope = scope;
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
            // These CPA RPCs use the SDK request directly, without a callback wrapper.
            if matches!(
                method,
                "plugin.quiesce"
                    | "plugin.shutdown"
                    | "model.register"
                    | "model.static"
                    | "auth.identifier"
                    | "auth.parse"
                    | "frontend_auth.identifier"
                    | "frontend_auth.authenticate"
                    | "scheduler.continuity"
                    | "scheduler.pick.cancel"
                    | "executor.identifier"
                    | "request.translate"
                    | "request.normalize"
                    | "response.translate"
                    | "response.normalize_before"
                    | "response.normalize_after"
                    | "thinking.identifier"
                    | "usage.handle"
                    | "command_line.register"
                    | "command_line.execute"
                    | "management.register"
                    | "quota.identifier"
                    | "quota.describe"
            ) {
                object.remove("host_callback_id");
            } else {
                object.insert("host_callback_id".into(), Value::String(scope.id().into()));
            }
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
        self.lifecycle_registration(cancellation, "plugin.register", config_yaml)
            .await
            .0
    }

    pub(crate) async fn lifecycle_registration(
        &self,
        cancellation: CancellationToken,
        method: &str,
        config_yaml: &[u8],
    ) -> (Result<PluginRegistration, PluginError>, bool) {
        use base64::{Engine, engine::general_purpose::STANDARD};
        #[derive(Serialize)]
        struct Request {
            schema_version: u32,
            multi_auth_providers: bool,
            config_yaml: String,
        }
        let request = Request {
            schema_version: RPC_SCHEMA_VERSION,
            multi_auth_providers: true,
            config_yaml: STANDARD.encode(config_yaml),
        };
        let scope = match self.open_callback(cancellation) {
            Ok(scope) => scope,
            Err(error) => return (Err(error), false),
        };
        let response = match self
            .call_in_scope(
                scope,
                method,
                &serde_json::to_vec(&request).expect("JSON is serializable"),
            )
            .await
        {
            Ok(response) => response,
            Err(error) => return (Err(error), false),
        };
        let envelope: RpcEnvelope = match serde_json::from_slice(&response) {
            Ok(envelope) => envelope,
            Err(error) => return (Err(error.into()), true),
        };
        if !envelope.ok {
            return (
                Err(envelope
                    .error
                    .unwrap_or_else(|| RpcError {
                        code: "plugin_error".into(),
                        message: "plugin returned an error".into(),
                        ..RpcError::default()
                    })
                    .into()),
                false,
            );
        }
        let result = (|| {
            let mut registration: PluginRegistration =
                serde_json::from_value(envelope.result.unwrap_or(Value::Null))?;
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
        })();
        (result, true)
    }

    /// Installs concrete owner-scoped host services and unload cleanup.
    pub fn bind_services(&self, services: &Arc<services::HostServices>) {
        *self
            .inner
            .services
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(Arc::downgrade(services));
    }
    pub(crate) fn cancel_callbacks(&self) {
        self.inner.context.callbacks.close();
    }

    pub(crate) async fn wait_shutdown(&self) {
        self.inner.shutdown_complete.cancelled().await;
    }

    pub fn shutdown(&self) {
        {
            let _calls = self.inner.calls.lock().unwrap_or_else(|e| e.into_inner());
            if self.inner.closed.swap(true, Ordering::AcqRel) {
                return;
            }
            self.inner.context.closed.store(true, Ordering::Release);
            self.inner.context.model_stream_lifetime.cancel();
            self.inner.context.callbacks.close();
        }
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
        // The native task, not its async waiter, owns the final ABI release.
        let shutdown = {
            let mut calls = self.inner.calls.lock().unwrap_or_else(|e| e.into_inner());
            calls.shutdown_pending = calls.active != 0;
            calls.active == 0
        };
        if shutdown {
            self.inner.shutdown_abi();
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
    #[serde(default)]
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
    #[serde(default, deserialize_with = "deserialize_metadata")]
    pub metadata: Value,
    #[serde(default)]
    pub capabilities: Value,
}

fn deserialize_metadata<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Value, D::Error> {
    #[derive(Default, Deserialize)]
    #[serde(default, rename_all = "PascalCase")]
    struct Metadata {
        #[serde(alias = "name")]
        name: Option<String>,
        #[serde(alias = "version")]
        version: Option<String>,
        #[serde(alias = "author")]
        author: Option<String>,
        #[serde(rename = "GitHubRepository", alias = "githubrepository")]
        github_repository: Option<String>,
        #[serde(alias = "logo")]
        logo: Option<String>,
        #[serde(alias = "configfields")]
        config_fields: Option<Vec<Option<ConfigField>>>,
    }
    #[derive(Default, Deserialize)]
    #[serde(default, rename_all = "PascalCase")]
    struct ConfigField {
        #[serde(alias = "name")]
        name: Option<String>,
        #[serde(rename = "Type", alias = "type")]
        kind: Option<String>,
        #[serde(alias = "default")]
        default: Value,
        #[serde(alias = "enumvalues")]
        enum_values: Option<Vec<Option<String>>>,
        #[serde(alias = "description")]
        description: Option<String>,
    }
    let mut value = Value::deserialize(deserializer)?;
    if let Some(fields) = value.as_object_mut() {
        *fields = std::mem::take(fields)
            .into_iter()
            .map(|(name, value)| (name.to_ascii_lowercase(), value))
            .collect();
        if let Some(fields) = fields.get_mut("configfields").and_then(Value::as_array_mut) {
            for field in fields {
                if let Some(field) = field.as_object_mut() {
                    *field = std::mem::take(field)
                        .into_iter()
                        .map(|(name, value)| (name.to_ascii_lowercase(), value))
                        .collect();
                }
            }
        }
    }
    let metadata = serde_json::from_value::<Option<Metadata>>(value)
        .map_err(serde::de::Error::custom)?
        .unwrap_or_default();
    let fields = metadata.config_fields.map(|fields| fields.into_iter().map(|field| {
        let field = field.unwrap_or_default();
        serde_json::json!({
            "Name": field.name.unwrap_or_default(),
            "Type": field.kind.unwrap_or_default(),
            "Default": field.default,
            "EnumValues": field.enum_values.map(|values| values.into_iter().map(Option::unwrap_or_default).collect::<Vec<_>>()),
            "Description": field.description.unwrap_or_default(),
        })
    }).collect::<Vec<_>>());
    Ok(serde_json::json!({
        "Name": metadata.name.unwrap_or_default(),
        "Version": metadata.version.unwrap_or_default(),
        "Author": metadata.author.unwrap_or_default(),
        "GitHubRepository": metadata.github_repository.unwrap_or_default(),
        "Logo": metadata.logo.unwrap_or_default(),
        "ConfigFields": fields,
    }))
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
            return None;
        }
        let method = unsafe { CStr::from_ptr(method) }.to_str().ok()?;
        let body = if len == 0 {
            &[][..]
        } else {
            unsafe { std::slice::from_raw_parts(request, len) }
        };
        if method == "host.context.done" || method == "host.context.wait" {
            #[derive(Deserialize)]
            struct ContextRequest<'a> {
                host_callback_id: Option<&'a str>,
                timeout_ms: Option<i64>,
            }
            let request = match serde_json::from_slice::<ContextRequest<'_>>(body) {
                Ok(request) => request,
                Err(error) => return Some(Err(error.to_string())),
            };
            let millis = request.timeout_ms.unwrap_or(0);
            if method == "host.context.wait" && millis < 0 {
                return Some(Err("timeout_ms must be non-negative".into()));
            }
            let id = request.host_callback_id.unwrap_or_default().trim();
            if id.is_empty() {
                return Some(Err("host_callback_id is required".into()));
            }
            let invocation = match context.callbacks.lookup(id) {
                Ok(invocation) => invocation,
                Err(error) => return Some(Err(error)),
            };
            if invocation.is_none() {
                let contexts = CONTEXTS.lock().ok()?;
                for (owner, candidate) in contexts.iter() {
                    if *owner != context_id && candidate.callbacks.lookup(id).ok()?.is_some() {
                        return Some(Err(if candidate.plugin_id == context.plugin_id {
                            "host callback ID does not belong to the calling plugin instance"
                        } else {
                            "host callback ID does not belong to the calling plugin"
                        }
                        .into()));
                    }
                }
            }
            let done = match invocation {
                None => Some(ContextDone::Closed),
                Some(invocation) if method == "host.context.done" => invocation.done(),
                Some(invocation) => invocation.wait((millis > 0).then(|| {
                    Duration::from_millis((millis as u64).min(i64::MAX as u64 / 1_000_000))
                })),
            };
            let mut result = serde_json::json!({"done":done.is_some()});
            if let Some(done) = done {
                let (reason, error) = match done {
                    ContextDone::Canceled => ("canceled", "context canceled"),
                    ContextDone::Closed => ("closed", "host callback context is closed"),
                };
                result["reason"] = Value::String(reason.into());
                result["error"] = Value::String(error.into());
            } else if method == "host.context.wait" {
                result["timed_out"] = Value::Bool(true);
            }
            return Some(Ok(serde_json::to_vec(
                &serde_json::json!({"ok":true,"result":result}),
            )
            .ok()?));
        }
        let body = if matches!(method, "host.auth.list" | "host.auth.models")
            && std::str::from_utf8(body).is_ok_and(|body| body.trim().is_empty())
        {
            b"{}"
        } else {
            body
        };
        let request = match serde_json::from_slice::<Value>(body) {
            Ok(request) => request,
            Err(error) => return Some(Err(error.to_string())),
        };
        let id = request["host_callback_id"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let validates_callback = matches!(
            method,
            "host.http.operation_open"
                | "host.http.do"
                | "host.http.do_stream"
                | "host.model.execute_stream"
        );
        let resolves_callback =
            validates_callback || matches!(method, "host.log" | "host.model.execute");
        let resolved = if resolves_callback && !id.is_empty() {
            match context.callbacks.lookup(&id) {
                Ok(invocation) => invocation.map(|invocation| (id.clone(), invocation)),
                Err(error) => return Some(Err(error)),
            }
        } else {
            None
        };
        drop(request);
        if validates_callback && !id.is_empty() && resolved.is_none() {
            let contexts = CONTEXTS.lock().ok()?;
            for (owner, candidate) in contexts.iter() {
                if *owner != context_id && candidate.callbacks.lookup(&id).ok()?.is_some() {
                    return Some(Err(if candidate.plugin_id == context.plugin_id {
                        "host callback ID does not belong to the calling plugin instance"
                    } else {
                        "host callback ID does not belong to the calling plugin"
                    }
                    .into()));
                }
            }
            return Some(Err(
                "host callback context is closed or belongs to another instance".into(),
            ));
        }
        let callback_id = resolved.as_ref().map(|(id, _)| id.clone());
        let resolved_context = resolved
            .as_ref()
            .and_then(|(_, invocation)| invocation.request_context.lock().ok()?.clone());
        let http_proxy = resolved
            .as_ref()
            .and_then(|(_, invocation)| invocation.http_proxy.lock().ok()?.clone());
        let model_stream_lifetimes = (method == "host.model.execute_stream").then(|| {
            let instance = &context.model_stream_lifetime;
            let stream = resolved.as_ref().map_or_else(
                || instance.clone(),
                |(_, scope)| scope.model_stream_lifetime(),
            );
            (instance.clone(), stream)
        });
        let cancellation = resolved
            .as_ref()
            .map_or_else(CancellationToken::new, |(_, invocation)| {
                invocation.cancellation.clone()
            });
        Some((context.dispatcher)(
            HostCallContext {
                plugin_id: context.plugin_id.clone(),
                instance_id: context_id,
                callback_id,
                cancellation,
                request_context: resolved_context,
                http_proxy,
                model_stream_lifetimes,
            },
            method,
            body,
        ))
    }));
    let Some(result) = result.ok().flatten() else {
        return 1;
    };
    let bytes = result.unwrap_or_else(|message| json_error("host_call_failed", &message));
    if bytes.len() > MAX_RPC_BYTES {
        return 1;
    }
    if bytes.is_empty() {
        return 0;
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
    0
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
