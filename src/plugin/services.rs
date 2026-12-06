//! Concrete schema-11 host services. Native code never receives ledger or client-key authority.
use super::{HostCallContext, HostDispatcher, NativePlugin, adapters::PluginAdapter};
use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedRequest,
        RequestContext,
    },
    registry::{ModelRegistry, catalog::Catalogs},
    runtime::{backends::Authority, credentials::Credentials},
    scheduler::Scheduler,
    transport::{
        ConnectionPool, ProxyConfig, TlsConfig, Transport, TransportProfile, TransportRequest,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::StreamExt;
use http::{HeaderMap, HeaderName, HeaderValue, Method};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, RwLock, Weak},
    time::Instant,
};
use tokio::{
    runtime::Handle,
    sync::{Mutex as AsyncMutex, mpsc},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub type ExecutionFuture<'a> =
    Pin<Box<dyn Future<Output = Result<ExecutionResponse, ExecutionError>> + Send + 'a>>;

/// The coordinator implements this boundary; every call must retain context.scope
/// and re-admit/reselect normally, including nested plugin-originated executions.
pub trait ScopedExecutor: Send + Sync {
    fn execute(
        &self,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> ExecutionFuture<'_>;
    fn count_tokens(
        &self,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> ExecutionFuture<'_>;
    fn http_request(
        &self,
        request: PreparedRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> ExecutionFuture<'_>;
}

pub struct ConfigService {
    snapshot: RwLock<Arc<Value>>,
    authority: Option<Arc<Authority>>,
    saving: AsyncMutex<()>,
}
impl ConfigService {
    pub fn new(snapshot: Arc<Value>, authority: Arc<Authority>) -> Self {
        Self {
            snapshot: RwLock::new(snapshot),
            authority: Some(authority),
            saving: AsyncMutex::new(()),
        }
    }
    /// Home owns configuration; its plugin host never persists a local substitute.
    pub fn home(snapshot: Arc<Value>) -> Self {
        Self {
            snapshot: RwLock::new(snapshot),
            authority: None,
            saving: AsyncMutex::new(()),
        }
    }
    pub fn publish(&self, snapshot: Arc<Value>) {
        *self.snapshot.write().unwrap_or_else(|e| e.into_inner()) = snapshot;
    }
    pub fn snapshot(&self) -> Arc<Value> {
        self.snapshot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
    pub async fn save(&self, snapshot: Arc<Value>, yaml: &[u8]) -> Result<(), String> {
        let _saving = self.saving.lock().await;
        self.authority
            .as_ref()
            .ok_or_else(|| "Home controls configuration persistence".to_owned())?
            .save_config(yaml)
            .await
            .map_err(|e| e.to_string())?;
        *self.snapshot.write().unwrap_or_else(|e| e.into_inner()) = snapshot;
        Ok(())
    }
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct Owner {
    plugin: Arc<str>,
    instance: usize,
}
impl From<&HostCallContext> for Owner {
    fn from(context: &HostCallContext) -> Self {
        Self {
            plugin: context.plugin_id.clone(),
            instance: context.instance_id,
        }
    }
}
struct Operation {
    owner: Owner,
    cancel: CancellationToken,
    used: bool,
}
struct HostStream {
    owner: Owner,
    cancel: CancellationToken,
    receiver: AsyncMutex<mpsc::Receiver<Result<Bytes, String>>>,
    operation: Option<String>,
    model: bool,
}
struct Caller {
    owner: Owner,
    context: Arc<RequestContext>,
}
/// A caller handle is valid only while its issuing request remains alive.
pub struct CallerScope {
    id: String,
    services: Weak<HostServices>,
}
impl CallerScope {
    pub fn id(&self) -> &str {
        &self.id
    }
}
impl Drop for CallerScope {
    fn drop(&mut self) {
        if let Some(services) = self.services.upgrade() {
            services
                .callers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.id);
        }
    }
}

pub struct HostServices {
    pub credentials: Option<Arc<Credentials>>,
    pub registry: Arc<ModelRegistry>,
    pub catalogs: Arc<Catalogs>,
    pub scheduler: Arc<Scheduler>,
    pub kv: Option<super::kv::KvService>,
    pub config: ConfigService,
    pub executor: Option<Arc<dyn ScopedExecutor>>,
    pub transport: Arc<Transport>,
    runtime: Handle,
    streams: Mutex<HashMap<String, Arc<HostStream>>>,
    operations: Mutex<HashMap<String, Operation>>,
    callers: Mutex<HashMap<String, Caller>>,
}
impl HostServices {
    pub fn new(
        credentials: impl Into<Option<Arc<Credentials>>>,
        registry: Arc<ModelRegistry>,
        catalogs: Arc<Catalogs>,
        scheduler: Arc<Scheduler>,
        kv: super::kv::KvService,
        config: ConfigService,
        executor: Arc<dyn ScopedExecutor>,
        transport: Arc<Transport>,
        runtime: Handle,
    ) -> Arc<Self> {
        Arc::new(Self {
            credentials: credentials.into(),
            registry,
            catalogs,
            scheduler,
            kv: Some(kv),
            config,
            executor: Some(executor),
            transport,
            runtime,
            streams: Mutex::new(HashMap::new()),
            operations: Mutex::new(HashMap::new()),
            callers: Mutex::new(HashMap::new()),
        })
    }
    pub fn bootstrap(config: Arc<Value>, transport: Arc<Transport>) -> Result<Arc<Self>, String> {
        Ok(Arc::new(Self {
            credentials: None,
            registry: Arc::new(ModelRegistry::default()),
            catalogs: Arc::new(Catalogs::embedded().map_err(|error| error.to_string())?),
            scheduler: Arc::new(Scheduler::default()),
            kv: None,
            config: ConfigService::home(config),
            executor: None,
            transport,
            runtime: Handle::current(),
            streams: Mutex::new(HashMap::new()),
            operations: Mutex::new(HashMap::new()),
            callers: Mutex::new(HashMap::new()),
        }))
    }
    pub fn load_plugin(
        self: &Arc<Self>,
        id: impl Into<Arc<str>>,
        path: impl AsRef<std::path::Path>,
    ) -> Result<(NativePlugin, Arc<super::stream::StreamBridge>), super::PluginError> {
        let bridge = super::stream::StreamBridge::new(self.runtime.clone(), self.dispatcher());
        let plugin = NativePlugin::load(id, path, bridge.dispatcher())?;
        plugin.bind_services(self);
        Ok((plugin, bridge))
    }
    /// Compose this with StreamBridge::new to service host.stream.emit/close.
    pub fn dispatcher(self: &Arc<Self>) -> Arc<HostDispatcher> {
        let services = self.clone();
        Arc::new(move |context, method, bytes| {
            let result = services
                .runtime
                .block_on(services.call(context, method, bytes));
            match result {
                Ok(value) => serde_json::to_vec(&json!({"ok":true,"result":value})).map_err(|e| e.to_string()),
                Err(error) => serde_json::to_vec(&json!({"ok":false,"error":{"code":"host_call_failed","message":error.message,"http_status":error.status}})).map_err(|e| e.to_string()),
            }
        })
    }
    pub fn bind_caller(
        self: &Arc<Self>,
        plugin: &NativePlugin,
        context: Arc<RequestContext>,
    ) -> CallerScope {
        let id = Uuid::new_v4().to_string();
        self.callers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                id.clone(),
                Caller {
                    owner: Owner {
                        plugin: Arc::from(plugin.id()),
                        instance: plugin.instance_id(),
                    },
                    context,
                },
            );
        CallerScope {
            id,
            services: Arc::downgrade(self),
        }
    }
    /// Call before logical unload; other instances of the same plugin are unaffected.
    pub fn close_instance(&self, plugin: &NativePlugin) {
        let owner = Owner {
            plugin: Arc::from(plugin.id()),
            instance: plugin.instance_id(),
        };
        self.operations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, entry| {
                if entry.owner == owner {
                    entry.cancel.cancel();
                    false
                } else {
                    true
                }
            });
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, entry| {
                if entry.owner == owner {
                    entry.cancel.cancel();
                    false
                } else {
                    true
                }
            });
        self.callers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, entry| entry.owner != owner);
    }
    pub async fn publish_usage(
        plugins: &[Arc<PluginAdapter>],
        record: &UsageRecord,
        cancel: CancellationToken,
    ) {
        for adapter in plugins {
            if adapter.is_active()
                && adapter
                    .registration
                    .capabilities
                    .get("usage_plugin")
                    .and_then(Value::as_bool)
                    == Some(true)
            {
                match serde_json::to_value(record) {
                    Ok(mut value) => {
                        let mut detail = serde_json::Map::new();
                        for (name, native) in [
                            ("input_tokens", "InputTokens"),
                            ("output_tokens", "OutputTokens"),
                            ("reasoning_tokens", "ReasoningTokens"),
                            ("cached_tokens", "CachedTokens"),
                            ("cache_read_tokens", "CacheReadTokens"),
                            ("cache_creation_tokens", "CacheCreationTokens"),
                            ("total_tokens", "TotalTokens"),
                            ("cache_creation_5m_tokens", "CacheCreation5mTokens"),
                            ("cache_creation_1h_tokens", "CacheCreation1hTokens"),
                            ("text_input_tokens", "TextInputTokens"),
                            ("image_input_tokens", "ImageInputTokens"),
                            ("audio_input_tokens", "AudioInputTokens"),
                            ("video_input_tokens", "VideoInputTokens"),
                            ("file_input_tokens", "FileInputTokens"),
                            ("cached_text_tokens", "CachedTextTokens"),
                            ("cached_image_tokens", "CachedImageTokens"),
                            ("cached_audio_tokens", "CachedAudioTokens"),
                            ("text_output_tokens", "TextOutputTokens"),
                            ("image_output_tokens", "ImageOutputTokens"),
                            ("audio_output_tokens", "AudioOutputTokens"),
                        ] {
                            let count = record.detail.get(name).cloned().unwrap_or_else(|| {
                                if matches!(
                                    name,
                                    "input_tokens"
                                        | "output_tokens"
                                        | "reasoning_tokens"
                                        | "cached_tokens"
                                        | "cache_read_tokens"
                                        | "cache_creation_tokens"
                                        | "total_tokens"
                                ) {
                                    0.into()
                                } else {
                                    Value::Null
                                }
                            });
                            detail.insert(native.to_owned(), count);
                        }
                        value["Detail"] = Value::Object(detail);
                        value["Latency"] = record.latency.saturating_mul(1_000_000).into();
                        value["TTFT"] = record.ttft.saturating_mul(1_000_000).into();
                        value["Failure"] = json!({"StatusCode":record.failure.get("StatusCode").and_then(Value::as_i64).unwrap_or_default(),"Body":record.failure.get("Body").and_then(Value::as_str).unwrap_or_default()});
                        if let Err(error) =
                            adapter.invoke(cancel.clone(), "usage.handle", value).await
                        {
                            adapter.report_failure(&error);
                        }
                    }
                    Err(error) => tracing::warn!(%error, "invalid plugin usage record"),
                }
            }
        }
    }
    async fn call(
        &self,
        context: HostCallContext,
        method: &str,
        bytes: &[u8],
    ) -> Result<Value, ServiceError> {
        if context.cancellation.is_cancelled() {
            return Err(ServiceError::new(499, "callback canceled"));
        }
        let owner = Owner::from(&context);
        match method {
            "host.log" => {
                let req: LogRequest = decode(bytes)?;
                let message = if req.message.trim().is_empty() {
                    "plugin log"
                } else {
                    req.message.trim()
                };
                let level = req.level.trim().to_ascii_lowercase();
                let enabled = match level.as_str() {
                    "trace" => tracing::enabled!(tracing::Level::TRACE),
                    "info" => tracing::enabled!(tracing::Level::INFO),
                    "warn" | "warning" => tracing::enabled!(tracing::Level::WARN),
                    "error" => tracing::enabled!(tracing::Level::ERROR),
                    _ => tracing::enabled!(tracing::Level::DEBUG),
                };
                if !enabled {
                    return Ok(json!({}));
                }
                let fields = serde_json::to_string(&req.fields)
                    .map_err(|_| ServiceError::new(400, "invalid log fields"))?;
                let request_id = context
                    .request_context
                    .as_ref()
                    .map(|request| request.request_id.to_string())
                    .unwrap_or_default();
                match level.as_str() {
                    "trace" => {
                        tracing::trace!(plugin_id = %context.plugin_id, request_id = %request_id, app_fields = %fields, "{message}")
                    }
                    "info" => {
                        tracing::info!(plugin_id = %context.plugin_id, request_id = %request_id, app_fields = %fields, "{message}")
                    }
                    "warn" | "warning" => {
                        tracing::warn!(plugin_id = %context.plugin_id, request_id = %request_id, app_fields = %fields, "{message}")
                    }
                    "error" => {
                        tracing::error!(plugin_id = %context.plugin_id, request_id = %request_id, app_fields = %fields, "{message}")
                    }
                    _ => {
                        tracing::debug!(plugin_id = %context.plugin_id, request_id = %request_id, app_fields = %fields, "{message}")
                    }
                }
                Ok(json!({}))
            }
            "host.auth.list" => {
                let _: Value = decode(bytes)?;
                let mut files: Vec<_> = self
                    .credential_snapshot()
                    .iter()
                    .filter(|auth| allowed(context.request_context.as_deref(), auth))
                    .filter_map(|auth| auth_entry(auth))
                    .collect();
                files.sort_by(|a, b| {
                    a["name"]
                        .as_str()
                        .unwrap_or("")
                        .to_lowercase()
                        .cmp(&b["name"].as_str().unwrap_or("").to_lowercase())
                });
                Ok(json!({"files":files}))
            }
            "host.auth.get" | "host.auth.get_runtime" => {
                let req: AuthIndexRequest = decode(bytes)?;
                let auth = self.auth(&req.auth_index, context.request_context.as_deref())?;
                if method.ends_with("get_runtime") {
                    return Ok(
                        json!({"auth":auth_entry(&auth).ok_or_else(|| ServiceError::new(404,"auth runtime info not found"))?}),
                    );
                }
                if self.credentials.is_none() {
                    return Err(ServiceError::new(404, "auth file path not found"));
                }
                let path = auth
                    .attributes
                    .get("path")
                    .filter(|path| !path.trim().is_empty())
                    .ok_or_else(|| ServiceError::new(404, "auth file path not found"))?;
                let raw = tokio::fs::read(path)
                    .await
                    .map_err(|e| ServiceError::new(500, e.to_string()))?;
                let value: Value = serde_json::from_slice(&raw)
                    .map_err(|e| ServiceError::new(500, e.to_string()))?;
                Ok(
                    json!({"auth_index":auth.auth_index,"name":auth.file_name,"path":path,"json":value}),
                )
            }
            "host.auth.save" => {
                let credentials = self.credentials.as_ref().ok_or_else(|| {
                    ServiceError::new(503, "Home does not expose physical auth persistence")
                })?;
                let req: AuthSaveRequest = decode(bytes)?;
                crate::runtime::credentials::validate_file_name(&req.name)
                    .map_err(|e| ServiceError::new(400, e.to_string()))?;
                if !req.json.is_object() {
                    return Err(ServiceError::new(400, "auth JSON must be an object"));
                }
                if let Some(scope) = context.request_context.as_deref() {
                    // A scoped request may update its existing credential, never create a new authority.
                    let snapshot = self.credential_snapshot();
                    let existing = snapshot
                        .iter()
                        .find(|auth| auth.file_name.as_ref() == req.name)
                        .ok_or_else(|| {
                            ServiceError::new(403, "scoped callback cannot create credentials")
                        })?;
                    if !allowed(Some(scope), existing) {
                        return Err(ServiceError::new(403, "credential is outside caller scope"));
                    }
                    if req
                        .json
                        .get("type")
                        .and_then(Value::as_str)
                        .is_some_and(|provider| provider != existing.provider.as_ref())
                    {
                        return Err(ServiceError::new(
                            403,
                            "scoped callback cannot change provider",
                        ));
                    }
                }
                let encoded = serde_json::to_vec(&req.json)
                    .map_err(|e| ServiceError::new(400, e.to_string()))?;
                crate::runtime::credentials::synthesize_file(
                    credentials.directory(),
                    &credentials.directory().join(&req.name),
                    &encoded,
                )
                .map_err(|e| ServiceError::new(400, e.to_string()))?
                .ok_or_else(|| ServiceError::new(400, "auth JSON did not produce a credential"))?;
                credentials
                    .save_authoritative(&req.name, &req.json)
                    .await
                    .map_err(|e| ServiceError::new(500, e.to_string()))?;
                Ok(
                    json!({"name":req.name,"path":credentials.directory().join(&req.name).to_string_lossy()}),
                )
            }
            "host.auth.models" => {
                let req: AuthIndexRequest = decode(bytes)?;
                let snapshot = self.credential_snapshot();
                let auths: Vec<_> = if req.auth_index.trim().is_empty() {
                    snapshot
                        .iter()
                        .filter(|auth| allowed(context.request_context.as_deref(), auth))
                        .cloned()
                        .collect()
                } else {
                    vec![self.auth(&req.auth_index, context.request_context.as_deref())?]
                };
                let mut credentials: Vec<_> = auths.iter().map(|auth| json!({"id":auth.id,"auth_index":auth.auth_index,"provider":auth.provider,"models":self.registry.models_for_credential(&auth.id).map(|(_,models)| models.iter().map(|model| model.id.clone()).collect::<Vec<_>>()).unwrap_or_default()})).collect();
                credentials.sort_by(|a, b| {
                    a["id"]
                        .as_str()
                        .unwrap_or("")
                        .to_lowercase()
                        .cmp(&b["id"].as_str().unwrap_or("").to_lowercase())
                });
                Ok(json!({"credentials":credentials}))
            }
            "host.routing.reset_cooldown" => {
                let req: AuthIndexRequest = decode(bytes)?;
                let auth = self.auth(&req.auth_index, context.request_context.as_deref())?;
                let models: Vec<_> = self
                    .scheduler
                    .cooldowns(Instant::now())
                    .into_iter()
                    .filter(|record| record.credential_id == auth.id)
                    .map(|record| record.model)
                    .collect();
                if !self.scheduler.reset_cooldown(&auth.id, None) {
                    return Err(ServiceError::new(404, "credential not found"));
                }
                Ok(json!({"auth_index":auth.auth_index,"models":models}))
            }
            "host.affinity.lookup" => {
                let req: AffinityRequest = decode(bytes)?;
                if req.provider.trim().is_empty()
                    || req.model.trim().is_empty()
                    || req.session_id.trim().is_empty()
                {
                    return Err(ServiceError::new(
                        400,
                        "provider, model and session_id are required",
                    ));
                }
                let scope = context
                    .request_context
                    .as_ref()
                    .map(|context| context.scope.clone())
                    .unwrap_or_default();
                let session = if let Some(bound) = &context.request_context {
                    bound
                        .session_id
                        .as_deref()
                        .filter(|session| *session == req.session_id.trim())
                        .ok_or_else(|| ServiceError::new(403, "session is outside caller scope"))?
                } else {
                    req.session_id.trim()
                };
                let observed = chrono::Utc::now();
                let lookup = self.scheduler.lookup_affinity_for_caller(
                    req.provider.trim(),
                    req.model.trim(),
                    session,
                    context
                        .request_context
                        .as_ref()
                        .map_or("", |context| &context.caller_scope),
                    &scope,
                    Instant::now(),
                );
                match lookup.credential {
                    Some(auth) => Ok(
                        json!({"status":lookup.status,"auth_index":auth.auth_index,"observed_at":observed,"disabled":auth.disabled || auth.status.as_ref() == "disabled","unavailable":auth.unavailable || auth.status.as_ref() == "error"}),
                    ),
                    None => Ok(json!({"status":lookup.status,"observed_at":observed})),
                }
            }
            "host.http.operation_open" => {
                let _: Value = decode(bytes)?;
                let id = Uuid::new_v4().to_string();
                self.operations
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .insert(
                        id.clone(),
                        Operation {
                            owner,
                            cancel: context.cancellation.child_token(),
                            used: false,
                        },
                    );
                Ok(json!({"operation_id":id}))
            }
            "host.http.cancel" => {
                let req: OperationRequest = decode(bytes)?;
                if req.operation_id.trim().is_empty() {
                    return Err(ServiceError::new(400, "host http operation id is required"));
                }
                let mut operations = self.operations.lock().unwrap_or_else(|e| e.into_inner());
                if operations
                    .get(req.operation_id.trim())
                    .is_some_and(|entry| entry.owner == owner)
                {
                    if let Some(entry) = operations.remove(req.operation_id.trim()) {
                        entry.cancel.cancel();
                    }
                }
                drop(operations);
                self.streams
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .retain(|_, stream| {
                        if stream.owner == owner
                            && stream.operation.as_deref() == Some(req.operation_id.trim())
                        {
                            stream.cancel.cancel();
                            false
                        } else {
                            true
                        }
                    });
                Ok(json!({}))
            }
            "host.http.stream_read" | "host.model.stream_read" => {
                let req: StreamRequest = decode(bytes)?;
                let stream = self
                    .streams
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&req.stream_id)
                    .filter(|entry| {
                        entry.owner == owner && entry.model == method.starts_with("host.model.")
                    })
                    .cloned()
                    .ok_or_else(|| {
                        ServiceError::new(404, "stream is not open for this instance")
                    })?;
                let mut receiver = stream.receiver.lock().await;
                let chunk = tokio::select! { _ = context.cancellation.cancelled() => return Err(ServiceError::new(499,"callback canceled")), _ = stream.cancel.cancelled() => None, chunk = receiver.recv() => chunk };
                let response = match chunk {
                    Some(Ok(payload)) => {
                        json!({"payload":STANDARD.encode(payload),"error":"","done":false})
                    }
                    Some(Err(error)) => json!({"payload":"","error":error,"done":true}),
                    None => json!({"payload":"","error":"","done":true}),
                };
                if response["done"] == true {
                    self.finish_stream(&req.stream_id, &owner, method.starts_with("host.model."));
                }
                Ok(response)
            }
            "host.http.stream_close" | "host.model.stream_close" => {
                let req: StreamRequest = decode(bytes)?;
                self.finish_stream(&req.stream_id, &owner, method.starts_with("host.model."));
                Ok(json!({}))
            }
            "host.http.do" | "host.http.do_stream" => {
                let mut req: HttpRequest = decode(bytes)?;
                if let Some(mut nested) = req.request.take() {
                    if nested.wire_profile.is_none() {
                        nested.wire_profile = req.wire_profile.take();
                    }
                    nested.operation_id = req.operation_id;
                    req = *nested;
                }
                let cancel =
                    self.acquire_operation(&owner, &req.operation_id, &context.cancellation)?;
                let result = self
                    .http(req, context.request_context.as_deref(), cancel.clone())
                    .await;
                match result {
                    Ok(response) if method.ends_with("do_stream") => {
                        Ok(self.open_stream(owner, response, cancel, operation_id(bytes)?, false))
                    }
                    Ok(response) => {
                        let result = collect_response(response, false, &cancel).await;
                        self.finish_operation(bytes, &owner);
                        result
                    }
                    Err(error) => {
                        self.finish_operation(bytes, &owner);
                        Err(error)
                    }
                }
            }
            "host.model.execute" | "host.model.execute_stream" => {
                let executor = self
                    .executor
                    .as_ref()
                    .ok_or_else(|| ServiceError::new(503, "host model executor is unavailable"))?;
                let req: ModelRequest = decode(bytes)?;
                if method == "host.model.execute" && req.stream {
                    return Err(ServiceError::new(
                        400,
                        "host.model.execute requires stream=false",
                    ));
                }
                if !req.proxy_url.trim().is_empty() {
                    let proxy = url::Url::parse(req.proxy_url.trim())
                        .map_err(|_| ServiceError::new(400, "invalid proxy_url"))?;
                    if !matches!(proxy.scheme(), "http" | "https" | "socks5" | "socks5h")
                        || proxy.host_str().is_none()
                    {
                        return Err(ServiceError::new(400, "invalid proxy_url"));
                    }
                }
                let inherited = self.resolve_caller(&context, &req.caller_scope)?;
                if !req.forced_provider.is_empty()
                    && inherited
                        .scope
                        .providers
                        .as_ref()
                        .is_some_and(|providers| !providers.contains(req.forced_provider.as_str()))
                {
                    return Err(ServiceError::new(403, "provider is outside caller scope"));
                }
                if !req.auth_id.is_empty() {
                    let snapshot = self.credential_snapshot();
                    let auth = snapshot
                        .iter()
                        .find(|auth| auth.id.as_ref() == req.auth_id)
                        .ok_or_else(|| ServiceError::new(404, "credential not found"))?;
                    if !allowed(Some(&inherited), auth) {
                        return Err(ServiceError::new(403, "credential is outside caller scope"));
                    }
                }
                let mut metadata = BTreeMap::new();
                metadata.insert(
                    "skip_interceptor_plugin_id".into(),
                    json!(context.plugin_id),
                );
                metadata.insert("skip_router_plugin_id".into(), json!(context.plugin_id));
                metadata.insert("forced_provider".into(), json!(req.forced_provider));
                metadata.insert("auth_id".into(), json!(req.auth_id));
                metadata.insert("alt".into(), json!(req.alt));
                let body = Bytes::from(
                    STANDARD
                        .decode(req.body)
                        .map_err(|e| ServiceError::new(400, e.to_string()))?,
                );
                let request = ExecutionRequest {
                    model: Arc::from(req.model),
                    payload: body.clone(),
                    original_payload: body,
                    source_format: Arc::from(req.entry_protocol),
                    response_format: Arc::from(req.exit_protocol),
                    stream: method.ends_with("execute_stream"),
                    operation: Arc::from("generate"),
                    method: Method::POST,
                    path: Arc::from(req.path),
                    headers: headers_in(req.headers)?,
                    query: req
                        .query
                        .into_iter()
                        .flat_map(|(name, values)| {
                            values.into_iter().map(move |value| (name.clone(), value))
                        })
                        .collect(),
                    metadata,
                    proxy_override: (!req.proxy_url.trim().is_empty())
                        .then(|| Arc::from(req.proxy_url.trim())),
                };
                let mut inherited = (*inherited).clone();
                if let Some(hooks) = &inherited.translation_hooks {
                    inherited.translation_hooks = Some(Arc::new(hooks.except(&context.plugin_id)));
                }
                let cancel = context.cancellation.child_token();
                let response = executor
                    .execute(request, Arc::new(inherited), cancel.clone())
                    .await
                    .map_err(ServiceError::from)?;
                if method.ends_with("execute_stream") {
                    Ok(self.open_stream(owner, response, cancel, None, true))
                } else {
                    collect_response(response, true, &cancel).await
                }
            }
            _ => Err(ServiceError::new(
                400,
                format!("unsupported host callback {method}"),
            )),
        }
    }
    fn credential_snapshot(&self) -> Arc<[Arc<CredentialSnapshot>]> {
        let mut credentials: BTreeMap<_, _> = self
            .credentials
            .as_ref()
            .map(|files| {
                files
                    .snapshot()
                    .iter()
                    .map(|auth| (auth.id.clone(), auth.clone()))
                    .collect()
            })
            .unwrap_or_default();
        for auth in self.scheduler.credentials() {
            credentials.insert(auth.id.clone(), auth);
        }
        credentials.into_values().collect()
    }
    fn auth(
        &self,
        index: &str,
        context: Option<&RequestContext>,
    ) -> Result<Arc<CredentialSnapshot>, ServiceError> {
        if index.trim().is_empty() {
            return Err(ServiceError::new(400, "auth_index is required"));
        }
        self.credential_snapshot()
            .iter()
            .find(|auth| auth.auth_index.as_ref() == index.trim() && allowed(context, auth))
            .cloned()
            .ok_or_else(|| ServiceError::new(404, "auth not found for auth_index"))
    }
    fn resolve_caller(
        &self,
        context: &HostCallContext,
        id: &str,
    ) -> Result<Arc<RequestContext>, ServiceError> {
        if id.trim().is_empty() {
            return context.request_context.clone().ok_or_else(|| {
                ServiceError::new(403, "host model execution requires a trusted caller scope")
            });
        }
        let callers = self.callers.lock().unwrap_or_else(|e| e.into_inner());
        let caller = callers
            .get(id.trim())
            .filter(|entry| entry.owner == Owner::from(context))
            .ok_or_else(|| {
                ServiceError::new(403, "caller scope is closed or belongs to another instance")
            })?;
        if let Some(active) = &context.request_context {
            if active.access != caller.context.access
                || active.caller_scope != caller.context.caller_scope
                || active.scope.providers != caller.context.scope.providers
                || active.scope.credentials != caller.context.scope.credentials
            {
                return Err(ServiceError::new(
                    403,
                    "caller scope does not match callback scope",
                ));
            }
        }
        Ok(caller.context.clone())
    }
    fn acquire_operation(
        &self,
        owner: &Owner,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<CancellationToken, ServiceError> {
        if id.trim().is_empty() {
            return Ok(cancel.child_token());
        }
        let mut operations = self.operations.lock().unwrap_or_else(|e| e.into_inner());
        let entry = operations
            .get_mut(id.trim())
            .filter(|entry| &entry.owner == owner)
            .ok_or_else(|| {
                ServiceError::new(403, "operation belongs to another instance or is closed")
            })?;
        if entry.used || entry.cancel.is_cancelled() {
            return Err(ServiceError::new(
                409,
                "operation is already used or canceled",
            ));
        }
        entry.used = true;
        Ok(entry.cancel.clone())
    }
    fn finish_operation(&self, bytes: &[u8], owner: &Owner) {
        if let Ok(Some(id)) = operation_id(bytes) {
            let mut operations = self.operations.lock().unwrap_or_else(|e| e.into_inner());
            if operations
                .get(&id)
                .is_some_and(|entry| &entry.owner == owner)
            {
                operations.remove(&id);
            }
        }
    }
    fn finish_stream(&self, id: &str, owner: &Owner, model: bool) {
        let mut streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
        if streams
            .get(id)
            .is_some_and(|entry| &entry.owner == owner && entry.model == model)
        {
            if let Some(stream) = streams.remove(id) {
                stream.cancel.cancel();
                if let Some(operation) = &stream.operation {
                    self.operations
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(operation);
                }
            }
        }
    }
    fn open_stream(
        &self,
        owner: Owner,
        response: ExecutionResponse,
        cancel: CancellationToken,
        operation: Option<String>,
        model: bool,
    ) -> Value {
        let id = Uuid::new_v4().to_string();
        let (sender, receiver) = mpsc::channel(16);
        let result = json!({"status_code":response.status.as_u16(),"headers":headers_out(&response.headers),"stream_id":id});
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                id,
                Arc::new(HostStream {
                    owner,
                    cancel: cancel.clone(),
                    receiver: AsyncMutex::new(receiver),
                    operation,
                    model,
                }),
            );
        tokio::spawn(async move {
            let mut body = response.body.into_data_stream();
            loop {
                let next =
                    tokio::select! { _ = cancel.cancelled() => break, next = body.next() => next };
                let Some(next) = next else {
                    break;
                };
                let chunk = next.map_err(|e| e.to_string());
                let failed = chunk.is_err();
                tokio::select! { _ = cancel.cancelled() => break, result = sender.send(chunk) => if result.is_err() { break; } }
                if failed {
                    break;
                }
            }
        });
        result
    }
    async fn http(
        &self,
        req: HttpRequest,
        _context: Option<&RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ServiceError> {
        let wire = req.wire_profile.unwrap_or_default();
        let url = url::Url::parse(&req.url).map_err(|e| ServiceError::new(400, e.to_string()))?;
        if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
            return Err(ServiceError::new(
                400,
                "HTTP URL must be absolute http or https",
            ));
        }
        let request = PreparedRequest {
            method: if req.method.is_empty() {
                Method::GET
            } else {
                Method::from_bytes(req.method.as_bytes())
                    .map_err(|e| ServiceError::new(400, e.to_string()))?
            },
            url,
            headers: headers_in(req.headers)?,
            body: Bytes::from(
                STANDARD
                    .decode(req.body)
                    .map_err(|e| ServiceError::new(400, e.to_string()))?,
            ),
            proxy_override: None,
        };
        let mut headers = request.headers;
        if wire.disable_auto_compression {
            headers.insert(
                http::header::ACCEPT_ENCODING,
                HeaderValue::from_static("identity"),
            );
        }
        let outgoing = TransportRequest {
            method: request.method,
            uri: request
                .url
                .as_str()
                .parse()
                .map_err(|e: http::uri::InvalidUri| ServiceError::new(400, e.to_string()))?,
            headers,
            ordered_headers: wire.header_profile,
            body: request.body,
            profile: TransportProfile::Standard,
            proxy: ProxyConfig::Inherit,
            tls: wire.http1_only.then(|| TlsConfig {
                alpn: Some(Arc::from([Bytes::from_static(b"http/1.1")])),
                ..Default::default()
            }),
            pool: ConnectionPool::Shared,
            timeout: None,
        };
        let response = tokio::select! { _ = cancel.cancelled() => return Err(ServiceError::new(499,"HTTP operation canceled")), response = async {
            if wire.disable_auto_compression { self.transport.send_without_decompression(outgoing).await }
            else { self.transport.send(outgoing).await }
        } => response.map_err(|e| ServiceError::new(502,e.to_string()))? };
        Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: response.body,
            incomplete: false,
            metadata: BTreeMap::new(),
        })
    }
}

struct ServiceError {
    status: u16,
    message: String,
}
impl ServiceError {
    fn new(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
}
impl From<ExecutionError> for ServiceError {
    fn from(error: ExecutionError) -> Self {
        Self::new(error.status.as_u16(), error.message.to_string())
    }
}
fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, ServiceError> {
    serde_json::from_slice(if bytes.is_empty() { b"{}" } else { bytes })
        .map_err(|e| ServiceError::new(400, e.to_string()))
}
fn allowed(context: Option<&RequestContext>, auth: &CredentialSnapshot) -> bool {
    context.is_none_or(|context| {
        context
            .scope
            .providers
            .as_ref()
            .is_none_or(|set| set.contains(&auth.provider))
            && context
                .scope
                .credentials
                .as_ref()
                .is_none_or(|set| set.contains(&auth.id))
    })
}
fn auth_entry(auth: &CredentialSnapshot) -> Option<Value> {
    let path = auth
        .attributes
        .get("path")
        .map(String::as_str)
        .unwrap_or("");
    let runtime_only = path.is_empty();
    if runtime_only && (auth.disabled || auth.status.as_ref() == "disabled") {
        return None;
    }
    let name = if auth.file_name.is_empty() {
        &auth.id
    } else {
        &auth.file_name
    };
    let mut entry = json!({"id":auth.id,"auth_index":auth.auth_index,"name":name,"type":auth.provider,"provider":auth.provider,"label":auth.label,"status":auth.status,"disabled":auth.disabled,"unavailable":auth.unavailable,"runtime_only":runtime_only,"source":if runtime_only { "memory" } else { "file" }});
    if !path.is_empty() {
        entry["path"] = json!(path);
        if let Ok(metadata) = std::fs::metadata(path) {
            entry["size"] = json!(metadata.len());
            if let Ok(modified) = metadata.modified() {
                entry["modtime"] = json!(chrono::DateTime::<chrono::Utc>::from(modified));
            }
        }
    }
    for key in [
        "status_message",
        "updated_at",
        "created_at",
        "last_refresh",
        "next_retry_after",
        "email",
        "project_id",
        "account_type",
        "account",
        "note",
        "base_url",
        "websockets",
        "success",
        "failed",
        "recent_requests",
    ] {
        if let Some(value) = auth.metadata.get(key) {
            entry[key] = value.clone();
        } else if let Some(value) = auth.attributes.get(key) {
            entry[key] = json!(value);
        }
    }
    if auth.priority != 0 {
        entry["priority"] = json!(auth.priority);
    }
    Some(entry)
}
fn headers_in(headers: BTreeMap<String, Vec<String>>) -> Result<HeaderMap, ServiceError> {
    let mut out = HeaderMap::new();
    for (name, values) in headers {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| ServiceError::new(400, e.to_string()))?;
        for value in values {
            out.append(
                name.clone(),
                HeaderValue::from_str(&value).map_err(|e| ServiceError::new(400, e.to_string()))?,
            );
        }
    }
    Ok(out)
}
fn headers_out(headers: &HeaderMap) -> BTreeMap<String, Vec<String>> {
    let mut out = BTreeMap::<String, Vec<String>>::new();
    for (name, value) in headers {
        out.entry(name.to_string())
            .or_default()
            .push(String::from_utf8_lossy(value.as_bytes()).into_owned());
    }
    out
}
async fn collect_response(
    response: ExecutionResponse,
    snake_case: bool,
    cancel: &CancellationToken,
) -> Result<Value, ServiceError> {
    let status = response.status.as_u16();
    let headers = headers_out(&response.headers);
    let mut stream = response.body.into_data_stream();
    let mut body = Vec::new();
    loop {
        let next = tokio::select! { _ = cancel.cancelled() => return Err(ServiceError::new(499,"operation canceled")), next = stream.next() => next };
        let Some(next) = next else {
            break;
        };
        let next = next.map_err(|e| ServiceError::new(502, e.to_string()))?;
        if body.len().saturating_add(next.len()) > super::MAX_RPC_BYTES / 2 {
            return Err(ServiceError::new(
                502,
                "host response exceeds RPC size limit; use streaming",
            ));
        }
        body.extend_from_slice(&next);
    }
    Ok(if snake_case {
        json!({"status_code":status,"headers":headers,"body":STANDARD.encode(body)})
    } else {
        json!({"StatusCode":status,"Headers":headers,"Body":STANDARD.encode(body)})
    })
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct AuthIndexRequest {
    auth_index: String,
}
#[derive(Deserialize)]
struct AuthSaveRequest {
    name: String,
    json: Value,
}
#[derive(Deserialize)]
struct AffinityRequest {
    provider: String,
    model: String,
    session_id: String,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct LogRequest {
    level: String,
    message: String,
    fields: BTreeMap<String, Value>,
}
#[derive(Deserialize)]
struct StreamRequest {
    stream_id: String,
}
#[derive(Deserialize)]
struct OperationRequest {
    operation_id: String,
}
fn operation_id(bytes: &[u8]) -> Result<Option<String>, ServiceError> {
    let req: HttpRequest = decode(bytes)?;
    Ok((!req.operation_id.trim().is_empty()).then(|| req.operation_id.trim().to_owned()))
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct WireProfile {
    http1_only: bool,
    disable_auto_compression: bool,
    header_profile: Vec<String>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct HttpRequest {
    method: String,
    url: String,
    headers: BTreeMap<String, Vec<String>>,
    body: String,
    wire_profile: Option<WireProfile>,
    request: Option<Box<HttpRequest>>,
    operation_id: String,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct ModelRequest {
    entry_protocol: String,
    exit_protocol: String,
    model: String,
    stream: bool,
    body: String,
    headers: BTreeMap<String, Vec<String>>,
    query: BTreeMap<String, Vec<String>>,
    alt: String,
    forced_provider: String,
    auth_id: String,
    proxy_url: String,
    path: String,
    caller_scope: String,
}

/// Source pluginapi UsageRecord projection; accounting-v2 detail remains open and lossless.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
pub struct UsageRecord {
    #[serde(rename = "RequestID")]
    pub request_id: String,
    #[serde(rename = "TraceID")]
    pub trace_id: String,
    #[serde(rename = "SelectionID")]
    pub selection_id: String,
    pub provider: String,
    #[serde(rename = "BaseURL")]
    pub base_url: String,
    pub executor_type: String,
    pub model: String,
    pub alias: String,
    #[serde(rename = "APIKey")]
    pub api_key: String,
    pub is_native_key: bool,
    pub access_provider: String,
    #[serde(rename = "SessionID")]
    pub session_id: String,
    #[serde(rename = "ParentSessionID")]
    pub parent_session_id: String,
    #[serde(rename = "AuthID")]
    pub auth_id: String,
    pub auth_index: String,
    pub auth_type: String,
    pub source: String,
    pub reasoning_effort: String,
    pub service_tier: String,
    pub effective_service_tier: String,
    pub response_service_tier: String,
    pub response_model: String,
    pub generate: bool,
    pub stream: bool,
    pub requested_at: String,
    pub latency: i64,
    #[serde(rename = "TTFT")]
    pub ttft: i64,
    pub failed: bool,
    pub failure: Value,
    pub detail: Value,
    pub response_headers: BTreeMap<String, Vec<String>>,
    #[serde(skip)]
    pub(crate) request_context_id: Uuid,
    #[serde(skip)]
    pub(crate) endpoint: String,
    #[serde(skip)]
    pub(crate) home_selection: Option<Value>,
    #[serde(skip)]
    pub(crate) client_metadata: crate::core::ClientRequestMetadata,
    #[serde(skip)]
    pub(crate) access_token_sha256: String,
    #[serde(skip)]
    pub(crate) failure_code: String,
}

impl Default for UsageRecord {
    fn default() -> Self {
        Self {
            request_id: Default::default(),
            trace_id: Default::default(),
            selection_id: Default::default(),
            provider: Default::default(),
            base_url: Default::default(),
            executor_type: Default::default(),
            model: Default::default(),
            alias: Default::default(),
            api_key: Default::default(),
            is_native_key: Default::default(),
            access_provider: Default::default(),
            session_id: Default::default(),
            parent_session_id: Default::default(),
            auth_id: Default::default(),
            auth_index: Default::default(),
            auth_type: Default::default(),
            source: Default::default(),
            reasoning_effort: Default::default(),
            service_tier: Default::default(),
            effective_service_tier: Default::default(),
            response_service_tier: Default::default(),
            response_model: Default::default(),
            generate: true,
            stream: Default::default(),
            requested_at: Default::default(),
            latency: Default::default(),
            ttft: Default::default(),
            failed: Default::default(),
            failure: json!({"StatusCode": 0, "Body": ""}),
            detail: Default::default(),
            response_headers: Default::default(),
            request_context_id: Default::default(),
            endpoint: Default::default(),
            home_selection: Default::default(),
            client_metadata: Default::default(),
            access_token_sha256: Default::default(),
            failure_code: Default::default(),
        }
    }
}
