//! Concrete schema-11 host services.
use super::{HostCallContext, HostDispatcher, NativePlugin, adapters::PluginAdapter};
use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionRequest, ExecutionResponse, PreparedRequest,
        RequestContext,
    },
    logging::{AttemptCapture, UpstreamRequest},
    registry::{ModelRegistry, catalog::Catalogs},
    runtime::{backends::Authority, credentials::Credentials},
    scheduler::{AuthObservation, Scheduler},
    transport::{
        ConnectionPool, ProxyConfig, TlsConfig, Transport, TransportProfile, TransportRequest,
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use chrono::{DateTime, Local, Utc};
use futures_util::StreamExt;
use http::{HeaderMap, HeaderName, HeaderValue, Method, header};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    path::PathBuf,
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

/// The coordinator executes nested calls with the supplied request context.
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
    callback_id: Option<String>,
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
    auth_dir: Option<PathBuf>,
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
        let credentials = credentials.into();
        Arc::new(Self {
            auth_dir: credentials
                .as_ref()
                .map(|credentials| credentials.directory()),
            credentials,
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
        let configured = config
            .get("auth-dir")
            .and_then(Value::as_str)
            .unwrap_or("~/.cli-proxy-api");
        let cwd = std::env::current_dir().map_err(|error| error.to_string())?;
        let auth_dir = crate::runtime::process::environment::Environment::load(&cwd)
            .resolve_auth_dir(configured)
            .map_err(|error| error.to_string())?;
        Ok(Arc::new(Self {
            credentials: None,
            registry: Arc::new(ModelRegistry::default()),
            catalogs: Arc::new(Catalogs::embedded().map_err(|error| error.to_string())?),
            scheduler: Arc::new(Scheduler::default()),
            kv: None,
            config: ConfigService::home(config),
            executor: None,
            transport,
            auth_dir: Some(auth_dir),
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
        self.load_plugin_with_registry(id, path, super::stream::StreamRegistry::new())
    }
    pub fn load_plugin_with_registry(
        self: &Arc<Self>,
        id: impl Into<Arc<str>>,
        path: impl AsRef<std::path::Path>,
        registry: Arc<super::stream::StreamRegistry>,
    ) -> Result<(NativePlugin, Arc<super::stream::StreamBridge>), super::PluginError> {
        let bridge = super::stream::StreamBridge::with_registry(
            self.runtime.clone(),
            self.dispatcher(),
            registry,
        );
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
                Ok(value) => serde_json::to_vec(&json!({"ok":true,"result":value}))
                    .map_err(|e| e.to_string()),
                Err(error) => {
                    let mut response = json!({"ok":false,"error":{"code":"host_call_failed","message":error.message}});
                    if error.status != 0 {
                        response["error"]["http_status"] = json!(error.status);
                    }
                    serde_json::to_vec(&response).map_err(|e| e.to_string())
                }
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
        plugin.inner.context.model_stream_lifetime.cancel();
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
            if adapter.is_active() && adapter.registration.capabilities["usage_plugin"] == true {
                if let Err(error) = Self::deliver_usage(adapter, record, cancel.clone()).await {
                    adapter.report_failure(&error);
                }
            }
        }
    }
    pub(crate) async fn deliver_usage(
        adapter: &PluginAdapter,
        record: &UsageRecord,
        _cancel: CancellationToken,
    ) -> Result<(), super::PluginError> {
        let mut value = serde_json::to_value(record)?;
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
        value["Failure"] = json!({"StatusCode":record.failure.get("StatusCode").and_then(Value::as_i64).unwrap_or_default(),"Body":record.failure.get("Body").and_then(Value::as_str).unwrap_or_default()});
        if record.response_headers.is_empty() {
            value["ResponseHeaders"] = Value::Null;
        }
        adapter
            .invoke(CancellationToken::new(), "usage.handle", value)
            .await?;
        Ok(())
    }
    async fn call(
        self: &Arc<Self>,
        context: HostCallContext,
        method: &str,
        bytes: &[u8],
    ) -> Result<Value, ServiceError> {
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
                let plugin_fields: BTreeMap<_, _> = req
                    .fields
                    .into_iter()
                    .filter_map(|(name, value)| {
                        let name = name.trim();
                        (!name.is_empty()).then(|| (name.to_owned(), value))
                    })
                    .collect();
                let fields = serde_json::to_string(&plugin_fields)
                    .map_err(|_| ServiceError::new(0, "invalid log fields"))?;
                let request_id = context
                    .request_context
                    .as_ref()
                    .map(|request| request.request_id.to_string())
                    .or_else(|| {
                        plugin_fields
                            .get("request_id")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                    })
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
                let _: Option<BTreeMap<String, serde::de::IgnoredAny>> = decode(bytes)?;
                let mut files = if self.credentials.is_none() {
                    self.disk_auth_entries()?
                } else {
                    self.credential_snapshot()
                        .iter()
                        .filter_map(|auth| auth_entry(&self.scheduler, auth))
                        .collect()
                };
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
                let auth = self.auth(&req.auth_index)?;
                if method.ends_with("get_runtime") {
                    let entry = auth_entry(&self.scheduler, &auth)
                        .ok_or_else(|| ServiceError::new(0, "auth runtime info not found"))?;
                    return Ok(json!({"auth": entry}));
                }
                if self.credentials.is_none() {
                    return Err(ServiceError::new(0, "auth file path not found"));
                }
                let path = auth.attribute("path").trim();
                if path.is_empty() {
                    return Err(ServiceError::new(0, "auth file path not found"));
                }
                let raw = tokio::fs::read(path)
                    .await
                    .map_err(|e| ServiceError::new(0, e.to_string()))?;
                let value: Value = serde_json::from_slice(&raw)
                    .map_err(|e| ServiceError::new(0, e.to_string()))?;
                if !value.is_object() {
                    return Err(ServiceError::new(0, "auth JSON must be an object"));
                }
                let name = if auth.file_name.trim().is_empty() {
                    auth.id.trim()
                } else {
                    auth.file_name.trim()
                };
                let mut result =
                    json!({"auth_index":req.auth_index.trim(),"path":path,"json":value});
                if !name.is_empty() {
                    result["name"] = json!(name);
                }
                Ok(result)
            }
            "host.auth.save" => {
                let credentials = self.credentials.as_ref().ok_or_else(|| {
                    ServiceError::new(0, "Home does not expose physical auth persistence")
                })?;
                let req: AuthSaveRequest = decode(bytes)?;
                let name = req.name.trim();
                crate::runtime::credentials::validate_file_name(name)
                    .map_err(|e| ServiceError::new(0, e.to_string()))?;
                if name.contains('/') || !name.to_ascii_lowercase().ends_with(".json") {
                    return Err(ServiceError::new(0, "auth file name must end with .json"));
                }
                if !req.json.is_object() {
                    return Err(ServiceError::new(0, "auth JSON must be an object"));
                }
                validate_auth_weight(&req.json)?;
                let encoded = serde_json::to_vec(&req.json)
                    .map_err(|e| ServiceError::new(0, e.to_string()))?;
                let directory = credentials.directory();
                crate::runtime::credentials::synthesize_file(
                    &directory,
                    &directory.join(name),
                    &encoded,
                )
                .map_err(|e| ServiceError::new(0, e.to_string()))?;
                credentials
                    .save_host_auth(name, &req.json)
                    .await
                    .map_err(|e| ServiceError::new(0, e.to_string()))?;
                Ok(json!({"name":name,"path":directory.join(name).to_string_lossy()}))
            }
            "host.auth.models" => {
                let req: AuthIndexRequest = if bytes.iter().all(u8::is_ascii_whitespace) {
                    AuthIndexRequest::default()
                } else {
                    decode(bytes)?
                };
                let snapshot = self.credential_snapshot();
                let auths: Vec<_> = if req.auth_index.trim().is_empty() {
                    snapshot.iter().cloned().collect()
                } else {
                    vec![self.auth(&req.auth_index)?]
                };
                let mut credentials: Vec<_> = auths
                    .iter()
                    .map(|auth| {
                        let models = self.registry.models_for_credential(&auth.id)
                            .map(|(_, models)| models.iter()
                                .map(|model| model.id.trim())
                                .filter(|model| !model.is_empty())
                                .map(str::to_owned)
                                .collect::<Vec<_>>())
                            .unwrap_or_default();
                        json!({"id":auth.id,"auth_index":auth.auth_index,"provider":auth.provider.trim(),"models":models})
                    })
                    .collect();
                credentials.sort_by(|a, b| {
                    let left = a["id"].as_str().unwrap_or("");
                    let right = b["id"].as_str().unwrap_or("");
                    left.to_lowercase()
                        .cmp(&right.to_lowercase())
                        .then_with(|| left.cmp(right))
                        .then_with(|| a["auth_index"].as_str().cmp(&b["auth_index"].as_str()))
                });
                Ok(json!({"credentials":credentials}))
            }
            "host.routing.reset_cooldown" => {
                let req: AuthIndexRequest = decode(bytes)?;
                let auth = self.auth(&req.auth_index)?;
                let authority = self
                    .config
                    .authority
                    .as_ref()
                    .filter(|_| self.config.snapshot()["save-cooldown-status"] == true);
                let (models, cleared_persisted_state) = self
                    .scheduler
                    .reset_auth_quota(&auth.id, &self.registry, authority.is_some())
                    .ok_or_else(|| ServiceError::new(0, "credential not found"))?;
                if let Some(authority) = authority.filter(|_| cleared_persisted_state) {
                    let records = self.scheduler.cooldown_state(Instant::now(), Utc::now());
                    if let Err(error) = authority.save_cooldown_state(&records).await {
                        tracing::warn!(%error, "failed to persist cooldown state");
                    }
                }
                tracing::info!(
                    plugin_id = %context.plugin_id,
                    auth_index = %auth.auth_index,
                    models = models.len(),
                    "pluginhost: plugin reset credential cooldown"
                );
                let mut result = json!({"auth_index": auth.auth_index});
                if !models.is_empty() {
                    result["models"] = json!(models);
                }
                Ok(result)
            }
            "host.affinity.lookup" => {
                let req: AffinityRequest = decode(bytes)?;
                let (provider, model, session) =
                    (req.provider.trim(), req.model.trim(), req.session_id.trim());
                for (value, field) in [
                    (provider, "provider"),
                    (model, "model"),
                    (session, "session_id"),
                ] {
                    if value.is_empty() {
                        return Err(ServiceError::new(0, format!("{field} is required")));
                    }
                }
                let observed = Utc::now();
                let caller_scope = context
                    .request_context
                    .as_ref()
                    .map_or("", |request| request.caller_scope.as_ref());
                let lookup = self.scheduler.lookup_affinity_for_caller(
                    provider,
                    model,
                    session,
                    caller_scope,
                    &Default::default(),
                    Instant::now(),
                );
                let mut result = json!({"status": lookup.status, "observed_at": observed});
                if let Some(auth) = lookup.credential {
                    result["auth_index"] = json!(auth.auth_index);
                    if auth.disabled || auth.status.as_ref() == "disabled" {
                        result["disabled"] = json!(true);
                    }
                    if auth.unavailable || auth.status.as_ref() == "error" {
                        result["unavailable"] = json!(true);
                    }
                }
                Ok(result)
            }
            "host.http.operation_open" => {
                let _: Value = decode(bytes)?;
                let (id, _) = self.open_operation(
                    owner,
                    context.callback_id.clone(),
                    &context.cancellation,
                    false,
                );
                Ok(json!({"operation_id":id}))
            }
            "host.http.cancel" => {
                let req: OperationRequest = decode(bytes)?;
                if req.operation_id.trim().is_empty() {
                    return Err(ServiceError::new(0, "host http operation id is required"));
                }
                self.cancel_operation(req.operation_id.trim(), &owner);
                Ok(json!({}))
            }
            "host.http.stream_read" => {
                let req: StreamRequest = decode(bytes)?;
                let id = req.stream_id.trim();
                if req.stream_id.is_empty() {
                    return Err(ServiceError::new(0, "http stream id is required"));
                }
                let stream = self
                    .streams
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(id)
                    .filter(|entry| entry.owner == owner && !entry.model)
                    .cloned()
                    .ok_or_else(|| ServiceError::new(0, "stream is not open for this instance"))?;
                let chunk = tokio::select! {
                    biased;
                    _ = context.cancellation.cancelled() => {
                        self.finish_stream(id, &owner, false);
                        return Err(ServiceError::new(499, "callback canceled"));
                    }
                    _ = stream.cancel.cancelled() => None,
                    chunk = async { stream.receiver.lock().await.recv().await } => chunk,
                };
                let response = match chunk {
                    Some(Ok(payload)) => json!({"payload":STANDARD.encode(payload)}),
                    Some(Err(error)) => json!({"error":error,"done":true}),
                    None => json!({"done":true}),
                };
                if response["done"] == true {
                    self.finish_stream(id, &owner, false);
                }
                Ok(response)
            }
            "host.model.stream_read" => {
                let req: StreamRequest = decode(bytes)?;
                let id = req.stream_id.trim();
                self.read_model_stream(id, &owner, &context.cancellation)
                    .await
            }
            "host.http.stream_close" | "host.model.stream_close" => {
                let req: StreamRequest = decode(bytes)?;
                let model = method == "host.model.stream_close";
                self.finish_stream(req.stream_id.trim(), &owner, model);
                Ok(json!({}))
            }
            "host.http.do" | "host.http.do_stream" => {
                let mut req: HttpRequest = decode(bytes)?;
                let operation_id = std::mem::take(&mut req.operation_id);
                let operation_id = operation_id.trim();
                if let Some(mut nested) = req.request.take() {
                    if nested.wire_profile.is_none() {
                        nested.wire_profile = req.wire_profile.take();
                    }
                    req = *nested;
                }
                let (operation_id, cancel) = self.acquire_operation(
                    &owner,
                    context.callback_id.as_deref(),
                    operation_id,
                    &context.cancellation,
                )?;
                let result = self
                    .http(
                        req,
                        context.http_proxy.clone(),
                        cancel.clone(),
                        context.request_context.as_deref(),
                    )
                    .await;
                let streaming = method.ends_with("do_stream");
                let result = match result {
                    Ok(response) if streaming => self.open_stream(
                        owner.clone(),
                        response,
                        cancel.clone(),
                        Some(operation_id.clone()),
                        None,
                    ),
                    Ok(response) => collect_response(response, false, &cancel).await,
                    Err(error) => Err(error),
                };
                if !streaming || result.is_err() {
                    self.finish_operation(&operation_id, &owner, context.callback_id.as_deref());
                }
                result
            }
            "host.model.execute" | "host.model.execute_stream" => {
                let req: ModelRequest = decode(bytes)?;
                let stream = method == "host.model.execute_stream";
                if req.stream != stream {
                    return Err(ServiceError::new(
                        0,
                        format!("{method} requires stream={stream}"),
                    ));
                }
                if !req.proxy_url.trim().is_empty() {
                    let proxy = url::Url::parse(req.proxy_url.trim())
                        .map_err(|_| ServiceError::new(400, "invalid proxy_url"))?;
                    if !matches!(proxy.scheme(), "http" | "https" | "socks5" | "socks5h")
                        || proxy.host_str().is_none()
                        || proxy.port() == Some(0)
                    {
                        return Err(ServiceError::new(400, "invalid proxy_url"));
                    }
                }
                let executor = self
                    .executor
                    .as_ref()
                    .ok_or_else(|| ServiceError::new(0, "host model executor is unavailable"))?;
                let (inherited, caller_scope) = self.resolve_caller(&context, &req.caller_scope)?;
                let forced_provider = req.forced_provider.trim().to_ascii_lowercase();
                let auth_id = req.auth_id.trim();
                if !forced_provider.is_empty()
                    && inherited.as_ref().is_some_and(|context| {
                        context
                            .scope
                            .providers
                            .as_ref()
                            .is_some_and(|providers| !providers.contains(forced_provider.as_str()))
                    })
                {
                    return Err(ServiceError::new(0, "provider is outside caller scope"));
                }
                if !auth_id.is_empty() {
                    let snapshot = self.credential_snapshot();
                    let auth = snapshot
                        .iter()
                        .find(|auth| auth.id.as_ref() == auth_id)
                        .ok_or_else(|| ServiceError::new(0, "credential not found"))?;
                    if !allowed(inherited.as_deref(), auth) {
                        return Err(ServiceError::new(0, "credential is outside caller scope"));
                    }
                }
                let mut metadata = BTreeMap::new();
                metadata.insert(
                    "skip_interceptor_plugin_id".into(),
                    json!(context.plugin_id),
                );
                metadata.insert("skip_router_plugin_id".into(), json!(context.plugin_id));
                metadata.insert("forced_provider".into(), json!(forced_provider));
                metadata.insert("auth_id".into(), json!(auth_id));
                metadata.insert("alt".into(), json!(req.alt));
                let body = Bytes::from(
                    STANDARD
                        .decode(req.body.as_deref().unwrap_or_default())
                        .map_err(|e| ServiceError::new(0, e.to_string()))?,
                );
                let request = ExecutionRequest {
                    model: Arc::from(req.model),
                    payload: body.clone(),
                    original_payload: body,
                    source_format: Arc::from(req.entry_protocol.as_str()),
                    response_format: Arc::from(if req.exit_protocol.is_empty() {
                        req.entry_protocol.as_str()
                    } else {
                        req.exit_protocol.as_str()
                    }),
                    stream,
                    operation: Arc::from("generate"),
                    method: Method::POST,
                    path: Arc::from(req.path.trim()),
                    headers: headers_in(req.headers)?,
                    query: req
                        .query
                        .into_iter()
                        .flatten()
                        .flat_map(|(name, values)| {
                            values
                                .into_iter()
                                .flatten()
                                .map(move |value| (name.clone(), value))
                        })
                        .collect(),
                    metadata,
                    proxy_override: (!req.proxy_url.trim().is_empty())
                        .then(|| Arc::from(req.proxy_url.trim())),
                };
                let mut inherited =
                    inherited
                        .map(|context| (*context).clone())
                        .unwrap_or_else(|| RequestContext {
                            request_id: Uuid::new_v4(),
                            trace_id: Arc::from(""),
                            access: Default::default(),
                            client_metadata: Default::default(),
                            scope: Default::default(),
                            requested_model: request.model.clone(),
                            route: request.path.clone(),
                            source_format: request.source_format.clone(),
                            target_format: request.response_format.clone(),
                            session_id: None,
                            parent_session_id: None,
                            execution_session_id: None,
                            translation_hooks: None,
                            caller_scope: Arc::from(""),
                            client_key_hash: None,
                            plugin_nested_execution: None,
                            request_capture: None,
                            http_log: None,
                            antigravity_credits: false,
                        });
                inherited.caller_scope = caller_scope;
                inherited.requested_model = request.model.clone();
                inherited.target_format = request.response_format.clone();
                inherited.execution_session_id = None;
                if let Some(marker) = context
                    .request_context
                    .as_ref()
                    .and_then(|context| context.plugin_nested_execution.as_ref())
                {
                    marker.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                inherited.plugin_nested_execution = None;
                if let Some(hooks) = &inherited.translation_hooks {
                    inherited.translation_hooks = Some(Arc::new(hooks.except(&context.plugin_id)));
                }
                if stream {
                    return self
                        .execute_model_stream(
                            executor.as_ref(),
                            owner,
                            request,
                            Arc::new(inherited),
                            &context,
                        )
                        .await;
                }
                let cancel = context.cancellation.child_token();
                let response = executor
                    .execute(request, Arc::new(inherited), cancel.clone())
                    .await
                    .map_err(ServiceError::from)?;
                collect_response(response, true, &cancel).await
            }
            _ => Err(ServiceError::new(
                0,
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
    fn disk_auth_entries(&self) -> Result<Vec<Value>, ServiceError> {
        let auth_dir = self
            .auth_dir
            .as_deref()
            .ok_or_else(|| ServiceError::new(0, "auth directory is unavailable"))?;
        let entries = std::fs::read_dir(auth_dir)
            .map_err(|error| ServiceError::new(0, format!("failed to read auth dir: {error}")))?;
        let mut files = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|error| ServiceError::new(0, error.to_string()))?;
            let file_type = entry
                .file_type()
                .map_err(|error| ServiceError::new(0, error.to_string()))?;
            if file_type.is_dir() {
                continue;
            }
            let name = entry.file_name().to_string_lossy().into_owned();
            if !name.to_ascii_lowercase().ends_with(".json") {
                continue;
            }
            let path = entry.path();
            let mut file = json!({
                "name": name,
                "source": "file",
                "path": path.to_string_lossy(),
            });
            if let Ok(metadata) = entry.metadata() {
                if metadata.len() != 0 {
                    file["size"] = json!(metadata.len());
                }
                if let Ok(modified) = metadata.modified() {
                    file["modtime"] = json!(DateTime::<Utc>::from(modified));
                }
            }
            if let Ok(raw) = std::fs::read(&path)
                && let Ok(metadata) = serde_json::from_slice::<Value>(&raw)
                && metadata.is_object()
            {
                let string = |key: &str| {
                    metadata[key]
                        .as_str()
                        .map(str::trim)
                        .filter(|value| !value.is_empty())
                };
                let boolean = |key: &str| {
                    metadata[key]
                        .as_bool()
                        .or_else(|| match metadata[key].as_str()?.trim() {
                            "1" | "t" | "T" | "true" | "TRUE" | "True" => Some(true),
                            "0" | "f" | "F" | "false" | "FALSE" | "False" => Some(false),
                            _ => None,
                        })
                };
                if let Some(provider) = string("type") {
                    file["type"] = json!(provider);
                    file["provider"] = json!(provider);
                }
                for key in ["email", "project_id", "note", "base_url"] {
                    if let Some(value) = string(key) {
                        file[key] = json!(value);
                    }
                }
                if let Some(priority) = metadata["priority"]
                    .as_i64()
                    .or_else(|| metadata["priority"].as_f64().map(|value| value as i64))
                    .or_else(|| metadata["priority"].as_str()?.trim().parse().ok())
                    .filter(|priority| *priority != 0)
                {
                    file["priority"] = json!(priority);
                }
                if boolean("websockets") == Some(true) {
                    file["websockets"] = json!(true);
                }
                if let Some(disabled) = boolean("disabled") {
                    file["status"] = json!(if disabled { "disabled" } else { "active" });
                    if disabled {
                        file["disabled"] = json!(true);
                    }
                } else {
                    file["status"] = json!("active");
                }
            }
            files.push(file);
        }
        Ok(files)
    }
    fn auth(&self, index: &str) -> Result<Arc<CredentialSnapshot>, ServiceError> {
        if index.trim().is_empty() {
            return Err(ServiceError::new(0, "auth_index is required"));
        }
        self.credential_snapshot()
            .iter()
            .find(|auth| auth.auth_index.as_ref() == index.trim())
            .cloned()
            .ok_or_else(|| ServiceError::new(0, "auth not found for auth_index"))
    }
    fn resolve_caller(
        &self,
        context: &HostCallContext,
        id: &str,
    ) -> Result<(Option<Arc<RequestContext>>, Arc<str>), ServiceError> {
        let id = id.trim();
        if id.is_empty() {
            let caller_scope = context
                .request_context
                .as_ref()
                .map(|context| context.caller_scope.clone())
                .unwrap_or_default();
            return Ok((context.request_context.clone(), caller_scope));
        }
        let callers = self.callers.lock().unwrap_or_else(|e| e.into_inner());
        let Some(caller) = callers.get(id) else {
            return Ok((context.request_context.clone(), Arc::from(id)));
        };
        if caller.owner != Owner::from(context) {
            return Err(ServiceError::new(
                0,
                "caller scope belongs to another instance",
            ));
        }
        if let Some(active) = &context.request_context {
            if active.access != caller.context.access
                || active.caller_scope != caller.context.caller_scope
                || active.scope.providers != caller.context.scope.providers
                || active.scope.credentials != caller.context.scope.credentials
            {
                return Err(ServiceError::new(
                    0,
                    "caller scope does not match callback scope",
                ));
            }
        }
        Ok((
            Some(caller.context.clone()),
            caller.context.caller_scope.clone(),
        ))
    }
    fn open_operation(
        self: &Arc<Self>,
        owner: Owner,
        callback_id: Option<String>,
        parent: &CancellationToken,
        used: bool,
    ) -> (String, CancellationToken) {
        let id = Uuid::new_v4().to_string();
        let cancel = parent.child_token();
        self.operations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                id.clone(),
                Operation {
                    owner: owner.clone(),
                    callback_id,
                    cancel: cancel.clone(),
                    used,
                },
            );
        let services = Arc::downgrade(self);
        let operation_id = id.clone();
        let canceled = cancel.clone();
        tokio::spawn(async move {
            canceled.cancelled().await;
            if let Some(services) = services.upgrade() {
                services.cancel_operation(&operation_id, &owner);
            }
        });
        (id, cancel)
    }
    fn cancel_operation(&self, id: &str, owner: &Owner) {
        let mut operations = self.operations.lock().unwrap_or_else(|e| e.into_inner());
        if operations
            .get(id)
            .is_some_and(|entry| &entry.owner == owner)
        {
            if let Some(entry) = operations.remove(id) {
                entry.cancel.cancel();
            }
        }
        drop(operations);
        self.streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, stream| {
                if &stream.owner == owner && stream.operation.as_deref() == Some(id) {
                    stream.cancel.cancel();
                    false
                } else {
                    true
                }
            });
    }
    fn acquire_operation(
        self: &Arc<Self>,
        owner: &Owner,
        callback_id: Option<&str>,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<(String, CancellationToken), ServiceError> {
        if id.trim().is_empty() {
            return Ok(self.open_operation(
                owner.clone(),
                callback_id.map(str::to_owned),
                cancel,
                true,
            ));
        }
        let mut operations = self.operations.lock().unwrap_or_else(|e| e.into_inner());
        let entry = operations
            .get_mut(id.trim())
            .filter(|entry| &entry.owner == owner && entry.callback_id.as_deref() == callback_id)
            .ok_or_else(|| {
                ServiceError::new(
                    0,
                    "operation belongs to another callback or instance or is closed",
                )
            })?;
        if entry.used || entry.cancel.is_cancelled() {
            return Err(ServiceError::new(
                0,
                "operation is already used or canceled",
            ));
        }
        entry.used = true;
        Ok((id.to_owned(), entry.cancel.clone()))
    }
    fn finish_operation(&self, id: &str, owner: &Owner, callback_id: Option<&str>) {
        if id.is_empty() {
            return;
        }
        let mut operations = self.operations.lock().unwrap_or_else(|e| e.into_inner());
        if operations.get(id).is_some_and(|entry| {
            &entry.owner == owner && entry.callback_id.as_deref() == callback_id
        }) {
            if let Some(entry) = operations.remove(id) {
                entry.cancel.cancel();
            }
        }
    }
    async fn execute_model_stream(
        self: &Arc<Self>,
        executor: &dyn ScopedExecutor,
        owner: Owner,
        request: ExecutionRequest,
        inherited: Arc<RequestContext>,
        context: &HostCallContext,
    ) -> Result<Value, ServiceError> {
        let (instance, scope) = context.model_stream_lifetimes.as_ref().unwrap();
        // After handoff, close the stream with its callback scope, not its canceled parent.
        let cancel = scope.child_token();
        let guard = cancel.clone().drop_guard();
        let closed = || ServiceError::new(499, "model stream closed during startup");
        let response = tokio::select! {
            biased;
            _ = context.cancellation.cancelled() => return Err(closed()),
            _ = instance.cancelled() => return Err(closed()),
            response = async { executor.execute(request, inherited, cancel.clone()).await } => response?,
        };
        if context.cancellation.is_cancelled() {
            return Err(closed());
        }
        let response = self.open_stream(owner, response, cancel, None, Some(instance))?;
        guard.disarm();
        Ok(response)
    }
    async fn read_model_stream(
        &self,
        id: &str,
        owner: &Owner,
        callback: &CancellationToken,
    ) -> Result<Value, ServiceError> {
        if id.is_empty() {
            return Err(ServiceError::new(0, "model stream id is required"));
        }
        let stream = self
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned();
        let Some(stream) = stream else {
            return Ok(json!({"payload":null,"error":"","done":true}));
        };
        if &stream.owner != owner || !stream.model {
            return Err(ServiceError::new(0, "stream is not open for this instance"));
        }
        let chunk = tokio::select! {
            biased;
            _ = callback.cancelled() => {
                self.finish_stream(id, owner, true);
                return Err(ServiceError::new(499, "callback canceled"));
            }
            _ = stream.cancel.cancelled() => None,
            chunk = async { stream.receiver.lock().await.recv().await } => chunk,
        };
        if !matches!(&chunk, Some(Ok(_))) {
            self.finish_stream(id, owner, true);
        }
        Ok(match chunk {
            Some(Ok(payload)) => json!({
                "payload":(!payload.is_empty()).then(|| STANDARD.encode(payload)),
                "error":"",
                "done":false,
            }),
            Some(Err(error)) => json!({"payload":null,"error":error,"done":true}),
            None => json!({"payload":null,"error":"","done":true}),
        })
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
        self: &Arc<Self>,
        owner: Owner,
        response: ExecutionResponse,
        cancel: CancellationToken,
        operation: Option<String>,
        model_instance: Option<&CancellationToken>,
    ) -> Result<Value, ServiceError> {
        let model = model_instance.is_some();
        let id = Uuid::new_v4().to_string();
        let (sender, receiver) = mpsc::channel(16);
        let mut result = json!({"status_code":response.status.as_u16(),"stream_id":id});
        if !response.headers.is_empty() {
            result["headers"] = json!(crate::logging::header_values(&response.headers));
        } else if model {
            result["headers"] = Value::Null;
        }
        {
            let mut streams = self.streams.lock().unwrap_or_else(|e| e.into_inner());
            if cancel.is_cancelled() || model_instance.is_some_and(CancellationToken::is_cancelled)
            {
                return Err(ServiceError::new(499, "stream closed during startup"));
            }
            streams.insert(
                id.clone(),
                Arc::new(HostStream {
                    owner,
                    cancel: cancel.clone(),
                    receiver: AsyncMutex::new(receiver),
                    operation,
                    model,
                }),
            );
        }
        let services = model.then(|| Arc::downgrade(self));
        tokio::spawn(async move {
            let mut body = response.body.into_data_stream();
            loop {
                let next =
                    tokio::select! { _ = cancel.cancelled() => break, next = body.next() => next };
                let Some(next) = next else {
                    break;
                };
                let chunk = next.map_err(|e| e.to_string());
                if !model && chunk.as_ref().is_ok_and(|payload| payload.is_empty()) {
                    continue;
                }
                let failed = chunk.is_err();
                tokio::select! { _ = cancel.cancelled() => break, result = sender.send(chunk) => if result.is_err() { break; } }
                if failed {
                    break;
                }
            }
            drop(body);
            drop(sender);
            if let Some(services) = services {
                cancel.cancelled().await;
                if let Some(services) = services.upgrade() {
                    services
                        .streams
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&id);
                }
            }
        });
        Ok(result)
    }
    async fn http(
        &self,
        req: HttpRequest,
        http_proxy: Option<Arc<str>>,
        cancel: CancellationToken,
        context: Option<&RequestContext>,
    ) -> Result<ExecutionResponse, ServiceError> {
        let wire = req.wire_profile.unwrap_or_default();
        let mut url = url::Url::parse(&req.url).map_err(|e| ServiceError::new(0, e.to_string()))?;
        let mut method = if req.method.is_empty() {
            Method::GET
        } else {
            Method::from_bytes(req.method.as_bytes())
                .map_err(|e| ServiceError::new(0, e.to_string()))?
        };
        let mut headers = headers_in(req.headers)?;
        let explicit_referer = headers.contains_key(header::REFERER);
        let mut body = Bytes::from(
            STANDARD
                .decode(req.body.as_deref().unwrap_or_default())
                .map_err(|e| ServiceError::new(0, e.to_string()))?,
        );
        let proxy = http_proxy
            .or_else(|| {
                let config = self.config.snapshot();
                config["proxy-url"]
                    .as_str()
                    .map(str::trim)
                    .filter(|proxy| !proxy.is_empty())
                    .map(Arc::from)
            })
            .map_or(ProxyConfig::Inherit, ProxyConfig::Explicit);
        let tls = (wire.http1_only || !wire.header_profile.is_empty()).then(|| TlsConfig {
            alpn: Some(Arc::from([Bytes::from_static(b"http/1.1")])),
            ..Default::default()
        });
        let mut redirects = 0;
        let response = async {
            Ok(loop {
                if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
                    return Err(ServiceError::new(
                        0,
                        "HTTP URL must be absolute http or https",
                    ));
                }
                url.set_fragment(None);
                let outgoing = TransportRequest {
                    method: method.clone(),
                    uri: url
                        .as_str()
                        .parse()
                        .map_err(|e: http::uri::InvalidUri| ServiceError::new(0, e.to_string()))?,
                    headers: headers.clone(),
                    ordered_headers: wire.header_profile.clone(),
                    body: body.clone(),
                    profile: TransportProfile::Standard,
                    proxy: proxy.clone(),
                    tls: tls.clone(),
                    pool: if wire.http1_only
                        || wire.disable_auto_compression
                        || !wire.header_profile.is_empty()
                    {
                        ConnectionPool::Disabled
                    } else {
                        ConnectionPool::Shared
                    },
                    timeout: None,
                };
                let response = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(ServiceError::new(499,"HTTP operation canceled")),
                    response = async {
                        if wire.disable_auto_compression { self.transport.send_without_decompression(outgoing).await }
                        else { self.transport.send(outgoing).await }
                    } => response.map_err(|e| ServiceError::new(0,e.to_string()))?,
                };
                let drop_body = match response.status.as_u16() {
                    301..=303 => true,
                    307 | 308 => false,
                    _ => break response,
                };
                let Some(location) = response
                    .headers
                    .get(header::LOCATION)
                    .filter(|value| !value.is_empty())
                else {
                    break response;
                };
                let location = location
                    .to_str()
                    .map_err(|e| ServiceError::new(0, e.to_string()))?;
                let next = url
                    .join(location)
                    .map_err(|e| ServiceError::new(0, e.to_string()))?;
                redirects += 1;
                if redirects == 10 {
                    return Err(ServiceError::new(0, "stopped after 10 redirects"));
                }
                if url.origin() != next.origin() {
                    // Mutate the carried headers so a return to the original origin stays scrubbed.
                    let scrub: Vec<_> = headers
                        .keys()
                        .filter(|name| {
                            let name = name.as_str();
                            matches!(
                                name,
                                "authorization"
                                    | "proxy-authorization"
                                    | "cookie"
                                    | "cookie2"
                                    | "www-authenticate"
                            ) || [
                                "api-key",
                                "apikey",
                                "api_key",
                                "token",
                                "secret",
                                "credential",
                            ]
                            .iter()
                            .any(|part| name.contains(part))
                        })
                        .cloned()
                        .collect();
                    for name in scrub {
                        headers.remove(name);
                    }
                    headers.remove(header::HOST);
                }
                if drop_body {
                    if method != Method::HEAD {
                        method = Method::GET;
                    }
                    body = Bytes::new();
                    headers.remove(header::CONTENT_LENGTH);
                    headers.remove(header::TRANSFER_ENCODING);
                }
                if !explicit_referer {
                    if url.scheme() == "https" && next.scheme() == "http" {
                        headers.remove(header::REFERER);
                    } else {
                        let _ = url.set_username("");
                        let _ = url.set_password(None);
                        if let Ok(value) = HeaderValue::from_str(url.as_str()) {
                            headers.insert(header::REFERER, value);
                        }
                    }
                }
                url = next;
            })
        }
        .await;
        let capture: Option<AttemptCapture> = context
            .and_then(|context| context.request_capture.as_ref())
            .and_then(|capture| {
                capture
                    .record_api_request(UpstreamRequest {
                        url: &crate::logging::mask_query(url.as_str()),
                        method: method.as_str(),
                        headers: &headers,
                        body: &body,
                        provider: "",
                        auth_id: "",
                        auth_label: "",
                        auth_type: "",
                        auth_value: "",
                    })
                    .ok()
                    .flatten()
            });
        let response = response.inspect_err(|error: &ServiceError| {
            if !cancel.is_cancelled()
                && let Some(capture) = &capture
            {
                let _ = capture.record_error(&error.message);
            }
        })?;
        let status = response.status;
        let headers = response.headers;
        let body = if let Some(capture) = capture {
            let _ = capture.response_metadata(status.as_u16(), &headers);
            axum::body::Body::from_stream(response.body.into_data_stream().inspect(move |chunk| {
                match chunk {
                    Ok(bytes) => {
                        let _ = capture.append_response_bytes(bytes);
                    }
                    Err(error) if !cancel.is_cancelled() => {
                        let _ = capture.record_error(&error.to_string());
                    }
                    Err(_) => {}
                }
            }))
        } else {
            response.body
        };
        Ok(ExecutionResponse {
            status,
            headers,
            body,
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
fn decode<T: for<'de> Deserialize<'de> + Default>(bytes: &[u8]) -> Result<T, ServiceError> {
    serde_json::from_slice::<Option<T>>(if bytes.is_empty() { b"{}" } else { bytes })
        .map(Option::unwrap_or_default)
        .map_err(|e| ServiceError::new(0, e.to_string()))
}
fn null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de> + Default,
{
    Option::<T>::deserialize(deserializer).map(Option::unwrap_or_default)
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
fn auth_entry(scheduler: &Scheduler, auth: &CredentialSnapshot) -> Option<Value> {
    let source = auth.file_source()?;
    let wall = Utc::now();
    let observation = scheduler
        .auth_observation(&auth.id, Instant::now(), wall)
        .unwrap_or_else(|| AuthObservation::empty(wall));
    let attr = |key| auth.attribute(key).trim();
    let meta = |key| {
        auth.metadata
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
    };
    fn preferred<'a>(first: &'a str, second: &'a str) -> &'a str {
        if first.is_empty() { second } else { first }
    }
    let provider = auth.provider.trim();
    let status = if observation.unavailable && !auth.disabled && auth.status.as_ref() != "disabled"
    {
        "error"
    } else {
        &auth.status
    };
    let updated = auth.updated_at.max(observation.last_result_at);
    let file = source.metadata.as_ref().and_then(|info| info.as_ref().ok());
    let modified = file
        .and_then(|info| info.modified().ok())
        .map(DateTime::<Utc>::from)
        .or(updated);
    let last_refresh = DateTime::parse_from_rfc3339(attr("last_renewal_verified_at"))
        .ok()
        .map(|time| time.to_utc());
    let time = |value: Option<DateTime<Utc>>| {
        value.map_or_else(|| json!("0001-01-01T00:00:00Z"), |time| json!(time))
    };
    let mut entry = json!({
        "name": preferred(auth.file_name.trim(), &auth.id),
        "source": if source.metadata.is_some() { "file" } else { "memory" },
        "modtime": file.and_then(|info| info.modified().ok())
            .map(|time| json!(DateTime::<Utc>::from(time).with_timezone(&Local)))
            .unwrap_or_else(|| time(modified)),
        "updated_at": time(updated),
        "created_at": time(auth.created_at),
        "last_refresh": time(last_refresh),
        "next_retry_after": time(observation.next_retry_after),
        "recent_requests": observation.recent_requests,
    });
    let (account_type, account) = auth.account_info().unwrap_or_default();
    for (key, value) in [
        ("id", auth.id.as_ref()),
        ("auth_index", auth.auth_index.as_ref()),
        ("type", provider),
        ("provider", provider),
        ("label", auth.label.as_ref()),
        ("status", status),
        ("status_message", auth.attribute("status_message")),
        ("path", source.path),
        (
            "email",
            meta("email").unwrap_or_else(|| preferred(attr("email"), attr("account_email"))),
        ),
        (
            "project_id",
            preferred(meta("project_id").unwrap_or(""), attr("project_id")),
        ),
        ("account_type", account_type),
        ("account", account),
        ("note", preferred(attr("note"), meta("note").unwrap_or(""))),
        (
            "base_url",
            preferred(attr("base_url"), meta("base_url").unwrap_or("")),
        ),
    ] {
        if !value.is_empty() {
            entry[key] = json!(value);
        }
    }
    for (key, value) in [
        ("disabled", auth.disabled),
        ("unavailable", auth.unavailable || observation.unavailable),
        ("runtime_only", source.runtime_only),
        ("websockets", auth.websocket_override() == Some(true)),
    ] {
        if value {
            entry[key] = json!(value);
        }
    }
    if let Some(size) = file.map(std::fs::Metadata::len).filter(|size| *size != 0) {
        entry["size"] = json!(size);
    }
    let priority = if attr("priority").is_empty() {
        auth.metadata.get("priority").and_then(|value| {
            value
                .as_i64()
                .or_else(|| value.as_f64().map(|n| n as i64))
                .or_else(|| value.as_str()?.trim().parse().ok())
        })
    } else {
        attr("priority").parse().ok()
    };
    for (key, value) in [
        ("priority", priority.unwrap_or_default()),
        ("success", observation.success),
        ("failed", observation.failed),
    ] {
        if value != 0 {
            entry[key] = json!(value);
        }
    }
    Some(entry)
}
fn validate_auth_weight(value: &Value) -> Result<(), ServiceError> {
    for auth in
        std::iter::once(value).chain(value["api-key-entries"].as_array().into_iter().flatten())
    {
        for weight in [&auth["weight"], &auth["attributes"]["weight"]] {
            if weight.is_null() {
                continue;
            }
            let parsed = match weight {
                Value::String(value) => value
                    .trim()
                    .parse::<i64>()
                    .map_err(|_| ServiceError::new(0, "weight must be an integer"))?,
                Value::Number(value) => value
                    .as_i64()
                    .or_else(|| value.as_u64().and_then(|value| i64::try_from(value).ok()))
                    .or_else(|| {
                        value
                            .as_f64()
                            .filter(|value| value.fract() == 0.0 && value.is_finite())
                            .and_then(|value| i64::try_from(value as i128).ok())
                    })
                    .ok_or_else(|| ServiceError::new(0, "weight must be an integer"))?,
                _ => return Err(ServiceError::new(0, "weight must be an integer")),
            };
            if parsed > 1_000_000 {
                return Err(ServiceError::new(0, "weight must not exceed 1000000"));
            }
        }
    }
    Ok(())
}
fn headers_in(headers: Option<WireValues>) -> Result<HeaderMap, ServiceError> {
    let mut out = HeaderMap::new();
    for (name, values) in headers.into_iter().flatten() {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| ServiceError::new(0, e.to_string()))?;
        for value in values.into_iter().flatten() {
            out.append(
                name.clone(),
                HeaderValue::from_str(&value).map_err(|e| ServiceError::new(0, e.to_string()))?,
            );
        }
    }
    Ok(out)
}
async fn collect_response(
    response: ExecutionResponse,
    snake_case: bool,
    cancel: &CancellationToken,
) -> Result<Value, ServiceError> {
    let status = response.status.as_u16();
    let headers =
        (!response.headers.is_empty()).then(|| crate::logging::header_values(&response.headers));
    let mut stream = response.body.into_data_stream();
    let mut body = Vec::new();
    loop {
        let next = tokio::select! { _ = cancel.cancelled() => return Err(ServiceError::new(499,"operation canceled")), next = stream.next() => next };
        let Some(next) = next else {
            break;
        };
        let next = next.map_err(|e| ServiceError::new(0, e.to_string()))?;
        body.extend_from_slice(&next);
    }
    Ok(if snake_case {
        json!({"status_code":status,"headers":headers,"body":(!body.is_empty()).then(|| STANDARD.encode(body))})
    } else {
        json!({"StatusCode":status,"Headers":headers,"Body":STANDARD.encode(body)})
    })
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct AuthIndexRequest {
    #[serde(deserialize_with = "null_default")]
    auth_index: String,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct AuthSaveRequest {
    #[serde(deserialize_with = "null_default")]
    name: String,
    json: Value,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct AffinityRequest {
    #[serde(deserialize_with = "null_default")]
    provider: String,
    #[serde(deserialize_with = "null_default")]
    model: String,
    #[serde(deserialize_with = "null_default")]
    session_id: String,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct LogRequest {
    #[serde(deserialize_with = "null_default")]
    level: String,
    #[serde(deserialize_with = "null_default")]
    message: String,
    #[serde(deserialize_with = "null_default")]
    fields: BTreeMap<String, Value>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct StreamRequest {
    #[serde(deserialize_with = "null_default")]
    stream_id: String,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct OperationRequest {
    #[serde(deserialize_with = "null_default")]
    operation_id: String,
}
type WireValues = BTreeMap<String, Option<Vec<String>>>;
#[derive(Default, Deserialize)]
#[serde(default)]
struct WireProfile {
    #[serde(deserialize_with = "null_default")]
    http1_only: bool,
    #[serde(deserialize_with = "null_default")]
    disable_auto_compression: bool,
    #[serde(deserialize_with = "null_default")]
    header_profile: Vec<String>,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct HttpRequest {
    #[serde(alias = "Method", deserialize_with = "null_default")]
    method: String,
    #[serde(alias = "URL", deserialize_with = "null_default")]
    url: String,
    #[serde(alias = "Headers")]
    headers: Option<WireValues>,
    #[serde(alias = "Body")]
    body: Option<String>,
    wire_profile: Option<WireProfile>,
    request: Option<Box<HttpRequest>>,
    #[serde(deserialize_with = "null_default")]
    operation_id: String,
}
#[derive(Default, Deserialize)]
#[serde(default)]
struct ModelRequest {
    #[serde(deserialize_with = "null_default")]
    entry_protocol: String,
    #[serde(deserialize_with = "null_default")]
    exit_protocol: String,
    #[serde(deserialize_with = "null_default")]
    model: String,
    #[serde(deserialize_with = "null_default")]
    stream: bool,
    body: Option<String>,
    headers: Option<WireValues>,
    query: Option<WireValues>,
    #[serde(deserialize_with = "null_default")]
    alt: String,
    #[serde(deserialize_with = "null_default")]
    forced_provider: String,
    #[serde(deserialize_with = "null_default")]
    auth_id: String,
    #[serde(deserialize_with = "null_default")]
    proxy_url: String,
    #[serde(deserialize_with = "null_default")]
    path: String,
    #[serde(deserialize_with = "null_default")]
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
    /// Native plugin durations use Go time.Duration (nanoseconds).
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
