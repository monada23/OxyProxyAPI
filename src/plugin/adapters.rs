use super::{NativePlugin, PluginError, PluginRegistration};
use serde_json::{Value, json};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio_util::sync::CancellationToken;

impl PluginRegistration {
    fn validate(&self) -> Result<(), PluginError> {
        let metadata_valid = ["Name", "Version", "Author", "GitHubRepository"]
            .into_iter()
            .all(|field| {
                self.metadata
                    .as_object()
                    .and_then(|metadata| {
                        metadata
                            .iter()
                            .find(|(name, _)| name.eq_ignore_ascii_case(field))
                    })
                    .and_then(|(_, value)| value.as_str())
                    .is_some_and(|value| !value.trim().is_empty())
            });
        let has_capability = self.capabilities.as_object().is_some_and(|capabilities| {
            capabilities.iter().any(|(name, value)| {
                value == true
                    && matches!(
                        name.as_str(),
                        "model_registrar"
                            | "model_provider"
                            | "auth_provider"
                            | "frontend_auth_provider"
                            | "scheduler"
                            | "scheduler_continuity"
                            | "model_router"
                            | "executor"
                            | "request_translator"
                            | "request_normalizer"
                            | "request_interceptor"
                            | "request_body_patcher_before"
                            | "request_body_patcher_after"
                            | "request_interceptor_patch_body_before"
                            | "request_interceptor_patch_body_after"
                            | "request_lifecycle_plugin"
                            | "response_translator"
                            | "response_before_translator"
                            | "response_after_translator"
                            | "response_interceptor"
                            | "response_stream_interceptor"
                            | "websocket_response_observer"
                            | "thinking_applier"
                            | "usage_plugin"
                            | "command_line_plugin"
                            | "management_api"
                            | "quota_provider"
                    )
            })
        });
        if !metadata_valid || !has_capability {
            return Err(PluginError::Call(
                "invalid plugin metadata or no capabilities".into(),
            ));
        }
        Ok(())
    }
}

pub struct PluginAdapter {
    pub native: NativePlugin,
    pub registration: PluginRegistration,
    fused: Arc<AtomicBool>,
    available: AtomicBool,
    config_digest: Option<String>,
    pub(crate) thinking_identifier: Option<Arc<str>>,
    pub(crate) frontend_auth_identifier: Option<Arc<str>>,
    pub(crate) priority: i64,
}
impl PluginAdapter {
    pub fn is_active(&self) -> bool {
        !self.fused.load(Ordering::Acquire) && !self.native.is_closed()
    }
    pub(crate) fn is_available(&self) -> bool {
        self.available.load(Ordering::Acquire) && self.is_active()
    }
    pub(crate) fn set_available(&self, available: bool) {
        self.available.store(available, Ordering::Release);
    }

    pub(crate) fn with_priority(mut self: Arc<Self>, priority: i64) -> Arc<Self> {
        if self.priority == priority {
            return self;
        }
        if let Some(adapter) = Arc::get_mut(&mut self) {
            adapter.priority = priority;
            return self;
        }
        Arc::new(Self {
            native: self.native.clone(),
            registration: self.registration.clone(),
            fused: self.fused.clone(),
            available: AtomicBool::new(self.available.load(Ordering::Acquire)),
            config_digest: self.config_digest.clone(),
            thinking_identifier: self.thinking_identifier.clone(),
            frontend_auth_identifier: self.frontend_auth_identifier.clone(),
            priority,
        })
    }

    pub(crate) fn home_local_config_matches(&self, digest: &str) -> bool {
        self.config_digest.as_deref() == Some(digest)
    }
    pub(crate) fn report_failure(&self, error: &PluginError) {
        if matches!(error, PluginError::CallbackPanic) {
            self.fused.store(true, Ordering::Release);
        }
        tracing::warn!(plugin = self.native.id(), %error, "plugin callback failed");
    }

    pub async fn register(
        native: NativePlugin,
        cancellation: CancellationToken,
        yaml: &[u8],
    ) -> Result<Arc<Self>, PluginError> {
        let registration = native.register(cancellation.clone(), yaml).await?;
        registration.validate()?;
        let thinking_identifier =
            super::thinking::identifier(&native, &registration, cancellation.clone()).await;
        let frontend_auth_identifier =
            Self::frontend_auth_identifier(&native, &registration, cancellation).await;
        Ok(Arc::new(Self {
            native,
            registration,
            fused: Arc::new(AtomicBool::new(false)),
            available: AtomicBool::new(true),
            config_digest: super::config_digest::digest(yaml).ok(),
            thinking_identifier,
            frontend_auth_identifier,
            priority: serde_saphyr::from_str::<Value>(
                std::str::from_utf8(yaml).unwrap_or_default(),
            )
            .ok()
            .and_then(|value| value.get("priority").and_then(Value::as_i64))
            .unwrap_or_default(),
        }))
    }

    pub(crate) async fn frontend_auth_identifier(
        native: &NativePlugin,
        registration: &PluginRegistration,
        cancel: CancellationToken,
    ) -> Option<Arc<str>> {
        if registration.capabilities["frontend_auth_provider"] != true
            || native.id().trim().is_empty()
        {
            return None;
        }
        let result = native
            .rpc::<Value>(cancel, "frontend_auth.identifier", &json!({}))
            .await
            .ok()?;
        let identifier = result.get("identifier")?.as_str()?.trim();
        if identifier.is_empty() {
            return None;
        }
        Some(Arc::from(format!(
            "plugin:{}:{identifier}",
            native.id().trim()
        )))
    }

    pub(crate) async fn reconfigure(
        &self,
        cancel: CancellationToken,
        yaml: &[u8],
    ) -> (Result<Arc<Self>, PluginError>, bool) {
        if !self.is_active() {
            return (Err(PluginError::Closed), false);
        }
        let (registration, accepted) = self
            .native
            .lifecycle_registration(cancel.clone(), "plugin.reconfigure", yaml)
            .await;
        let result = registration.and_then(|registration| {
            registration.validate()?;
            Ok(Self {
                native: self.native.clone(),
                registration,
                fused: self.fused.clone(),
                available: AtomicBool::new(true),
                config_digest: super::config_digest::digest(yaml).ok(),
                thinking_identifier: None,
                frontend_auth_identifier: None,
                priority: serde_saphyr::from_str::<Value>(
                    std::str::from_utf8(yaml).unwrap_or_default(),
                )
                .ok()
                .and_then(|value| value.get("priority").and_then(Value::as_i64))
                .unwrap_or_default(),
            })
        });
        let result = match result {
            Ok(mut adapter) => {
                adapter.thinking_identifier = super::thinking::identifier(
                    &adapter.native,
                    &adapter.registration,
                    cancel.clone(),
                )
                .await;
                adapter.frontend_auth_identifier =
                    Self::frontend_auth_identifier(&adapter.native, &adapter.registration, cancel)
                        .await;
                Ok(Arc::new(adapter))
            }
            Err(error) => Err(error),
        };
        if let Err(error) = &result {
            self.report_failure(error);
        }
        (result, accepted)
    }

    /// Calls the native capability with the source RPC request shape. Open JSON
    /// retains provider/plugin-owned fields rather than projecting a lossy AST.
    pub async fn invoke(
        &self,
        cancel: CancellationToken,
        method: &str,
        request: Value,
    ) -> Result<Value, PluginError> {
        self.invoke_inner(cancel, method, request, None, None).await
    }

    pub(crate) async fn invoke_with_proxy(
        &self,
        cancel: CancellationToken,
        method: &str,
        request: Value,
        proxy: &str,
    ) -> Result<Value, PluginError> {
        self.invoke_inner(cancel, method, request, None, Some(proxy))
            .await
    }

    pub async fn invoke_with_context(
        &self,
        cancel: CancellationToken,
        method: &str,
        request: Value,
        context: Arc<crate::core::RequestContext>,
    ) -> Result<Value, PluginError> {
        self.invoke_inner(cancel, method, request, Some(context), None)
            .await
    }

    pub(crate) async fn invoke_inner(
        &self,
        cancel: CancellationToken,
        method: &str,
        mut request: Value,
        context: Option<Arc<crate::core::RequestContext>>,
        proxy: Option<&str>,
    ) -> Result<Value, PluginError> {
        if !self.is_active() {
            return Err(PluginError::Closed);
        }
        let capability = match method {
            "model.register" => "model_registrar",
            "model.static" | "model.for_auth" => "model_provider",
            "auth.identifier" | "auth.parse" | "auth.login.start" | "auth.login.poll"
            | "auth.refresh" => "auth_provider",
            "frontend_auth.identifier" | "frontend_auth.authenticate" => "frontend_auth_provider",
            "scheduler.pick" | "scheduler.pick.cancel" => "scheduler",
            "scheduler.continuity" => "scheduler_continuity",
            "model.route" => "model_router",
            "executor.identifier"
            | "executor.execute"
            | "executor.execute_stream"
            | "executor.count_tokens"
            | "executor.http_request" => "executor",
            "request.translate" => "request_translator",
            "request.normalize" => "request_normalizer",
            "request.intercept_before" | "request.intercept_after" => "request_interceptor",
            "request.complete" => "request_lifecycle_plugin",
            "response.translate" => "response_translator",
            "response.normalize_before" => "response_before_translator",
            "response.normalize_after" => "response_after_translator",
            "response.intercept_after" => "response_interceptor",
            "response.intercept_stream_chunk" => "response_stream_interceptor",
            "websocket.response_event" => "websocket_response_observer",
            "thinking.identifier" | "thinking.apply" => "thinking_applier",
            "usage.handle" => "usage_plugin",
            "command_line.register" | "command_line.execute" => "command_line_plugin",
            "management.register" | "management.handle" => "management_api",
            "quota.identifier" | "quota.describe" | "quota.fetch" | "quota.reset" => {
                "quota_provider"
            }
            "plugin.quiesce" | "plugin.reconfigure" | "plugin.shutdown" => "",
            _ => return Err(PluginError::Call(format!("unknown plugin method {method}"))),
        };
        let caps = &self.registration.capabilities;
        if !capability.is_empty() && caps.get(capability).and_then(Value::as_bool) != Some(true) {
            return Err(PluginError::Call(format!(
                "plugin does not declare {capability}"
            )));
        }
        let schema = self.registration.schema_version;
        let object = request
            .as_object_mut()
            .ok_or_else(|| PluginError::Call("RPC request must be an object".into()))?;
        if method == "frontend_auth.authenticate"
            && schema >= 7
            && [
                "frontend_auth_provider_omit_body",
                "frontend_auth_omit_body",
            ]
            .into_iter()
            .any(|name| caps.get(name).and_then(Value::as_bool) == Some(true))
        {
            object.insert("Body".into(), Value::Null);
            object.insert("DecodedBody".into(), Value::Null);
        }
        if matches!(
            method,
            "request.intercept_before" | "request.intercept_after"
        ) && schema >= 7
        {
            let flag = if method.ends_with("before") {
                "request_interceptor_omit_body_before"
            } else {
                "request_interceptor_omit_body_after"
            };
            if caps.get(flag).and_then(Value::as_bool) == Some(true) {
                object.insert("Body".into(), Value::Null);
            }
        }
        if method == "response.intercept_stream_chunk"
            && object
                .get("ChunkIndex")
                .and_then(Value::as_i64)
                .is_some_and(|index| index >= 0)
        {
            if schema >= 3 {
                object.insert("OriginalRequest".into(), Value::Null);
                object.insert("RequestBody".into(), Value::Null);
            }
            if schema >= 5 {
                object.insert("HistoryChunks".into(), Value::Null);
            }
        }
        let scope = self.native.open_callback(cancel.clone())?;
        let proxy = proxy.or_else(|| {
            if matches!(method, "auth.login.start" | "auth.login.poll") {
                object
                    .get("Host")
                    .and_then(|host| host["ProxyURL"].as_str())
            } else {
                None
            }
        });
        if let Some(proxy) = proxy.map(str::trim).filter(|proxy| !proxy.is_empty()) {
            scope.bind_http_proxy(Arc::from(proxy))?;
        }
        if let Some(context) = context {
            scope.bind_request(context)?;
        }
        if method == "scheduler.pick"
            && schema >= 11
            && caps.get("scheduler_pick_cancel").and_then(Value::as_bool) == Some(true)
        {
            let options = object.entry("Options").or_insert(Value::Null);
            if options.is_null() {
                *options = json!({});
            }
            let metadata = options
                .as_object_mut()
                .ok_or_else(|| PluginError::Call("scheduler Options must be an object".into()))?
                .entry("Metadata")
                .or_insert(Value::Null);
            if metadata.is_null() {
                *metadata = json!({});
            }
            let metadata = metadata
                .as_object_mut()
                .ok_or_else(|| PluginError::Call("scheduler Metadata must be an object".into()))?;
            let selection_id = match metadata
                .get("selection_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
            {
                Some(id) => id.to_owned(),
                None => {
                    let id = uuid::Uuid::new_v4().to_string();
                    metadata.insert("selection_id".into(), Value::String(id.clone()));
                    id
                }
            };
            let plugin_meta = object.get("Plugin").cloned().unwrap_or(Value::Null);
            let native = self.native.clone();
            let watched = cancel.clone();
            let notifier = tokio::spawn(async move {
                watched.cancelled().await;
                let notification =
                    json!({"plugin":plugin_meta,"selection_id":selection_id,"reason":"canceled"});
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    native.rpc::<Value>(
                        CancellationToken::new(),
                        "scheduler.pick.cancel",
                        &notification,
                    ),
                )
                .await;
            });
            let result = self.native.rpc_with_scope(&scope, method, &request).await;
            if !cancel.is_cancelled() {
                notifier.abort();
            }
            return result;
        }
        self.native.rpc_with_scope(&scope, method, &request).await
    }

    pub async fn execute_stream(
        &self,
        bridge: &Arc<super::stream::StreamBridge>,
        cancel: CancellationToken,
        request: Value,
    ) -> Result<super::stream::PluginStream, PluginError> {
        self.execute_stream_scoped(bridge, cancel, request, None, None)
            .await
    }

    pub async fn execute_stream_with_context(
        &self,
        bridge: &Arc<super::stream::StreamBridge>,
        cancel: CancellationToken,
        request: Value,
        context: Arc<crate::core::RequestContext>,
    ) -> Result<super::stream::PluginStream, PluginError> {
        self.execute_stream_scoped(bridge, cancel, request, Some(context), None)
            .await
    }

    pub(crate) async fn execute_stream_scoped(
        &self,
        bridge: &Arc<super::stream::StreamBridge>,
        cancel: CancellationToken,
        request: Value,
        context: Option<Arc<crate::core::RequestContext>>,
        proxy: Option<&str>,
    ) -> Result<super::stream::PluginStream, PluginError> {
        if !self.is_active() {
            return Err(PluginError::Closed);
        }
        if self
            .registration
            .capabilities
            .get("executor")
            .and_then(Value::as_bool)
            != Some(true)
        {
            return Err(PluginError::Call("plugin does not declare executor".into()));
        }
        bridge
            .execute_stream_scoped(&self.native, cancel, request, context, proxy)
            .await
    }

    pub async fn patch_body(
        &self,
        cancel: CancellationToken,
        before: bool,
        body: &[u8],
    ) -> Result<Value, PluginError> {
        let flags = if before {
            [
                "request_body_patcher_before",
                "request_interceptor_patch_body_before",
            ]
        } else {
            [
                "request_body_patcher_after",
                "request_interceptor_patch_body_after",
            ]
        };
        if self.registration.schema_version < 8
            || !flags.into_iter().any(|flag| {
                self.registration
                    .capabilities
                    .get(flag)
                    .and_then(Value::as_bool)
                    == Some(true)
            })
        {
            return Err(PluginError::Call(
                "plugin does not declare body patch capability".into(),
            ));
        }
        let method = if before {
            "request.patch_body_before"
        } else {
            "request.patch_body_after"
        };
        let response = self.native.call(cancel, method, body).await?;
        let envelope: super::RpcEnvelope = serde_json::from_slice(&response)?;
        if !envelope.ok {
            return Err(envelope
                .error
                .unwrap_or_else(|| super::RpcError {
                    code: "plugin_error".into(),
                    message: "plugin returned an error".into(),
                    ..super::RpcError::default()
                })
                .into());
        }
        Ok(envelope.result.unwrap_or(Value::Null))
    }
}
