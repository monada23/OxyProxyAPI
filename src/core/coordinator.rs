//! Request orchestration. Only ExecutionTask owns a started operation through completion.
mod antigravity_credits;
mod codex_continuity;
mod credential_management;
pub(crate) mod home_local_executor;
use codex_continuity::{ContinuitySession, Gate};
pub mod realtime;
mod session_control;
pub use session_control::{WebsocketInput, WebsocketInputDisposition};
mod catalog_capabilities;
mod control_http;
pub(crate) mod session_turn;
pub use control_http::{ControlAuthorization, ControlHttpRequest, ControlHttpTarget};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    AttemptOutcome, CredentialId, CredentialSnapshot, ExecutionError, ExecutionObservation,
    ExecutionRequest, ExecutionResponse, PreparedRequest, ProviderId, RequestContext,
    ScopeSnapshot, SelectionRequest,
    execution::{ExecutionOwner, ExecutionTask, ResponseTransform},
    home_execution::{HomeExecution, HomeUsageQueue},
    inflight::{InFlightExecution, InFlightTracker},
    lifecycle::RequestLifecycle,
    model_alias::resolve as resolve_model_alias,
    plugin_execution::Executor,
    presentation::ResponsePresentation,
    usage_publication::UsagePublisher,
};
use crate::{
    config::Config,
    home::{DispatchRequest, HomeClient, SchedulerContext, release::ReleaseFlusher},
    plugin::{
        CompletionOutcome, ExecutionFuture, RequestCompletion, RequestInterceptors, ScopedExecutor,
        TranslationHooks, adapters::PluginAdapter, stream::StreamBridge,
    },
    providers::ProviderExecutor,
    registry::ModelRegistry,
    runtime::{RuntimeTasks, credentials::Credentials},
    scheduler::{RetryState, Scheduler, SelectionError, SessionInfo, SessionInput},
    translate::common::thinking,
};

#[derive(Clone)]
pub struct ExecutionAuthority {
    home: Option<Arc<HomeExecution>>,
    required: bool,
}

#[derive(Clone)]
pub struct Coordinator {
    pub scheduler: Arc<Scheduler>,
    pub registry: Arc<ModelRegistry>,
    pub tasks: Arc<RuntimeTasks>,
    config: Arc<RwLock<Arc<Config>>>,
    executors: Arc<RwLock<BTreeMap<ProviderId, Executor>>>,
    plugin_executors: Arc<RwLock<BTreeMap<(String, ProviderId), Executor>>>,
    plugin_auth: Arc<RwLock<BTreeMap<ProviderId, Arc<PluginAdapter>>>>,
    plugins: Arc<RwLock<Arc<[Arc<PluginAdapter>]>>>,
    plugin_schedulers: crate::plugin::scheduler::PluginSchedulers,
    interceptors: Arc<RwLock<RequestInterceptors>>,
    hooks: Arc<RwLock<Option<Arc<TranslationHooks>>>>,
    credentials: Arc<RwLock<Option<Arc<Credentials>>>>,
    home: Arc<RwLock<Option<Arc<HomeExecution>>>>,
    home_aliases: Arc<super::home_session_alias::HomeSessionAliasCache>,
    home_usage: Arc<HomeUsageQueue>,
    home_required: Arc<AtomicBool>,
    logger: Arc<RwLock<Option<Arc<crate::logging::Logger>>>>,
    in_flight: Arc<InFlightTracker>,
    usage_publisher: Arc<RwLock<Option<Arc<dyn UsagePublisher>>>>,
}

impl Coordinator {
    pub fn new(
        config: Arc<Config>,
        scheduler: Arc<Scheduler>,
        registry: Arc<ModelRegistry>,
        tasks: Arc<RuntimeTasks>,
    ) -> Self {
        let home_required = config.value.pointer("/home/enabled") == Some(&Value::Bool(true));
        let config = Arc::new(RwLock::new(config));
        Self {
            scheduler,
            registry,
            tasks,
            config: config.clone(),
            executors: Arc::default(),
            plugin_executors: Arc::default(),
            plugin_auth: Arc::default(),
            plugins: Arc::new(RwLock::new(Arc::from([]))),
            plugin_schedulers: Default::default(),
            interceptors: Arc::default(),
            hooks: Arc::default(),
            credentials: Arc::default(),
            home: Arc::default(),
            home_aliases: Arc::default(),
            home_usage: Arc::new(HomeUsageQueue::new(config)),
            home_required: Arc::new(AtomicBool::new(home_required)),
            logger: Arc::default(),
            in_flight: Arc::default(),
            usage_publisher: Arc::default(),
        }
    }
    /// Reuse pinned refresh/persistence and its grant fences for permanent-token quota checks.
    pub async fn revalidate_devin_quotas(
        &self,
        now: Instant,
        wall: chrono::DateTime<chrono::Utc>,
        cancel: CancellationToken,
    ) {
        if self.home_required.load(Ordering::Acquire) {
            return;
        }
        for credential in self.scheduler.claim_devin_quota_revalidation(now, wall) {
            if cancel.is_cancelled() {
                return;
            }
            if self
                .scheduler
                .credential(&credential.id)
                .is_none_or(|current| {
                    (
                        current.registration_epoch,
                        current.credential_version,
                        current.generation,
                    ) != (
                        credential.registration_epoch,
                        credential.credential_version,
                        credential.generation,
                    )
                })
            {
                continue;
            }
            if let Err(error) = self
                .management_refresh(&credential.id, cancel.child_token())
                .await
            {
                tracing::warn!(credential_id = %credential.id, status = %error.status, "Devin quota revalidation failed");
            }
        }
    }

    pub fn in_flight_snapshot(
        &self,
    ) -> (
        i64,
        Option<chrono::DateTime<chrono::Utc>>,
        BTreeMap<String, i64>,
    ) {
        self.in_flight.snapshot()
    }

    pub fn set_logger(&self, logger: Arc<crate::logging::Logger>) {
        *self.logger.write().unwrap_or_else(|e| e.into_inner()) = Some(logger);
    }

    pub fn set_config(&self, config: Arc<Config>) {
        let previous_home_ttl = self.home_session_ttl();
        self.home_required.store(
            config.value.pointer("/home/enabled") == Some(&Value::Bool(true)),
            Ordering::Release,
        );
        *self.config.write().unwrap_or_else(|e| e.into_inner()) = config;
        if previous_home_ttl != self.home_session_ttl() {
            self.home_aliases.clear();
        }
    }
    pub fn set_credentials(&self, credentials: Arc<Credentials>) {
        *self.credentials.write().unwrap_or_else(|e| e.into_inner()) = Some(credentials);
    }
    pub fn set_plugins(&self, plugins: Arc<[Arc<PluginAdapter>]>) {
        self.plugin_schedulers.publish(plugins.clone());
        self.interceptors
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .publish(plugins.clone());
        *self.hooks.write().unwrap_or_else(|e| e.into_inner()) =
            Some(Arc::new(TranslationHooks::new(plugins.clone())));
        *self.plugins.write().unwrap_or_else(|e| e.into_inner()) = plugins;
    }
    pub fn begin_plugin_scheduler_reload(&self) -> crate::plugin::scheduler::SchedulerReload {
        self.plugin_schedulers.begin_reload()
    }
    pub fn set_usage_publisher(&self, publisher: Option<Arc<dyn UsagePublisher>>) {
        *self
            .usage_publisher
            .write()
            .unwrap_or_else(|error| error.into_inner()) = publisher;
    }

    pub(crate) fn usage_publisher(&self) -> Option<Arc<dyn UsagePublisher>> {
        self.usage_publisher
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }
    pub fn register_executor(&self, provider: ProviderId, executor: Arc<ProviderExecutor>) {
        self.executors
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(provider, Executor::Native(executor));
    }
    pub fn register_plugin_executor(
        &self,
        provider: ProviderId,
        adapter: Arc<PluginAdapter>,
        bridge: Arc<StreamBridge>,
        catalogs: Arc<crate::registry::catalog::Catalogs>,
        models: Arc<[Arc<crate::registry::ModelInfo>]>,
    ) {
        self.bind_plugin_executor(provider, adapter, bridge, catalogs, models, true);
    }

    pub(crate) fn bind_plugin_executor(
        &self,
        provider: ProviderId,
        adapter: Arc<PluginAdapter>,
        bridge: Arc<StreamBridge>,
        catalogs: Arc<crate::registry::catalog::Catalogs>,
        models: Arc<[Arc<crate::registry::ModelInfo>]>,
        make_default: bool,
    ) {
        let mut bindings = self
            .plugin_executors
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let executor = Executor::Plugin {
            adapter: adapter.clone(),
            bridge,
            input_formats: super::plugin_execution::declared_formats(
                &adapter.registration.capabilities,
                "executor_input_formats",
            ),
            output_formats: super::plugin_execution::declared_formats(
                &adapter.registration.capabilities,
                "executor_output_formats",
            ),
            provider: provider.clone(),
            config: self.config.clone(),
            catalogs,
            registry: self.registry.clone(),
            models,
            local: None,
            authless: false,
            primary_binding: bindings
                .iter()
                .find_map(|((plugin, provider), executor)| {
                    (plugin == adapter.native.id()
                        && matches!(
                            executor,
                            Executor::Plugin {
                                primary_binding: true,
                                ..
                            }
                        ))
                    .then_some(provider)
                })
                .is_none_or(|primary| primary == &provider),
        };
        bindings.insert(
            (adapter.native.id().to_owned(), provider.clone()),
            executor.clone(),
        );
        drop(bindings);
        if make_default {
            self.executors
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .insert(provider, executor);
        }
    }
    pub fn register_plugin_auth_provider(
        &self,
        provider: ProviderId,
        adapter: Arc<PluginAdapter>,
    ) -> Result<(), ExecutionError> {
        if !adapter.is_active()
            || adapter
                .registration
                .capabilities
                .get("auth_provider")
                .and_then(Value::as_bool)
                != Some(true)
            || provider.trim().is_empty()
        {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid_auth_provider",
                "Plugin does not declare an active auth provider",
            ));
        }
        self.plugin_auth
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(Arc::from(provider.trim().to_ascii_lowercase()), adapter);
        Ok(())
    }

    pub fn remove_executor(&self, provider: &str) {
        self.executors
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove(provider);
        self.plugin_executors
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(_, id), _| id.as_ref() != provider);
    }
    pub fn set_home(&self, client: Arc<HomeClient>, releases: Arc<ReleaseFlusher>) {
        self.home_usage.bind(Some(client.clone()));
        self.home_usage.start(&self.tasks);
        *self.home.write().unwrap_or_else(|e| e.into_inner()) = Some(HomeExecution::new(
            client,
            releases,
            self.home_usage.clone(),
            self.home_aliases.clone(),
            self.scheduler.clone(),
        ));
        self.home_required.store(true, Ordering::Release);
    }
    pub fn clear_home(&self) {
        self.home_usage.bind(None);
        self.home_aliases.clear();
        self.home.write().unwrap_or_else(|e| e.into_inner()).take();
    }
    pub fn execution_authority(
        &self,
        client: Option<&Arc<HomeClient>>,
    ) -> Result<ExecutionAuthority, ExecutionError> {
        let authority = ExecutionAuthority {
            home: self
                .home
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone(),
            required: self.home_required.load(Ordering::Acquire),
        };
        let matches = match (client, authority.home.as_ref()) {
            (Some(client), Some(home)) => Arc::ptr_eq(client, &home.client),
            (None, None) => !authority.required,
            _ => false,
        };
        let healthy = authority
            .home
            .as_ref()
            .is_none_or(|home| home.client.heartbeat_ok());
        if !matches || !healthy {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_unavailable",
                "Home control center unavailable",
            ));
        }
        Ok(authority)
    }

    pub async fn execute(
        &self,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.launch(request, context, cancel, None, None, None)
            .await
    }
    pub async fn execute_with_response_transform(
        &self,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        transform: ResponseTransform,
        authority: Option<ExecutionAuthority>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.launch(request, context, cancel, Some(transform), None, authority)
            .await
    }

    pub async fn execute_with_response_presentation(
        &self,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        transform: Option<ResponseTransform>,
        presentation: ResponsePresentation,
        authority: Option<ExecutionAuthority>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        if tokio::time::Instant::now()
            .checked_add(presentation.interval)
            .is_none()
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "Invalid response keepalive interval",
            ));
        }
        self.launch(
            request,
            context,
            cancel,
            transform,
            Some(presentation),
            authority,
        )
        .await
    }

    pub async fn count_tokens(
        &self,
        mut request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        request.operation = Arc::from("count_tokens");
        request.stream = false;
        self.launch(request, context, cancel, None, None, None)
            .await
    }

    pub(crate) async fn execute_websocket_turn(
        &self,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        transform: ResponseTransform,
        authority: ExecutionAuthority,
        committed: Arc<AtomicBool>,
        retry: Option<Box<session_turn::WebsocketRetry>>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.launch_websocket(
            request,
            context,
            cancel,
            Some(transform),
            None,
            Some(authority),
            Some(committed),
            retry,
        )
        .await
    }

    async fn launch(
        &self,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        response_transform: Option<ResponseTransform>,
        presentation: Option<ResponsePresentation>,
        authority: Option<ExecutionAuthority>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.launch_websocket(
            request,
            context,
            cancel,
            response_transform,
            presentation,
            authority,
            None,
            None,
        )
        .await
    }

    async fn launch_websocket(
        &self,
        mut request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        response_transform: Option<ResponseTransform>,
        presentation: Option<ResponsePresentation>,
        authority: Option<ExecutionAuthority>,
        websocket_committed: Option<Arc<AtomicBool>>,
        websocket_retry: Option<Box<session_turn::WebsocketRetry>>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let authority = authority.unwrap_or_else(|| ExecutionAuthority {
            home: self
                .home
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone(),
            required: self.home_required.load(Ordering::Acquire),
        });
        let mut home_headers = request
            .metadata
            .remove("home_dispatch_headers")
            .map(serde_json::from_value::<BTreeMap<String, String>>)
            .transpose()
            .map_err(|_| {
                failure(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    "Invalid trusted Home headers",
                )
            })?;
        let home_query = request
            .metadata
            .remove("home_dispatch_query")
            .map(serde_json::from_value::<BTreeMap<String, String>>)
            .transpose()
            .map_err(|_| {
                failure(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    "Invalid trusted Home query",
                )
            })?;
        let cancel = cancel.child_token();
        let guard = cancel.clone().drop_guard();
        let mut context = (*context).clone();
        context.antigravity_credits = false;
        if authority.home.is_some() {
            let query_credential = home_query_credential(home_query.as_ref(), &request.query);
            let query_injected = home_query_injection(&request.headers, query_credential);
            let headers = home_headers
                .get_or_insert_with(|| home_dispatch_headers(&request.headers, query_injected));
            if context.caller_scope.is_empty() {
                context.caller_scope =
                    home_request_caller_scope(&request.headers, headers, query_injected)
                        .unwrap_or_default();
            }
            if request
                .source_format
                .trim()
                .eq_ignore_ascii_case("openai-image")
            {
                let user_agent = request
                    .headers
                    .get_all(http::header::USER_AGENT)
                    .iter()
                    .filter_map(|value| value.to_str().ok())
                    .map(str::trim)
                    .find(|value| !value.is_empty())
                    .or_else(|| {
                        headers
                            .iter()
                            .find(|(name, _)| name.eq_ignore_ascii_case("user-agent"))
                            .map(|(_, value)| value.trim())
                            .filter(|value| !value.is_empty())
                    })
                    .unwrap_or_default();
                if !crate::http::common::is_codex_client_user_agent(user_agent) {
                    headers.insert("user-agent".into(), "codex_cli_rs".into());
                }
            }
        }

        if request.metadata.contains_key("skip_interceptor_plugin_id") {
            context.request_id = Uuid::new_v4();
        }
        if context.requested_model.is_empty() {
            context.requested_model = request.model.clone();
        }
        context.route = request.path.clone();
        context.source_format = request.source_format.clone();
        request
            .metadata
            .insert("request_id".into(), json!(context.request_id));
        request
            .metadata
            .insert("caller_scope".into(), json!(context.caller_scope));
        let mut interceptors = self
            .interceptors
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(origin) = request
            .metadata
            .get("skip_interceptor_plugin_id")
            .and_then(Value::as_str)
        {
            interceptors = interceptors.except(origin);
        }
        if context.translation_hooks.is_none() {
            context.translation_hooks =
                self.hooks.read().unwrap_or_else(|e| e.into_inner()).clone();
        }
        let now = chrono::Utc::now();
        let in_flight =
            (!authority.required && authority.home.is_none()).then(|| self.in_flight.begin(now));
        let execution = in_flight.clone();
        let lifecycle = RequestLifecycle::new(
            interceptors.clone(),
            RequestCompletion {
                request_id: context.request_id.to_string(),
                trace_id: context.trace_id.to_string(),
                source_format: request.source_format.to_string(),
                model: request.model.to_string(),
                requested_model: context.requested_model.to_string(),
                stream: request.stream,
                outcome: CompletionOutcome::Failed,
                status_code: 0,
                error: String::new(),
                started_at: now,
                completed_at: now,
                metadata: request.metadata.clone(),
            },
        )
        .with_logging(
            self.logger
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .zip(context.request_capture.clone()),
        )
        .with_presentation(presentation.is_some());
        let lifecycle = websocket_retry
            .as_ref()
            .and_then(|retry| retry.lifecycle.clone())
            .unwrap_or(lifecycle);
        let coordinator = self.clone();
        let shutdown = self.tasks.cancel.clone();
        let (send, receive) = oneshot::channel();
        let committed = websocket_committed.unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
        let (continuity_wait, wait_observer) = tokio::sync::watch::channel(false);
        self.tasks.spawn(async move {
            let capture = presentation
                .as_ref()
                .and_then(|_| context.request_capture.clone());
            let run_lifecycle = lifecycle.clone();
            let run_cancel = cancel.clone();
            let run_committed = committed.clone();
            let home_owned = authority.home.is_some();
            let run = async move {
                tokio::select! {
                    biased;
                    _ = run_cancel.cancelled(), if home_owned => Err(canceled()),
                    result = coordinator.run(
                        request, context, interceptors, run_lifecycle, run_cancel.clone(),
                        response_transform, home_headers, home_query, authority, execution,
                        run_committed, continuity_wait, websocket_retry,
                    ) => result,
                }
            };
            if let Some(presentation) = presentation {
                return super::presentation::relay(
                    run,
                    lifecycle,
                    capture,
                    cancel,
                    shutdown,
                    send,
                    presentation,
                    committed,
                    wait_observer,
                )
                .await;
            }
            tokio::pin!(run);
            let result = tokio::select! {
                result = &mut run => result,
                _ = shutdown.cancelled() => { cancel.cancel(); run.await }
            };
            if let Err(error) = &result {
                lifecycle.error_response(error);
                lifecycle
                    .complete(
                        if cancel.is_cancelled() {
                            CompletionOutcome::Canceled
                        } else {
                            CompletionOutcome::Failed
                        },
                        error.status.as_u16(),
                        &error.message,
                    )
                    .await;
            }
            let _ = send.send(result);
            Ok(())
        });
        let result = receive
            .await
            .unwrap_or_else(|_| {
                Err(failure(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "execution_failed",
                    "Coordinator task stopped",
                ))
            })
            .map(|mut response| {
                if let Some(execution) = in_flight {
                    response.body = execution.wrap_body(response.body);
                }
                response
            });
        let _ = guard.disarm();
        result
    }

    async fn run(
        &self,
        mut request: ExecutionRequest,
        mut context: RequestContext,
        interceptors: RequestInterceptors,
        lifecycle: RequestLifecycle,
        cancel: CancellationToken,
        response_transform: Option<ResponseTransform>,
        home_headers: Option<BTreeMap<String, String>>,
        home_query: Option<BTreeMap<String, String>>,
        authority: ExecutionAuthority,
        in_flight: Option<InFlightExecution>,
        committed: Arc<AtomicBool>,
        continuity_wait: tokio::sync::watch::Sender<bool>,
        websocket_retry: Option<Box<session_turn::WebsocketRetry>>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        request.metadata.remove("public_stream_keepalive_seconds");
        request.metadata.remove("public_http_generation");
        let config = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let keepalive_seconds = config
            .get("streaming.keepalive-seconds")
            .and_then(Value::as_u64);
        let passthrough_headers = config
            .get("passthrough-headers")
            .or_else(|| config.get("requests.passthrough-headers"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if authority.required && authority.home.is_none() {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_unavailable",
                "Home control center unavailable",
            ));
        }
        let home = authority.home;
        let local_http = home.is_none() && public_http_generation(&request);
        let native_websocket_turn = request.metadata.get("downstream_websocket")
            == Some(&Value::Bool(true))
            && session_turn::self_contained(&request.original_payload)
            && request.metadata.get("required_upstream_websocket") != Some(&Value::Bool(true));
        let mut websocket_failover_used = websocket_retry.is_some();
        let mut continuity = ContinuitySession::default();
        let bootstrap_retry_limit =
            if home.is_none() && http_stream_generation(&request, response_transform.as_ref()) {
                config
                    .get("streaming.bootstrap-retries")
                    .or_else(|| config.get("requests.streaming.bootstrap-retries"))
                    .and_then(Value::as_i64)
                    .unwrap_or_default()
                    .clamp(0, i64::from(u32::MAX)) as u32
            } else {
                0
            };
        let mut bootstrap_retries = 0;
        let _home_producer = home
            .as_ref()
            .map(|home| home.producer(&cancel))
            .transpose()?;
        if self.tasks.cancel.is_cancelled() {
            return Err(canceled());
        }
        check_cancel(&cancel)?;
        if let Some(termination) = interceptors
            .before_auth(&mut request, &context, cancel.clone())
            .await?
        {
            lifecycle
                .complete(
                    CompletionOutcome::Rejected,
                    termination.response.status.as_u16(),
                    "",
                )
                .await;
            return Ok(termination.response);
        }
        // Before-auth edits are the common baseline; each candidate gets an independent copy.
        let mut session = self.enrich(&mut request, &mut context);
        let ceiling = request
            .metadata
            .contains_key("skip_interceptor_plugin_id")
            .then(|| context.scope.clone());
        let mut home_local = match &home {
            Some(home) => {
                self.authorize_home_local_executor(
                    &mut request,
                    &mut context,
                    home,
                    home_headers.as_ref(),
                    home_query.as_ref(),
                    &cancel,
                )
                .await?
            }
            None => None,
        };
        let local_plugin = home_local.is_some();
        let mut standalone_executor = if home.is_none() {
            self.route_plugins(&mut request, &context, cancel.clone())
                .await?
        } else {
            None
        };
        let direct_plugin = standalone_executor.is_some();
        let mut retry = self.scheduler.retry_state();
        let mut home_retry_limit = None;
        let mut home_round_pending = false;
        let mut home_round_waited = false;
        let mut rejected = HashSet::<CredentialId>::new();
        let mut last_rejection = None;
        let mut last_error = None;
        let mut attempted_auths = HashSet::new();
        let mut observed_credentials = if home.is_none() && !direct_plugin {
            self.scheduler.credentials()
        } else {
            Vec::new()
        };
        if let Some(resume) = websocket_retry {
            resume.source.check_owner(&context)?;
            if !match (&home, &resume.source.home) {
                (Some(home), Some(grant)) => Arc::ptr_eq(home, &grant.home),
                (None, None) => true,
                _ => false,
            } {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "home_unavailable",
                    "Websocket execution authority changed",
                ));
            }
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(canceled()),
                _ = resume.source.released.cancelled() => {}
            }
            if let Some(grant) = &resume.source.home {
                self.release_home_before_redispatch(grant, &cancel).await?;
            }
            retry.record_attempt(&resume.source.credential);
            attempted_auths.insert(resume.source.credential.id.clone());
            request.metadata.remove("auth_id");
            rejected.insert(resume.source.credential.id.clone());
            if !self
                .codex_websocket_failover_gate(
                    &request,
                    codex_continuity::positive_quota(&resume.error),
                    &mut context,
                    ceiling.as_ref(),
                    &session,
                    &rejected,
                    &mut continuity,
                    &retry,
                    &continuity_wait,
                    &committed,
                    home.as_ref(),
                    home_headers.as_ref(),
                    &cancel,
                )
                .await?
            {
                return Err(resume.error);
            }
            observed_credentials = if home.is_none() {
                self.scheduler.credentials()
            } else {
                Vec::new()
            };
            if home.is_none() && !retry.next_round(&observed_credentials) {
                return Err(resume.error);
            }
            if home.is_some() {
                retry.restart_round();
            }
            continuity.prior_attempt = true;
            last_error = Some(resume.error);
        }
        let mut pending_release: Option<Arc<super::home_execution::HomeGrant>> = None;
        loop {
            let mut source_bootstrap_credential = None;
            loop {
                check_cancel(&cancel)?;
                if let Some(grant) = pending_release.take() {
                    self.release_home_before_redispatch(&grant, &cancel).await?;
                }
                if (local_http || (native_websocket_turn && websocket_failover_used))
                    && (continuity.terminated
                        || continuity.expired()
                        || (continuity.prior_attempt
                            && committed.load(Ordering::SeqCst)
                            && last_error.is_some()))
                {
                    return Err(last_error.unwrap_or_else(|| {
                        failure(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "continuity_terminated",
                            "Codex continuity terminated",
                        )
                    }));
                }
                if retry.round_full() {
                    let advance = if home.is_some() {
                        last_error.as_ref().is_some_and(|error: &ExecutionError| {
                            matches!(
                                error.status.as_u16(),
                                403 | 408 | 429 | 500 | 502 | 503 | 504
                            )
                        }) && retry.next_home_round(home_retry_limit)
                    } else {
                        self.advance_local_round(
                            &request,
                            &context,
                            &session,
                            &rejected,
                            &mut retry,
                            last_error.as_ref(),
                            &continuity,
                            &cancel,
                        )
                        .await?
                    };
                    if (last_rejection.is_some() && last_error.is_none()) || !advance {
                        break;
                    }
                    if home.is_some() {
                        home_round_pending = true;
                        home_round_waited = false;
                    }
                }
                let mut continuity_unavailable = false;
                let retained = if home.is_some() && !local_plugin {
                    self.retained_home_websocket(
                        &request,
                        &context,
                        &retry,
                        &rejected,
                        last_error.is_some(),
                        &cancel,
                    )
                    .await?
                } else {
                    None
                };
                let selected = if let Some(local) = home_local.take() {
                    Ok(local)
                } else if local_plugin {
                    return Err(last_error.unwrap_or_else(|| {
                        failure(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "local_executor_unavailable",
                            "Local plugin executor is unavailable",
                        )
                    }));
                } else if let Some(executor) = standalone_executor.take() {
                    let Executor::Plugin { provider, .. } = &executor else {
                        unreachable!("direct plugin executor")
                    };
                    Ok((
                        ExecutionOwner::Retained {
                            credential: Arc::new(CredentialSnapshot {
                                provider: provider.clone(),
                                status: Arc::from("active"),
                                ..Default::default()
                            }),
                            home: None,
                            reused: false,
                            completion: None,
                        },
                        executor,
                        request.model.clone(),
                    ))
                } else if let Some(retained) = retained {
                    Ok(retained)
                } else if let Some(home) = &home {
                    let selection_model = request
                        .metadata
                        .get("auth_selection_model")
                        .and_then(Value::as_str)
                        .filter(|model| !model.is_empty())
                        .unwrap_or(&request.model);
                    let mut dispatch = DispatchRequest::new(selection_model.to_owned());
                    dispatch.scheduler_context = Some(SchedulerContext {
                        entry_protocol: request.source_format.to_string(),
                        stream: request.stream,
                        request_id: context.request_id.to_string(),
                        trace_id: context.trace_id.to_string(),
                        execution_session_id: context
                            .execution_session_id
                            .as_deref()
                            .unwrap_or("")
                            .into(),
                        requested_model: context.requested_model.to_string(),
                    });
                    let lcp_binding = if !session.count_tokens {
                        home.prepare_lcp(
                            &context.caller_scope,
                            &mut session,
                            self.home_session_ttl(),
                            &HomeExecution::lcp_provider(&request.source_format, &request.metadata),
                            selection_model,
                        )?
                    } else {
                        None
                    };
                    let mut session_binding = None;
                    if lcp_binding.is_none() && !session.count_tokens {
                        if let Some(binding) = home.canonicalize_session(
                            &context.caller_scope,
                            &session,
                            self.home_session_ttl(),
                        ) {
                            dispatch.session_id = binding.canonical.to_string();
                            dispatch.session_aliases =
                                binding.aliases.iter().map(ToString::to_string).collect();
                            dispatch.parent_session_id = session
                                .parent_session_id
                                .as_deref()
                                .filter(|_| !session.keepalive)
                                .and_then(|parent| {
                                    home.canonicalize_parent(
                                        &context.caller_scope,
                                        parent,
                                        binding.ttl,
                                    )
                                })
                                .filter(|parent| parent.as_ref() != binding.canonical.as_ref())
                                .map_or_else(String::new, |parent| parent.to_string());
                            session_binding = Some(binding);
                        } else {
                            dispatch.session_id =
                                session.session_id.as_deref().unwrap_or("").into();
                            dispatch.parent_session_id =
                                session.parent_session_id.as_deref().unwrap_or("").into();
                            dispatch.session_aliases =
                                session.aliases.iter().map(ToString::to_string).collect();
                        }
                    }
                    dispatch.retry_round = Some(i32::try_from(retry.round()).unwrap_or(i32::MAX));
                    let mut excluded: Vec<_> = retry
                        .excluded()
                        .chain(rejected.iter())
                        .map(ToString::to_string)
                        .collect();
                    excluded.sort_unstable();
                    excluded.dedup();
                    dispatch.excluded_auth_ids = Some(excluded);
                    dispatch.headers = home_headers.clone().unwrap_or_default();
                    dispatch.pinned_auth_id = request
                        .metadata
                        .get("auth_id")
                        .and_then(Value::as_str)
                        .filter(|id| !id.is_empty())
                        .map(str::to_owned)
                        .or_else(|| {
                            self.executor("copilot", "")
                                .ok()?
                                .continuation(&request, &context)
                                .map(|id| id.to_string())
                        })
                        .unwrap_or_default();
                    if let Some(binding) = &lcp_binding {
                        HomeExecution::apply_lcp_binding(
                            &mut dispatch,
                            binding,
                            session.keepalive,
                        )?;
                    }
                    if lcp_binding.is_none() && session.keepalive && !session.count_tokens {
                        HomeExecution::pin_keepalive(&mut dispatch, session_binding.as_ref())?;
                    }
                    dispatch.executor_plugins = self.home_plugin_providers();
                    let mut selected_session = super::home_execution::HomeSelectedSession::prepare(
                        &mut dispatch,
                        &session,
                        &request,
                        &context,
                        lcp_binding.as_ref(),
                    );
                    match home.dispatch(&dispatch, &cancel).await {
                        Ok(selected) => {
                            home_retry_limit = Some(
                                match selected
                                    .request_retry
                                    .filter(|_| dispatch.pinned_auth_id.is_empty())
                                {
                                    Some(limit) => limit,
                                    None => {
                                        let limit =
                                            retry.credential_round_limit(&selected.credential);
                                        home_retry_limit
                                            .map_or(limit, |prior: u32| prior.max(limit))
                                    }
                                },
                            );
                            if !allows(&context.scope, &selected.credential)
                                || rejected.contains(&selected.credential.id)
                                || retry.excluded().any(|id| id == &selected.credential.id)
                            {
                                return Err(failure(
                                    StatusCode::FORBIDDEN,
                                    "scope_violation",
                                    "Home selected an excluded credential",
                                ));
                            }
                            let executor = self.executor(
                                &selected.credential.provider,
                                &selected.executor_plugin,
                            )?;
                            if let Some(binding) = &lcp_binding {
                                home.validate_lcp_selection(binding, &selected.credential)?;
                            }
                            let mut grant = selected.grant;
                            selected_session.cross_account |= attempted_auths
                                .iter()
                                .any(|id| id != &selected.credential.id);
                            grant.selected_session = selected_session;
                            if let Some(binding) = lcp_binding {
                                grant
                                    .bind_lcp_session(binding, Arc::clone(&selected.credential.id));
                            }
                            if let Some(binding) = session_binding {
                                grant.selected_session.cross_account |= binding.cross_account;
                                grant.bind_session(binding, request.model.clone());
                            }
                            let model = selected.model;
                            let owner = ExecutionOwner::Home {
                                credential: selected.credential,
                                grant: Arc::new(grant),
                            };
                            Ok((owner, executor, model))
                        }
                        Err(error) => Err(error),
                    }
                } else {
                    self.acquire(
                        &request,
                        &context,
                        &mut session,
                        &retry,
                        &rejected,
                        cancel.clone(),
                        Some(&mut continuity_unavailable),
                    )
                    .await
                };
                let (mut owner, executor, model) = match selected {
                    Ok(selected) => selected,
                    Err(error) => {
                        if home.is_some()
                            && request
                                .metadata
                                .get("auth_id")
                                .and_then(Value::as_str)
                                .is_none_or(str::is_empty)
                            && let Some(limit) = error.home_request_retry
                        {
                            home_retry_limit = Some(limit);
                        }
                        if home.is_some() {
                            check_cancel(&cancel)?;
                            let envelope =
                                serde_json::from_slice::<Value>(&error.body).unwrap_or(Value::Null);
                            let code = envelope
                                .pointer("/error/code")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .trim();
                            let cooldown = code.eq_ignore_ascii_case("model_cooldown");
                            let wait = error
                                .retry_after
                                .and_then(|delay| retry.cooldown_wait(delay));
                            if home_round_pending
                                && cooldown
                                && let Some(delay) = wait
                                && retry.home_retry_allowed(
                                    retry.round().saturating_sub(1),
                                    home_retry_limit,
                                )
                            {
                                if home_round_waited {
                                    return Err(error);
                                }
                                continuity.wait(delay, &cancel).await?;
                                home_round_waited = true;
                                continue;
                            }
                            let preserve_attempt = error.home_scheduler_rejected
                                || [
                                    "auth_not_found",
                                    "auth_unavailable",
                                    "request_retry_exceeded",
                                ]
                                .iter()
                                .any(|allowed| code.eq_ignore_ascii_case(allowed));
                            let round_attempted = last_error.is_some() && !home_round_pending;
                            let retryable = if round_attempted && (cooldown || preserve_attempt) {
                                matches!(
                                    last_error
                                        .as_ref()
                                        .map(|error: &ExecutionError| error.status.as_u16()),
                                    Some(403 | 408 | 429 | 500 | 502 | 503 | 504)
                                ) && (!cooldown || wait.is_some())
                            } else if cooldown && wait.is_some() {
                                true
                            } else {
                                return Err(if error.home_scheduler_rejected {
                                    last_error.unwrap_or(error)
                                } else {
                                    error
                                });
                            };
                            if retryable && retry.next_home_round(home_retry_limit) {
                                if let Some(delay) = wait {
                                    continuity.wait(delay, &cancel).await?;
                                }
                                home_round_pending = true;
                                home_round_waited = false;
                                continue;
                            }
                            if !round_attempted {
                                return Err(error);
                            }
                            break;
                        }
                        if websocket_failover_used {
                            return Err(last_error.unwrap_or(error));
                        }
                        if local_http
                            && continuity_unavailable
                            && !continuity.prior_attempt
                            && last_error.is_none()
                            && last_rejection.is_none()
                        {
                            match self
                                .codex_continuity_gate(
                                    &request,
                                    &mut context,
                                    ceiling.as_ref(),
                                    &session,
                                    &rejected,
                                    &mut continuity,
                                    "pre_admission",
                                    &retry,
                                    &continuity_wait,
                                    &committed,
                                    &cancel,
                                )
                                .await?
                            {
                                Gate::Ready { waited } => {
                                    continuity.immediate_ready = if waited {
                                        0
                                    } else {
                                        continuity.immediate_ready.saturating_add(1)
                                    };
                                    if waited || continuity.immediate_ready <= 1 {
                                        continue;
                                    }
                                }
                                Gate::Disabled => return Err(error),
                                Gate::Unavailable => {}
                            }
                            continuity.prior_attempt = true;
                        }
                        if (last_rejection.is_none() || last_error.is_some())
                            && self
                                .advance_local_round(
                                    &request,
                                    &context,
                                    &session,
                                    &rejected,
                                    &mut retry,
                                    last_error.as_ref().or(Some(&error)),
                                    &continuity,
                                    &cancel,
                                )
                                .await?
                        {
                            continue;
                        }
                        if last_rejection.is_none() {
                            last_error.get_or_insert(error);
                        }
                        break;
                    }
                };
                pending_release = match &owner {
                    ExecutionOwner::Home { grant, .. } => Some(grant.clone()),
                    _ => None,
                };
                home_round_pending = false;
                home_round_waited = false;
                let credential = owner.credential();
                attempted_auths.insert(credential.id.clone());
                if request.metadata.get("downstream_websocket") != Some(&Value::Bool(true)) {
                    if let Some(log) = &context.http_log {
                        log.select_credential(chrono::Local::now(), &credential.auth_index);
                    }
                }
                let config = self
                    .config
                    .read()
                    .unwrap_or_else(|error| error.into_inner())
                    .clone();
                let response_model = if direct_plugin {
                    None
                } else {
                    resolve_model_alias(&config.value, &credential, &request.model).response_model
                };
                let policy = super::request_scoped::Policy {
                    rules: super::request_scoped::resolve_rules(&credential, &config.value),
                    refresh_unauthorized: super::request_scoped::refreshable(&credential),
                };
                if let Some(execution) = &in_flight {
                    execution.set_provider(&credential.provider);
                }
                if home.is_some() && !observed_credentials.iter().any(|c| c.id == credential.id) {
                    observed_credentials.push(credential.clone());
                }
                let mut candidate = request.clone();
                if local_http {
                    candidate
                        .metadata
                        .insert("public_http_generation".into(), json!(true));
                }
                if native_websocket_turn {
                    candidate
                        .metadata
                        .insert("native_websocket_bootstrap".into(), json!(true));
                }
                if !request
                    .metadata
                    .get("auth_selection_model")
                    .and_then(Value::as_str)
                    .is_some_and(|model| !model.is_empty())
                {
                    candidate.model = model;
                }
                if let ExecutionOwner::Home { grant, .. } = &owner {
                    candidate
                        .metadata
                        .insert("selection_id".into(), json!(grant.selection_id));
                    candidate
                        .metadata
                        .insert("home_selection".into(), grant.selection.clone());
                }
                candidate
                    .metadata
                    .insert("selected_auth_id".into(), json!(credential.id));
                let mut attempt_context = context.clone();
                attempt_context.plugin_nested_execution =
                    matches!(&executor, Executor::Plugin { authless: true, .. })
                        .then(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));
                if let ExecutionOwner::Home { grant, .. } = &owner {
                    grant
                        .selected_session
                        .apply(&mut candidate, &mut attempt_context);
                } else if session.client_type.as_ref() == "lcp" {
                    attempt_context.session_id = session.session_id.clone();
                    attempt_context.parent_session_id = session.parent_session_id.clone();
                    attempt_context.client_metadata.is_fork = session.is_fork;
                    attempt_context.client_metadata.is_compaction = session.is_compaction;
                    let node_kind = if session.is_fork {
                        "fork"
                    } else if session.is_compaction {
                        "compaction"
                    } else {
                        ""
                    };
                    attempt_context.client_metadata.node_kind = node_kind.into();
                    for (key, value) in [
                        ("canonical_session_id", &session.session_id),
                        ("parent_session_id", &session.parent_session_id),
                    ] {
                        candidate.metadata.remove(key);
                        if let Some(value) = value {
                            candidate.metadata.insert(key.into(), json!(value));
                        }
                    }
                    for (key, value) in [
                        ("is_fork", session.is_fork),
                        ("is_compaction", session.is_compaction),
                    ] {
                        candidate.metadata.remove(key);
                        if value {
                            candidate.metadata.insert(key.into(), json!(true));
                        }
                    }
                    candidate.metadata.remove("node_kind");
                    if !node_kind.is_empty() {
                        candidate
                            .metadata
                            .insert("node_kind".into(), json!(node_kind));
                    }
                }
                let prepared = async {
                    let refreshed = if direct_plugin {
                        credential.clone()
                    } else {
                        self.prepare_auth(
                            &executor,
                            credential.clone(),
                            Arc::new(attempt_context.clone()),
                            home.as_ref(),
                            cancel.clone(),
                        )
                        .await?
                    };
                    if let ExecutionOwner::Local { lease, .. } = &mut owner {
                        lease.epoch = refreshed.registration_epoch;
                        lease.version = refreshed.credential_version;
                        lease.credential = refreshed.clone();
                    } else if let ExecutionOwner::Home { credential, .. } = &mut owner {
                        *credential = refreshed.clone();
                    }
                    executor
                        .plan(
                            &mut candidate,
                            refreshed.clone(),
                            Arc::new(attempt_context.clone()),
                            cancel.clone(),
                        )
                        .await?;
                    attempt_context.target_format = executor.to_format(&candidate, &refreshed);
                    Ok::<_, ExecutionError>(refreshed)
                }
                .await;
                if let Err(error) = prepared {
                    if direct_plugin {
                        return Err(error);
                    }
                    continuity.prior_attempt = true;
                    let (outcome, action) = policy.error(&error, &credential.provider);
                    if candidate.metadata.get("copilot.route_selection_failed")
                        == Some(&Value::Bool(true))
                        && let ExecutionOwner::Home { grant, .. } = &owner
                    {
                        let now = chrono::Utc::now();
                        let result_model = candidate
                            .metadata
                            .get("home_result_model")
                            .and_then(Value::as_str)
                            .unwrap_or(&candidate.model);
                        use crate::translate::common::thinking_fields;

                        let body: Value =
                            serde_json::from_slice(&request.original_payload).unwrap_or_default();
                        let format = request.source_format.as_ref();
                        let mut effort = if matches!(format, "codex" | "openai-response" | "xai") {
                            thinking_fields::configuration_update(&body)
                        } else {
                            thinking::ThinkingConfig::default()
                        };
                        if !thinking_fields::has_config(&effort) {
                            effort = thinking::parse_suffix(&context.requested_model)
                                .value
                                .map(thinking::suffix_config)
                                .unwrap_or_default();
                        }
                        if !thinking_fields::has_config(&effort) {
                            effort = thinking_fields::extract_for_usage(&body, format);
                        }
                        if !thinking_fields::has_config(&effort)
                            && matches!(format, "openai" | "openai-response")
                        {
                            effort = thinking_fields::extract_for_usage(&body, "codex");
                        }
                        let reasoning_effort = if thinking_fields::has_config(&effort) {
                            match effort.mode {
                                thinking::Mode::None => "none".into(),
                                thinking::Mode::Auto => "auto".into(),
                                thinking::Mode::Level => effort.level.trim().to_ascii_lowercase(),
                                thinking::Mode::Budget => thinking::budget_to_level(effort.budget)
                                    .unwrap_or_default()
                                    .to_owned(),
                            }
                        } else {
                            String::new()
                        };
                        let metadata = super::usage_publication::UsageMetadata {
                            execution_id: Uuid::new_v4(),
                            model: Arc::from(result_model),
                            home_result_model: Arc::from(result_model),
                            service_tier: "".into(),
                            request: super::execution::RequestUsage::parse(
                                &request.original_payload,
                            ),
                            operation: candidate.operation.clone(),
                            stream: candidate.stream,
                            executor_type: "CopilotExecutor".into(),
                            direct_plugin_id: None,
                            internal_source: false,
                            base_url: owner
                                .credential()
                                .attributes
                                .get("base_url")
                                .map(|value| Arc::from(value.as_str()))
                                .unwrap_or_else(|| Arc::from("")),
                            reasoning_effort: reasoning_effort.into(),
                            requested_at: now,
                            started: std::time::Instant::now(),
                        };
                        let mut feedback_outcome = outcome.clone();
                        if !error.body.is_empty() {
                            feedback_outcome.error_message =
                                Some(Arc::from(String::from_utf8_lossy(&error.body).as_ref()));
                        }
                        let records = super::usage_publication::records(
                            &metadata,
                            &attempt_context,
                            &owner.credential(),
                            &super::ObservedUsage::default(),
                            &[],
                            &feedback_outcome,
                            metadata.execution_id,
                            &grant.selection_id,
                            Some(&grant.selection),
                            Some(&grant.client_identity),
                            Some(&policy),
                        );
                        let publisher = self.usage_publisher();
                        grant.publish(
                            &records,
                            publisher
                                .as_ref()
                                .is_none_or(|publisher| publisher.statistics_enabled()),
                        );
                        if let Some(publisher) = publisher {
                            for record in records {
                                publisher.publish(record, CancellationToken::new()).await;
                            }
                        }
                    }
                    if (action.is_some() || !error.request_scoped) && !cancel.is_cancelled() {
                        retry.record_attempt(&credential);
                        owner.record_home_session_result(&outcome);
                        owner.complete(outcome.clone());
                    }
                    if websocket_failover_used
                        || cancel.is_cancelled()
                        || !action.map_or_else(
                            || retry.should_retry(&outcome),
                            |action| {
                                action.continues() && !outcome.accepted && !outcome.stream_truncated
                            },
                        )
                    {
                        return Err(error);
                    }
                    last_error = Some(error);
                    continue;
                }
                if let ExecutionOwner::Home { grant, .. } = &owner {
                    grant
                        .selected_session
                        .apply(&mut candidate, &mut attempt_context);
                }
                let before_headers = candidate.headers.clone();
                let before_payload = candidate.payload.clone();
                let after_auth =
                    if matches!(&response_transform, Some(ResponseTransform::Streaming(_)))
                        || (!candidate.stream && interceptors.has_response_interceptor())
                    {
                        interceptors
                            .after_auth_with_capture(
                                &mut candidate,
                                &attempt_context,
                                &attempt_context.target_format,
                                cancel.clone(),
                            )
                            .await?
                    } else {
                        crate::plugin::AfterAuthResult {
                            termination: interceptors
                                .after_auth(
                                    &mut candidate,
                                    &attempt_context,
                                    &attempt_context.target_format,
                                    cancel.clone(),
                                )
                                .await?,
                            capture: None,
                        }
                    };
                if let Some(termination) = after_auth.termination {
                    if termination.credential_scoped && !direct_plugin {
                        rejected.insert(credential.id.clone());
                        retry.record_attempt(&credential);
                        last_rejection = Some(termination.response);
                        drop(owner);
                        continue;
                    }
                    drop(owner);
                    lifecycle
                        .complete(
                            CompletionOutcome::Rejected,
                            termination.response.status.as_u16(),
                            "",
                        )
                        .await;
                    return Ok(termination.response);
                }
                let mut session_changed =
                    candidate.headers != before_headers || candidate.payload != before_payload;
                if session_changed && matches!(&owner, ExecutionOwner::Home { .. }) {
                    // Compare raw inputs, not the canonical metadata selected by Home.
                    let metadata = BTreeMap::new();
                    let before = self.scheduler.resolve_session(SessionInput {
                        headers: &before_headers,
                        body: &before_payload,
                        metadata: &metadata,
                        format: &candidate.source_format,
                        count_tokens: session.count_tokens,
                    });
                    let after = self.scheduler.resolve_session(SessionInput {
                        headers: &candidate.headers,
                        body: &candidate.payload,
                        metadata: &metadata,
                        format: &candidate.source_format,
                        count_tokens: session.count_tokens,
                    });
                    session_changed = before.session_id != after.session_id
                        || before.parent_session_id != after.parent_session_id;
                    if session_changed {
                        if !after.explicit {
                            candidate.metadata.remove("lcp_affinity_session_id");
                        }
                        // Execution can change identity; the immutable grant still owns dispatch binding.
                        attempt_context.session_id = after.session_id;
                        attempt_context.parent_session_id = after.parent_session_id;
                        for (key, value) in [
                            ("canonical_session_id", &attempt_context.session_id),
                            ("parent_session_id", &attempt_context.parent_session_id),
                        ] {
                            candidate.metadata.remove(key);
                            if let Some(value) = value {
                                candidate.metadata.insert(key.into(), json!(value));
                            }
                        }
                    }
                }
                if !matches!(&owner, ExecutionOwner::Home { .. }) && session_changed {
                    candidate.metadata.remove("canonical_session_id");
                    candidate.metadata.remove("parent_session_id");
                    attempt_context.session_id = None;
                    attempt_context.parent_session_id = None;
                }
                // Home already selected identity; OpenAI planning also leaves its baseline intact.
                if !matches!(&owner, ExecutionOwner::Home { .. })
                    && (session_changed
                        || !matches!(&executor, Executor::Native(provider) if matches!(provider.as_ref(), ProviderExecutor::OpenAi(_))))
                {
                    self.enrich(&mut candidate, &mut attempt_context);
                }
                let attempt_context = Arc::new(attempt_context);
                let recovery = (policy.refresh_unauthorized
                    && matches!(&executor, Executor::Native(provider) if matches!(provider.as_ref(), ProviderExecutor::Meta(_) | ProviderExecutor::Xai(_))))
                .then(|| super::execution::UnauthorizedRecovery {
                    coordinator: self.clone(),
                    executor: executor.clone(),
                    request: candidate.clone(),
                    home: home.clone(),
                });
                let mut call = match executor
                    .prepare(
                        candidate,
                        owner.credential(),
                        attempt_context.clone(),
                        cancel.clone(),
                    )
                    .await
                {
                    Ok(call) => call,
                    Err(error) => {
                        if direct_plugin {
                            return Err(error);
                        }
                        continuity.prior_attempt = true;
                        let (outcome, action) = policy.error(&error, &credential.provider);
                        if (action.is_some() || !error.request_scoped) && !cancel.is_cancelled() {
                            retry.record_attempt(&credential);
                            owner.record_home_session_result(&outcome);
                            owner.complete(outcome.clone());
                        }
                        if websocket_failover_used
                            || cancel.is_cancelled()
                            || !action.map_or_else(
                                || retry.should_retry(&outcome),
                                |action| {
                                    action.continues()
                                        && !outcome.accepted
                                        && !outcome.stream_truncated
                                },
                            )
                        {
                            return Err(error);
                        }
                        last_error = Some(error);
                        continue;
                    }
                };
                let session_runtime = self.bind_websocket_turns(
                    &request,
                    &attempt_context,
                    &owner,
                    &executor,
                    &mut call.prepared,
                    committed.clone(),
                );
                if (local_http || (native_websocket_turn && websocket_failover_used))
                    && (continuity.expired()
                        || (continuity.prior_attempt && committed.load(Ordering::SeqCst)))
                {
                    return Err(last_error.unwrap_or_else(|| {
                        failure(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "stream_committed",
                            "Stream output already committed",
                        )
                    }));
                }
                check_cancel(&cancel)?;
                let task = ExecutionTask::start_owned(owner, attempt_context, &mut call.prepared)
                    .await?
                    .with_lifecycle(lifecycle.clone())
                    .with_stream_capture(after_auth.capture.map(|mut capture| {
                        capture.request.model = request.model.clone();
                        capture
                    }))
                    .with_stream_interceptors(interceptors.clone(), passthrough_headers)
                    .with_in_flight(in_flight.clone())
                    .with_response_transform(response_transform.clone(), keepalive_seconds)
                    .with_response_model(response_model)
                    .with_prepared_usage(&call.prepared)
                    .with_usage_publisher(self.usage_publisher())
                    .with_session_runtime(session_runtime)
                    .with_http_dispatch_fence((local_http || native_websocket_turn).then(|| {
                        super::execution::HttpDispatchFence {
                            committed: committed.clone(),
                            deadline: continuity.deadline,
                            replay: continuity.prior_attempt,
                        }
                    }))
                    .with_error_policy(policy.clone())
                    .with_unauthorized_recovery(recovery);
                let native_attempt = native_websocket_turn
                    && matches!(&executor, Executor::Native(provider) if matches!(provider.as_ref(), ProviderExecutor::Codex(_)))
                    && matches!(&call.prepared.state, Some(crate::providers::PreparedState::Codex(state)) if state.websocket_request.is_some());
                if !direct_plugin {
                    retry.record_attempt(&credential);
                }
                continuity.prior_attempt = true;
                match task
                    .execute_registered(executor, call, &self.tasks, cancel.clone())
                    .await
                {
                    Ok(response) => return Ok(response),
                    Err(failure) => {
                        let origin = failure.origin;
                        let error = failure.error;
                        if direct_plugin {
                            return Err(error);
                        }
                        let (outcome, action) = policy.error(&error, &credential.provider);
                        if native_attempt
                            && error.replay == super::ReplayDisposition::StructuredRejection
                        {
                            if websocket_failover_used
                                || committed.load(Ordering::SeqCst)
                                || cancel.is_cancelled()
                                || !codex_continuity::websocket_rejection(&error)
                                || action.is_some_and(|action| !action.continues())
                            {
                                return Err(error);
                            }
                            request.metadata.remove("auth_id");
                            rejected.insert(credential.id.clone());
                            if let Some(grant) = pending_release.take() {
                                self.release_home_before_redispatch(&grant, &cancel).await?;
                            }
                            if !self
                                .codex_websocket_failover_gate(
                                    &request,
                                    codex_continuity::positive_quota(&error),
                                    &mut context,
                                    ceiling.as_ref(),
                                    &session,
                                    &rejected,
                                    &mut continuity,
                                    &retry,
                                    &continuity_wait,
                                    &committed,
                                    home.as_ref(),
                                    home_headers.as_ref(),
                                    &cancel,
                                )
                                .await?
                            {
                                return Err(error);
                            }
                            observed_credentials = if home.is_none() {
                                self.scheduler.credentials()
                            } else {
                                Vec::new()
                            };
                            if home.is_none() && !retry.next_round(&observed_credentials) {
                                return Err(error);
                            }
                            if home.is_some() {
                                retry.restart_round();
                            }
                            websocket_failover_used = true;
                            last_error = Some(error);
                            continue;
                        }
                        if websocket_failover_used {
                            return Err(error);
                        }
                        if local_http
                            && credential.provider.as_ref() == "codex"
                            && (!error.accepted
                                || !request.stream
                                || error.replay == super::ReplayDisposition::StructuredRejection)
                            && !committed.load(Ordering::SeqCst)
                            && !cancel.is_cancelled()
                            && action.is_none_or(super::request_scoped::Action::continues)
                            && codex_continuity::positive_quota(&error)
                        {
                            match self
                                .codex_continuity_gate(
                                    &request,
                                    &mut context,
                                    ceiling.as_ref(),
                                    &session,
                                    &rejected,
                                    &mut continuity,
                                    "pre_output_429",
                                    &retry,
                                    &continuity_wait,
                                    &committed,
                                    &cancel,
                                )
                                .await?
                            {
                                Gate::Ready { .. } => {
                                    observed_credentials = self.scheduler.credentials();
                                    if !retry.next_round(&observed_credentials) {
                                        return Err(error);
                                    }
                                    continuity.immediate_ready = 0;
                                    last_error = Some(error);
                                    continue;
                                }
                                Gate::Disabled => return Err(error),
                                Gate::Unavailable => {}
                            }
                        }
                        source_bootstrap_credential = (bootstrap_retries < bootstrap_retry_limit
                            && origin
                                == super::stream_preparation::StreamFailureOrigin::ExecutorChunk
                            && !committed.load(Ordering::SeqCst)
                            && !cancel.is_cancelled()
                            && eligible_source_bootstrap(&error, &outcome, action))
                        .then(|| {
                            (
                                credential.id.clone(),
                                local_http
                                    && (continuity.deadline.is_some()
                                        || (credential.provider.as_ref() == "codex"
                                            && self.plugin_schedulers.has_continuity())),
                            )
                        });
                        let bootstrap = response_transform.is_some()
                            && request.stream
                            && request.operation.as_ref() == "generate"
                            && error.replay == super::ReplayDisposition::StructuredRejection
                            && !committed.load(Ordering::SeqCst);
                        // Replay permission never changes the attempt's accepted accounting liability.
                        let retryable = if bootstrap {
                            action.map_or_else(
                                || !retry.is_finished() && !outcome.request_scoped,
                                super::request_scoped::Action::continues,
                            )
                        } else {
                            action.map_or_else(
                                || retry.should_retry(&outcome),
                                |action| {
                                    action.continues()
                                        && !outcome.accepted
                                        && !outcome.stream_truncated
                                },
                            )
                        };
                        if cancel.is_cancelled()
                            || (!retryable && source_bootstrap_credential.is_none())
                        {
                            return Err(error);
                        }
                        last_error = Some(error);
                        if !retryable {
                            break;
                        }
                    }
                }
            }
            let Some((credential_id, preserve_continuity_budget)) = source_bootstrap_credential
            else {
                break;
            };
            if committed.load(Ordering::SeqCst) || cancel.is_cancelled() {
                break;
            }
            bootstrap_retries += 1;
            if preserve_continuity_budget {
                retry.restart_round();
            } else {
                retry = self.scheduler.retry_state();
            }
            rejected.clear();
            rejected.insert(credential_id);
            last_rejection = None;
            observed_credentials = self.scheduler.credentials();
        }
        if home.is_none()
            && last_rejection.is_none()
            && !continuity.terminated
            && !cancel.is_cancelled()
        {
            if let Some(error) = &last_error {
                if let Some(response) = self
                    .try_antigravity_credits(
                        &request,
                        &context,
                        error,
                        &attempted_auths,
                        &rejected,
                        &interceptors,
                        &lifecycle,
                        response_transform.as_ref(),
                        passthrough_headers,
                        keepalive_seconds,
                        in_flight.as_ref(),
                        &cancel,
                    )
                    .await?
                {
                    return Ok(response);
                }
            }
        }
        if let Some(error) = last_error {
            return Err(error);
        }
        if let Some(response) = last_rejection {
            lifecycle
                .complete(CompletionOutcome::Rejected, response.status.as_u16(), "")
                .await;
            return Ok(response);
        }
        Err(failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "auth_unavailable",
            "No auth available",
        ))
    }

    fn enrich(&self, request: &mut ExecutionRequest, context: &mut RequestContext) -> SessionInfo {
        let mut session = self.scheduler.resolve_session(SessionInput {
            headers: &request.headers,
            body: &request.payload,
            metadata: &request.metadata,
            format: &request.source_format,
            count_tokens: request.operation.as_ref() == "count_tokens",
        });
        if session.session_id.is_none() {
            session.session_id = context.session_id.clone();
        }
        if session.parent_session_id.is_none() {
            session.parent_session_id = context.parent_session_id.clone();
        }
        // Client affinity sessions are not server-issued execution authority.
        context.session_id = session.session_id.clone();
        context.parent_session_id = session.parent_session_id.clone();
        for (key, value) in [
            ("canonical_session_id", &context.session_id),
            ("parent_session_id", &context.parent_session_id),
        ] {
            if let Some(value) = value {
                request.metadata.insert(key.into(), json!(value));
            }
        }
        session
    }

    fn executor(&self, provider: &str, plugin: &str) -> Result<Executor, ExecutionError> {
        let executor = if plugin.is_empty() {
            self.executors
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(provider)
                .cloned()
        } else {
            self.plugin_executors
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&(plugin.to_owned(), Arc::from(provider)))
                .cloned()
        };
        executor.ok_or_else(|| {
            failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "executor_unavailable",
                "Provider executor is unavailable",
            )
        })
    }

    fn local_selections<'a>(
        &self,
        request: &'a ExecutionRequest,
        context: &RequestContext,
        session: &SessionInfo,
        rejected: &HashSet<CredentialId>,
    ) -> Result<(&'a str, Vec<SelectionRequest>), ExecutionError> {
        let (model, scope, providers) = self.local_route(request, context)?;
        let plugin = request
            .metadata
            .get("executor_plugin_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let mut selections = Vec::with_capacity(providers.len());
        for provider in providers {
            let Ok(executor) = self.executor(&provider, plugin) else {
                continue;
            };
            selections.push(SelectionRequest {
                provider,
                model: Arc::from(model),
                scope: scope.clone(),
                pinned: request
                    .metadata
                    .get("auth_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .map(Arc::from)
                    .or_else(|| executor.continuation(request, context)),
                excluded: rejected.clone(),
                session_id: session.session_id.clone(),
                transport: if request.metadata.get("downstream_websocket")
                    == Some(&Value::Bool(true))
                {
                    Some(Arc::from("ws"))
                } else {
                    request
                        .metadata
                        .get("transport")
                        .and_then(Value::as_str)
                        .map(Arc::from)
                },
            });
        }
        Ok((model, selections))
    }

    async fn advance_local_round(
        &self,
        request: &ExecutionRequest,
        context: &RequestContext,
        session: &SessionInfo,
        rejected: &HashSet<CredentialId>,
        retry: &mut RetryState,
        error: Option<&ExecutionError>,
        continuity: &ContinuitySession,
        cancel: &CancellationToken,
    ) -> Result<bool, ExecutionError> {
        let Some(error) = error.filter(|error| retry.round_error_eligible(error)) else {
            return Ok(false);
        };
        let (_, selections) = self.local_selections(request, context, session, rejected)?;
        let mut outcome = error_outcome(error);
        if !error.body.is_empty() {
            outcome.error_message = Some(Arc::from(String::from_utf8_lossy(&error.body).as_ref()));
        }
        outcome.error_code = serde_json::from_slice::<Value>(&error.body)
            .ok()
            .and_then(|body| {
                body.pointer("/error/code")
                    .or_else(|| body.get("code"))
                    .and_then(Value::as_str)
                    .map(Arc::from)
            });
        let Some(delay) = self.scheduler.recovery_for_next_round(
            &selections,
            session,
            &outcome,
            retry,
            tokio::time::Instant::now().into_std(),
        ) else {
            return Ok(false);
        };
        if !delay.is_zero() {
            let Some(delay) = retry.cooldown_wait(delay) else {
                return Ok(false);
            };
            continuity.wait(delay, cancel).await?;
        }
        Ok(retry.next_round(&self.scheduler.credentials()))
    }

    async fn acquire(
        &self,
        request: &ExecutionRequest,
        context: &RequestContext,
        session: &mut SessionInfo,
        retry: &RetryState,
        rejected: &HashSet<CredentialId>,
        cancel: CancellationToken,
        mut observe_unavailable: Option<&mut bool>,
    ) -> Result<(ExecutionOwner, Executor, Arc<str>), ExecutionError> {
        let mut context = context.clone();
        let ceiling = request
            .metadata
            .contains_key("skip_interceptor_plugin_id")
            .then(|| context.scope.clone());
        loop {
            check_cancel(&cancel)?;
            let config = self
                .config
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let (model, mut selections) =
                self.local_selections(request, &context, session, rejected)?;
            let plugin = request
                .metadata
                .get("executor_plugin_id")
                .and_then(Value::as_str)
                .unwrap_or("");
            let mut selection_error = SelectionError::NotFound;
            for selection in &mut selections {
                retry.apply(selection);
                selection.excluded.extend(rejected.iter().cloned());
            }
            if !self.plugin_schedulers.has_scheduler() {
                match self.scheduler.acquire_across_providers(
                    &selections,
                    session,
                    tokio::time::Instant::now().into_std(),
                ) {
                    Ok(lease) => {
                        let executor = self.executor(&lease.credential.provider, plugin)?;
                        let model = resolve_model_alias(&config.value, &lease.credential, model)
                            .upstream_model;
                        return Ok((
                            ExecutionOwner::Local {
                                scheduler: self.scheduler.clone(),
                                lease,
                            },
                            executor,
                            model,
                        ));
                    }
                    Err(error) => selection_error = error,
                }
            } else {
                for selection in selections {
                    let selected = self
                        .acquire_plugin_selection(
                            request,
                            &mut context,
                            ceiling.as_ref(),
                            &selection,
                            session,
                            cancel.clone(),
                            observe_unavailable.as_deref_mut(),
                        )
                        .await?;
                    match selected {
                        Ok(lease) => {
                            let executor = self.executor(&lease.credential.provider, plugin)?;
                            let model =
                                resolve_model_alias(&config.value, &lease.credential, model)
                                    .upstream_model;
                            return Ok((
                                ExecutionOwner::Local {
                                    scheduler: self.scheduler.clone(),
                                    lease,
                                },
                                executor,
                                model,
                            ));
                        }
                        Err(SelectionError::StaleUpdate) => {
                            selection_error = SelectionError::StaleUpdate;
                            break;
                        }
                        Err(error) => {
                            if !matches!(selection_error, SelectionError::Cooldown { .. }) {
                                selection_error = error;
                            }
                        }
                    }
                }
            }
            if selection_error == SelectionError::StaleUpdate {
                tokio::task::yield_now().await;
                continue;
            }
            let mut error = failure(
                StatusCode::from_u16(selection_error.status_code())
                    .unwrap_or(StatusCode::SERVICE_UNAVAILABLE),
                selection_error.code(),
                &selection_error.to_string(),
            );
            error.retry_after = selection_error.retry_after();
            if matches!(
                selection_error,
                SelectionError::Unavailable | SelectionError::Cooldown { .. }
            ) {
                if let Some(observe) = observe_unavailable.as_deref_mut() {
                    *observe = true;
                }
            }
            return Err(error);
        }
    }

    async fn acquire_plugin_selection(
        &self,
        request: &ExecutionRequest,
        context: &mut RequestContext,
        _ceiling: Option<&ScopeSnapshot>,
        selection: &SelectionRequest,
        session: &mut SessionInfo,
        cancel: CancellationToken,
        observe_unavailable: Option<&mut bool>,
    ) -> Result<Result<crate::core::CredentialLease, SelectionError>, ExecutionError> {
        use crate::plugin::scheduler::{
            SchedulerAuthCandidate, SchedulerOptions, SchedulerPickRequest,
        };
        let (generation, candidates) =
            match self
                .scheduler
                .observe_plugin_candidates(selection, session, Instant::now())
            {
                Ok(observed) => observed,
                Err(error) => return Ok(Err(error)),
            };
        let options = SchedulerOptions {
            headers: request
                .headers
                .keys()
                .map(|name| {
                    (
                        name.to_string(),
                        request
                            .headers
                            .get_all(name)
                            .iter()
                            .filter_map(|value| value.to_str().ok().map(str::to_owned))
                            .collect(),
                    )
                })
                .collect(),
            metadata: request.metadata.clone(),
        };
        let input = SchedulerPickRequest {
            provider: selection.provider.to_string(),
            providers: vec![selection.provider.to_string()],
            model: selection.model.to_string(),
            stream: request.stream,
            options,
            candidates: candidates
                .iter()
                .map(|credential| SchedulerAuthCandidate {
                    id: credential.id.to_string(),
                    provider: credential.provider.to_string(),
                    priority: credential.priority,
                    status: credential.status.to_string(),
                    attributes: credential
                        .attributes
                        .iter()
                        .filter(|(key, _)| {
                            let compact: String = key
                                .trim()
                                .chars()
                                .filter(|c| !matches!(c, '_' | '-' | '.' | ' '))
                                .map(|c| c.to_ascii_lowercase())
                                .collect();
                            ![
                                "apikey",
                                "token",
                                "secret",
                                "cookie",
                                "credential",
                                "password",
                                "storage",
                                "authorization",
                                "authheader",
                                "proxyurl",
                            ]
                            .iter()
                            .any(|fragment| compact.contains(fragment))
                        })
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect(),
                    metadata: BTreeMap::new(),
                })
                .collect(),
        };
        let response = self
            .plugin_schedulers
            .pick(&input, Some(Arc::new(context.clone())), cancel.clone())
            .await;
        check_cancel(&cancel)?;
        let mut generation = generation;
        if self.scheduler.generation() != generation {
            let usable = response
                .as_ref()
                .ok()
                .is_some_and(|response| response.handled && !response.reject);
            if !usable {
                return Ok(Err(SelectionError::StaleUpdate));
            }
            let (current_generation, current) =
                match self
                    .scheduler
                    .observe_plugin_candidates(selection, session, Instant::now())
                {
                    Ok(observed) => observed,
                    Err(_) => return Ok(Err(SelectionError::StaleUpdate)),
                };
            if let Ok(response) = &response {
                if !response.auth_id.is_empty()
                    && !candidates.iter().any(|old| {
                        current.iter().any(|new| {
                            old.id.as_ref() == response.auth_id
                                && old.id == new.id
                                && old.registration_epoch == new.registration_epoch
                                && old.credential_version == new.credential_version
                                && old.generation == new.generation
                                && old.attributes == new.attributes
                                && old.metadata == new.metadata
                                && old.proxy_url == new.proxy_url
                                && old.models == new.models
                                && old.provider == new.provider
                                && old.priority == new.priority
                                && old.weight == new.weight
                                && old.capacity == new.capacity
                                && old.prefix == new.prefix
                                && old.disabled == new.disabled
                                && old.unavailable == new.unavailable
                                && old.status == new.status
                        })
                    })
                {
                    return Ok(Err(SelectionError::StaleUpdate));
                }
            }
            generation = current_generation;
        }
        let response = response.map_err(|error| {
            failure(StatusCode::BAD_GATEWAY, "plugin_error", &error.to_string())
        })?;
        if response.handled && response.reject {
            if response.reject_http_status == 0
                && response.reject_retry_after_seconds == 0
                && response.reject_body.is_none()
            {
                if let Some(observe) = observe_unavailable {
                    *observe = true;
                }
            }
            let mut error = failure(
                StatusCode::from_u16(response.reject_http_status as u16)
                    .unwrap_or(StatusCode::SERVICE_UNAVAILABLE),
                &response.reject_code,
                &response.reject_reason,
            );
            if let Some(body) = response.reject_body {
                error.body = Bytes::from(body.to_string());
            }
            if response.reject_retry_after_seconds > 0 {
                error.retry_after = Some(Duration::from_secs(
                    response.reject_retry_after_seconds as u64,
                ));
                error.headers.insert(
                    http::header::RETRY_AFTER,
                    response
                        .reject_retry_after_seconds
                        .to_string()
                        .parse()
                        .unwrap(),
                );
            }
            return Err(error);
        }
        let mut selection = selection.clone();
        selection.excluded.extend(
            response
                .exclude_candidates
                .iter()
                .map(|id| Arc::from(id.as_str())),
        );
        let chosen =
            (response.handled && !response.auth_id.is_empty()).then_some(response.auth_id.as_str());
        let strategy = match response.delegate_builtin.as_str() {
            "round-robin" => Some(crate::scheduler::Strategy::RoundRobin),
            "fill-first" => Some(crate::scheduler::Strategy::FillFirst),
            _ => None,
        };
        Ok(self.scheduler.acquire_plugin_candidate(
            &selection,
            session,
            Instant::now(),
            generation,
            chosen,
            strategy,
        ))
    }

    async fn prepare_auth(
        &self,
        executor: &Executor,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        home: Option<&Arc<HomeExecution>>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        self.prepare_auth_mode(executor, credential, context, home, cancel, false, false)
            .await
    }

    async fn prepare_auth_mode(
        &self,
        executor: &Executor,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        home: Option<&Arc<HomeExecution>>,
        cancel: CancellationToken,
        force: bool,
        strict: bool,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        let meta_prepare = matches!(executor, Executor::Native(provider) if matches!(provider.as_ref(), ProviderExecutor::Meta(provider) if provider.should_prepare_request_auth(&credential)));
        if !force && !meta_prepare && !refresh_due(&credential) {
            if strict
                && self
                    .scheduler
                    .credential(&credential.id)
                    .is_none_or(|current| {
                        current.registration_epoch != credential.registration_epoch
                            || current.credential_version != credential.credential_version
                    })
            {
                return Err(failure(
                    StatusCode::CONFLICT,
                    "credential_superseded",
                    "credential was replaced during verification",
                ));
            }
            return Ok(credential);
        }
        if let Some(home) = home {
            return home.client.refresh_credential(credential, &cancel).await;
        }
        let gate = self.scheduler.refresh_gate(&credential.id).ok_or_else(|| {
            failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "auth_unavailable",
                "Credential was removed",
            )
        })?;
        let _guard = tokio::select! { _ = cancel.cancelled() => return Err(canceled()), guard = gate.lock() => guard };
        let latest = self.scheduler.credential(&credential.id).ok_or_else(|| {
            failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "auth_unavailable",
                "Credential was removed",
            )
        })?;
        if latest.registration_epoch != credential.registration_epoch {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "auth_unavailable",
                "Credential was replaced",
            ));
        }
        if latest.credential_version != credential.credential_version {
            if strict {
                return Err(failure(
                    StatusCode::CONFLICT,
                    "credential_superseded",
                    "credential was replaced during verification",
                ));
            }
            return Ok(latest);
        }
        let plugin_auth = if matches!(executor, Executor::Native(provider) if matches!(provider.as_ref(), ProviderExecutor::OpenAi(_)))
        {
            let providers = self.plugin_auth.read().unwrap_or_else(|e| e.into_inner());
            [
                credential.provider.as_ref(),
                credential
                    .attributes
                    .get("provider_key")
                    .map(String::as_str)
                    .unwrap_or(""),
                credential
                    .attributes
                    .get("compat_name")
                    .map(String::as_str)
                    .unwrap_or(""),
            ]
            .into_iter()
            .find_map(|provider| {
                providers
                    .get(provider.trim().to_ascii_lowercase().as_str())
                    .cloned()
            })
        } else {
            None
        };
        let via_plugin = plugin_auth.is_some();
        let result = if let Some(adapter) = plugin_auth {
            // Retain ownership after unload: an expired plugin credential cannot fall back to native refresh.
            if !adapter.is_available()
                || !self
                    .plugins
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .iter()
                    .any(|plugin| Arc::ptr_eq(plugin, &adapter))
            {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "auth_unavailable",
                    "Plugin auth provider is unavailable",
                ));
            }
            super::plugin_execution::refresh_plugin(
                &adapter,
                credential.clone(),
                || self.plugin_refresh_host(),
                context,
                cancel,
            )
            .await
        } else {
            executor
                .refresh(
                    credential.clone(),
                    || self.plugin_refresh_host(),
                    context,
                    cancel,
                )
                .await
        };
        let refreshed = match result {
            Ok(mut refreshed) => {
                if via_plugin || matches!(executor, Executor::Plugin { .. }) {
                    Arc::make_mut(&mut refreshed).refresh_outcome =
                        Some(crate::core::CredentialRefreshOutcome {
                            upstream: true,
                            outer_renewed: true,
                            siwc_renewed: true,
                            ..Default::default()
                        });
                }
                refreshed
            }
            Err(error) => {
                self.record_renewal_failure(&credential, &error);
                return Err(crate::runtime::credentials::sanitize_renewal_error(
                    &credential,
                    error,
                ));
            }
        };
        self.commit_refresh(&credential, refreshed).await
    }

    async fn release_home_before_redispatch(
        &self,
        grant: &super::home_execution::HomeGrant,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        let bound = self
            .config
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get("credential-concurrency.cpa-cancel-bound")
            .and_then(|value| {
                value
                    .as_i64()
                    .or_else(|| value.as_str().and_then(crate::runtime::cli::parse_duration))
            })
            .and_then(|value| u64::try_from(value).ok())
            .filter(|value| *value > 0)
            .map(Duration::from_nanos)
            .unwrap_or(Duration::from_secs(5));
        grant.wait_release(bound, cancel).await
    }
    fn home_session_ttl(&self) -> Duration {
        self.config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .get("routing.session-affinity-ttl")
            .and_then(Value::as_str)
            .and_then(|value| crate::runtime::cli::parse_duration(value.trim()))
            .and_then(|value| u64::try_from(value).ok())
            .filter(|value| *value > 0)
            .map(Duration::from_nanos)
            .unwrap_or(Duration::from_secs(3600))
    }
    fn home_plugin_providers(&self) -> BTreeMap<String, Vec<String>> {
        let mut result = BTreeMap::<String, Vec<String>>::new();
        for ((plugin, provider), _) in self
            .plugin_executors
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
        {
            result
                .entry(plugin.clone())
                .or_default()
                .push(provider.to_string());
        }
        result
    }

    fn direct_plugin_executor(
        &self,
        plugin: &str,
        request: &ExecutionRequest,
        context: &RequestContext,
    ) -> Option<Executor> {
        let bindings = self
            .plugin_executors
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let executor = bindings.iter().find_map(|((id, _), executor)| {
            (id == plugin.trim()
                && matches!(
                    executor,
                    Executor::Plugin {
                        primary_binding: true,
                        ..
                    }
                ))
            .then_some(executor)
        })?;
        let Executor::Plugin {
            adapter, provider, ..
        } = executor
        else {
            return None;
        };
        let caps = &adapter.registration.capabilities;
        let scope = caps.get("executor_model_scope").and_then(Value::as_str);
        let static_allowed =
            scope == Some("static") || caps["auth_provider"] != true && scope != Some("oauth");
        if !adapter.is_available()
            || provider.trim().is_empty()
            || !static_allowed
            || !executor.supports_formats(request, context)
        {
            return None;
        }
        let mut executor = executor.clone();
        if let Executor::Plugin { authless, .. } = &mut executor {
            *authless = true;
        }
        Some(executor)
    }

    async fn route_plugins(
        &self,
        request: &mut ExecutionRequest,
        context: &RequestContext,
        cancel: CancellationToken,
    ) -> Result<Option<Executor>, ExecutionError> {
        if let Some(plugin) = request
            .metadata
            .get("executor_plugin_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty())
        {
            return self
                .direct_plugin_executor(plugin, request, context)
                .map(Some)
                .ok_or_else(|| {
                    failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "executor_unavailable",
                        "Plugin executor is unavailable",
                    )
                });
        }
        let plugins = self
            .plugins
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let skip = request
            .metadata
            .get("skip_router_plugin_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        for plugin in plugins.iter().filter(|p| {
            p.is_available()
                && p.native.id() != skip
                && p.registration
                    .capabilities
                    .get("model_router")
                    .and_then(Value::as_bool)
                    == Some(true)
        }) {
            let mut headers = BTreeMap::<String, Vec<String>>::new();
            for (name, value) in &request.headers {
                headers
                    .entry(name.to_string())
                    .or_default()
                    .push(String::from_utf8_lossy(value.as_bytes()).into_owned());
            }
            let mut query = BTreeMap::<&str, Vec<&str>>::new();
            for (name, value) in &request.query {
                query.entry(name).or_default().push(value);
            }
            let available: Vec<_> = self
                .executors
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .keys()
                .filter(|p| {
                    context
                        .scope
                        .providers
                        .as_ref()
                        .is_none_or(|set| set.contains(*p))
                })
                .cloned()
                .collect();
            let value = match plugin.invoke_with_context(cancel.clone(), "model.route", json!({"PluginID":plugin.native.id(),"SourceFormat":request.source_format,"RequestedModel":context.requested_model,"Stream":request.stream,"Headers":headers,"Query":query,"Body":STANDARD.encode(&request.payload),"Metadata":request.metadata,"AvailableProviders":available}), Arc::new(context.clone())).await { Ok(value) => value, Err(error) => { tracing::warn!(plugin = plugin.native.id(), %error, "plugin model routing failed"); continue; } };
            if value.get("Handled").and_then(Value::as_bool) != Some(true) {
                continue;
            }
            let target = value.get("Target").and_then(Value::as_str).unwrap_or("");
            match value.get("TargetKind").and_then(Value::as_str) {
                Some("provider") => {
                    request
                        .metadata
                        .insert("forced_provider".into(), json!(target));
                    if let Some(model) = value
                        .get("TargetModel")
                        .and_then(Value::as_str)
                        .filter(|m| !m.is_empty())
                    {
                        request.model = Arc::from(model);
                    }
                }
                Some("self" | "executor") => {
                    let target = if value["TargetKind"] == "self" {
                        plugin.native.id()
                    } else {
                        target
                    };
                    let Some(executor) = self.direct_plugin_executor(target, request, context)
                    else {
                        continue;
                    };
                    request
                        .metadata
                        .insert("executor_plugin_id".into(), json!(target));
                    return Ok(Some(executor));
                }
                _ => {
                    return Err(failure(
                        StatusCode::BAD_GATEWAY,
                        "invalid_route",
                        "Plugin returned an invalid route",
                    ));
                }
            }
            return Ok(None);
        }
        Ok(None)
    }

    /// Credential-scoped HTTP is managed like execution, but is not a client-quota operation.
    pub async fn http_request(
        &self,
        request: PreparedRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let authority = ExecutionAuthority {
            home: self
                .home
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone(),
            required: self.home_required.load(Ordering::Acquire),
        };
        self.control_http_request(request.into(), context, cancel, authority)
            .await
    }

    pub async fn control_http_request(
        &self,
        request: ControlHttpRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        authority: ExecutionAuthority,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let cancel = cancel.child_token();
        let guard = cancel.clone().drop_guard();
        let coordinator = self.clone();
        let now = chrono::Utc::now();
        let interceptors = self
            .interceptors
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let lifecycle = RequestLifecycle::new(
            interceptors,
            RequestCompletion {
                request_id: context.request_id.to_string(),
                trace_id: context.trace_id.to_string(),
                source_format: context.source_format.to_string(),
                model: context.requested_model.to_string(),
                requested_model: context.requested_model.to_string(),
                stream: false,
                outcome: CompletionOutcome::Failed,
                status_code: 0,
                error: String::new(),
                started_at: now,
                completed_at: now,
                metadata: BTreeMap::new(),
            },
        )
        .with_logging(
            self.logger
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .zip(context.request_capture.clone()),
        );
        let (send, receive) = oneshot::channel();
        self.tasks.spawn(async move {
            let home_owned = authority.home.is_some();
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled(), if home_owned => Err(canceled()),
                result = coordinator.run_http(request, context, cancel.clone(), lifecycle.clone(), authority) => result,
            };
            if let Err(error) = &result {
                lifecycle.error_response(error);
                lifecycle
                    .complete(
                        if cancel.is_cancelled() {
                            CompletionOutcome::Canceled
                        } else {
                            CompletionOutcome::Failed
                        },
                        error.status.as_u16(),
                        &error.message,
                    )
                    .await;
            }
            let _ = send.send(result);
            Ok(())
        });
        let result = receive.await.unwrap_or_else(|_| {
            Err(failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "execution_failed",
                "Coordinator task stopped",
            ))
        });
        let _ = guard.disarm();
        result
    }

    async fn http_scope(
        &self,
        context: &mut RequestContext,
        ceiling: &ScopeSnapshot,
    ) -> Result<(), ExecutionError> {
        context.scope = restricted_scope(context.scope.clone(), Some(ceiling));
        Ok(())
    }

    pub(super) async fn control_auth(
        &self,
        executor: &Executor,
        credential: Arc<CredentialSnapshot>,
        context: &mut RequestContext,
        ceiling: &ScopeSnapshot,
        home: Option<&Arc<HomeExecution>>,
        cancel: CancellationToken,
        force: bool,
    ) -> Result<Option<Arc<CredentialSnapshot>>, ExecutionError> {
        let refreshed = self
            .prepare_auth_mode(
                executor,
                credential,
                Arc::new(context.clone()),
                home,
                cancel.clone(),
                force,
                false,
            )
            .await?;
        check_cancel(&cancel)?;
        if home.is_none() {
            self.http_scope(context, ceiling).await?;
            if self
                .scheduler
                .credential(&refreshed.id)
                .as_ref()
                .is_none_or(|current| {
                    current.disabled
                        || current.status.as_ref() == "disabled"
                        || current.registration_epoch != refreshed.registration_epoch
                        || current.credential_version != refreshed.credential_version
                })
            {
                return Ok(None);
            }
        }
        if !allows(&context.scope, &refreshed) {
            return Ok(None);
        }
        Ok(Some(refreshed))
    }

    async fn run_http(
        &self,
        request: ControlHttpRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
        lifecycle: RequestLifecycle,
        authority: ExecutionAuthority,
    ) -> Result<ExecutionResponse, ExecutionError> {
        check_cancel(&cancel)?;
        let mut context = (*context).clone();
        let mut ceiling = context.scope.clone();
        if let Some(pinned) = &request.pinned_credential {
            ceiling.credentials = Some(Arc::new(
                std::iter::once(pinned.clone())
                    .filter(|id| {
                        ceiling
                            .credentials
                            .as_ref()
                            .is_none_or(|ids| ids.contains(id))
                    })
                    .collect(),
            ));
        }
        context.scope = ceiling.clone();
        let home = if authority.required && authority.home.is_none() {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_unavailable",
                "Home unavailable",
            ));
        } else {
            authority.home
        };
        let _home_producer = home
            .as_ref()
            .map(|home| home.producer(&cancel))
            .transpose()?;
        let alpha = request.selection().is_some();
        let mut execution = request
            .selection()
            .cloned()
            .unwrap_or_else(|| ExecutionRequest {
                model: context.requested_model.clone(),
                payload: request.body.clone(),
                original_payload: request.body.clone(),
                source_format: context.source_format.clone(),
                response_format: context.source_format.clone(),
                stream: false,
                operation: Arc::from("http_request"),
                method: request.method.clone(),
                path: Arc::from(request.path()),
                headers: request.headers.clone(),
                query: Vec::new(),
                metadata: BTreeMap::new(),
                proxy_override: request.proxy_override.clone(),
            });
        let trusted_headers = execution
            .metadata
            .get("home_dispatch_headers")
            .cloned()
            .map(serde_json::from_value::<BTreeMap<String, String>>)
            .transpose()
            .map_err(|_| {
                failure(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    "Invalid trusted Home headers",
                )
            })?;
        let trusted_query = execution
            .metadata
            .get("home_dispatch_query")
            .cloned()
            .map(serde_json::from_value::<BTreeMap<String, String>>)
            .transpose()
            .map_err(|_| {
                failure(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    "Invalid trusted Home query",
                )
            })?;
        let query_injected = home_query_injection(
            &execution.headers,
            home_query_credential(trusted_query.as_ref(), &execution.query),
        );
        let home_headers = trusted_headers
            .unwrap_or_else(|| home_dispatch_headers(&execution.headers, query_injected));
        if home.is_some() && context.caller_scope.is_empty() {
            context.caller_scope =
                home_request_caller_scope(&execution.headers, &home_headers, query_injected)
                    .unwrap_or_default();
        }
        let router_headers = alpha.then(|| execution.headers.clone());
        if let Some(id) = execution
            .metadata
            .get("alpha_search_session_id")
            .and_then(Value::as_str)
        {
            execution.headers.insert(
                "x-session-id",
                id.parse().map_err(|_| {
                    failure(
                        StatusCode::BAD_REQUEST,
                        "invalid_request",
                        "Invalid session ID",
                    )
                })?,
            );
        }
        let mut session = self.enrich(&mut execution, &mut context);
        if home.is_none() {
            let selection_headers =
                router_headers.map(|headers| std::mem::replace(&mut execution.headers, headers));
            let _ = self
                .route_plugins(&mut execution, &context, cancel.clone())
                .await?;
            if let Some(headers) = selection_headers {
                execution.headers = headers;
            }
        }
        if alpha
            && (execution
                .metadata
                .get("forced_provider")
                .and_then(Value::as_str)
                .is_none_or(|provider| !provider.eq_ignore_ascii_case("codex"))
                || execution.metadata.contains_key("executor_plugin_id"))
        {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "invalid_route",
                "Unsupported Codex Alpha Search model route target",
            ));
        }
        if alpha {
            execution
                .metadata
                .insert("forced_provider".into(), json!("codex"));
        }
        let request = Arc::new(request);
        let mut tried = HashSet::new();
        let mut attempted_auths = HashSet::new();
        let mut last = None;
        let max = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .value["max-retry-credentials"]
            .as_u64()
            .unwrap_or(0) as usize;
        let mut pending_release: Option<Arc<super::home_execution::HomeGrant>> = None;
        loop {
            check_cancel(&cancel)?;
            if let Some(grant) = pending_release.take() {
                self.release_home_before_redispatch(&grant, &cancel).await?;
            }
            if self.tasks.cancel.is_cancelled() {
                return Err(canceled());
            }
            if max > 0 && tried.len() >= max {
                break;
            }
            if home.is_none() {
                self.http_scope(&mut context, &ceiling).await?;
            }
            let selected = if let Some(home) = &home {
                let selection_model = execution
                    .metadata
                    .get("auth_selection_model")
                    .and_then(Value::as_str)
                    .filter(|model| !model.is_empty())
                    .unwrap_or(&execution.model);
                let lcp_binding = home.prepare_lcp(
                    &context.caller_scope,
                    &mut session,
                    self.home_session_ttl(),
                    &HomeExecution::lcp_provider(&execution.source_format, &execution.metadata),
                    selection_model,
                )?;
                let mut dispatch = DispatchRequest::new(execution.model.to_string());
                let mut session_binding = None;
                if lcp_binding.is_none() && !session.count_tokens {
                    if let Some(binding) = home.canonicalize_session(
                        &context.caller_scope,
                        &session,
                        self.home_session_ttl(),
                    ) {
                        dispatch.session_id = binding.canonical.to_string();
                        dispatch.session_aliases =
                            binding.aliases.iter().map(ToString::to_string).collect();
                        dispatch.parent_session_id = session
                            .parent_session_id
                            .as_deref()
                            .filter(|_| !session.keepalive)
                            .and_then(|parent| {
                                home.canonicalize_parent(&context.caller_scope, parent, binding.ttl)
                            })
                            .filter(|parent| parent.as_ref() != binding.canonical.as_ref())
                            .map_or_else(String::new, |parent| parent.to_string());
                        session_binding = Some(binding);
                    } else {
                        dispatch.session_id = session.session_id.as_deref().unwrap_or("").into();
                        dispatch.parent_session_id =
                            session.parent_session_id.as_deref().unwrap_or("").into();
                        dispatch.session_aliases =
                            session.aliases.iter().map(ToString::to_string).collect();
                    }
                }
                dispatch.pinned_auth_id = request
                    .pinned_credential
                    .as_deref()
                    .unwrap_or_default()
                    .to_owned();
                dispatch.excluded_auth_ids = Some(tried.iter().map(ToString::to_string).collect());
                if let Some(binding) = &lcp_binding {
                    HomeExecution::apply_lcp_binding(&mut dispatch, binding, session.keepalive)?;
                } else if session.keepalive && !session.count_tokens {
                    HomeExecution::pin_keepalive(&mut dispatch, session_binding.as_ref())?;
                }
                dispatch.headers = home_headers.clone();
                if alpha {
                    dispatch.credential_policy = "codex_alpha_search_v1".into();
                }
                let mut selected_session = super::home_execution::HomeSelectedSession::prepare(
                    &mut dispatch,
                    &session,
                    &execution,
                    &context,
                    lcp_binding.as_ref(),
                );
                match home.dispatch(&dispatch, &cancel).await {
                    Ok(selected) => {
                        if alpha
                            && !crate::providers::codex::alpha_search_allowed(&selected.credential)
                        {
                            if !tried.insert(selected.credential.id.clone()) {
                                return Err(failure(
                                    StatusCode::SERVICE_UNAVAILABLE,
                                    "auth_unavailable",
                                    "Home repeatedly selected an ineligible credential",
                                ));
                            }
                            self.release_home_before_redispatch(&selected.grant, &cancel)
                                .await?;
                            drop(selected);
                            continue;
                        }
                        if !allows(&context.scope, &selected.credential)
                            || tried.contains(&selected.credential.id)
                        {
                            return Err(failure(
                                StatusCode::FORBIDDEN,
                                "scope_violation",
                                "Credential is outside caller policy",
                            ));
                        }
                        let executor = self
                            .executor(&selected.credential.provider, &selected.executor_plugin)?;
                        if let Some(binding) = &lcp_binding {
                            home.validate_lcp_selection(binding, &selected.credential)?;
                        }
                        let mut grant = selected.grant;
                        selected_session.cross_account |= attempted_auths
                            .iter()
                            .any(|id| id != &selected.credential.id);
                        grant.selected_session = selected_session;
                        if let Some(binding) = &lcp_binding {
                            grant.bind_lcp_session(
                                binding.clone(),
                                Arc::clone(&selected.credential.id),
                            );
                        }
                        if let Some(binding) = session_binding {
                            grant.selected_session.cross_account |= binding.cross_account;
                            grant.bind_session(binding, execution.model.clone());
                        }
                        Ok((
                            ExecutionOwner::Home {
                                credential: selected.credential,
                                grant: Arc::new(grant),
                            },
                            executor,
                            selected.model,
                        ))
                    }
                    Err(error) => Err(error),
                }
            } else {
                if matches!(&request.target, ControlHttpTarget::MetaRelative { .. }) {
                    let mut models = BTreeSet::new();
                    for credential in self.scheduler.credentials().iter().filter(|credential| {
                        credential.provider.as_ref() == "meta" && allows(&context.scope, credential)
                    }) {
                        if let Some((_, catalog)) =
                            self.registry.models_for_credential(&credential.id)
                        {
                            models.extend(
                                catalog
                                    .iter()
                                    .filter(|model| !model.id.trim().is_empty())
                                    .map(|model| model.id.clone()),
                            );
                        }
                    }
                    let mut result = None;
                    for model in models {
                        let mut candidate = execution.clone();
                        candidate.model = model;
                        match self
                            .acquire(
                                &candidate,
                                &context,
                                &mut session,
                                &self.scheduler.retry_state(),
                                &tried,
                                cancel.clone(),
                                None,
                            )
                            .await
                        {
                            Ok(selected) => {
                                result = Some(Ok(selected));
                                break;
                            }
                            Err(error) => {
                                if result.is_none() {
                                    result = Some(Err(error));
                                }
                            }
                        }
                    }
                    result.unwrap_or_else(|| {
                        Err(failure(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "auth_unavailable",
                            "No Meta credential available",
                        ))
                    })
                } else {
                    self.acquire(
                        &execution,
                        &context,
                        &mut session,
                        &self.scheduler.retry_state(),
                        &tried,
                        cancel.clone(),
                        None,
                    )
                    .await
                }
            };
            let (owner, executor, model) = match selected {
                Ok(selected) => selected,
                Err(error) => {
                    if last.is_none() {
                        return Err(error);
                    }
                    break;
                }
            };
            pending_release = match &owner {
                ExecutionOwner::Home { grant, .. } => Some(grant.clone()),
                _ => None,
            };
            if let Some(log) = &context.http_log {
                log.select_credential(chrono::Local::now(), &owner.credential().auth_index);
            }
            let credential_id = owner.credential().id.clone();
            tried.insert(credential_id.clone());
            attempted_auths.insert(credential_id.clone());
            let config = self
                .config
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            let policy = super::request_scoped::Policy {
                rules: super::request_scoped::resolve_rules(&owner.credential(), &config.value),
                refresh_unauthorized: super::request_scoped::refreshable(&owner.credential()),
            };
            let attempt = ExecutionTask::unmetered(
                owner,
                Arc::new(context.clone()),
                ExecutionObservation::default(),
                true,
            )
            .with_lifecycle(lifecycle.clone())
            .control_attempt(
                self.clone(),
                executor,
                request.clone(),
                model,
                policy,
                ceiling.clone(),
                home.clone(),
                &self.tasks,
                cancel.clone(),
            )
            .await;
            match attempt {
                super::request_scoped::ControlAttempt::Reselect => {
                    tried.remove(&credential_id);
                    continue;
                }
                super::request_scoped::ControlAttempt::Finished { result, action } => {
                    if action.is_some_and(super::request_scoped::Action::continues)
                        && !cancel.is_cancelled()
                    {
                        last = Some(result);
                        continue;
                    }
                    return result;
                }
            }
        }
        let result = last.unwrap_or_else(|| {
            Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "auth_unavailable",
                "No auth available",
            ))
        });
        if let Ok(response) = &result {
            lifecycle
                .complete(CompletionOutcome::Failed, response.status.as_u16(), "")
                .await;
        }
        result
    }
}

impl ScopedExecutor for Coordinator {
    fn execute(
        &self,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> ExecutionFuture<'_> {
        Box::pin(Coordinator::execute(self, request, context, cancel))
    }
    fn count_tokens(
        &self,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> ExecutionFuture<'_> {
        Box::pin(Coordinator::count_tokens(self, request, context, cancel))
    }
    fn http_request(
        &self,
        request: PreparedRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> ExecutionFuture<'_> {
        Box::pin(Coordinator::http_request(self, request, context, cancel))
    }
}

fn allows(scope: &ScopeSnapshot, credential: &CredentialSnapshot) -> bool {
    scope
        .providers
        .as_ref()
        .is_none_or(|set| set.contains(&credential.provider))
        && scope
            .credentials
            .as_ref()
            .is_none_or(|set| set.contains(&credential.id))
}

fn restricted_scope(mut scope: ScopeSnapshot, ceiling: Option<&ScopeSnapshot>) -> ScopeSnapshot {
    if let Some(ceiling) = ceiling {
        for (current, limit) in [
            (&mut scope.providers, &ceiling.providers),
            (&mut scope.credentials, &ceiling.credentials),
        ] {
            if let Some(limit) = limit {
                *current = Some(Arc::new(match current {
                    Some(current) => current.intersection(limit).cloned().collect(),
                    None => (**limit).clone(),
                }));
            }
        }
    }
    scope
}

fn refresh_due(credential: &CredentialSnapshot) -> bool {
    if !crate::runtime::credentials::refresh_eligible(credential) {
        return false;
    }
    let now = chrono::Utc::now();
    if credential
        .attributes
        .get("next_refresh_after")
        .and_then(|time| chrono::DateTime::parse_from_rfc3339(time).ok())
        .is_some_and(|time| time > now)
    {
        return false;
    }
    let now = now.timestamp() + 300;
    if credential.provider.as_ref() == "codex" {
        if let Some(siwc) = credential.metadata.get("siwc").filter(|siwc| {
            ["refresh_token", "client_id"].iter().all(|key| {
                siwc.get(*key)
                    .and_then(Value::as_str)
                    .is_some_and(|value| !value.trim().is_empty())
            })
        }) {
            if siwc
                .get("access_token")
                .and_then(Value::as_str)
                .is_none_or(|token| token.trim().is_empty())
            {
                return true;
            }
        }
    }
    ["expired", "expires_at", "expiry"]
        .into_iter()
        .filter_map(|key| credential.metadata.get(key))
        .chain(
            credential
                .metadata
                .get("siwc")
                .into_iter()
                .flat_map(|siwc| {
                    ["expired", "expires_at"]
                        .into_iter()
                        .filter_map(move |key| siwc.get(key))
                }),
        )
        .any(|value| {
            value
                .as_i64()
                .or_else(|| {
                    value.as_str().and_then(|value| {
                        chrono::DateTime::parse_from_rfc3339(value)
                            .ok()
                            .map(|value| value.timestamp())
                    })
                })
                .is_some_and(|expiry| expiry <= now)
        })
}

pub(super) fn error_outcome(error: &ExecutionError) -> AttemptOutcome {
    AttemptOutcome {
        success: false,
        status: Some(error.status.as_u16()),
        retry_after: error.retry_after,
        request_scoped: error.request_scoped,
        credential_scoped: error.credential_scoped,
        stream_truncated: error.stream_truncated,
        transient_rate_limit: error.transient_rate_limit,
        accepted: error.accepted,
        error_message: Some(Arc::from(error.message.as_ref())),
        response_headers: error.headers.clone(),
        ..Default::default()
    }
}

fn http_stream_generation(
    request: &ExecutionRequest,
    transform: Option<&ResponseTransform>,
) -> bool {
    request.stream
        && matches!(transform, Some(ResponseTransform::Streaming(_)))
        && public_http_generation(request)
}

fn public_http_generation(request: &ExecutionRequest) -> bool {
    if request.method != http::Method::POST
        || request.operation.as_ref() != "generate"
        || request.metadata.get("downstream_websocket") == Some(&Value::Bool(true))
        || request.metadata.get("required_upstream_websocket") == Some(&Value::Bool(true))
    {
        return false;
    }
    let path = request.path.as_ref();
    match request.source_format.as_ref() {
        "openai" => matches!(path, "/v1/chat/completions" | "/v1/completions"),
        "claude" => path == "/v1/messages",
        "gemini" => {
            path.starts_with("/v1beta/models/")
                && (path.ends_with(":streamGenerateContent") || path.ends_with(":generateContent"))
        }
        "interactions" => path == "/v1beta/interactions",
        "openai-response" => matches!(
            path,
            "/v1/responses"
                | "/backend-api/codex/responses"
                | "/v1/responses/compact"
                | "/backend-api/codex/responses/compact"
        ),
        _ => false,
    }
}

fn eligible_source_bootstrap(
    error: &ExecutionError,
    outcome: &AttemptOutcome,
    action: Option<super::request_scoped::Action>,
) -> bool {
    (!error.accepted || error.replay == super::ReplayDisposition::StructuredRejection)
        && !error.stream_truncated
        && !error.request_scoped
        && !error.credential_scoped
        && (!outcome.accepted || error.replay == super::ReplayDisposition::StructuredRejection)
        && !outcome.stream_truncated
        && !outcome.request_scoped
        && action.is_none_or(super::request_scoped::Action::continues)
        && matches!(
            error.status.as_u16(),
            401 | 403 | 402 | 408 | 429 | 500..=599
        )
}

fn check_cancel(cancel: &CancellationToken) -> Result<(), ExecutionError> {
    if cancel.is_cancelled() {
        Err(canceled())
    } else {
        Ok(())
    }
}
fn canceled() -> ExecutionError {
    failure(
        StatusCode::REQUEST_TIMEOUT,
        "request_canceled",
        "Request canceled",
    )
}

pub(crate) fn failure(status: StatusCode, code: &str, message: &str) -> ExecutionError {
    ExecutionError { status, message: message.into(), body: Bytes::from(json!({"error":{"type":if status.is_server_error(){"server_error"}else{"invalid_request_error"},"code":code,"message":message}}).to_string()), headers: HeaderMap::new(), retry_after: None, request_scoped: true, credential_scoped: false, stream_truncated: false, transient_rate_limit: false, accepted: false, replay: Default::default(), home_request_retry: None, home_scheduler_rejected: false }
}
pub(crate) fn home_caller_scope(headers: &BTreeMap<String, String>) -> Option<Arc<str>> {
    use std::fmt::Write as _;

    let mut caller = String::new();
    for name in ["authorization", "x-goog-api-key", "x-api-key"] {
        let Some(value) = headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.trim())
        else {
            continue;
        };
        let value = if name == "authorization" {
            value
                .split_once(' ')
                .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
                .map_or(value, |(_, token)| token.trim())
        } else {
            value
        };
        if !value.is_empty() {
            let _ = write!(caller, "{}:{}", value.len(), value);
        }
    }
    (!caller.is_empty()).then(|| Arc::from(crate::scheduler::caller_scope(&caller)))
}
fn home_dispatch_headers(
    inbound: &HeaderMap,
    query_credential: Option<&str>,
) -> BTreeMap<String, String> {
    let mut headers: BTreeMap<_, _> = inbound
        .keys()
        .map(|name| {
            let value = inbound
                .get_all(name)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .map(str::trim)
                .collect::<Vec<_>>()
                .join(", ");
            (name.to_string(), value)
        })
        .collect();
    if let Some(query_credential) = query_credential {
        headers.insert("x-goog-api-key".into(), query_credential.into());
    }
    headers
}

fn home_request_caller_scope(
    inbound: &HeaderMap,
    dispatch_headers: &BTreeMap<String, String>,
    query_credential: Option<&str>,
) -> Option<Arc<str>> {
    let mut headers = dispatch_headers.clone();
    for name in ["authorization", "x-goog-api-key", "x-api-key"] {
        if let Some(value) = inbound.get(name).and_then(|value| value.to_str().ok()) {
            headers.retain(|key, _| !key.eq_ignore_ascii_case(name));
            headers.insert(name.into(), value.trim().into());
        }
    }
    if let Some(query_credential) = query_credential {
        headers.retain(|key, _| !key.eq_ignore_ascii_case("x-goog-api-key"));
        headers.insert("x-goog-api-key".into(), query_credential.into());
    }
    home_caller_scope(&headers)
}

fn home_query_injection<'a>(inbound: &HeaderMap, credential: Option<&'a str>) -> Option<&'a str> {
    ["authorization", "x-goog-api-key", "x-api-key"]
        .into_iter()
        .all(|name| inbound.get(name).is_none_or(|value| value.is_empty()))
        .then_some(credential)
        .flatten()
}

fn home_query_credential<'a>(
    home_query: Option<&'a BTreeMap<String, String>>,
    query: &'a [(String, String)],
) -> Option<&'a str> {
    ["key", "auth_token"].into_iter().find_map(|name| {
        let value = if let Some(home_query) = home_query {
            home_query.get(name).map(String::as_str)
        } else {
            query
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        }?;
        let value = value.trim();
        (!value.is_empty()).then_some(value)
    })
}

#[cfg(test)]
mod home_header_tests {
    use super::{
        home_dispatch_headers, home_query_credential, home_query_injection,
        home_request_caller_scope,
    };
    use http::{HeaderMap, HeaderValue};
    use std::collections::BTreeMap;

    #[test]
    fn home_dispatch_joins_wire_headers_but_scopes_first_values_and_query_fallback() {
        let mut inbound = HeaderMap::new();
        inbound.append("authorization", HeaderValue::from_static("Bearer first"));
        inbound.append("authorization", HeaderValue::from_static("Bearer second"));
        inbound.append("x-goog-api-key", HeaderValue::from_static("google"));
        inbound.append("x-goog-api-key", HeaderValue::from_static("second-google"));
        inbound.append("x-api-key", HeaderValue::from_static("api"));
        inbound.append("x-api-key", HeaderValue::from_static("second-api"));
        let wire = home_dispatch_headers(&inbound, None);
        let mut mixed_case_wire = wire.clone();
        mixed_case_wire.insert("Authorization".into(), "Bearer stale".into());
        assert_eq!(
            home_request_caller_scope(&inbound, &mixed_case_wire, None).as_deref(),
            Some(crate::scheduler::caller_scope("5:first6:google3:api").as_str())
        );
        assert_eq!(wire["authorization"], "Bearer first, Bearer second");
        assert_eq!(wire["x-goog-api-key"], "google, second-google");
        assert_eq!(wire["x-api-key"], "api, second-api");
        assert_eq!(
            home_request_caller_scope(&inbound, &wire, None).as_deref(),
            Some(crate::scheduler::caller_scope("5:first6:google3:api").as_str())
        );

        let mut empty_first = HeaderMap::new();
        empty_first.append("x-api-key", HeaderValue::from_static(""));
        empty_first.append("x-api-key", HeaderValue::from_static("later"));
        let query = BTreeMap::from([
            ("key".into(), " query-key ".into()),
            ("auth_token".into(), "fallback-token".into()),
        ]);
        let credential = home_query_credential(Some(&query), &[]).unwrap();
        assert_eq!(credential, "query-key");
        assert_eq!(
            home_query_injection(&empty_first, Some(credential)),
            Some(credential)
        );
        let mut whitespace_auth = HeaderMap::new();
        whitespace_auth.insert("authorization", HeaderValue::from_static(" "));
        assert_eq!(
            home_query_injection(&whitespace_auth, Some(credential)),
            None
        );
        let wire = home_dispatch_headers(&empty_first, Some(credential));
        assert_eq!(wire["x-api-key"], ", later");
        assert_eq!(wire["x-goog-api-key"], "query-key");
        assert_eq!(
            home_request_caller_scope(&empty_first, &wire, Some(credential)).as_deref(),
            Some(crate::scheduler::caller_scope("9:query-key").as_str())
        );
        let query = [
            ("key".into(), " ".into()),
            ("auth_token".into(), " token ".into()),
        ];
        assert_eq!(home_query_credential(None, &query), Some("token"));
    }

    #[test]
    fn home_ttl_reload_and_authority_clear_reset_alias_continuity() {
        use super::*;
        let coordinator = Coordinator::new(
            Arc::new(Config::parse_yaml(b"port: 0\n").unwrap()),
            Arc::new(Scheduler::new(Default::default())),
            Arc::new(ModelRegistry::default()),
            Arc::new(RuntimeTasks::default()),
        );
        let combined = SessionInfo {
            session_id: Some(Arc::from("pck:old")),
            fallback_session_id: Some(Arc::from("conv:live")),
            ..Default::default()
        };
        let conversation = SessionInfo {
            session_id: Some(Arc::from("conv:live")),
            ..Default::default()
        };
        let ttl = coordinator.home_session_ttl();
        coordinator
            .home_aliases
            .for_session("caller", &combined, ttl)
            .unwrap();
        coordinator.set_config(Arc::new(
            Config::parse_yaml(b"routing:\n  session-affinity-ttl: 1m\n").unwrap(),
        ));
        assert_eq!(
            coordinator
                .home_aliases
                .for_session("caller", &conversation, coordinator.home_session_ttl())
                .unwrap()
                .canonical
                .as_ref(),
            "conv:live"
        );
        coordinator
            .home_aliases
            .for_session("other", &combined, coordinator.home_session_ttl())
            .unwrap();
        coordinator.clear_home();
        assert_eq!(
            coordinator
                .home_aliases
                .for_session("other", &conversation, coordinator.home_session_ttl())
                .unwrap()
                .canonical
                .as_ref(),
            "conv:live"
        );
    }
}
