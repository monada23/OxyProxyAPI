//! Request orchestration. Only ExecutionTask owns a started operation through completion.
mod codex_continuity;
mod credential_management;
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
        Self {
            scheduler,
            registry,
            tasks,
            config: Arc::new(RwLock::new(config)),
            executors: Arc::default(),
            plugin_executors: Arc::default(),
            plugin_auth: Arc::default(),
            plugins: Arc::new(RwLock::new(Arc::from([]))),
            plugin_schedulers: Default::default(),
            interceptors: Arc::default(),
            hooks: Arc::default(),
            credentials: Arc::default(),
            home: Arc::default(),
            home_usage: Arc::default(),
            home_required: Arc::new(AtomicBool::new(home_required)),
            logger: Arc::default(),
            in_flight: Arc::default(),
            usage_publisher: Arc::default(),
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
        self.home_required.store(
            config.value.pointer("/home/enabled") == Some(&Value::Bool(true)),
            Ordering::Release,
        );
        *self.config.write().unwrap_or_else(|e| e.into_inner()) = config;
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
        format: Arc<str>,
    ) {
        let executor = Executor::Plugin {
            adapter: adapter.clone(),
            bridge,
            format,
        };
        self.plugin_executors
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                (adapter.native.id().to_owned(), provider.clone()),
                executor.clone(),
            );
        self.executors
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(provider, executor);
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
    /// Publish one immutable Home lifetime; clearing it never permits local fallback.
    pub fn set_home(&self, client: Arc<HomeClient>, releases: Arc<ReleaseFlusher>) {
        self.home_usage.bind(Some(client.clone()));
        self.home_usage.start(&self.tasks);
        let home = HomeExecution::new(client, releases, self.home_usage.clone());
        self.home
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .replace(home);
        self.home_required.store(true, Ordering::Release);
    }
    pub fn clear_home(&self) {
        self.home_usage.bind(None);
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
        if !matches {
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
        let home_headers = request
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
        let cancel = cancel.child_token();
        let guard = cancel.clone().drop_guard();
        let mut context = (*context).clone();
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
                        response_transform, home_headers, authority, execution,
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
        authority: ExecutionAuthority,
        in_flight: Option<InFlightExecution>,
        committed: Arc<AtomicBool>,
        continuity_wait: tokio::sync::watch::Sender<bool>,
        mut websocket_retry: Option<Box<session_turn::WebsocketRetry>>,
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
        if home.is_none() {
            self.route_plugins(&mut request, &context, cancel.clone())
                .await?;
        }
        let mut retry = self.scheduler.retry_state();
        let mut rejected = HashSet::<CredentialId>::new();
        let mut last_rejection = None;
        let mut last_error = None;
        let mut observed_credentials = if home.is_none() {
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
            retry.record_attempt(&resume.source.credential);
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
        loop {
            let mut source_bootstrap_credential = None;
            loop {
                check_cancel(&cancel)?;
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
                if retry.round_full()
                    && ((last_rejection.is_some() && last_error.is_none())
                        || !retry.next_round(&observed_credentials))
                {
                    break;
                }
                let mut continuity_unavailable = false;
                let selected = if let Some(home) = &home {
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
                    dispatch.session_id = session.session_id.as_deref().unwrap_or("").into();
                    dispatch.parent_session_id =
                        session.parent_session_id.as_deref().unwrap_or("").into();
                    dispatch.session_aliases =
                        session.aliases.iter().map(ToString::to_string).collect();
                    dispatch.retry_round = Some(i32::try_from(retry.round()).unwrap_or(i32::MAX));
                    let mut excluded: Vec<_> = retry
                        .excluded()
                        .chain(rejected.iter())
                        .map(ToString::to_string)
                        .collect();
                    excluded.sort_unstable();
                    excluded.dedup();
                    dispatch.excluded_auth_ids = Some(excluded);
                    dispatch.pinned_auth_id = request
                        .metadata
                        .get("auth_id")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .into();
                    dispatch.headers = home_headers.clone().unwrap_or_else(|| {
                        request
                            .headers
                            .iter()
                            .filter_map(|(name, value)| {
                                value
                                    .to_str()
                                    .ok()
                                    .map(|value| (name.to_string(), value.to_owned()))
                            })
                            .collect()
                    });
                    dispatch.executor_plugins = self.home_plugin_providers();
                    dispatch.normalize();
                    match home.dispatch(&dispatch, &cancel).await {
                        Ok(selected) => {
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
                            let model = selected.model;
                            let owner = ExecutionOwner::Home {
                                credential: selected.credential,
                                grant: Arc::new(selected.grant),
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
                        let wait = error
                            .retry_after
                            .and_then(|delay| retry.cooldown_wait(delay));
                        if (last_rejection.is_none() || last_error.is_some())
                            && retry.next_round(&observed_credentials)
                        {
                            if let Some(delay) = wait {
                                continuity.wait(delay, &cancel).await?;
                            }
                            continue;
                        }
                        if last_rejection.is_none() {
                            last_error.get_or_insert(error);
                        }
                        break;
                    }
                };
                let credential = owner.credential();
                let config = self
                    .config
                    .read()
                    .unwrap_or_else(|error| error.into_inner())
                    .clone();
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
                let prepared = async {
                    let refreshed = self
                        .prepare_auth(
                            &executor,
                            credential.clone(),
                            Arc::new(attempt_context.clone()),
                            home.as_ref(),
                            cancel.clone(),
                        )
                        .await?;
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
                    continuity.prior_attempt = true;
                    let (outcome, action) = policy.error(&error, &credential.provider);
                    if (action.is_some() || !error.request_scoped) && !cancel.is_cancelled() {
                        retry.record_attempt(&credential);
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
                let before_headers = candidate.headers.clone();
                let before_payload = candidate.payload.clone();
                let after_auth =
                    if matches!(&response_transform, Some(ResponseTransform::Streaming(_))) {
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
                    if termination.credential_scoped {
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
                let session_changed =
                    candidate.headers != before_headers || candidate.payload != before_payload;
                if session_changed {
                    candidate.metadata.remove("canonical_session_id");
                    candidate.metadata.remove("parent_session_id");
                    attempt_context.session_id = None;
                    attempt_context.parent_session_id = None;
                }
                // OpenAI planning leaves session inputs unchanged from the enriched baseline.
                if session_changed
                    || !matches!(&executor, Executor::Native(provider) if matches!(provider.as_ref(), ProviderExecutor::OpenAi(_)))
                {
                    self.enrich(&mut candidate, &mut attempt_context);
                }
                let attempt_context = Arc::new(attempt_context);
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
                        continuity.prior_attempt = true;
                        let (outcome, action) = policy.error(&error, &credential.provider);
                        if (action.is_some() || !error.request_scoped) && !cancel.is_cancelled() {
                            retry.record_attempt(&credential);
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
                    .with_stream_capture(after_auth.capture)
                    .with_stream_interceptors(interceptors.clone(), passthrough_headers)
                    .with_in_flight(in_flight.clone())
                    .with_response_transform(response_transform.clone(), keepalive_seconds)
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
                    .with_error_policy(policy.clone());
                let native_attempt = native_websocket_turn
                    && matches!(&executor, Executor::Native(provider) if matches!(provider.as_ref(), ProviderExecutor::Codex(_)))
                    && matches!(&call.prepared.state, Some(crate::providers::PreparedState::Codex(state)) if state.websocket_request.is_some());
                retry.record_attempt(&credential);
                continuity.prior_attempt = true;
                match task
                    .execute_registered(executor, call, &self.tasks, cancel.clone())
                    .await
                {
                    Ok(response) => return Ok(response),
                    Err(failure) => {
                        let origin = failure.origin;
                        let error = failure.error;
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
        context.session_id = session.session_id.clone();
        context.parent_session_id = session.parent_session_id.clone();
        context.execution_session_id = context
            .execution_session_id
            .clone()
            .or_else(|| session.session_id.clone());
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
            let (model, scope, providers) = self.local_route(request, &context, &config)?;
            let plugin = request
                .metadata
                .get("executor_plugin_id")
                .and_then(Value::as_str)
                .unwrap_or("");
            let mut selection_error = SelectionError::NotFound;
            for provider in providers {
                let executor = match self.executor(&provider, plugin) {
                    Ok(executor) => executor,
                    Err(_) => continue,
                };
                let pinned = request
                    .metadata
                    .get("auth_id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(Arc::from)
                    .or_else(|| executor.continuation(request, &context));
                let mut selection = SelectionRequest {
                    provider,
                    model: Arc::from(model),
                    scope: scope.clone(),
                    pinned,
                    session_id: session.session_id.clone(),
                    transport: request
                        .metadata
                        .get("transport")
                        .and_then(Value::as_str)
                        .map(Arc::from),
                    ..Default::default()
                };
                retry.apply(&mut selection);
                selection.excluded.extend(rejected.iter().cloned());
                let selected = if self.plugin_schedulers.has_scheduler() {
                    self.acquire_plugin_selection(
                        request,
                        &mut context,
                        ceiling.as_ref(),
                        &selection,
                        session,
                        cancel.clone(),
                        observe_unavailable.as_deref_mut(),
                    )
                    .await?
                } else {
                    self.scheduler
                        .acquire_with_session(&selection, session, Instant::now())
                };
                match selected {
                    Ok(lease) => {
                        let model = alias_model(&config.value, &lease.credential, model);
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
        ceiling: Option<&ScopeSnapshot>,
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
        control: bool,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        let meta_prepare = matches!(executor, Executor::Native(provider) if matches!(provider.as_ref(), ProviderExecutor::Meta(provider) if provider.should_prepare_request_auth(&credential)));
        if !force && !meta_prepare && !refresh_due(&credential) {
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
        let mut refreshed = if let Some(adapter) = plugin_auth {
            // Retain ownership after unload: an expired plugin credential cannot fall back to native refresh.
            if !adapter.is_active()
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
            super::plugin_execution::refresh_plugin(&adapter, credential.clone(), context, cancel)
                .await?
        } else {
            executor
                .refresh(credential.clone(), context, cancel)
                .await?
        };
        if refreshed.id != credential.id || refreshed.provider != credential.provider {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "invalid_auth",
                "Refresh changed credential identity",
            ));
        }
        if !credential.file_name.is_empty() {
            let credentials = self
                .credentials
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .ok_or_else(|| {
                    failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "storage_unavailable",
                        "Credential persistence unavailable",
                    )
                })?;
            let persisted = credentials
                .snapshot()
                .iter()
                .find(|c| c.id == refreshed.id && c.metadata == refreshed.metadata)
                .cloned();
            refreshed = if let Some(persisted) = persisted {
                persisted
            } else {
                let candidate = (*refreshed).clone();
                credentials
                    .refresh_candidate(credential.clone(), |_| async move { Ok(candidate) })
                    .await
                    .map_err(|error| {
                        failure(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "credential_persistence_failed",
                            &error.to_string(),
                        )
                    })?
            };
        }
        if control {
            // Disk synthesis carries secrets, not the selected runtime catalog/capacity.
            let candidate = Arc::make_mut(&mut refreshed);
            candidate.models = credential.models.clone();
            candidate.capacity = credential.capacity;
        }
        self.scheduler
            .adopt_refresh(&credential, refreshed)
            .map_err(|error| {
                failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "auth_unavailable",
                    &error.to_string(),
                )
            })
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
                .entry(provider.to_string())
                .or_default()
                .push(plugin.clone());
        }
        result
    }

    async fn route_plugins(
        &self,
        request: &mut ExecutionRequest,
        context: &RequestContext,
        cancel: CancellationToken,
    ) -> Result<(), ExecutionError> {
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
            p.is_active()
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
                Some("self") => {
                    request
                        .metadata
                        .insert("executor_plugin_id".into(), json!(plugin.native.id()));
                }
                Some("executor") => {
                    request
                        .metadata
                        .insert("executor_plugin_id".into(), json!(target));
                }
                _ => {
                    return Err(failure(
                        StatusCode::BAD_GATEWAY,
                        "invalid_route",
                        "Plugin returned an invalid route",
                    ));
                }
            }
            return Ok(());
        }
        Ok(())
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
                true,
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
            self.route_plugins(&mut execution, &context, cancel.clone())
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
        let mut last = None;
        let max = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .value["max-retry-credentials"]
            .as_u64()
            .unwrap_or(0) as usize;
        loop {
            check_cancel(&cancel)?;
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
                let mut dispatch = DispatchRequest::new(execution.model.to_string());
                dispatch.pinned_auth_id = request
                    .pinned_credential
                    .as_deref()
                    .unwrap_or_default()
                    .to_owned();
                dispatch.session_id = context.session_id.as_deref().unwrap_or_default().to_owned();
                dispatch.parent_session_id = context
                    .parent_session_id
                    .as_deref()
                    .unwrap_or_default()
                    .to_owned();
                dispatch.excluded_auth_ids = Some(tried.iter().map(ToString::to_string).collect());
                dispatch.headers = execution
                    .headers
                    .iter()
                    .filter_map(|(name, value)| {
                        value
                            .to_str()
                            .ok()
                            .map(|value| (name.to_string(), value.to_owned()))
                    })
                    .collect();
                if alpha {
                    dispatch.credential_policy = "codex_alpha_search_v1".into();
                }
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
                        Ok((
                            ExecutionOwner::Home {
                                credential: selected.credential,
                                grant: Arc::new(selected.grant),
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
            let credential_id = owner.credential().id.clone();
            tried.insert(credential_id.clone());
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

fn alias_model(config: &Value, credential: &CredentialSnapshot, model: &str) -> Arc<str> {
    let parsed = thinking::parse_suffix(model);
    let aliases = credential
        .metadata
        .get("models")
        .and_then(Value::as_array)
        .or_else(|| {
            config
                .get("oauth-model-alias")
                .and_then(|aliases| aliases.get(credential.provider.as_ref()))
                .and_then(Value::as_array)
        });
    if let Some(name) = aliases
        .and_then(|aliases| {
            aliases.iter().find(|alias| {
                alias
                    .get("alias")
                    .and_then(Value::as_str)
                    .is_some_and(|name| name.eq_ignore_ascii_case(parsed.model))
            })
        })
        .and_then(|alias| alias.get("name"))
        .and_then(Value::as_str)
    {
        return Arc::from(match parsed.value {
            Some(suffix) => format!("{name}({suffix})"),
            None => name.to_owned(),
        });
    }
    Arc::from(model)
}

fn refresh_due(credential: &CredentialSnapshot) -> bool {
    let refresh = ["refresh_token", "refreshToken"].into_iter().any(|key| {
        credential
            .metadata
            .get(key)
            .and_then(Value::as_str)
            .or_else(|| credential.attributes.get(key).map(String::as_str))
            .is_some_and(|token| !token.is_empty())
    });
    if !refresh {
        return false;
    }
    let now = chrono::Utc::now().timestamp() + 300;
    ["expired", "expires_at", "expiry"]
        .into_iter()
        .filter_map(|key| credential.metadata.get(key))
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
    ExecutionError { status, message: message.into(), body: Bytes::from(json!({"error":{"type":if status.is_server_error(){"server_error"}else{"invalid_request_error"},"code":code,"message":message}}).to_string()), headers: HeaderMap::new(), retry_after: None, request_scoped: true, credential_scoped: false, stream_truncated: false, transient_rate_limit: false, accepted: false, replay: Default::default() }
}
