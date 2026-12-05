use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

use axum::body::Body;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use http::{HeaderMap, StatusCode};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    Admission, AttemptOutcome, AttemptStart, CredentialLease, ExecutionError, ExecutionObservation,
    ExecutionResponse, PreparedExecution, RequestContext, Settlement, UsageRecord,
    inflight::InFlightExecution,
    usage_publication::{self, UsageMetadata, UsagePublisher},
    stream_preparation::{AttemptStreamPreparation, StreamFailureOrigin, StreamPreparationFailure, StreamPreparationFuture, StreamInterceptionOptions},
};
use crate::{
    core::lifecycle::RequestLifecycle,
    core::{
        home_execution::{HomeGrant, HomeUsage},
        plugin_execution::{Executor, PreparedCall},
    },
    plugin::{CompletionOutcome, RequestInterceptors},
    providers::ProviderExecutor,
    runtime::{RuntimeError, RuntimeTasks},
    scheduler::Scheduler,
    store::{PhaseCompletion, PriceBook, Store, StoreError},
};

const BODY_CAPACITY: usize = 16;
pub type ResponseTransformFuture =
    Pin<Box<dyn Future<Output = Result<ExecutionResponse, ExecutionError>> + Send>>;
#[derive(Clone)]
pub enum ResponseTransform {
    Function(fn(ExecutionResponse) -> ResponseTransformFuture),
    Captured(Arc<dyn Fn(ExecutionResponse) -> ResponseTransformFuture + Send + Sync>),
    Streaming(fn(AttemptStreamPreparation) -> StreamPreparationFuture),
}

impl ResponseTransform {
    async fn apply(
        &self,
        response: ExecutionResponse,
        capture: Option<crate::plugin::AfterAuthCapture>,
        cancel: CancellationToken,
        stream_options: Option<StreamInterceptionOptions>,
    ) -> Result<ExecutionResponse, StreamPreparationFailure> {
        match self {
            Self::Function(f) => f(response).await.map_err(|error| StreamPreparationFailure::new(error, StreamFailureOrigin::Presentation)),
            Self::Captured(f) => f(response).await.map_err(|error| StreamPreparationFailure::new(error, StreamFailureOrigin::Presentation)),
            Self::Streaming(f) => f(AttemptStreamPreparation::new(response, capture, cancel, stream_options)).await,
        }
    }
}

struct Accounting {
    store: Arc<Store>,
    attempt: AttemptStart,
    prices: PriceBook,
    execution_id: Uuid,
}

pub(crate) enum ExecutionOwner {
    Local {
        scheduler: Arc<Scheduler>,
        lease: CredentialLease,
    },
    Home {
        credential: Arc<super::CredentialSnapshot>,
        grant: Arc<HomeGrant>,
    },
    Retained {
        credential: Arc<super::CredentialSnapshot>,
        home: Option<Arc<HomeGrant>>,
    },
}

impl ExecutionOwner {
    pub(crate) fn credential(&self) -> Arc<super::CredentialSnapshot> {
        match self {
            Self::Local { lease, .. } => lease.credential.clone(),
            Self::Home { credential, .. } | Self::Retained { credential, .. } => credential.clone(),
        }
    }
    pub(crate) fn complete(self, outcome: AttemptOutcome) {
        match self {
            Self::Local { scheduler, lease } => {
                scheduler.complete_at(lease, outcome, Instant::now())
            }
            Self::Home { grant, .. } => grant.complete(),
            Self::Retained { .. } => {}
        }
    }
}

enum Operation {
    Execute(Executor, PreparedCall),
    Response(ExecutionResponse),
}

fn usage_metadata(
    prepared: &PreparedExecution,
    credential: &super::CredentialSnapshot,
) -> UsageMetadata {
    let value = |name: &str| {
        prepared
            .metadata
            .get(name)
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
    };
    UsageMetadata {
        execution_id: Uuid::new_v4(),
        model: prepared.upstream_model.clone(),
        service_tier: prepared.service_tier.clone(),
        requested_service_tier: serde_json::from_slice::<serde_json::Value>(
            &prepared.original_payload,
        )
        .ok()
        .and_then(|body| {
            body.get("service_tier")
                .and_then(serde_json::Value::as_str)
                .map(Arc::from)
        })
        .unwrap_or_default(),
        operation: prepared.operation.clone(),
        stream: prepared.stream,
        executor_type: prepared
            .metadata
            .get("executor_type")
            .and_then(serde_json::Value::as_str)
            .map(Arc::from)
            .unwrap_or_else(|| credential.provider.clone()),
        base_url: prepared
            .metadata
            .get("base_url")
            .and_then(serde_json::Value::as_str)
            .or_else(|| credential.attributes.get("base_url").map(String::as_str))
            .map(Arc::from)
            .unwrap_or_else(|| Arc::from(prepared.request.url.as_str())),
        reasoning_effort: Arc::from(value("reasoning_effort")),
        is_native_key: prepared
            .metadata
            .get("is_native_key")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false),
        access_provider: Arc::from(value("access_provider")),
        requested_at: chrono::Utc::now(),
        started: Instant::now(),
    }
}

fn executor_type(executor: &Executor, credential: &super::CredentialSnapshot) -> Arc<str> {
    match executor {
        Executor::Native(_) => credential.provider.clone(),
        Executor::Plugin { adapter, .. } => Arc::from(format!("plugin:{}", adapter.native.id())),
    }
}

pub(crate) struct HttpDispatchFence {
    pub committed: Arc<std::sync::atomic::AtomicBool>,
    pub deadline: Option<tokio::time::Instant>,
    pub replay: bool,
}

pub struct ExecutionTask {
    owner: ExecutionOwner,
    context: Arc<RequestContext>,
    observation: ExecutionObservation,
    accounting: Option<Accounting>,
    count_tokens: bool,
    lifecycle: Option<RequestLifecycle>,
    home_usage: Option<HomeUsage>,
    response_transform: Option<ResponseTransform>,
    stream_capture: Option<crate::plugin::AfterAuthCapture>,
    stream_interceptors: Option<RequestInterceptors>,
    stream_passthrough_headers: bool,
    keepalive_seconds: Option<u64>,
    session_runtime: Option<Arc<super::coordinator::session_turn::SessionRuntime>>,
    in_flight: Option<InFlightExecution>,
    usage_metadata: Option<UsageMetadata>,
    usage_publisher: Option<Arc<dyn UsagePublisher>>,
    error_policy: Option<super::request_scoped::Policy>,
    http_dispatch_fence: Option<HttpDispatchFence>,
}

impl ExecutionTask {
    /// Preparation is complete before this durable pre-send boundary.
    pub async fn start(
        scheduler: Arc<Scheduler>,
        lease: CredentialLease,
        context: Arc<RequestContext>,
        prepared: &mut PreparedExecution,
        ledger: Option<(Arc<Store>, Admission)>,
    ) -> Result<Self, StoreError> {
        Self::start_owned(
            ExecutionOwner::Local { scheduler, lease },
            context,
            prepared,
            ledger,
        )
        .await
    }

    pub(crate) async fn start_owned(
        owner: ExecutionOwner,
        context: Arc<RequestContext>,
        prepared: &mut PreparedExecution,
        ledger: Option<(Arc<Store>, Admission)>,
    ) -> Result<Self, StoreError> {
        let credential = owner.credential();
        let usage_metadata = usage_metadata(prepared, &credential);
        let accounting = match ledger {
            Some((store, admission)) => {
                if context.key_id != Some(admission.key_id)
                    || context.request_id != admission.request_id
                {
                    return Err(StoreError::Conflict("admission_mismatch".into()));
                }
                let prices = store.price_book().await?;
                let pricing_revision = prices
                    .find(
                        &credential.provider,
                        &prepared.upstream_model,
                        &prepared.service_tier,
                        &prepared.operation,
                    )
                    .map(|price| (price.id, price.revision));
                let attempt = AttemptStart {
                    attempt_id: Uuid::new_v4(),
                    admission,
                    credential_id: credential.id.clone(),
                    provider: credential.provider.clone(),
                    model: prepared.upstream_model.clone(),
                    requested_model: context.requested_model.clone(),
                    service_tier: prepared.service_tier.clone(),
                    operation: prepared.operation.clone(),
                    pricing_revision,
                    now: chrono::Utc::now().timestamp(),
                };
                store
                    .start_attempt_with_prices(attempt.clone(), prices.clone())
                    .await?;
                Some(Accounting {
                    store,
                    attempt,
                    prices,
                    execution_id: usage_metadata.execution_id,
                })
            }
            None if context.key_id.is_some() => return Err(StoreError::Closed),
            None => None,
        };
        let observation = prepared.observation.get_or_insert_default().clone();
        if let Some(accounting) = &accounting {
            observation.bind_phases(accounting.store.clone(), accounting.attempt.attempt_id)?;
        }
        Ok(Self {
            owner,
            context,
            lifecycle: None,
            home_usage: None,
            response_transform: None,
            stream_capture: None,
            stream_interceptors: None,
            stream_passthrough_headers: false,
            keepalive_seconds: None,
            session_runtime: None,
            in_flight: None,
            observation,
            accounting,
            count_tokens: prepared.operation.as_ref() == "count_tokens",
            usage_metadata: Some(usage_metadata),
            usage_publisher: None,
            error_policy: None,
            http_dispatch_fence: None,
        })
    }

    pub fn with_lifecycle(mut self, lifecycle: RequestLifecycle) -> Self {
        self.lifecycle = Some(lifecycle);
        self
    }

    pub(crate) fn with_response_transform(
        mut self,
        transform: Option<ResponseTransform>,
        keepalive_seconds: Option<u64>,
    ) -> Self {
        self.response_transform = transform;
        self.keepalive_seconds = keepalive_seconds;
        self
    }

    pub(crate) fn with_stream_capture(mut self, capture: Option<crate::plugin::AfterAuthCapture>) -> Self {
        self.stream_capture = capture;
        self
    }

    pub(crate) fn with_stream_interceptors(
        mut self,
        interceptors: RequestInterceptors,
        passthrough_headers: bool,
    ) -> Self {
        self.stream_interceptors = Some(interceptors);
        self.stream_passthrough_headers = passthrough_headers;
        self
    }

    pub(crate) fn with_session_runtime(
        mut self,
        runtime: Option<Arc<super::coordinator::session_turn::SessionRuntime>>,
    ) -> Self {
        self.session_runtime = runtime;
        self
    }

    pub(crate) fn with_in_flight(mut self, execution: Option<InFlightExecution>) -> Self {
        self.in_flight = execution;
        self
    }

    pub(crate) fn with_error_policy(mut self, policy: super::request_scoped::Policy) -> Self {
        self.error_policy = Some(policy);
        self
    }

    pub(crate) fn with_http_dispatch_fence(mut self, fence: Option<HttpDispatchFence>) -> Self {
        self.http_dispatch_fence = fence;
        self
    }

    pub(crate) async fn finish_websocket_rejection(
        mut self,
        error: &ExecutionError,
    ) -> crate::runtime::Result<(Option<Admission>, Option<RequestLifecycle>)> {
        let admission = self.accounting.as_ref().map(|accounting| accounting.attempt.admission.clone());
        let lifecycle = self.lifecycle.take();
        let in_flight = self.in_flight.clone();
        let outcome = self.error_policy.as_ref().map_or_else(
            || super::coordinator::error_outcome(error),
            |policy| policy.error(error, &self.owner.credential().provider).0,
        );
        self.finish(outcome, false, false).await?;
        if let Some(execution) = in_flight { execution.end(); }
        Ok((admission, lifecycle))
    }

    pub(crate) async fn finish_turn(self, failed: bool) -> crate::runtime::Result<()> {
        let in_flight = self.in_flight.clone();
        let request_complete = self.lifecycle.is_some();
        let result = self
            .finish(
                AttemptOutcome {
                    success: !failed,
                    status: Some(if failed { 502 } else { 200 }),
                    request_scoped: true,
                    ..Default::default()
                },
                request_complete,
                false,
            )
            .await;
        if let Some(execution) = in_flight {
            execution.end();
        }
        result
    }

    pub(crate) fn capture_websocket_event(&self, payload: &[u8]) {
        if self.lifecycle.is_some()
            && let Some(capture) = &self.context.request_capture
        {
            capture.response_metadata(200, &HeaderMap::new());
            if let Err(error) = capture.append_response_chunk(payload) {
                tracing::warn!(%error, "websocket response log capture failed");
            }
        }
    }

    pub(crate) fn with_home_usage(mut self, prepared: &PreparedExecution) -> Self {
        self.home_usage = Some(HomeUsage::new(prepared, "codex".into()));
        self
    }

    pub fn with_usage_publisher(mut self, publisher: Option<Arc<dyn UsagePublisher>>) -> Self {
        self.usage_publisher = publisher;
        self
    }

    pub(crate) fn with_prepared_usage(mut self, prepared: &PreparedExecution) -> Self {
        if self.usage_metadata.is_none() {
            self.usage_metadata = Some(usage_metadata(prepared, &self.owner.credential()));
        }
        self
    }

    pub(crate) fn unmetered(
        owner: ExecutionOwner,
        context: Arc<RequestContext>,
        observation: ExecutionObservation,
        count_tokens: bool,
    ) -> Self {
        Self {
            owner,
            context,
            observation,
            accounting: None,
            usage_metadata: None,
            usage_publisher: None,
            count_tokens,
            lifecycle: None,
            home_usage: None,
            response_transform: None,
            keepalive_seconds: None,
            stream_capture: None,
            stream_interceptors: None,
            stream_passthrough_headers: false,
            session_runtime: None,
            in_flight: None,
            error_policy: None,
            http_dispatch_fence: None,
        }
    }

    pub async fn execute(
        self,
        provider: Arc<ProviderExecutor>,
        prepared: PreparedExecution,
        tasks: &RuntimeTasks,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.execute_registered(
            Executor::Native(provider),
            PreparedCall {
                prepared,
                plugin_request: None,
            },
            tasks,
            cancel,
        )
        .await
        .map_err(|failure| failure.error)
    }

    pub(crate) async fn execute_registered(
        mut self,
        executor: Executor,
        prepared: PreparedCall,
        tasks: &RuntimeTasks,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, StreamPreparationFailure> {
        self.usage_metadata
            .get_or_insert_with(|| usage_metadata(&prepared.prepared, &self.owner.credential()));
        if let Some(metadata) = &mut self.usage_metadata {
            metadata.executor_type = executor_type(&executor, &self.owner.credential());
        }
        if matches!(&self.owner, ExecutionOwner::Home { .. }) {
            let executor_type = match &executor {
                Executor::Native(_) => self.owner.credential().provider.to_string(),
                Executor::Plugin { adapter, .. } => format!("plugin:{}", adapter.native.id()),
            };
            self.home_usage = Some(HomeUsage::new(&prepared.prepared, executor_type));
        }
        if let Some(runtime) = &self.session_runtime {
            if runtime.duplex {
                runtime.attach_initial(Self {
                    owner: ExecutionOwner::Retained {
                        credential: self.owner.credential(),
                        home: match &self.owner {
                            ExecutionOwner::Home { grant, .. } => Some(grant.clone()),
                            _ => None,
                        },
                    },
                    context: self.context.clone(),
                    observation: self.observation.clone(),
                    accounting: self.accounting.take(),
                    count_tokens: self.count_tokens,
                    lifecycle: None,
                    home_usage: self.home_usage.take(),
                    response_transform: None,
                    stream_capture: None,
                    stream_interceptors: None,
                    stream_passthrough_headers: false,
                    keepalive_seconds: None,
                    session_runtime: None,
                    in_flight: self.in_flight.take(),
                    usage_metadata: self.usage_metadata.take(),
                    usage_publisher: self.usage_publisher.take(),
                    error_policy: self.error_policy.clone(),
                    http_dispatch_fence: None,
                });
            }
        }
        self.launch(Operation::Execute(executor, prepared), tasks, cancel)
            .await
    }


    pub(crate) async fn control_attempt(
        mut self,
        coordinator: super::coordinator::Coordinator,
        executor: Executor,
        request: Arc<super::coordinator::ControlHttpRequest>,
        model: Arc<str>,
        policy: super::request_scoped::Policy,
        ceiling: super::ScopeSnapshot,
        home: Option<Arc<super::home_execution::HomeExecution>>,
        tasks: &RuntimeTasks,
        cancel: CancellationToken,
    ) -> super::request_scoped::ControlAttempt {
        let guard = cancel.clone().drop_guard();
        let shutdown = tasks.cancel.clone();
        let (send, receive) = oneshot::channel();
        tasks.spawn(async move {
            let mut context = (*self.context).clone();
            let mut refreshed_once = false;
            let force = false;
            let buffered = request.projection.is_some() || !policy.rules.is_empty() || policy.refresh_unauthorized;
            let result = async {
                loop {
                    let Some(credential) = coordinator.control_auth(&executor, self.owner.credential(), &mut context, &ceiling, home.as_ref(), cancel.clone(), force).await? else { return Ok(None); };
                    match &mut self.owner {
                        ExecutionOwner::Local { lease, .. } => {
                            lease.epoch = credential.registration_epoch;
                            lease.version = credential.credential_version;
                            lease.credential = credential.clone();
                        }
                        ExecutionOwner::Home { credential: current, .. } | ExecutionOwner::Retained { credential: current, .. } => *current = credential.clone(),
                    }
                    self.context = Arc::new(context.clone());
                    let prepared = request.prepare(&credential, &model)?;
                    let mut response = executor.http_request_control(prepared, credential, self.context.clone(), cancel.clone(), request.authorization).await?;
                    if !buffered || (request.projection.is_none() && response.status.as_u16() < 400) { return Ok(Some((response, None, None))); }
                    let original_headers = response.headers.clone();
                    // The endpoint projection owns its source-specific limit, not the generic HTTP path.
                    if let Some(transform) = &request.projection {
                        response = transform.apply(response, None, cancel.clone(), None).await.map_err(|failure| failure.error)?;
                    }
                    let body = axum::body::to_bytes(response.body, usize::MAX).await.map_err(|error| task_error(&error.to_string()))?;
                    if let Some(capture) = &self.context.request_capture {
                        capture.response_metadata(response.status.as_u16(), &original_headers);
                        if let Err(error) = capture.append_response_chunk(&body) { tracing::warn!(%error, "control response log capture failed"); }
                    }
                    response.body = Body::from(body.clone());
                    let (outcome, action) = policy.classify(response.status.as_u16(), &String::from_utf8_lossy(&body), &original_headers, false);
                    if response.status == StatusCode::UNAUTHORIZED && !refreshed_once && policy.refresh_unauthorized && action.is_none() {
                        refreshed_once = true;
                        // Refresh failures preserve the completed upstream response, unless the caller canceled.
                        match coordinator.control_auth(&executor, self.owner.credential(), &mut context, &ceiling, home.as_ref(), cancel.clone(), true).await {
                            Ok(Some(credential)) => {
                                match &mut self.owner {
                                    ExecutionOwner::Local { lease, .. } => { lease.epoch = credential.registration_epoch; lease.version = credential.credential_version; lease.credential = credential; }
                                    ExecutionOwner::Home { credential: current, .. } | ExecutionOwner::Retained { credential: current, .. } => *current = credential,
                                }
                                continue;
                            }
                            Ok(None) => {},
                            Err(_) if !cancel.is_cancelled() => {},
                            Err(error) => return Err(error),
                        }
                    }
                    return Ok::<_, ExecutionError>(Some((response, Some(outcome), action)));
                }
            };
            let result = {
                tokio::pin!(result);
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => Err(task_error("request cancelled")),
                    _ = shutdown.cancelled() => { cancel.cancel(); Err(task_error("runtime shutdown")) },
                    result = &mut result => result,
                }
            };
            let (result, mut outcome, action) = match result {
                Ok(None) => {
                    let settlement = self.finish_recorded(AttemptOutcome::default(), false, cancel.is_cancelled(), false).await;
                    let _ = send.send(super::request_scoped::ControlAttempt::Reselect);
                    return settlement;
                }
                Ok(Some((response, None, _))) => {
                    let (reply, receive) = oneshot::channel();
                    coordinator.tasks.spawn(self.run(Operation::Response(response), cancel, shutdown, reply));
                    let result = receive.await.unwrap_or_else(|_| Err(StreamPreparationFailure::new(task_error("control task stopped"), StreamFailureOrigin::Presentation))).map_err(|failure| failure.error);
                    let _ = send.send(super::request_scoped::ControlAttempt::Finished { result, action: None });
                    return Ok(());
                }
                Ok(Some((mut response, Some(outcome), action))) => {
                    response.metadata.insert("selected_auth_id".into(), self.owner.credential().id.to_string().into());
                    response.metadata.insert("provider".into(), self.owner.credential().provider.to_string().into());
                    // The response body has already reached EOF under execution ownership.
                    (Ok(response), outcome, action)
                }
                Err(error) => {
                    let body = if error.body.is_empty() { error.message.to_string() } else { String::from_utf8_lossy(&error.body).into_owned() };
                    let (mut outcome, action) = policy.classify(error.status.as_u16(), &body, &error.headers, true);
                    outcome.request_scoped |= error.request_scoped;
                    outcome.stream_truncated |= error.stream_truncated;
                    (Err(error), outcome, action)
                }
            };
            if cancel.is_cancelled() {
                outcome.request_scoped = true;
                outcome.error_code = Some(Arc::from("request_canceled"));
            }
            let record = result.is_err() || outcome.success || outcome.status.is_some_and(|status| status >= 500 || matches!(status, 401 | 402 | 403 | 429)) || outcome.error_code.as_deref() == Some("force_cooldown");
            let settlement = self.finish_recorded(outcome, !action.is_some_and(super::request_scoped::Action::continues), cancel.is_cancelled(), record).await;
            let result = match &settlement { Ok(()) => result, Err(error) => Err(task_error(&error.to_string())) };
            let _ = send.send(super::request_scoped::ControlAttempt::Finished { result, action });
            settlement
        });
        let result = receive.await.unwrap_or_else(|_| super::request_scoped::ControlAttempt::Finished { result: Err(task_error("control task stopped")), action: None });
        let _ = guard.disarm();
        result
    }
    async fn launch(
        self,
        operation: Operation,
        tasks: &RuntimeTasks,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, StreamPreparationFailure> {
        let guard = cancel.clone().drop_guard();
        let shutdown = tasks.cancel.clone();
        let (reply, response) = oneshot::channel();
        tasks.spawn(self.run(operation, cancel, shutdown, reply));
        let result = response.await.unwrap_or_else(|_| {
            Err(StreamPreparationFailure::new(task_error(
                "execution task stopped before returning response headers",
            ), StreamFailureOrigin::Presentation))
        });
        let _ = guard.disarm();
        result
    }

    async fn run(
        mut self,
        operation: Operation,
        cancel: CancellationToken,
        shutdown: CancellationToken,
        reply: oneshot::Sender<Result<ExecutionResponse, StreamPreparationFailure>>,
    ) -> crate::runtime::Result<()> {
        let credential = self.owner.credential();
        let context = self.context.clone();
        let call_cancel = cancel.clone();
        let direct_plugin = match &operation {
            Operation::Execute(Executor::Plugin { adapter, .. }, _) => Some(adapter.native.id().to_owned()),
            _ => None,
        };
        let fence = self.http_dispatch_fence.take();
        let home_owned = matches!(
            &self.owner,
            ExecutionOwner::Home { .. } | ExecutionOwner::Retained { home: Some(_), .. }
        );
        let response = {
            let execution = async move {
                if fence.is_some_and(|fence| {
                    (fence.replay && fence.committed.load(std::sync::atomic::Ordering::SeqCst))
                        || fence.deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
                }) {
                    return Err(super::coordinator::failure(StatusCode::SERVICE_UNAVAILABLE,
                        "continuity_terminated", "HTTP dispatch boundary closed"));
                }
                match operation {
                    Operation::Execute(executor, prepared) => {
                        executor
                            .execute(prepared, credential, context, call_cancel)
                            .await
                    }
                    Operation::Response(response) => Ok(response),
                }
            };
            tokio::pin!(execution);
            tokio::select! {
                biased;
                _ = cancel.cancelled(), if home_owned => Err(task_error("request cancelled")),
                response = &mut execution => response,
                _ = shutdown.cancelled() => { cancel.cancel(); execution.await }
            }
        };
        let response = match response {
            Ok(mut response) => {
                if let Some(seconds) = self.keepalive_seconds {
                    response
                        .metadata
                        .insert("public_stream_keepalive_seconds".into(), seconds.into());
                }
                {
                    let credential = self.owner.credential();
                    response.metadata.insert(
                        "selected_auth_id".into(),
                        serde_json::Value::String(credential.id.to_string()),
                    );
                    response.metadata.insert(
                        "provider".into(),
                        serde_json::Value::String(credential.provider.to_string()),
                    );
                }
                match self.response_transform.take() {
                    Some(transform) => {
                        let result = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => Err(StreamPreparationFailure::new(task_error("request cancelled"), StreamFailureOrigin::Cancellation)),
                            _ = shutdown.cancelled() => {
                                cancel.cancel();
                                Err(StreamPreparationFailure::new(task_error("runtime shutdown"), StreamFailureOrigin::Cancellation))
                            },
                            result = {
                                let stream_options = if matches!(&transform, ResponseTransform::Streaming(_)) {
                                    self.stream_interceptors.clone().map(|chain| StreamInterceptionOptions {
                                        chain: direct_plugin.as_ref().map_or(chain.clone(), |plugin| chain.except(plugin)),
                                        context: self.context.clone(),
                                        eager_header_init: direct_plugin.is_some(),
                                        passthrough_headers: self.stream_passthrough_headers,
                                    })
                                } else {
                                    None
                                };
                                transform.apply(response, self.stream_capture.take(), cancel.clone(), stream_options)
                            } => result,
                        };
                        result.map_err(|mut failure| {
                            if failure.origin != StreamFailureOrigin::ExecutorChunk {
                                if failure.error.replay != super::ReplayDisposition::StructuredRejection {
                                    failure.error.request_scoped = true;
                                }
                                failure.error.accepted = true;
                            }
                            failure
                        })
                    }
                    None => Ok(response),
                }
            }
            Err(error) => Err(StreamPreparationFailure::new(error, if cancel.is_cancelled() {
                StreamFailureOrigin::Cancellation
            } else if direct_plugin.is_some() {
                StreamFailureOrigin::PluginInvocation
            } else {
                StreamFailureOrigin::ExecutorInvocation
            })),
        };
        match response {
            Err(mut failure) => {
                let (accepted, terminal, _) = self.observation.flags();
                failure.error.accepted |= accepted;
                failure.error.stream_truncated |= accepted && !terminal;
                let outcome = self.error_policy.as_ref().map_or_else(
                    || super::coordinator::error_outcome(&failure.error),
                    |policy| policy.error(&failure.error, &self.owner.credential().provider).0,
                );
                let settlement = self.finish(outcome, false, cancel.is_cancelled()).await;
                let failure = match &settlement {
                    Ok(()) => failure,
                    Err(error) => StreamPreparationFailure::new(task_error(&error.to_string()), StreamFailureOrigin::Presentation),
                };
                let _ = reply.send(Err(failure));
                settlement
            }
            Ok(response) => {
                if let Some(report) = &mut self.home_usage {
                    report.attribution = response.metadata.get("plugin_attribution").cloned();
                }
                let mut input = response.body.into_data_stream();
                let (sender, receiver) = mpsc::channel(BODY_CAPACITY);
                let response_body = ForwardedBody {
                    receiver,
                    cancel: cancel.clone(),
                    finished: false,
                };
                let status = response.status;
                if self
                    .lifecycle
                    .as_ref()
                    .is_none_or(RequestLifecycle::captures_execution_response)
                    && let Some(capture) = &self.context.request_capture
                {
                    capture.response_metadata(status.as_u16(), &response.headers);
                }
                let response_headers = response.headers.clone();
                let _ = reply.send(Ok(ExecutionResponse {
                    status,
                    headers: response.headers,
                    body: Body::from_stream(response_body),
                    incomplete: response.incomplete,
                    metadata: response.metadata,
                }));
                let mut stream_error = false;
                let incomplete = response.incomplete;
                let mut stream_error_message = None;
                let mut stream_error_outcome = None;
                loop {
                    let chunk = tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => { cancel.cancel(); break; }
                        _ = cancel.cancelled() => break,
                        chunk = input.next() => chunk,
                    };
                    let Some(chunk) = chunk else {
                        break;
                    };
                    if self
                        .lifecycle
                        .as_ref()
                        .is_none_or(RequestLifecycle::captures_execution_response)
                        && let (Some(capture), Ok(bytes)) = (&self.context.request_capture, &chunk)
                    {
                        if let Err(error) = capture.append_response_chunk(bytes) {
                            tracing::warn!(%error, "response log capture failed");
                        }
                    }
                    if let Err(error) = &chunk {
                        if let Some(policy) = &self.error_policy {
                            let mut source: &(dyn std::error::Error + 'static) = error;
                            loop {
                                if let Some(error) = source.downcast_ref::<ExecutionError>() {
                                    stream_error_outcome = Some(policy.error(error, &self.owner.credential().provider).0);
                                    break;
                                }
                                let Some(next) = source.downcast_ref::<io::Error>()
                                    .and_then(io::Error::get_ref)
                                    .map(|error| error as &(dyn std::error::Error + 'static))
                                    .or_else(|| source.source()) else { break; };
                                source = next;
                            }
                        }
                        stream_error_message = Some(Arc::from(error.to_string()));
                    }
                    let chunk = chunk.map_err(io::Error::other);
                    stream_error |= chunk.is_err();
                    let sent = tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => { cancel.cancel(); false }
                        _ = cancel.cancelled() => false,
                        sent = sender.send(chunk) => sent.is_ok(),
                    };
                    if !sent || stream_error {
                        break;
                    }
                }
                drop(input);
                let mut outcome = AttemptOutcome {
                    success: status.is_success()
                        && !stream_error
                        && !incomplete
                        && !cancel.is_cancelled(),
                    status: Some(status.as_u16()),
                    request_scoped: cancel.is_cancelled(),
                    stream_truncated: stream_error || incomplete,
                    error_message: stream_error_message,
                    response_headers,
                    ..Default::default()
                };
                if let Some(mut classified) = stream_error_outcome {
                    classified.accepted = true;
                    classified.stream_truncated = true;
                    if classified.response_headers.is_empty() {
                        classified.response_headers = outcome.response_headers;
                    }
                    outcome = classified;
                }
                // Keep the body channel open until settlement and capacity release finish.
                let result = self.finish(outcome, true, cancel.is_cancelled()).await;
                if let Err(error) = &result {
                    let _ = sender.send(Err(io::Error::other(error.to_string()))).await;
                }
                drop(sender);
                result
            }
        }
    }

    async fn finish(
        self,
        outcome: AttemptOutcome,
        request_complete: bool,
        canceled: bool,
    ) -> crate::runtime::Result<()> {
        self.finish_recorded(outcome, request_complete, canceled, true).await
    }

    async fn finish_recorded(
        self,
        mut outcome: AttemptOutcome,
        request_complete: bool,
        canceled: bool,
        record: bool,
    ) -> crate::runtime::Result<()> {
        let runtime = self.session_runtime.clone();
        if let Some(runtime) = &self.session_runtime {
            runtime.drain().await;
        }
        let mut observed = self.observation.take();
        let phases: Vec<_> = observed
            .phases
            .drain(..)
            .map(|phase| {
                let usage = phase.observation.take();
                (phase, usage)
            })
            .collect();
        outcome.accepted |= observed.accepted || phases.iter().any(|(_, usage)| usage.accepted);
        outcome.count_tokens = self.count_tokens;
        if canceled && outcome.error_message.is_none() {
            outcome.error_code = Some(Arc::from("request_canceled"));
        }
        let terminal = if phases.is_empty() {
            observed.terminal && !observed.failed
        } else {
            phases
                .iter()
                .find(|(phase, _)| Some(phase.execution_id) == observed.primary_phase)
                .is_some_and(|(_, usage)| usage.terminal && !usage.failed)
        };
        if outcome.accepted && !terminal {
            outcome.success = false;
            outcome.stream_truncated = true;
        }
        let mut plugin_records = if self.usage_publisher.is_some() && !self.count_tokens {
            let (selection_id, home_selection) = match &self.owner {
                ExecutionOwner::Home { grant, .. } => {
                    (grant.selection_id.as_str(), Some(&grant.selection))
                }
                ExecutionOwner::Retained {
                    home: Some(grant), ..
                } => (grant.selection_id.as_str(), Some(&grant.selection)),
                _ => ("", None),
            };
            let execution_id = self
                .accounting
                .as_ref()
                .map(|accounting| accounting.execution_id)
                .or_else(|| self.home_usage.as_ref().map(|report| report.execution_id))
                .or_else(|| {
                    self.usage_metadata
                        .as_ref()
                        .map(|metadata| metadata.execution_id)
                })
                .unwrap_or_else(Uuid::new_v4);
            self.usage_metadata
                .as_ref()
                .map_or_else(Vec::new, |metadata| {
                    usage_publication::records(
                        metadata,
                        &self.context,
                        &self.owner.credential(),
                        &observed,
                        &phases,
                        &outcome,
                        execution_id,
                        selection_id,
                        home_selection,
                    )
                })
        } else {
            Vec::new()
        };
        if let ExecutionOwner::Home { grant, .. }
        | ExecutionOwner::Retained {
            home: Some(grant), ..
        } = &self.owner
        {
            for record in &mut plugin_records {
                if record.api_key.is_empty() {
                    record.api_key.clone_from(&grant.client_identity);
                }
            }
        }
        let completion = if request_complete {
            self.lifecycle.as_ref().map(|lifecycle| {
                (
                    lifecycle.clone(),
                    if canceled {
                        CompletionOutcome::Canceled
                    } else if outcome.success {
                        CompletionOutcome::Succeeded
                    } else {
                        CompletionOutcome::Failed
                    },
                    outcome.status.unwrap_or(0),
                    outcome.error_message.clone(),
                )
            })
        } else {
            None
        };
        let result = if let Some(accounting) = self.accounting {
            let attempt = accounting.attempt;
            let completed_at = chrono::Utc::now().timestamp();
            let mut records = Vec::with_capacity(
                observed.additional.len()
                    + phases.len()
                    + usize::from(
                        phases.is_empty() && observed.terminal && observed.primary_detail.is_some(),
                    ),
            );
            if phases.is_empty()
                && observed.terminal
                && let Some(detail) = observed.primary_detail
            {
                records.push(UsageRecord {
                    execution_id: accounting.execution_id,
                    parent_attempt_id: attempt.attempt_id,
                    request_id: attempt.admission.request_id,
                    key_id: attempt.admission.key_id,
                    provider: attempt.provider.clone(),
                    credential_id: attempt.credential_id.clone(),
                    model: attempt.model.clone(),
                    requested_model: attempt.requested_model.clone(),
                    service_tier: attempt.service_tier.clone(),
                    operation: attempt.operation.clone(),
                    pricing_revision: attempt.pricing_revision,
                    additional: false,
                    failed: !outcome.success,
                    completed_at,
                    detail,
                });
            }
            for usage in observed.additional {
                let pricing_revision = accounting
                    .prices
                    .find(
                        &attempt.provider,
                        &usage.model,
                        &usage.service_tier,
                        &usage.operation,
                    )
                    .map(|price| (price.id, price.revision));
                records.push(UsageRecord {
                    execution_id: usage.execution_id,
                    parent_attempt_id: attempt.attempt_id,
                    request_id: attempt.admission.request_id,
                    key_id: attempt.admission.key_id,
                    provider: attempt.provider.clone(),
                    credential_id: attempt.credential_id.clone(),
                    model: usage.model,
                    requested_model: attempt.requested_model.clone(),
                    service_tier: usage.service_tier,
                    operation: usage.operation,
                    pricing_revision,
                    additional: true,
                    failed: !outcome.success,
                    completed_at,
                    detail: usage.detail,
                });
            }
            let mut completions = Vec::with_capacity(phases.len());
            for (phase, usage) in phases {
                let failed = usage.failed || (usage.accepted && !usage.terminal);
                completions.push(PhaseCompletion {
                    execution_id: phase.execution_id,
                    primary: Some(phase.execution_id) == observed.primary_phase,
                    accepted: usage.accepted,
                    terminal: usage.terminal,
                    failed,
                    additional_execution_ids: usage
                        .additional
                        .iter()
                        .map(|child| child.execution_id)
                        .collect(),
                });
                if usage.terminal
                    && let Some(detail) = usage.primary_detail
                {
                    let pricing_revision = accounting
                        .prices
                        .find(
                            &attempt.provider,
                            &phase.model,
                            &phase.service_tier,
                            &phase.operation,
                        )
                        .map(|price| (price.id, price.revision));
                    records.push(UsageRecord {
                        execution_id: phase.execution_id,
                        parent_attempt_id: attempt.attempt_id,
                        request_id: attempt.admission.request_id,
                        key_id: attempt.admission.key_id,
                        provider: attempt.provider.clone(),
                        credential_id: attempt.credential_id.clone(),
                        model: phase.model,
                        requested_model: attempt.requested_model.clone(),
                        service_tier: phase.service_tier,
                        operation: phase.operation,
                        pricing_revision,
                        additional: Some(phase.execution_id) != observed.primary_phase,
                        failed,
                        completed_at,
                        detail,
                    });
                }
                for additional in usage.additional {
                    let pricing_revision = accounting
                        .prices
                        .find(
                            &attempt.provider,
                            &additional.model,
                            &additional.service_tier,
                            &additional.operation,
                        )
                        .map(|price| (price.id, price.revision));
                    records.push(UsageRecord {
                        execution_id: additional.execution_id,
                        parent_attempt_id: attempt.attempt_id,
                        request_id: attempt.admission.request_id,
                        key_id: attempt.admission.key_id,
                        provider: attempt.provider.clone(),
                        credential_id: attempt.credential_id.clone(),
                        model: additional.model,
                        requested_model: attempt.requested_model.clone(),
                        service_tier: additional.service_tier,
                        operation: additional.operation,
                        pricing_revision,
                        additional: true,
                        failed,
                        completed_at,
                        detail: additional.detail,
                    });
                }
            }
            let settlement = Settlement {
                attempt_id: attempt.attempt_id,
                key_id: attempt.admission.key_id,
                records,
                completed_at,
                accepted: outcome.accepted,
                failed: !outcome.success,
            };
            let settled = if completions.is_empty() {
                accounting.store.settle(settlement).await
            } else {
                accounting
                    .store
                    .settle_phases(settlement, completions)
                    .await
            };
            settled.map_err(|error| RuntimeError::Storage(error.to_string()))
        } else if let (
            ExecutionOwner::Home { credential, grant }
            | ExecutionOwner::Retained {
                credential,
                home: Some(grant),
            },
            Some(report),
        ) = (&self.owner, &self.home_usage)
        {
            grant.publish(
                report,
                &self.context,
                credential,
                &observed,
                &phases,
                &outcome,
            );
            Ok(())
        } else {
            Ok(())
        };
        if let Some(publisher) = &self.usage_publisher {
            for record in plugin_records {
                publisher.publish(record, CancellationToken::new()).await;
            }
        }
        let owner_outcome = runtime.as_ref().and_then(|runtime| runtime.take_rejection())
            .map_or_else(|| outcome.clone(), |error| self.error_policy.as_ref().map_or_else(
                || super::coordinator::error_outcome(&error),
                |policy| policy.error(&error, &self.owner.credential().provider).0,
            ));
        if record { self.owner.complete(owner_outcome); } else { drop(self.owner); }
        if let Some(runtime) = runtime { runtime.released.cancel(); }
        if let Some((lifecycle, outcome, status, error)) = completion {
            if let Err(error) = &result {
                lifecycle
                    .complete(CompletionOutcome::Failed, 503, &error.to_string())
                    .await;
            } else {
                lifecycle
                    .complete(outcome, status, error.as_deref().unwrap_or(""))
                    .await;
            }
        }
        if canceled && let Some(execution) = self.in_flight {
            execution.end();
        }
        result
    }
}

pub(crate) struct ForwardedBody {
    pub(crate) receiver: mpsc::Receiver<Result<Bytes, io::Error>>,
    pub(crate) cancel: CancellationToken,
    pub(crate) finished: bool,
}
impl Stream for ForwardedBody {
    type Item = Result<Bytes, io::Error>;
    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = self.receiver.poll_recv(context);
        if matches!(next, Poll::Ready(None)) {
            self.finished = true;
        }
        next
    }
}
impl Drop for ForwardedBody {
    fn drop(&mut self) {
        if !self.finished {
            self.cancel.cancel();
        }
    }
}

fn task_error(message: &str) -> ExecutionError {
    ExecutionError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: message.into(),
        body: Bytes::copy_from_slice(message.as_bytes()),
        headers: HeaderMap::new(),
        retry_after: None,
        request_scoped: true,
        credential_scoped: false,
        stream_truncated: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
    }
}
