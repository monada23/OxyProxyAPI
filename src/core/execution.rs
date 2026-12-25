use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

use axum::body::Body;
use bytes::{Bytes, BytesMut};
use futures_util::{Stream, StreamExt, stream};
use http::{HeaderMap, StatusCode};

use super::{
    AttemptOutcome, CredentialLease, ExecutionError, ExecutionObservation, ExecutionResponse,
    PreparedExecution, RequestContext,
    inflight::InFlightExecution,
    stream_preparation::{
        AttemptStreamPreparation, StreamFailureOrigin, StreamInterceptionOptions,
        StreamPreparationFailure, StreamPreparationFuture,
    },
    usage_publication::{self, UsageMetadata, UsagePublisher},
};
use crate::{
    core::lifecycle::RequestLifecycle,
    core::{
        home_execution::HomeGrant,
        plugin_execution::{Executor, PreparedCall},
    },
    plugin::{CompletionOutcome, RequestInterceptors},
    providers::ProviderExecutor,
    runtime::RuntimeTasks,
    scheduler::Scheduler,
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const MAX_MODEL_EVENT: usize = 1 << 20;

pub(crate) fn rewrite_response_model(
    mut response: ExecutionResponse,
    model: Arc<str>,
    streaming: bool,
) -> ExecutionResponse {
    response.headers.remove(http::header::CONTENT_LENGTH);
    response.body = Body::from_stream(stream::unfold(
        (
            response.body.into_data_stream(),
            BytesMut::new(),
            false,
            model,
            streaming,
        ),
        |(mut body, mut pending, mut eof, model, streaming)| async move {
            loop {
                if streaming {
                    normalize_model_events(&mut pending);
                    if let Some((end, delimiter)) = event_boundary(&pending) {
                        let event = pending.split_to(end + delimiter).freeze();
                        let rewritten = rewrite_sse_event(&event, &model);
                        return Some((
                            Ok::<_, axum::Error>(rewritten),
                            (body, pending, eof, model, streaming),
                        ));
                    }
                    if pending.trim_ascii_start().first() == Some(&b'{')
                        && serde_json::from_slice::<&serde_json::value::RawValue>(&pending).is_ok()
                    {
                        let json = pending.split().freeze();
                        let rewritten = rewrite_json_model(&json, &model);
                        return Some((Ok(rewritten), (body, pending, eof, model, streaming)));
                    }
                    if last_model_payload(&pending).is_some_and(|data| {
                        serde_json::from_slice::<&serde_json::value::RawValue>(data).is_ok()
                    }) || (!pending.is_empty() && pending.trim_ascii().is_empty())
                    {
                        let event = pending.split().freeze();
                        let rewritten = rewrite_sse_event(&event, &model);
                        return Some((Ok(rewritten), (body, pending, eof, model, streaming)));
                    }
                    if pending.len() > MAX_MODEL_EVENT {
                        let oversized = pending.split().freeze();
                        return Some((Ok(oversized), (body, pending, eof, model, streaming)));
                    }
                }
                if eof {
                    if pending.is_empty() {
                        return None;
                    }
                    let tail = pending.split().freeze();
                    let rewritten = if streaming {
                        rewrite_sse_event(&tail, &model)
                    } else {
                        rewrite_json_model(&tail, &model)
                    };
                    return Some((Ok(rewritten), (body, pending, eof, model, streaming)));
                }
                match body.next().await {
                    Some(Ok(bytes)) => {
                        let last_line = pending
                            .rsplit(|byte| *byte == b'\n')
                            .next()
                            .unwrap_or_default();
                        let metadata = |line: &[u8]| {
                            [b"event:".as_slice(), b"id:", b"retry:", b":"]
                                .iter()
                                .any(|prefix| line.starts_with(prefix))
                        };
                        if streaming
                            && !pending.is_empty()
                            && !bytes.is_empty()
                            && !matches!(pending.last(), Some(b'\n'))
                            && !matches!(bytes.first(), Some(b'\n' | b'\r'))
                            && metadata(last_line)
                            && (bytes.starts_with(b"data:") || metadata(&bytes))
                        {
                            pending.extend_from_slice(b"\n");
                        }
                        pending.extend_from_slice(&bytes);
                    }
                    Some(Err(error)) => {
                        eof = true;
                        return Some((Err(error), (body, pending, eof, model, streaming)));
                    }
                    None => eof = true,
                }
                if !streaming && eof {
                    let bytes = pending.split().freeze();
                    return Some((
                        Ok(rewrite_json_model(&bytes, &model)),
                        (body, pending, eof, model, streaming),
                    ));
                }
            }
        },
    ));
    response
}

fn last_model_payload(bytes: &[u8]) -> Option<&[u8]> {
    bytes
        .rsplit(|byte| *byte == b'\n')
        .find_map(|line| line.strip_prefix(b"data:").map(|data| data.trim_ascii()))
}

fn normalize_model_events(pending: &mut BytesMut) {
    for (needle, separator) in [
        (b"}event:".as_slice(), b"\n\n".as_slice()),
        (b"}data:", b"\n"),
        (b"}\r\nevent:", b"\r\n"),
        (b"}\r\ndata:", b"\n"),
    ] {
        let mut start = 0;
        while let Some(offset) = pending[start..]
            .windows(needle.len())
            .position(|window| window == needle)
        {
            let end = start + offset + 1;
            if last_model_payload(&pending[..end]).is_some_and(|data| {
                serde_json::from_slice::<&serde_json::value::RawValue>(data).is_ok()
            }) {
                let tail = pending.split_off(end);
                pending.extend_from_slice(separator);
                pending.extend_from_slice(&tail);
                start = end + separator.len();
            } else {
                start = end;
            }
        }
    }
}

fn rewrite_sse_event(event: &[u8], model: &str) -> Bytes {
    let mut rewritten = Vec::with_capacity(event.len());
    for line in event.split_inclusive(|byte| *byte == b'\n') {
        let content = line.strip_suffix(b"\n").unwrap_or(line);
        let content = content.strip_suffix(b"\r").unwrap_or(content);
        let Some(data) = content.strip_prefix(b"data:") else {
            rewritten.extend_from_slice(line);
            continue;
        };
        let spacing = data.strip_prefix(b" ").map_or(&data[..0], |_| &data[..1]);
        let payload = &data[spacing.len()..];
        rewritten.extend_from_slice(&content[..content.len() - data.len()]);
        rewritten.extend_from_slice(spacing);
        rewritten.extend_from_slice(&rewrite_json_model(payload, model));
        rewritten.extend_from_slice(if line.ends_with(b"\r\n") {
            b"\r\n"
        } else if line.ends_with(b"\n") {
            b"\n"
        } else {
            b""
        });
    }
    Bytes::from(rewritten)
}

fn rewrite_json_model(body: &[u8], model: &str) -> Bytes {
    let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(body) else {
        return Bytes::copy_from_slice(body);
    };
    let mut changed = false;
    for path in [
        "/model",
        "/modelVersion",
        "/response/model",
        "/response/modelVersion",
        "/message/model",
        "/interaction/model",
    ] {
        if let Some(field) = value.pointer_mut(path) {
            *field = serde_json::Value::String(model.to_owned());
            changed = true;
        }
    }
    if changed {
        Bytes::from(serde_json::to_vec(&value).unwrap_or_else(|_| body.to_vec()))
    } else {
        Bytes::copy_from_slice(body)
    }
}

fn event_boundary(bytes: &[u8]) -> Option<(usize, usize)> {
    let lf = bytes
        .windows(2)
        .position(|window| window == b"\n\n")
        .map(|index| (index, 2));
    let crlf = bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|index| (index, 4));
    match (lf, crlf) {
        (Some(lf), Some(crlf)) => Some(if lf.0 <= crlf.0 { lf } else { crlf }),
        (Some(boundary), None) | (None, Some(boundary)) => Some(boundary),
        (None, None) => None,
    }
}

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
            Self::Function(f) => f(response).await.map_err(|error| {
                StreamPreparationFailure::new(error, StreamFailureOrigin::Presentation)
            }),
            Self::Captured(f) => f(response).await.map_err(|error| {
                StreamPreparationFailure::new(error, StreamFailureOrigin::Presentation)
            }),
            Self::Streaming(f) => {
                f(AttemptStreamPreparation::new(
                    response,
                    capture,
                    cancel,
                    stream_options,
                ))
                .await
            }
        }
    }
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
        reused: bool,
        completion: Option<Arc<std::sync::Mutex<Option<ExecutionOwner>>>>,
    },
}

impl ExecutionOwner {
    pub(crate) fn credential(&self) -> Arc<super::CredentialSnapshot> {
        match self {
            Self::Local { lease, .. } => lease.credential.clone(),
            Self::Home { credential, .. } | Self::Retained { credential, .. } => credential.clone(),
        }
    }
    pub(crate) fn record_home_session_result(&self, outcome: &AttemptOutcome) {
        let (credential, grant) = match self {
            Self::Home { credential, grant } => (credential, grant),
            Self::Retained {
                credential,
                home: Some(grant),
                ..
            } => (credential, grant),
            _ => return,
        };
        grant.record_session_result(
            credential.id.as_ref(),
            credential.provider.as_ref(),
            outcome,
        );
    }

    pub(crate) fn complete(self, outcome: AttemptOutcome) {
        match self {
            Self::Local { scheduler, lease } => {
                scheduler.complete_at(lease, outcome, tokio::time::Instant::now().into_std())
            }
            Self::Home { grant, .. } => grant.complete(),
            Self::Retained {
                completion: Some(completion),
                ..
            } => {
                if let Some(owner) = completion
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .take()
                {
                    owner.complete(outcome);
                }
            }
            Self::Retained {
                completion: None, ..
            } => {}
        }
    }
}

enum Operation {
    Execute(Executor, PreparedCall),
    Response(ExecutionResponse),
}

// CPA reads the first occurrence of each top-level field from the original client JSON.
#[derive(Clone)]
pub(crate) struct RequestUsage {
    pub tier: Arc<str>,
    pub generate: bool,
}

impl RequestUsage {
    pub fn parse(payload: &[u8]) -> Self {
        use serde::de::{IgnoredAny, MapAccess, Visitor};
        use serde_json::value::RawValue;
        #[derive(serde::Deserialize)]
        #[serde(field_identifier, rename_all = "snake_case")]
        enum Field {
            ServiceTier,
            Generate,
            #[serde(other)]
            Other,
        }
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = RequestUsage;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("client request object")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut tier = None;
                let mut generate = None;
                while let Some(key) = map.next_key::<Field>()? {
                    match key {
                        Field::ServiceTier if tier.is_none() => {
                            let raw = map.next_value::<&RawValue>()?.get();
                            let value = match raw.as_bytes()[0] {
                                b'"' => serde_json::from_str::<String>(raw).unwrap_or_default(),
                                b'n' => String::new(),
                                b'-' | b'0'..=b'9' => raw
                                    .parse::<f64>()
                                    .map_or_else(|_| raw.to_owned(), |n| n.to_string()),
                                _ => raw.to_owned(),
                            };
                            tier = Some(value);
                        }
                        Field::Generate if generate.is_none() => {
                            generate = Some(map.next_value::<&RawValue>()?.get() != "false");
                        }
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(RequestUsage {
                    tier: tier
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or("auto")
                        .into(),
                    generate: generate.unwrap_or(true),
                })
            }
        }
        serde::Deserializer::deserialize_map(
            &mut serde_json::Deserializer::from_slice(payload),
            Fields,
        )
        .unwrap_or_else(|_| Self {
            tier: "auto".into(),
            generate: true,
        })
    }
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
        model: prepared
            .metadata
            .get("usage_model")
            .and_then(serde_json::Value::as_str)
            .map(Arc::from)
            .unwrap_or_else(|| prepared.upstream_model.clone()),
        service_tier: prepared.service_tier.clone(),
        request: RequestUsage::parse(&prepared.original_payload),
        operation: prepared.operation.clone(),
        stream: prepared.stream,
        direct_plugin_id: None,
        internal_source: prepared.metadata.contains_key("skip_interceptor_plugin_id"),
        executor_type: prepared
            .metadata
            .get("executor_type")
            .and_then(serde_json::Value::as_str)
            .map(Arc::from)
            .unwrap_or_else(|| match prepared.state.as_ref() {
                Some(crate::providers::PreparedState::Codex(state))
                    if state.websocket_request.is_some() =>
                {
                    Arc::from("CodexWebsocketsExecutor")
                }
                Some(crate::providers::PreparedState::Xai(state))
                    if state.websocket_request.is_some() =>
                {
                    Arc::from("XAIWebsocketsExecutor")
                }
                _ => credential.provider.clone(),
            }),
        base_url: prepared
            .metadata
            .get("base_url")
            .and_then(serde_json::Value::as_str)
            .or_else(|| credential.attributes.get("base_url").map(String::as_str))
            .map(Arc::from)
            .unwrap_or_else(|| Arc::from(prepared.request.url.as_str())),
        reasoning_effort: Arc::from(value("reasoning_effort")),
        home_result_model: Arc::from(value("home_result_model")),
        requested_at: chrono::Utc::now(),
        started: Instant::now(),
    }
}

fn executor_type(executor: &Executor, credential: &super::CredentialSnapshot) -> Arc<str> {
    match executor {
        Executor::Native(provider) => Arc::from(match provider.as_ref() {
            crate::providers::ProviderExecutor::Antigravity(_) => "AntigravityExecutor",
            crate::providers::ProviderExecutor::Claude(_) => "ClaudeExecutor",
            crate::providers::ProviderExecutor::Codex(_) => "CodexExecutor",
            crate::providers::ProviderExecutor::Copilot(_) => "CopilotExecutor",
            crate::providers::ProviderExecutor::Devin(_) => "DevinExecutor",
            crate::providers::ProviderExecutor::Gemini(_) => match credential.provider.as_ref() {
                "aistudio" => "AIStudioExecutor",
                "vertex" => "GeminiVertexExecutor",
                _ => "GeminiExecutor",
            },
            crate::providers::ProviderExecutor::Kimi(_) => "KimiExecutor",
            crate::providers::ProviderExecutor::Meta(_) => "MetaExecutor",
            crate::providers::ProviderExecutor::OpenAi(_) => "OpenAICompatExecutor",
            crate::providers::ProviderExecutor::Xai(_) => "XAIExecutor",
        }),
        Executor::Plugin { adapter, .. } => Arc::from(format!("plugin:{}", adapter.native.id())),
    }
}

#[derive(Clone)]
pub(crate) struct HttpDispatchFence {
    pub committed: Arc<std::sync::atomic::AtomicBool>,
    pub deadline: Option<tokio::time::Instant>,
    pub replay: bool,
}
pub(crate) struct UnauthorizedRecovery {
    pub coordinator: super::coordinator::Coordinator,
    pub executor: Executor,
    pub request: super::ExecutionRequest,
    pub home: Option<Arc<super::home_execution::HomeExecution>>,
}

pub struct ExecutionTask {
    owner: ExecutionOwner,
    context: Arc<RequestContext>,
    observation: ExecutionObservation,
    count_tokens: bool,
    lifecycle: Option<RequestLifecycle>,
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
    response_model: Option<Arc<str>>,
    response_stream: bool,
    http_dispatch_fence: Option<HttpDispatchFence>,
    unauthorized_recovery: Option<UnauthorizedRecovery>,
}

impl ExecutionTask {
    pub async fn start(
        scheduler: Arc<Scheduler>,
        lease: CredentialLease,
        context: Arc<RequestContext>,
        prepared: &mut PreparedExecution,
    ) -> Result<Self, ExecutionError> {
        Self::start_owned(
            ExecutionOwner::Local { scheduler, lease },
            context,
            prepared,
        )
        .await
    }

    pub(crate) async fn start_owned(
        owner: ExecutionOwner,
        context: Arc<RequestContext>,
        prepared: &mut PreparedExecution,
    ) -> Result<Self, ExecutionError> {
        let metadata = usage_metadata(prepared, &owner.credential());
        let mut task = Self::unmetered(
            owner,
            context,
            prepared.observation.get_or_insert_default().clone(),
            prepared.operation.as_ref() == "count_tokens",
        );
        task.usage_metadata = Some(metadata);
        Ok(task)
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

    pub(crate) fn with_stream_capture(
        mut self,
        capture: Option<crate::plugin::AfterAuthCapture>,
    ) -> Self {
        self.stream_capture = capture;
        self
    }

    pub(crate) fn with_stream_interceptors(
        mut self,
        interceptors: RequestInterceptors,
        passthrough_headers: bool,
    ) -> Self {
        self.observation.bind_websocket_observer(
            interceptors.clone(),
            self.context.clone(),
            self.owner.credential(),
        );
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

    pub(crate) fn with_unauthorized_recovery(
        mut self,
        recovery: Option<UnauthorizedRecovery>,
    ) -> Self {
        self.unauthorized_recovery = recovery;
        self
    }

    async fn recover_unauthorized(
        &mut self,
        error: &ExecutionError,
        cancel: &CancellationToken,
    ) -> Result<Option<Operation>, ExecutionError> {
        if error.status != StatusCode::UNAUTHORIZED
            || error.request_scoped
            || error.stream_truncated
            || (error.accepted && error.replay != super::ReplayDisposition::StructuredRejection)
            || cancel.is_cancelled()
            || self.http_dispatch_fence.as_ref().is_some_and(|fence| {
                fence.committed.load(std::sync::atomic::Ordering::SeqCst)
                    || fence
                        .deadline
                        .is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
            })
            || self.error_policy.as_ref().is_none_or(|policy| {
                !policy.refresh_unauthorized
                    || policy
                        .error(error, &self.owner.credential().provider)
                        .1
                        .is_some()
            })
        {
            return Ok(None);
        }
        let Some(recovery) = self.unauthorized_recovery.take() else {
            return Ok(None);
        };
        let mut context = (*self.context).clone();
        let refreshed = recovery
            .coordinator
            .control_auth(
                &recovery.executor,
                self.owner.credential(),
                &mut context,
                &self.context.scope,
                recovery.home.as_ref(),
                cancel.clone(),
                true,
            )
            .await;
        let credential = match refreshed {
            Ok(Some(credential)) => credential,
            Ok(None) => return Ok(None),
            Err(_) if !cancel.is_cancelled() => return Ok(None),
            Err(error) => return Err(error),
        };
        let context = Arc::new(context);
        let mut call = recovery
            .executor
            .prepare(
                recovery.request,
                credential.clone(),
                context.clone(),
                cancel.clone(),
            )
            .await?;
        // Publish the rejected attempt without releasing its lease or Home selection.
        let mut rejected = Self::unmetered(
            ExecutionOwner::Retained {
                credential: self.owner.credential(),
                home: match &self.owner {
                    ExecutionOwner::Home { grant, .. } => Some(grant.clone()),
                    ExecutionOwner::Retained { home, .. } => home.clone(),
                    _ => None,
                },
                completion: None,
                reused: false,
            },
            self.context.clone(),
            std::mem::replace(
                &mut self.observation,
                call.prepared.observation.get_or_insert_default().clone(),
            ),
            self.count_tokens,
        );
        rejected.usage_metadata = self.usage_metadata.take();
        rejected.usage_publisher = self.usage_publisher.clone();
        let outcome = preserve_error_classification(
            self.error_policy
                .as_ref()
                .unwrap()
                .error(error, &self.owner.credential().provider)
                .0,
            error,
        );
        rejected
            .finish(outcome, false, false)
            .await
            .map_err(|error| task_error(&error.to_string()))?;
        match &mut self.owner {
            ExecutionOwner::Local { lease, .. } => {
                lease.epoch = credential.registration_epoch;
                lease.version = credential.credential_version;
                lease.credential = credential.clone();
            }
            ExecutionOwner::Home {
                credential: current,
                ..
            }
            | ExecutionOwner::Retained {
                credential: current,
                ..
            } => *current = credential.clone(),
        }
        self.context = context;
        self.usage_metadata = Some(usage_metadata(&call.prepared, &credential));
        if let Some(metadata) = &mut self.usage_metadata {
            if !matches!(
                metadata.executor_type.as_ref(),
                "CodexWebsocketsExecutor" | "XAIWebsocketsExecutor"
            ) {
                metadata.executor_type = executor_type(&recovery.executor, &credential);
            }
        }
        Ok(Some(Operation::Execute(recovery.executor, call)))
    }

    pub(crate) fn with_http_dispatch_fence(mut self, fence: Option<HttpDispatchFence>) -> Self {
        self.http_dispatch_fence = fence;
        self
    }

    pub(crate) async fn finish_websocket_rejection(
        mut self,
        error: &ExecutionError,
    ) -> crate::runtime::Result<Option<RequestLifecycle>> {
        let lifecycle = self.lifecycle.take();
        let in_flight = self.in_flight.clone();
        let outcome = preserve_error_classification(
            self.error_policy.as_ref().map_or_else(
                || super::coordinator::error_outcome(error),
                |policy| policy.error(error, &self.owner.credential().provider).0,
            ),
            error,
        );
        self.finish(outcome, false, false).await?;
        if let Some(execution) = in_flight {
            execution.end();
        }
        Ok(lifecycle)
    }

    pub(crate) async fn finish_turn(self, failed: bool) -> crate::runtime::Result<()> {
        let in_flight = self.in_flight.clone();
        let request_complete = self.lifecycle.is_some();
        let outcome = self.observation.recorded_failure().map_or_else(
            || AttemptOutcome {
                success: !failed,
                status: Some(if failed { 502 } else { 200 }),
                request_scoped: true,
                ..Default::default()
            },
            |error| {
                preserve_error_classification(
                    self.error_policy.as_ref().map_or_else(
                        || super::coordinator::error_outcome(&error),
                        |policy| policy.error(&error, &self.owner.credential().provider).0,
                    ),
                    &error,
                )
            },
        );
        let result = self.finish(outcome, request_complete, false).await;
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

    pub fn with_usage_publisher(mut self, publisher: Option<Arc<dyn UsagePublisher>>) -> Self {
        self.usage_publisher = publisher;
        self
    }

    pub(crate) fn with_response_model(mut self, model: Option<Arc<str>>) -> Self {
        self.response_model = model;
        self
    }
    pub(crate) fn with_prepared_usage(mut self, prepared: &PreparedExecution) -> Self {
        self.response_stream = prepared.stream;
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
            usage_metadata: None,
            usage_publisher: None,
            count_tokens,
            lifecycle: None,
            response_transform: None,
            keepalive_seconds: None,
            stream_capture: None,
            stream_interceptors: None,
            stream_passthrough_headers: false,
            session_runtime: None,
            in_flight: None,
            error_policy: None,
            http_dispatch_fence: None,
            response_model: None,
            response_stream: false,
            unauthorized_recovery: None,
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
                plugin_formats: None,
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
        if let Executor::Plugin {
            authless: true,
            adapter,
            ..
        } = &executor
            && let Some(metadata) = &mut self.usage_metadata
        {
            metadata.direct_plugin_id = Some(Arc::from(adapter.native.id()));
        }
        if let Some(metadata) = &mut self.usage_metadata
            && !matches!(
                metadata.executor_type.as_ref(),
                "CodexWebsocketsExecutor" | "XAIWebsocketsExecutor"
            )
        {
            metadata.executor_type = executor_type(&executor, &self.owner.credential());
        }
        if let Some(runtime) = &self.session_runtime
            && runtime.owns_home_socket()
            && let ExecutionOwner::Home { credential, grant } = &self.owner
        {
            self.owner = ExecutionOwner::Retained {
                credential: credential.clone(),
                home: Some(grant.clone()),
                reused: true,
                completion: None,
            };
        }
        if let Some(runtime) = &self.session_runtime
            && runtime.duplex
        {
            let credential = self.owner.credential();
            let home = match &self.owner {
                ExecutionOwner::Home { grant, .. } => Some(grant.clone()),
                ExecutionOwner::Retained { home, .. } => home.clone(),
                _ => None,
            };
            let completion = if home.is_some() {
                None
            } else {
                Some(Arc::new(std::sync::Mutex::new(Some(std::mem::replace(
                    &mut self.owner,
                    ExecutionOwner::Retained {
                        credential: credential.clone(),
                        home: None,
                        reused: false,
                        completion: None,
                    },
                )))))
            };
            runtime.attach_initial(Self {
                owner: ExecutionOwner::Retained {
                    credential,
                    home,
                    reused: false,
                    completion,
                },
                context: self.context.clone(),
                observation: self.observation.clone(),
                count_tokens: self.count_tokens,
                lifecycle: None,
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
                response_model: None,
                response_stream: false,
                unauthorized_recovery: None,
            });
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
            if let ExecutionOwner::Home { grant, .. } = &self.owner {
                grant.selected_session.apply_context(&mut context);
            }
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
        let result =
            receive
                .await
                .unwrap_or_else(|_| super::request_scoped::ControlAttempt::Finished {
                    result: Err(task_error("control task stopped")),
                    action: None,
                });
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
            Err(StreamPreparationFailure::new(
                task_error("execution task stopped before returning response headers"),
                StreamFailureOrigin::Presentation,
            ))
        });
        let _ = guard.disarm();
        result
    }

    async fn run(
        mut self,
        mut operation: Operation,
        cancel: CancellationToken,
        shutdown: CancellationToken,
        reply: oneshot::Sender<Result<ExecutionResponse, StreamPreparationFailure>>,
    ) -> crate::runtime::Result<()> {
        loop {
            let credential = self.owner.credential();
            let context = self.context.clone();
            let call_cancel = cancel.clone();
            let direct_plugin = match &operation {
                Operation::Execute(Executor::Plugin { adapter, .. }, _) => {
                    Some(adapter.native.id().to_owned())
                }
                _ => None,
            };
            let fence = self.http_dispatch_fence.clone();
            let home_owned = matches!(
                &self.owner,
                ExecutionOwner::Home { .. } | ExecutionOwner::Retained { home: Some(_), .. }
            );
            let response = {
                let execution = async move {
                    if fence.as_ref().is_some_and(|fence| {
                        (fence.replay && fence.committed.load(std::sync::atomic::Ordering::SeqCst))
                            || fence
                                .deadline
                                .is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
                    }) {
                        return Err(super::coordinator::failure(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "continuity_terminated",
                            "HTTP dispatch boundary closed",
                        ));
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
                    // An executor may already have captured a raw response before translation.
                    self.observation
                        .observe_response_headers_if_missing(&response.headers);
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
                    let result = tokio::select! {
                        biased;
                        _ = cancel.cancelled() => Err(StreamPreparationFailure::new(task_error("request cancelled"), StreamFailureOrigin::Cancellation)),
                        _ = shutdown.cancelled() => {
                            cancel.cancel();
                            Err(StreamPreparationFailure::new(task_error("runtime shutdown"), StreamFailureOrigin::Cancellation))
                        },
                        result = async {
                            let chain = self.stream_interceptors.as_ref().map(|chain| {
                                match direct_plugin.as_deref() {
                                    Some(plugin) if !self.response_stream => chain.except(plugin),
                                    _ => chain.clone(),
                                }
                            });
                            if !self.response_stream && response.status.is_success()
                                && let (Some(chain), Some(capture)) = (&chain, &self.stream_capture)
                                && chain.has_response_interceptor()
                            {
                                if let Some(model) = self.response_model.take() {
                                    response = rewrite_response_model(response, model, false);
                                }
                                response = chain.after_response(
                                    response, capture, self.context.clone(), cancel.clone(), self.stream_passthrough_headers,
                                ).await.map_err(|error| StreamPreparationFailure::new(task_error(&error.to_string()), StreamFailureOrigin::ExecutorChunk))?;
                            }
                            let Some(transform) = self.response_transform.clone() else {
                                return Ok(response);
                            };
                            let stream_options = if matches!(&transform, ResponseTransform::Streaming(_)) {
                                if self.response_stream
                                    && self.stream_capture.is_some()
                                    && chain.as_ref().is_some_and(RequestInterceptors::has_stream_interceptor)
                                    && let Some(model) = self.response_model.take()
                                {
                                    response = rewrite_response_model(response, model, true);
                                }
                                chain.map(|chain| StreamInterceptionOptions {
                                    chain,
                                    context: self.context.clone(),
                                    eager_header_init: direct_plugin.is_some(),
                                    passthrough_headers: self.stream_passthrough_headers,
                                })
                            } else {
                                None
                            };
                            transform.apply(response, self.stream_capture.clone(), cancel.clone(), stream_options).await
                        } => result,
                    };
                    result.map_err(|mut failure| {
                        if failure.origin != StreamFailureOrigin::ExecutorChunk {
                            if failure.error.replay != super::ReplayDisposition::StructuredRejection
                            {
                                failure.error.request_scoped = true;
                            }
                            failure.error.accepted = true;
                        }
                        failure
                    })
                }
                Err(error) => Err(StreamPreparationFailure::new(
                    error,
                    if cancel.is_cancelled() {
                        StreamFailureOrigin::Cancellation
                    } else if direct_plugin.is_some() {
                        StreamFailureOrigin::PluginInvocation
                    } else {
                        StreamFailureOrigin::ExecutorInvocation
                    },
                )),
            };
            return match response {
                Err(mut failure) => {
                    let (accepted, terminal, _) = self.observation.flags();
                    failure.error.accepted |= accepted;
                    failure.error.stream_truncated |= accepted && !terminal;
                    match self.recover_unauthorized(&failure.error, &cancel).await {
                        Ok(Some(retry)) => {
                            operation = retry;
                            continue;
                        }
                        Ok(None) => {}
                        Err(error) => failure.error = error,
                    }
                    let mut outcome = preserve_error_classification(
                        self.error_policy.as_ref().map_or_else(
                            || super::coordinator::error_outcome(&failure.error),
                            |policy| {
                                policy
                                    .error(&failure.error, &self.owner.credential().provider)
                                    .0
                            },
                        ),
                        &failure.error,
                    );
                    if self.count_tokens {
                        preserve_count_tokens_availability(&mut outcome, &failure.error);
                    }
                    let settlement = self.finish(outcome, false, cancel.is_cancelled()).await;
                    let failure = match &settlement {
                        Ok(()) => failure,
                        Err(error) => StreamPreparationFailure::new(
                            task_error(&error.to_string()),
                            StreamFailureOrigin::Presentation,
                        ),
                    };
                    let _ = reply.send(Err(failure));
                    settlement
                }
                Ok(response) => {
                    let response = if let Some(model) = self.response_model.take() {
                        rewrite_response_model(response, model, self.response_stream)
                    } else {
                        response
                    };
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
                        if stream_error && home_owned {
                            continue;
                        }
                        if self
                            .lifecycle
                            .as_ref()
                            .is_none_or(RequestLifecycle::captures_execution_response)
                            && let (Some(capture), Ok(bytes)) =
                                (&self.context.request_capture, &chunk)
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
                                        stream_error_outcome = Some(preserve_error_classification(
                                            policy
                                                .error(error, &self.owner.credential().provider)
                                                .0,
                                            error,
                                        ));
                                        break;
                                    }
                                    let Some(next) = source
                                        .downcast_ref::<io::Error>()
                                        .and_then(io::Error::get_ref)
                                        .map(|error| error as &(dyn std::error::Error + 'static))
                                        .or_else(|| source.source())
                                    else {
                                        break;
                                    };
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
                        if !sent || (stream_error && !home_owned) {
                            break;
                        }
                    }
                    drop(input);
                    let canceled = cancel.is_cancelled() && !self.observation.flags().1;
                    let mut outcome = AttemptOutcome {
                        success: status.is_success() && !stream_error && !incomplete && !canceled,
                        status: Some(if stream_error { 0 } else { status.as_u16() }),
                        request_scoped: canceled,
                        stream_truncated: stream_error || incomplete,
                        error_message: stream_error_message,
                        ..Default::default()
                    };
                    if let Some(mut classified) = stream_error_outcome {
                        classified.accepted = true;
                        outcome = classified;
                    }
                    // Keep the body channel open until usage publication and capacity release finish.
                    let result = self.finish(outcome, true, canceled).await;
                    if let Err(error) = &result {
                        let _ = sender.send(Err(io::Error::other(error.to_string()))).await;
                    }
                    drop(sender);
                    result
                }
            };
        }
    }

    async fn finish(
        self,
        outcome: AttemptOutcome,
        request_complete: bool,
        canceled: bool,
    ) -> crate::runtime::Result<()> {
        self.finish_recorded(outcome, request_complete, canceled, true)
            .await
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
        let recorded_failure = self.observation.recorded_failure();
        let mut observed = self.observation.take();
        let phases: Vec<_> = observed
            .phases
            .drain(..)
            .map(|phase| {
                let usage = phase.observation.take();
                (phase, usage)
            })
            .collect();
        if let Some(error) = recorded_failure
            && (!canceled || error.retry_after.is_some())
        {
            outcome = preserve_error_classification(
                self.error_policy.as_ref().map_or_else(
                    || super::coordinator::error_outcome(&error),
                    |policy| policy.error(&error, &self.owner.credential().provider).0,
                ),
                &error,
            );
            if self.count_tokens {
                preserve_count_tokens_availability(&mut outcome, &error);
            }
        }
        if observed.response_headers_observed {
            outcome.response_headers = std::mem::take(&mut observed.response_headers);
        }
        outcome.accepted |= observed.accepted || phases.iter().any(|(_, usage)| usage.accepted);
        outcome.count_tokens = self.count_tokens;
        outcome.request_scoped |= canceled && outcome.retry_after.is_none();
        if canceled && outcome.retry_after.is_none() {
            outcome.error_code = Some(Arc::from("request_canceled"));
        }
        let terminal = if phases.is_empty() {
            observed.terminal
        } else {
            phases
                .iter()
                .find(|(phase, _)| Some(phase.execution_id) == observed.primary_phase)
                .is_some_and(|(_, usage)| usage.terminal)
        };
        if outcome.success && outcome.accepted && !terminal {
            outcome.success = false;
            outcome.stream_truncated = true;
        }
        let (selection_id, home_selection, home_grant) = match &self.owner {
            ExecutionOwner::Home { grant, .. } => (
                grant.selection_id.as_str(),
                Some(std::borrow::Cow::Borrowed(&grant.selection)),
                Some(grant),
            ),
            ExecutionOwner::Retained {
                home: Some(grant),
                reused,
                ..
            } => {
                let selection = if *reused {
                    let mut selection = grant.selection.clone();
                    if let Some(selection) = selection.as_object_mut() {
                        selection.insert("reused".into(), true.into());
                    }
                    std::borrow::Cow::Owned(selection)
                } else {
                    std::borrow::Cow::Borrowed(&grant.selection)
                };
                (grant.selection_id.as_str(), Some(selection), Some(grant))
            }
            _ => ("", None, None),
        };
        let plugin_records =
            if record
                && (self.usage_publisher.is_some() || home_grant.is_some())
                && !self.count_tokens
                && !self.usage_metadata.as_ref().is_some_and(|metadata| {
                    metadata.direct_plugin_id.is_some()
                        && (metadata.internal_source
                            || self.context.plugin_nested_execution.as_ref().is_some_and(
                                |marker| marker.load(std::sync::atomic::Ordering::Relaxed),
                            ))
                })
            {
                let execution_id = self
                    .usage_metadata
                    .as_ref()
                    .map(|metadata| metadata.execution_id)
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
                            home_selection.as_deref(),
                            home_grant.map(|grant| grant.client_identity.as_str()),
                            self.error_policy.as_ref(),
                        )
                    })
            } else {
                Vec::new()
            };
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
        if let Some(grant) = home_grant {
            grant.publish(
                &plugin_records,
                self.usage_publisher
                    .as_ref()
                    .is_none_or(|publisher| publisher.statistics_enabled()),
            );
        }
        if let Some(publisher) = &self.usage_publisher {
            for record in plugin_records {
                publisher.publish(record, CancellationToken::new()).await;
            }
        }
        let owner_outcome = runtime
            .as_ref()
            .and_then(|runtime| runtime.take_rejection())
            .map_or(outcome, |error| {
                preserve_error_classification(
                    self.error_policy.as_ref().map_or_else(
                        || super::coordinator::error_outcome(&error),
                        |policy| policy.error(&error, &self.owner.credential().provider).0,
                    ),
                    &error,
                )
            });
        if record {
            self.owner.record_home_session_result(&owner_outcome);
        }
        if record
            && !runtime
                .as_ref()
                .is_some_and(|runtime| runtime.owns_home_socket())
        {
            self.owner.complete(owner_outcome);
        } else {
            drop(self.owner);
        }
        if let Some(runtime) = runtime {
            runtime.released.cancel();
        }
        if let Some((lifecycle, outcome, status, error)) = completion {
            lifecycle
                .complete(outcome, status, error.as_deref().unwrap_or(""))
                .await;
        }
        if canceled && let Some(execution) = self.in_flight {
            execution.end();
        }
        Ok(())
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

fn preserve_error_classification(
    mut outcome: AttemptOutcome,
    error: &ExecutionError,
) -> AttemptOutcome {
    outcome.request_scoped |= error.request_scoped;
    outcome.stream_truncated |= error.stream_truncated;
    outcome.credential_scoped |= error.credential_scoped;
    if outcome.error_code.is_none() {
        outcome.error_code = error
            .stream_truncated
            .then(|| Arc::from("stream_truncated"))
            .or_else(|| error.request_scoped.then(|| Arc::from("request_scoped")));
    }
    outcome
}

fn preserve_count_tokens_availability(outcome: &mut AttemptOutcome, error: &ExecutionError) {
    if outcome.error_code.as_deref() == Some("force_cooldown")
        || !matches!(
            error.status,
            StatusCode::NOT_FOUND | StatusCode::NOT_IMPLEMENTED
        )
    {
        return;
    }
    let explicit_model_error = [&error.body[..], error.message.as_bytes()]
        .iter()
        .any(|body| {
            serde_json::from_slice(body)
                .ok()
                .is_some_and(|value| super::home_session_alias::structured_model_not_found(&value))
        });
    if explicit_model_error {
        return;
    }
    if error.status == StatusCode::NOT_IMPLEMENTED {
        let message = error.message.to_ascii_lowercase();
        if outcome.credential_scoped
            || [
                "invalid_grant",
                "cloudflare challenge",
                "challenge-platform",
                "cf-mitigated",
                "your credit balance is too low",
                "model_not_supported",
                "model is not supported",
                "model is unsupported",
                "model is unavailable",
                "model not supported",
                "unsupported model",
                "model unavailable",
                "not available for your plan",
                "not available for your account",
            ]
            .iter()
            .any(|pattern| message.contains(pattern))
        {
            return;
        }
    }
    outcome.request_scoped = true;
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
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::RequestUsage;

    #[test]
    fn original_usage_matches_cpa_handler_metadata() {
        for (payload, tier, generate) in [
            (r#"{}"#, "auto", true),
            (r#"{"service_tier":"  ","generate":false}"#, "auto", false),
            (
                r#"{"service_tier":" priority ","generate":true}"#,
                "priority",
                true,
            ),
            (
                r#"{"service_tier":"def\u0061ult","service\u005ftier":"priority"}"#,
                "default",
                true,
            ),
            (
                r#"{"service_tier":null,"service_tier":"priority"}"#,
                "auto",
                true,
            ),
            (
                r#"{"service_tier":"priority","service_tier":null}"#,
                "priority",
                true,
            ),
            (r#"{"service_tier":2.30}"#, "2.3", true),
            (
                r#"{"service_tier":false,"generate":"false"}"#,
                "false",
                true,
            ),
            (
                r#"{"service_tier":{"a": 2},"generate":false}"#,
                r#"{"a": 2}"#,
                false,
            ),
        ] {
            let usage = RequestUsage::parse(payload.as_bytes());
            assert_eq!(
                (usage.tier.as_ref(), usage.generate),
                (tier, generate),
                "{payload}"
            );
        }
    }
}

#[cfg(test)]
mod cancellation_tests {
    use super::*;
    use crate::core::{CredentialSnapshot, SelectionRequest};
    use std::time::Duration;

    #[tokio::test]
    async fn canceled_settlement_retains_confirmed_upstream_cooldown_and_releases_capacity() {
        for retry_after in [None, Some(Duration::from_secs(90))] {
            let scheduler = Arc::new(Scheduler::default());
            scheduler
                .register(Arc::new(CredentialSnapshot {
                    id: "fixture".into(),
                    provider: "claude".into(),
                    status: "active".into(),
                    capacity: 1,
                    models: Arc::from([Arc::from("claude-test")]),
                    ..Default::default()
                }))
                .unwrap();
            let selection = SelectionRequest {
                provider: "claude".into(),
                model: "claude-test".into(),
                ..Default::default()
            };
            let lease = scheduler.acquire(&selection, Instant::now()).unwrap();
            let in_flight = lease.in_flight.clone();
            let context = Arc::new(RequestContext {
                request_id: Uuid::new_v4(),
                trace_id: "fixture".into(),
                access: Default::default(),
                client_metadata: Default::default(),
                scope: Default::default(),
                requested_model: "claude-test".into(),
                route: "/v1/messages".into(),
                source_format: "claude".into(),
                target_format: "claude".into(),
                session_id: None,
                parent_session_id: None,
                execution_session_id: None,
                translation_hooks: None,
                caller_scope: "".into(),
                client_key_hash: None,
                http_log: None,
                plugin_nested_execution: None,
                antigravity_credits: false,
                request_capture: None,
            });
            let observation = ExecutionObservation::default();
            let mut error = super::super::coordinator::failure(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limit",
                "fixture",
            );
            error.retry_after = retry_after;
            error.request_scoped = false;
            observation.record_failure(Arc::new(error));
            let task = ExecutionTask::unmetered(
                ExecutionOwner::Local {
                    scheduler: scheduler.clone(),
                    lease,
                },
                context,
                observation,
                false,
            );
            task.finish_recorded(AttemptOutcome::default(), true, true, true)
                .await
                .unwrap();
            assert_eq!(in_flight.load(std::sync::atomic::Ordering::Acquire), 0);
            if let Some(duration) = retry_after {
                let cooldowns = scheduler.cooldowns(Instant::now());
                assert_eq!(cooldowns.len(), 1);
                assert_eq!(cooldowns[0].credential_id.as_ref(), "fixture");
                assert!(cooldowns[0].remaining > duration - Duration::from_secs(1));
            } else {
                let lease = scheduler.acquire(&selection, Instant::now()).unwrap();
                assert_eq!(lease.credential.id.as_ref(), "fixture");
            }
        }
    }
}

#[cfg(test)]
mod response_model_tests {
    use super::*;
    use futures_util::FutureExt;
    use serde_json::{Value, json};

    #[test]
    fn model_paths_preserve_usage_and_tool_arguments() {
        let original = json!({"model": "upstream", "modelVersion": "upstream", "response":{"model":"upstream","modelVersion":"upstream"}, "message":{"model":"upstream"}, "interaction":{"model":"upstream"}, "usage":{"total_tokens":7}, "arguments":{"model":"tool-input"}});
        let rewritten = rewrite_json_model(&serde_json::to_vec(&original).unwrap(), "public");
        let rewritten: Value = serde_json::from_slice(&rewritten).unwrap();
        for path in [
            "/model",
            "/modelVersion",
            "/response/model",
            "/response/modelVersion",
            "/message/model",
            "/interaction/model",
        ] {
            assert_eq!(rewritten.pointer(path).unwrap(), "public");
        }
        assert_eq!(rewritten["usage"], original["usage"]);
        assert_eq!(rewritten["arguments"], original["arguments"]);
    }

    #[tokio::test]
    async fn line_chunks_are_rewritten_before_upstream_finishes() {
        for chunks in [
            vec![r#"data: {"model":"up","#, r#""usage":{"total_tokens":7}}"#],
            vec![
                "event: response.created",
                "data:{\"response\":{\"model\":\"up\"}}",
            ],
            vec!["data:{\"model\":\"up\"}data:{\"model\":\"up\"}"],
            vec!["  {\"model\":\"up\"}"],
        ] {
            let source = stream::iter(
                chunks
                    .into_iter()
                    .map(|chunk| Ok::<_, std::io::Error>(Bytes::from_static(chunk.as_bytes()))),
            )
            .chain(stream::pending());
            let response = ExecutionResponse {
                status: StatusCode::OK,
                headers: HeaderMap::new(),
                body: Body::from_stream(source),
                incomplete: false,
                metadata: Default::default(),
            };
            let mut body = rewrite_response_model(response, Arc::from("public"), true)
                .body
                .into_data_stream();
            let first = body
                .next()
                .now_or_never()
                .expect("complete model event must be delivered while upstream remains open")
                .unwrap()
                .unwrap();
            let text = std::str::from_utf8(&first).unwrap();
            assert!(text.contains("\"model\":\"public\""), "{text}");
        }
    }
}
