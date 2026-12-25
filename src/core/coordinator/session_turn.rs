use super::*;
use crate::core::{PreparedExecution, home_execution::HomeGrant};
use std::{fmt, sync::atomic::AtomicBool};

pub(crate) struct WebsocketRetry {
    pub(crate) lifecycle: Option<RequestLifecycle>,
    pub(crate) source: Arc<SessionRuntime>,
    pub(crate) error: ExecutionError,
}

pub(crate) fn self_contained(payload: &[u8]) -> bool {
    serde_json::from_slice::<Value>(payload)
        .ok()
        .is_some_and(|value| {
            value["type"] == "response.create"
                && value.get("previous_response_id").is_none_or(|parent| {
                    parent.is_null()
                        || parent
                            .as_str()
                            .is_some_and(|parent| parent.trim().is_empty())
                })
        })
}

/// Authority is bound to one server-created socket, never to a client request ID.
pub(crate) struct SessionRuntime {
    coordinator: Coordinator,
    request: ExecutionRequest,
    context: Arc<RequestContext>,
    pub(in crate::core) credential: Arc<CredentialSnapshot>,
    executor: Executor,
    upstream_model: Arc<str>,
    pub(in crate::core) home: Option<Arc<HomeGrant>>,
    pub(crate) duplex: bool,
    pub(crate) cancel: CancellationToken,
    pub(crate) retirement: CancellationToken,
    started: AtomicBool,
    drained: CancellationToken,
    initial: std::sync::Mutex<Option<ExecutionTask>>,
    pub(crate) released: CancellationToken,
    pub(crate) committed: Arc<AtomicBool>,
    rejection: std::sync::Mutex<Option<ExecutionError>>,
    pub(crate) cutover: CancellationToken,
    handoff: std::sync::Mutex<(
        Option<oneshot::Sender<Vec<super::WebsocketInput>>>,
        Option<oneshot::Receiver<Vec<super::WebsocketInput>>>,
        Vec<super::WebsocketInput>,
    )>,
}
impl fmt::Debug for SessionRuntime {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SessionRuntime")
            .field("duplex", &self.duplex)
            .finish_non_exhaustive()
    }
}
impl Coordinator {
    pub(super) fn bind_websocket_turns(
        &self,
        request: &ExecutionRequest,
        context: &Arc<RequestContext>,
        owner: &ExecutionOwner,
        executor: &Executor,
        prepared: &mut PreparedExecution,
        committed: Arc<AtomicBool>,
    ) -> Option<Arc<SessionRuntime>> {
        let id = context.execution_session_id.as_deref()?;
        if Uuid::parse_str(id).is_err() {
            return None;
        }
        let Some(crate::providers::PreparedState::Codex(state)) = &mut prepared.state else {
            return None;
        };
        if state.websocket_request.is_none() {
            return None;
        }
        if let ExecutionOwner::Home { grant, .. } = owner
            && let Executor::Native(provider) = executor
            && let ProviderExecutor::Codex(provider) = provider.as_ref()
            && let Some(runtime) = provider.execution_session_authority(id)
            && runtime
                .home
                .as_ref()
                .is_some_and(|bound| Arc::ptr_eq(bound, grant))
        {
            Arc::make_mut(state).session_runtime = Some(runtime.clone());
            return Some(runtime);
        }
        let config = self
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let duplex = request.stream
            && (config
                .get("codex.response-steering")
                .and_then(Value::as_bool)
                == Some(true)
                || config
                    .get("codex-response-steering")
                    .and_then(Value::as_bool)
                    == Some(true));
        let (handoff_send, handoff_receive) = oneshot::channel();
        let runtime = Arc::new(SessionRuntime {
            coordinator: self.clone(),
            request: request.clone(),
            context: context.clone(),
            credential: owner.credential(),
            upstream_model: prepared.upstream_model.clone(),
            executor: executor.clone(),
            home: match owner {
                ExecutionOwner::Home { grant, .. }
                | ExecutionOwner::Retained {
                    home: Some(grant), ..
                } => Some(grant.clone()),
                _ => None,
            },
            duplex,
            cancel: match owner {
                ExecutionOwner::Home { grant, .. }
                | ExecutionOwner::Retained {
                    home: Some(grant), ..
                } => grant.home.client.execution_cancel().child_token(),
                _ => CancellationToken::new(),
            },
            retirement: CancellationToken::new(),
            started: AtomicBool::new(false),
            drained: CancellationToken::new(),
            initial: std::sync::Mutex::new(None),
            released: CancellationToken::new(),
            committed,
            rejection: std::sync::Mutex::new(None),
            cutover: CancellationToken::new(),
            handoff: std::sync::Mutex::new((Some(handoff_send), Some(handoff_receive), Vec::new())),
        });
        Arc::make_mut(state).session_runtime = Some(runtime.clone());
        Some(runtime)
    }
    pub(super) async fn retained_home_websocket(
        &self,
        request: &ExecutionRequest,
        context: &RequestContext,
        retry: &RetryState,
        rejected: &HashSet<CredentialId>,
        fallback: bool,
        cancel: &CancellationToken,
    ) -> Result<Option<(ExecutionOwner, Executor, Arc<str>)>, ExecutionError> {
        let Some(id) = context.execution_session_id.as_deref() else {
            return Ok(None);
        };
        let Ok(provider) = self.codex_session(id, context) else {
            return Ok(None);
        };
        let ProviderExecutor::Codex(codex) = provider.as_ref() else {
            return Ok(None);
        };
        let Some(runtime) = codex.execution_session_authority(id) else {
            return Ok(None);
        };
        let Some(grant) = &runtime.home else {
            return Ok(None);
        };
        runtime.authorize(context).await?;
        if !grant.active() {
            self.close_execution_session(id);
            self.release_home_before_redispatch(grant, cancel).await?;
            return Ok(None);
        }
        let model = request
            .metadata
            .get("auth_selection_model")
            .and_then(Value::as_str)
            .filter(|model| !model.is_empty())
            .unwrap_or(&request.model);
        let pinned = request
            .metadata
            .get("auth_id")
            .and_then(Value::as_str)
            .filter(|id| !id.is_empty());
        if !fallback
            && retry.round() == 0
            && !rejected.contains(&runtime.credential.id)
            && !retry.excluded().any(|id| id == &runtime.credential.id)
            && pinned.is_none_or(|id| id == runtime.credential.id.as_ref())
            && super::super::home_execution::canonical_model(model)
                == super::super::home_execution::canonical_model(&runtime.request.model)
        {
            return Ok(Some((
                ExecutionOwner::Home {
                    credential: runtime.credential.clone(),
                    grant: grant.clone(),
                },
                runtime.executor.clone(),
                runtime.upstream_model.clone(),
            )));
        }
        runtime.cancel.cancel();
        if runtime.started.load(Ordering::Acquire) {
            tokio::select! {
                _ = cancel.cancelled() => return Err(canceled()),
                _ = runtime.drained.cancelled() => {}
            }
        }
        self.close_execution_session(id);
        self.release_home_before_redispatch(grant, cancel).await?;
        Ok(None)
    }
}
impl SessionRuntime {
    pub(crate) fn take_rejection(&self) -> Option<ExecutionError> {
        self.rejection
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
    }

    pub(crate) async fn reject_turn(
        self: &Arc<Self>,
        mut input: super::WebsocketInput,
        task: ExecutionTask,
        error: ExecutionError,
    ) -> crate::runtime::Result<()> {
        let lifecycle = task.finish_websocket_rejection(&error).await?;
        *self
            .rejection
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(error.clone());
        input.retry = Some(Box::new(WebsocketRetry {
            lifecycle,
            source: self.clone(),
            error,
        }));
        self.handoff
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .2
            .insert(0, input);
        self.retirement.cancel();
        Ok(())
    }

    pub(crate) fn can_reject_turn(
        &self,
        input: &super::WebsocketInput,
        error: &ExecutionError,
    ) -> bool {
        self.duplex
            && self_contained(&input.request.payload)
            && !self.committed.load(Ordering::SeqCst)
            && codex_continuity::websocket_rejection(error)
            && input.request.metadata.get("required_upstream_websocket") != Some(&Value::Bool(true))
            && match &self.home {
                Some(grant) => grant.home.client.scheduler_protocol() >= 1,
                None => self.coordinator.plugin_schedulers.has_continuity(),
            }
    }

    pub(crate) fn take_handoff(&self) -> Option<oneshot::Receiver<Vec<super::WebsocketInput>>> {
        if !self.duplex {
            return None;
        }
        self.handoff
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .1
            .take()
    }
    pub(crate) fn check_owner(&self, supplied: &RequestContext) -> Result<(), ExecutionError> {
        if self.context.caller_scope != supplied.caller_scope
            || self.context.access != supplied.access
            || self.context.client_key_hash != supplied.client_key_hash
            || self.context.execution_session_id != supplied.execution_session_id
        {
            return Err(failure(
                StatusCode::UNAUTHORIZED,
                "invalid_api_key",
                "client credential changed during websocket stream; reconnect",
            ));
        }
        Ok(())
    }
    pub(crate) fn defer_handoff(&self, inputs: Vec<super::WebsocketInput>) {
        for input in &inputs {
            if let Err(error) = self.check_owner(&input.context) {
                tracing::error!(%error, "websocket deferred handoff owner mismatch");
                return;
            }
        }
        self.handoff
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .2
            .extend(inputs);
    }
    pub(crate) fn spawn(
        &self,
        future: impl Future<Output = crate::runtime::Result<()>> + Send + 'static,
    ) {
        self.coordinator.tasks.spawn(future);
    }
    pub(crate) fn shutdown(&self) -> CancellationToken {
        self.coordinator.tasks.cancel.clone()
    }
    pub(crate) fn context(&self) -> Arc<RequestContext> {
        self.context.clone()
    }
    pub(crate) fn attach_initial(&self, task: ExecutionTask) {
        *self
            .initial
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(task);
    }
    pub(crate) fn take_initial(&self) -> Option<ExecutionTask> {
        self.initial
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
    }
    pub(crate) fn reader_started(&self) {
        self.started.store(true, Ordering::Release);
    }
    pub(crate) fn reader_drained(&self) {
        let mut handoff = self
            .handoff
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(send) = handoff.0.take() {
            let _ = send.send(std::mem::take(&mut handoff.2));
        }
        self.drained.cancel();
        // Non-steering response EOF leaves ownership with the independent socket reader.
        if !self.duplex
            && let Some(grant) = &self.home
        {
            grant.complete();
        }
    }
    pub(crate) async fn drain(&self) {
        if self.duplex && self.started.load(Ordering::Acquire) {
            self.cancel.cancel();
            self.drained.cancelled().await;
            if let Some(id) = &self.context.execution_session_id {
                self.coordinator.close_execution_session(id);
            }
        }
        if let Some(task) = self.take_initial() {
            if let Err(error) = Box::pin(task.finish_turn(false)).await {
                tracing::error!(%error, "websocket bootstrap completion failed");
            }
        }
    }
    pub(crate) fn owns_home_socket(&self) -> bool {
        !self.duplex && self.home.is_some() && self.started.load(Ordering::Acquire)
    }
    pub(crate) async fn authorize(&self, supplied: &RequestContext) -> Result<(), ExecutionError> {
        if self.access(supplied).await? {
            Ok(())
        } else {
            Err(failure(
                StatusCode::FORBIDDEN,
                "credential_disabled",
                "websocket credential is no longer enabled or in scope; reconnect",
            ))
        }
    }
    pub(crate) async fn access(&self, supplied: &RequestContext) -> Result<bool, ExecutionError> {
        self.check_owner(supplied)?;
        if self.cancel.is_cancelled() || self.coordinator.tasks.cancel.is_cancelled() {
            return Err(canceled());
        }
        let context = (*self.context).clone();
        if let Some(grant) = &self.home {
            let current = self
                .coordinator
                .home
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            if current.as_ref().is_none_or(|current| {
                !current.client.heartbeat_ok()
                    || !current.client.shares_execution_lifetime(&grant.home.client)
            }) {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "home_unavailable",
                    "Home control center unavailable",
                ));
            }
        } else {
            let Some(current) = self.coordinator.scheduler.credential(&self.credential.id) else {
                return Ok(false);
            };
            if current.disabled
                || current.status.eq_ignore_ascii_case("disabled")
                || current.registration_epoch != self.credential.registration_epoch
                || current.credential_version != self.credential.credential_version
                || !allows(&context.scope, &current)
            {
                return Ok(false);
            }
        }
        Ok(!self.credential.disabled
            && !self.credential.status.eq_ignore_ascii_case("disabled")
            && allows(&context.scope, &self.credential))
    }
    pub(crate) async fn prepare_turn(
        &self,
        payload: Bytes,
        supplied: Arc<RequestContext>,
        parent: &PreparedExecution,
        steer: bool,
        cancel: CancellationToken,
    ) -> Result<(PreparedExecution, ExecutionTask), ExecutionError> {
        self.authorize(&supplied).await?;
        let in_flight = self.home.is_none().then(|| {
            let execution = self.coordinator.in_flight.begin(chrono::Utc::now());
            execution.set_provider(&self.credential.provider);
            execution
        });
        let mut value: Value = serde_json::from_slice(&payload).map_err(|_| {
            failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "invalid websocket request JSON",
            )
        })?;
        if value
            .get("model")
            .and_then(Value::as_str)
            .is_some_and(|model| {
                !model.is_empty()
                    && model != self.request.model.as_ref()
                    && model != parent.upstream_model.as_ref()
            })
        {
            return Err(failure(
                StatusCode::CONFLICT,
                "upstream_websocket_replay_required",
                "upstream websocket replay requires full context",
            ));
        }
        let mut request = self.request.clone();
        let kind = value["type"].as_str().unwrap_or("").to_owned();
        let context = (*supplied).clone();
        request
            .metadata
            .insert("request_id".into(), json!(context.request_id));
        request
            .metadata
            .insert("selected_auth_id".into(), json!(self.credential.id));
        let mut interceptors = self
            .coordinator
            .interceptors
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        if let Some(origin) = request
            .metadata
            .get("skip_interceptor_plugin_id")
            .and_then(Value::as_str)
        {
            interceptors = interceptors.except(origin);
        }
        if kind == "response.append" && value.get("instructions").is_none() {
            let original: Value =
                serde_json::from_slice(&parent.original_payload).unwrap_or(Value::Null);
            if let Some(instructions) = original.get("instructions") {
                value["instructions"] = instructions.clone();
            }
        }
        request.payload = serde_json::to_vec(&value)
            .map_err(|_| {
                failure(
                    StatusCode::BAD_REQUEST,
                    "invalid_request",
                    "invalid websocket request JSON",
                )
            })?
            .into();
        request.original_payload = request.payload.clone();
        if interceptors
            .before_auth(&mut request, &context, cancel.clone())
            .await?
            .is_some()
            || interceptors
                .after_auth(&mut request, &context, "codex", cancel.clone())
                .await?
                .is_some()
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "request_rejected",
                "websocket turn rejected by interceptor",
            ));
        }
        let mut prepared = if steer {
            // Steering controls inherit the parent's frozen billing identity, not response.create defaults.
            let mut prepared = parent.clone();
            let Executor::Native(provider) = &self.executor else {
                return Err(failure(
                    StatusCode::CONFLICT,
                    "no_active_upstream_websocket",
                    "no active upstream websocket",
                ));
            };
            let ProviderExecutor::Codex(provider) = provider.as_ref() else {
                return Err(failure(
                    StatusCode::CONFLICT,
                    "no_active_upstream_websocket",
                    "no active upstream websocket",
                ));
            };
            prepared.request.body =
                provider.prepare_websocket_control(&request, &self.credential, &context, parent)?;
            prepared.observation = None;
            prepared
        } else {
            self.executor
                .prepare(
                    request,
                    self.credential.clone(),
                    Arc::new(context.clone()),
                    cancel.clone(),
                )
                .await?
                .prepared
        };
        if prepared.upstream_model != parent.upstream_model {
            return Err(failure(
                StatusCode::CONFLICT,
                "upstream_websocket_replay_required",
                "upstream websocket replay requires full context",
            ));
        }
        if let Some(crate::providers::PreparedState::Codex(state)) = &mut prepared.state {
            Arc::make_mut(state).session_runtime = None;
        }
        prepared.observation = None;
        // This recheck is at the single writer's actual boundary, after all async hooks/preparation.
        self.authorize(&supplied).await?;
        check_cancel(&cancel)?;
        if !steer {
            self.committed.store(false, Ordering::SeqCst);
        }
        let owner = ExecutionOwner::Retained {
            credential: self.credential.clone(),
            home: self.home.clone(),
            reused: true,
            completion: None,
        };
        let now = chrono::Utc::now();
        let lifecycle = RequestLifecycle::new(
            interceptors.clone(),
            RequestCompletion {
                request_id: context.request_id.to_string(),
                trace_id: context.trace_id.to_string(),
                source_format: self.request.source_format.to_string(),
                model: self.request.model.to_string(),
                requested_model: context.requested_model.to_string(),
                stream: true,
                outcome: CompletionOutcome::Failed,
                status_code: 0,
                error: String::new(),
                started_at: now,
                completed_at: now,
                metadata: prepared.metadata.clone(),
            },
        )
        .with_logging(
            self.coordinator
                .logger
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone()
                .zip(context.request_capture.clone()),
        );
        let context = Arc::new(context);
        let task = ExecutionTask::start_owned(owner, context, &mut prepared).await?;
        let task = task
            .with_stream_interceptors(interceptors, false)
            .with_prepared_usage(&prepared)
            .with_usage_publisher(self.coordinator.usage_publisher())
            .with_error_policy(super::super::request_scoped::Policy {
                rules: super::super::request_scoped::resolve_rules(
                    &self.credential,
                    &self
                        .coordinator
                        .config
                        .read()
                        .unwrap_or_else(|error| error.into_inner())
                        .value,
                ),
                refresh_unauthorized: super::super::request_scoped::refreshable(&self.credential),
            });
        let task = task.with_lifecycle(lifecycle).with_in_flight(in_flight);
        if let Err(error) = self.authorize(&supplied).await {
            if let Err(settlement) = task.finish_turn(true).await {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "execution_failed",
                    &settlement.to_string(),
                ));
            }
            return Err(error);
        }
        Ok((prepared, task))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        home::{
            HomeConfig,
            resp::{Connection, Frame},
        },
        providers::codex::CodexProvider,
        registry::catalog::Catalogs,
        scheduler::{Scheduler, SchedulerConfig},
        transport::Transport,
    };
    use axum::{
        Router,
        extract::ws::{Message, WebSocketUpgrade},
        routing::get,
    };
    use futures_util::StreamExt;
    use std::future::IntoFuture;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn unsafe_home_drain_closes_idle_nonsteering_socket_and_releases_its_grant() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let (closed, upstream_closed) = oneshot::channel();
            let closed = Arc::new(std::sync::Mutex::new(Some(closed)));
            let upstream = tokio::spawn(axum::serve(listener, Router::new().route("/responses", get(move |upgrade: WebSocketUpgrade| {
                let closed = closed.clone();
                async move { upgrade.on_upgrade(move |mut socket| async move {
                    assert!(matches!(socket.next().await, Some(Ok(Message::Text(_)))));
                    socket.send(Message::Text(json!({"type":"response.completed","response":{"id":"drain-turn","status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":3,"total_tokens":5}}}).to_string().into())).await.unwrap();
                    while let Some(Ok(message)) = socket.next().await {
                        if matches!(message, Message::Close(_)) { break; }
                    }
                    closed.lock().unwrap().take().unwrap().send(()).unwrap();
                }) }
            }))).into_future());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut home_config = HomeConfig::new(listener.local_addr().unwrap().to_string());
            home_config.cluster_discovery = false;
            let (release, mut releases) = tokio::sync::mpsc::unbounded_channel::<Value>();
            let peer = tokio::spawn(async move {
                let mut peers = tokio::task::JoinSet::new();
                loop {
                    let (socket, _) = listener.accept().await.unwrap();
                    let base = base.clone(); let release = release.clone();
                    peers.spawn(async move {
                        let mut connection = Connection::new(socket);
                        while let Ok(Frame::Array(Some(args))) = connection.receive().await {
                            let args: Vec<_> = args.into_iter().map(|arg| arg.bytes().unwrap().unwrap()).collect();
                            let body = match args[0].as_ref() {
                                b"PING" => { connection.stream.write_all(b"+PONG\r\n").await.unwrap(); continue; }
                                b"SUBSCRIBE" => { connection.stream.write_all(b"*3\r\n$9\r\nsubscribe\r\n$6\r\nconfig\r\n:1\r\n").await.unwrap(); continue; }
                                b"GET" => Bytes::from_static(b"port: 0\nhome:\n  enabled: true\n"),
                                b"RPOP" => Bytes::from(json!({"selection_id":"drain","auth_index":"drain-codex","user_api_key":"caller","model":"gpt-live-1-codex","concurrency":{"accounted":true,"credential_id":"drain-codex","model":"gpt-live-1-codex"},"auth":{"id":"drain-codex","provider":"codex","status":"active","attributes":{"base_url":base,"websockets":"true"},"metadata":{"access_token":"oauth"}}}).to_string()),
                                b"LPUSH" => { if args[1] == "concurrency-release" { release.send(serde_json::from_slice(&args[2]).unwrap()).unwrap(); } connection.stream.write_all(b":1\r\n").await.unwrap(); continue; }
                                _ => panic!("unexpected Home command {args:?}"),
                            };
                            connection.stream.write_all(format!("${}\r\n", body.len()).as_bytes()).await.unwrap();
                            connection.stream.write_all(&body).await.unwrap();
                            connection.stream.write_all(b"\r\n").await.unwrap();
                        }
                    });
                }
            });
            let transport = Arc::new(Transport::new(Default::default()).unwrap());
            let client = HomeClient::new(home_config, transport.clone());
            let subscription_stop = CancellationToken::new();
            let stop = subscription_stop.clone(); let subscribed = client.clone();
            let (ready, ready_rx) = oneshot::channel();
            let subscription = tokio::spawn(async move { subscribed.run_subscription(stop, |_| async { Ok(()) }, move || { ready.send(()).unwrap(); }).await });
            ready_rx.await.unwrap();
            let tasks = Arc::new(RuntimeTasks::default());
            let coordinator = Coordinator::new(Arc::new(Config::parse_yaml(b"port: 0\nhome:\n  enabled: true\n").unwrap()), Arc::new(Scheduler::new(SchedulerConfig::default())), Arc::new(ModelRegistry::default()), tasks.clone());
            coordinator.register_executor("codex".into(), Arc::new(ProviderExecutor::Codex(CodexProvider::new(transport, None, None, Arc::new(json!({})), Arc::new(Catalogs::embedded().unwrap()), None))));
            let flusher = ReleaseFlusher::new(client.clone(), Duration::from_millis(100), Duration::from_secs(1));
            coordinator.set_home(client.clone(), flusher.clone());
            let id: Arc<str> = Uuid::new_v4().to_string().into();
            let context = Arc::new(RequestContext {
                plugin_nested_execution: None,
                request_id: Uuid::new_v4(), trace_id: "drain".into(), access: Default::default(), client_metadata: Default::default(), scope: Default::default(), requested_model: "gpt-live-1-codex".into(), route: "/v1/responses".into(), source_format: "openai-response".into(), target_format: "codex".into(), session_id: Some(id.clone()), parent_session_id: None, execution_session_id: Some(id.clone()), translation_hooks: None, caller_scope: "caller".into(), client_key_hash: None, request_capture: None, http_log: None, antigravity_credits: false,
            });
            let payload = Bytes::from_static(br#"{"type":"response.create","model":"gpt-live-1-codex","input":[]}"#);
            let request = ExecutionRequest { model: context.requested_model.clone(), original_payload: payload.clone(), payload, source_format: "openai-response".into(), response_format: "openai-response".into(), stream: true, operation: "generate".into(), method: http::Method::POST, path: context.route.clone(), headers: HeaderMap::new(), query: vec![], metadata: BTreeMap::from([("downstream_websocket".into(), json!(true))]), proxy_override: None };
            let response = coordinator.execute(request, context, CancellationToken::new()).await.unwrap();
            let body = axum::body::to_bytes(response.body, 1 << 20).await.unwrap();
            assert!(String::from_utf8_lossy(&body).contains("response.completed"));
            assert!(releases.try_recv().is_err());
            let provider = coordinator.executors.read().unwrap().get("codex").unwrap().clone();
            let Executor::Native(provider) = provider else { unreachable!() };
            let ProviderExecutor::Codex(provider) = provider.as_ref() else { unreachable!() };
            let runtime = provider.execution_session_authority(&id).unwrap();
            assert!(runtime.home.as_ref().unwrap().active(), "stream EOF must leave socket ownership registered");
            client.cancel_executions().await;
            upstream_closed.await.unwrap();
            assert!(!runtime.home.as_ref().unwrap().active());
            flusher.flush(&CancellationToken::new()).await.unwrap();
            assert_eq!(releases.recv().await.unwrap()["release_seq"], 1);
            assert!(releases.try_recv().is_err());
            coordinator.close_execution_session(&id);
            subscription_stop.cancel(); subscription.await.unwrap().unwrap();
            tasks.shutdown().await.unwrap();
            upstream.abort(); peer.abort();
        }).await.unwrap();
    }
}
