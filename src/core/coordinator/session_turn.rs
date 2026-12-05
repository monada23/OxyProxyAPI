use super::*;
use crate::core::{PreparedExecution, home_execution::HomeGrant};
use std::{fmt, sync::atomic::AtomicBool};

pub(crate) struct WebsocketRetry {
    pub(crate) admission: Option<crate::core::Admission>,
    pub(crate) lifecycle: Option<RequestLifecycle>,
    pub(crate) source: Arc<SessionRuntime>,
    pub(crate) error: ExecutionError,
}

pub(crate) fn self_contained(payload: &[u8]) -> bool {
    serde_json::from_slice::<Value>(payload).ok().is_some_and(|value| {
        value["type"] == "response.create"
            && value.get("previous_response_id").is_none_or(|parent| {
                parent.is_null() || parent.as_str().is_some_and(|parent| parent.trim().is_empty())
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
            executor: executor.clone(),
            home: match owner {
                ExecutionOwner::Home { grant, .. } => Some(grant.clone()),
                _ => None,
            },
            duplex,
            cancel: match owner {
                ExecutionOwner::Home { grant, .. } => grant.home.client.execution_cancel().child_token(),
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
}
impl SessionRuntime {
    pub(crate) fn take_rejection(&self) -> Option<ExecutionError> {
        self.rejection.lock().unwrap_or_else(|error| error.into_inner()).take()
    }

    pub(crate) async fn reject_turn(
        self: &Arc<Self>,
        mut input: super::WebsocketInput,
        task: ExecutionTask,
        error: ExecutionError,
    ) -> crate::runtime::Result<()> {
        let (admission, lifecycle) = task.finish_websocket_rejection(&error).await?;
        *self.rejection.lock().unwrap_or_else(|error| error.into_inner()) = Some(error.clone());
        input.retry = Some(Box::new(WebsocketRetry { admission, lifecycle, source: self.clone(), error }));
        self.handoff.lock().unwrap_or_else(|error| error.into_inner()).2.insert(0, input);
        self.retirement.cancel();
        Ok(())
    }

    pub(crate) fn can_reject_turn(&self, input: &super::WebsocketInput, error: &ExecutionError) -> bool {
        self.duplex && self_contained(&input.request.payload)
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
            || self.context.key_id != supplied.key_id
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
                tracing::error!(%error, "websocket bootstrap settlement failed");
            }
        }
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
        let mut context = (*self.context).clone();
        if let Some(grant) = &self.home {
            let current = self
                .coordinator
                .home
                .read()
                .unwrap_or_else(|error| error.into_inner())
                .clone();
            if current
                .as_ref()
                .is_none_or(|current| !Arc::ptr_eq(current, &grant.home))
                || !grant.home.client.heartbeat_ok()
            {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "home_unavailable",
                    "Home control center unavailable",
                ));
            }
        } else {
            let ceiling = if context.key_id.is_some()
                && !self
                    .request
                    .metadata
                    .contains_key("skip_interceptor_plugin_id")
            {
                ScopeSnapshot::default()
            } else {
                context.scope.clone()
            };
            self.coordinator.http_scope(&mut context, &ceiling).await?;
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
        let mut context = (*supplied).clone();
        request.metadata.insert("request_id".into(), json!(context.request_id));
        request.metadata.insert("selected_auth_id".into(), json!(self.credential.id));
        let interceptors = self
            .coordinator
            .interceptors
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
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
        let ledger = if let Some(key_id) = context.key_id.filter(|_| self.home.is_none()) {
            let store = self.coordinator.store.as_ref().ok_or_else(|| {
                failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "storage_unavailable",
                    "Ledger unavailable",
                )
            })?;
            let admission = match store
                .admit(AdmissionRequest {
                    request_id: context.request_id,
                    key_id,
                    now: chrono::Utc::now().timestamp(),
                })
                .await
            {
                Ok(admission) => admission,
                Err(error) => return Err(store_error(error).await),
            };
            context.scope = restricted_scope(
                admission.scope.clone(),
                self.request
                    .metadata
                    .contains_key("skip_interceptor_plugin_id")
                    .then_some(&self.context.scope),
            );
            if !allows(&context.scope, &self.credential) {
                return Err(failure(
                    StatusCode::FORBIDDEN,
                    "scope_denied",
                    "websocket credential is outside caller scope",
                ));
            }
            Some((store.clone(), admission))
        } else {
            None
        };
        // This recheck is at the single writer's actual boundary, after all async hooks/preparation.
        self.authorize(&supplied).await?;
        check_cancel(&cancel)?;
        if !steer { self.committed.store(false, Ordering::SeqCst); }
        let owner = ExecutionOwner::Retained {
            credential: self.credential.clone(),
            home: self.home.clone(),
        };
        let now = chrono::Utc::now();
        let lifecycle = RequestLifecycle::new(
            interceptors,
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
        let task = if ledger.is_some() {
            match ExecutionTask::start_owned(owner, context, &mut prepared, ledger).await {
                Ok(task) => task,
                Err(error) => return Err(store_error(error).await),
            }
        } else {
            ExecutionTask::unmetered(
                owner,
                context,
                prepared.observation.get_or_insert_default().clone(),
                false,
            )
        };
        let task = task
            .with_prepared_usage(&prepared)
            .with_usage_publisher(self.coordinator.usage_publisher())
            .with_error_policy(super::super::request_scoped::Policy {
                rules: super::super::request_scoped::resolve_rules(&self.credential,
                    &self.coordinator.config.read().unwrap_or_else(|error| error.into_inner()).value),
                refresh_unauthorized: super::super::request_scoped::refreshable(&self.credential),
            });
        let task = if self.home.is_some() {
            task.with_home_usage(&prepared)
        } else {
            task
        };
        let task = task.with_lifecycle(lifecycle).with_in_flight(in_flight);
        if let Err(error) = self.authorize(&supplied).await {
            if let Err(settlement) = task.finish_turn(true).await {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "storage_unavailable",
                    &settlement.to_string(),
                ));
            }
            return Err(error);
        }
        Ok((prepared, task))
    }
}
