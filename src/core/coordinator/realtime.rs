use super::*;
use crate::core::{PreparedExecution, home_execution::HomeGrant};
use crate::runtime::realtime::media::{MediaConfig, MediaSession};
use std::collections::{HashMap, VecDeque};
use tokio::sync::Mutex;

struct Turn {
    task: ExecutionTask,
    observation: ExecutionObservation,
    in_flight: Option<InFlightExecution>,
}
#[derive(Default)]
struct Turns {
    initial: Option<Turn>,
    queued: VecDeque<Turn>,
    active: HashMap<String, Turn>,
    terminal: HashSet<String>,
}
/// Keeps logical execution visible until the terminal frame is delivered or abandoned.
#[must_use]
pub(crate) struct TerminalDelivery {
    _in_flight: Option<InFlightExecution>,
}
/// A realtime connection retains its scheduler/Home lease; every generation has its own execution task.
pub struct RealtimeSession {
    coordinator: Coordinator,
    provider: Arc<ProviderExecutor>,
    credential: Arc<CredentialSnapshot>,
    context: Arc<RequestContext>,
    request: ExecutionRequest,
    prepared: PreparedExecution,
    home: Option<Arc<HomeGrant>>,
    owner: std::sync::Mutex<Option<ExecutionOwner>>,
    turns: Mutex<Turns>,
    pub cancel: CancellationToken,
    closed: CancellationToken,
}
impl Coordinator {
    pub async fn open_realtime(
        &self,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        authority: ExecutionAuthority,
        cancel: CancellationToken,
    ) -> Result<Arc<RealtimeSession>, ExecutionError> {
        let cancel = cancel.child_token();
        loop {
            let result = tokio::select! {
                biased;
                _ = cancel.cancelled(), if authority.home.is_some() => Err(canceled()),
                result = self.open_realtime_once(request.clone(), context.clone(), authority.clone(), cancel.clone()) => result,
            };
            match result {
                Err(error)
                    if error
                        .body
                        .windows(b"policy_changed".len())
                        .any(|part| part == b"policy_changed") =>
                {
                    check_cancel(&cancel)?;
                }
                result => return result,
            }
        }
    }
    async fn open_realtime_once(
        &self,
        mut request: ExecutionRequest,
        context: Arc<RequestContext>,
        authority: ExecutionAuthority,
        cancel: CancellationToken,
    ) -> Result<Arc<RealtimeSession>, ExecutionError> {
        check_cancel(&cancel)?;
        self.check_realtime_authority(&authority)?;
        let mut context = (*context).clone();
        let interceptors = self
            .interceptors
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if interceptors
            .before_auth(&mut request, &context, cancel.clone())
            .await?
            .is_some()
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "request_rejected",
                "Realtime request rejected by interceptor",
            ));
        }
        let home = authority.home;
        request
            .metadata
            .insert("forced_provider".into(), json!("codex"));
        if home.is_none() {
            let eligible = self
                .scheduler
                .credentials()
                .into_iter()
                .filter(|credential| {
                    credential.provider.as_ref() == "codex"
                        && !credential
                            .attributes
                            .get("api_key")
                            .is_some_and(|key| !key.is_empty())
                        && allows(&context.scope, credential)
                })
                .map(|credential| credential.id.clone())
                .collect();
            context.scope.credentials = Some(Arc::new(eligible));
        }
        let mut session = self.enrich(&mut request, &mut context);
        let (mut owner, executor, model) = if let Some(home) = &home {
            let mut dispatch = DispatchRequest::new(request.model.to_string());
            dispatch.headers = request
                .metadata
                .get("home_dispatch_headers")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|_| {
                    failure(
                        StatusCode::BAD_REQUEST,
                        "invalid_request",
                        "Invalid trusted Home headers",
                    )
                })?
                .unwrap_or_default();
            dispatch.session_id = context.session_id.as_deref().unwrap_or("").into();
            dispatch.parent_session_id = context.parent_session_id.as_deref().unwrap_or("").into();
            dispatch.scheduler_context = Some(SchedulerContext {
                entry_protocol: "realtime".into(),
                stream: true,
                request_id: context.request_id.to_string(),
                trace_id: context.trace_id.to_string(),
                execution_session_id: context.execution_session_id.as_deref().unwrap_or("").into(),
                requested_model: context.requested_model.to_string(),
            });
            let selected = home.dispatch(&dispatch, &cancel).await?;
            let executor =
                self.executor(&selected.credential.provider, &selected.executor_plugin)?;
            (
                ExecutionOwner::Home {
                    credential: selected.credential,
                    grant: Arc::new(selected.grant),
                },
                executor,
                selected.model,
            )
        } else {
            self.acquire(
                &request,
                &context,
                &mut session,
                &self.scheduler.retry_state(),
                &HashSet::new(),
                cancel.clone(),
                None,
            )
            .await?
        };
        let Executor::Native(provider) = &executor else {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "Realtime requires the native Codex OAuth executor",
            ));
        };
        if owner.credential().provider.as_ref() != "codex"
            || owner
                .credential()
                .attributes
                .get("api_key")
                .is_some_and(|v| !v.is_empty())
            || !matches!(provider.as_ref(), ProviderExecutor::Codex(_))
            || !allows(&context.scope, &owner.credential())
        {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "codex_auth_unavailable",
                "Codex OAuth auth unavailable",
            ));
        }
        let credential = self
            .prepare_auth(
                &executor,
                owner.credential(),
                Arc::new(context.clone()),
                home.as_ref(),
                cancel.clone(),
            )
            .await?;
        match &mut owner {
            ExecutionOwner::Local { lease, .. } => {
                lease.epoch = credential.registration_epoch;
                lease.version = credential.credential_version;
                lease.credential = credential.clone();
            }
            ExecutionOwner::Home {
                credential: current,
                ..
            } => *current = credential.clone(),
            _ => {}
        }
        request.model = model;
        if interceptors
            .after_auth(&mut request, &context, "codex", cancel.clone())
            .await?
            .is_some()
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "request_rejected",
                "Realtime request rejected by interceptor",
            ));
        }
        let ProviderExecutor::Codex(codex) = provider.as_ref() else {
            unreachable!()
        };
        let mut prepared = codex.prepare_realtime(
            &request,
            &credential,
            request.method == http::Method::GET,
            None,
            false,
        )?;
        let context = Arc::new(context);
        let home_grant = match &owner {
            ExecutionOwner::Home { grant, .. } => Some(grant.clone()),
            _ => None,
        };
        let task_owner = ExecutionOwner::Retained {
            credential: credential.clone(),
            home: home_grant.clone(),
            reused: false,
            completion: None,
        };
        let task = ExecutionTask::start_owned(task_owner, context.clone(), &mut prepared).await?;
        let turn = self.realtime_turn(task, &request, &context, &prepared, home.is_some(), false);
        let realtime = Arc::new(RealtimeSession {
            coordinator: self.clone(),
            provider: provider.clone(),
            credential,
            context,
            request,
            prepared,
            home: home_grant,
            owner: std::sync::Mutex::new(Some(owner)),
            turns: Mutex::new(Turns {
                initial: Some(turn),
                ..Default::default()
            }),
            cancel: home.as_ref().map_or_else(CancellationToken::new, |home| {
                home.client.execution_cancel()
            }),
            closed: CancellationToken::new(),
        });
        let cleanup = realtime.clone();
        self.tasks.spawn(async move {
            tokio::select! { _ = cleanup.cancel.cancelled() => {}, _ = cleanup.coordinator.tasks.cancel.cancelled() => {} }
            cleanup.cancel.cancel();
            let mut turns = cleanup.turns.lock().await;
            let mut pending: Vec<_> = turns.queued.drain(..).collect();
            pending.extend(turns.active.drain().map(|(_, turn)| turn));
            pending.extend(turns.initial.take());
            drop(turns);
            let mut failure = None;
            for turn in pending {
                let Turn { task, in_flight, .. } = turn;
                if let Err(error) = task.finish_turn(true).await { failure.get_or_insert(error); }
                drop(in_flight);
            }
            if let Some(owner) = cleanup.owner.lock().unwrap_or_else(|e| e.into_inner()).take() {
                owner.complete(AttemptOutcome { success: true, request_scoped: true, ..Default::default() });
            }
            cleanup.closed.cancel();
            failure.map_or(Ok(()), Err)
        });
        Ok(realtime)
    }

    fn check_realtime_authority(
        &self,
        authority: &ExecutionAuthority,
    ) -> Result<(), ExecutionError> {
        if self.tasks.cancel.is_cancelled() {
            return Err(canceled());
        }
        if authority.required && authority.home.is_none() {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_unavailable",
                "Home control center unavailable",
            ));
        }
        if let Some(home) = &authority.home {
            let current = self.home.read().unwrap_or_else(|e| e.into_inner());
            if current
                .as_ref()
                .is_none_or(|current| !Arc::ptr_eq(&current.client, &home.client))
                || !home.client.heartbeat_ok()
            {
                return Err(failure(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "home_unavailable",
                    "Home control center unavailable",
                ));
            }
        } else if self.home_required.load(Ordering::Acquire) {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "home_unavailable",
                "Home authority changed; reconnect",
            ));
        }
        Ok(())
    }

    fn realtime_turn(
        &self,
        task: ExecutionTask,
        request: &ExecutionRequest,
        context: &Arc<RequestContext>,
        prepared: &PreparedExecution,
        home: bool,
        active: bool,
    ) -> Turn {
        let now = chrono::Utc::now();
        let lifecycle = RequestLifecycle::new(
            self.interceptors
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            RequestCompletion {
                request_id: context.request_id.to_string(),
                trace_id: context.trace_id.to_string(),
                source_format: "realtime".into(),
                model: prepared.upstream_model.to_string(),
                requested_model: context.requested_model.to_string(),
                stream: true,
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
        );
        let in_flight = (!home && active).then(|| {
            let execution = self.in_flight.begin(now);
            execution.set_provider("codex");
            execution
        });
        let task = task
            .with_prepared_usage(prepared)
            .with_usage_publisher(self.usage_publisher())
            .with_lifecycle(lifecycle);
        Turn {
            task,
            observation: prepared.observation.clone().unwrap_or_default(),
            in_flight,
        }
    }
}
impl RealtimeSession {
    fn activate_initial(&self, mut turn: Turn) -> Turn {
        if self.home.is_none() {
            let execution = self.coordinator.in_flight.begin(chrono::Utc::now());
            execution.set_provider(&self.credential.provider);
            turn.in_flight = Some(execution);
        }
        turn
    }
    pub fn payload(&self) -> Bytes {
        self.prepared.request.body.clone()
    }
    pub fn credential_id(&self) -> CredentialId {
        self.credential.id.clone()
    }
    pub fn context(&self) -> Arc<RequestContext> {
        self.context.clone()
    }
    pub async fn authorize(&self, supplied: &RequestContext) -> Result<(), ExecutionError> {
        if self.cancel.is_cancelled() || self.coordinator.tasks.cancel.is_cancelled() {
            return Err(canceled());
        }
        if supplied.caller_scope != self.context.caller_scope
            || supplied.access != self.context.access
            || supplied.client_key_hash != self.context.client_key_hash
        {
            return Err(failure(
                StatusCode::FORBIDDEN,
                "realtime_call_scope_mismatch",
                "Realtime call belongs to another API principal",
            ));
        }
        self.coordinator
            .check_realtime_authority(&ExecutionAuthority {
                home: self.home.as_ref().map(|grant| grant.home.clone()),
                required: self.home.is_some(),
            })?;
        if self.home.is_none() {
            let mut current = (*self.context).clone();
            self.coordinator
                .http_scope(&mut current, &self.context.scope)
                .await?;
            let eligible = self
                .coordinator
                .scheduler
                .credential(&self.credential.id)
                .is_some_and(|credential| {
                    !credential.disabled
                        && !credential.status.eq_ignore_ascii_case("disabled")
                        && credential.registration_epoch == self.credential.registration_epoch
                        && credential.credential_version == self.credential.credential_version
                        && allows(&current.scope, &credential)
                });
            if !eligible {
                return Err(failure(
                    StatusCode::FORBIDDEN,
                    "scope_denied",
                    "Realtime credential is no longer enabled or in scope",
                ));
            }
        }
        Ok(())
    }
    pub async fn accepted(&self) {
        if let Some(turn) = self.turns.lock().await.initial.as_ref() {
            turn.observation.mark_accepted();
        }
    }
    pub async fn websocket(
        &self,
        call_id: Option<&str>,
        headers: HeaderMap,
        path: Arc<str>,
    ) -> Result<crate::transport::WebSocketUpgrade, ExecutionError> {
        self.authorize(&self.context).await?;
        let ProviderExecutor::Codex(provider) = self.provider.as_ref() else {
            unreachable!()
        };
        let mut request = self.request.clone();
        request.headers = headers;
        request.path = path;
        let prepared =
            provider.prepare_realtime(&request, &self.credential, true, call_id, false)?;
        let upgraded = provider
            .realtime_socket(&prepared, &self.credential, self.cancel.clone())
            .await?;
        if matches!(
            &upgraded,
            crate::transport::WebSocketUpgrade::Connected { .. }
        ) {
            self.accepted().await;
        }
        Ok(upgraded)
    }
    pub async fn http(
        &self,
        payload: Bytes,
        content_type: Option<&http::HeaderValue>,
        call_id: Option<&str>,
    ) -> Result<ExecutionResponse, ExecutionError> {
        self.authorize(&self.context).await?;
        let mut request = self.request.clone();
        request.payload = payload;
        if let Some(value) = content_type {
            request
                .headers
                .insert(http::header::CONTENT_TYPE, value.clone());
        }
        let ProviderExecutor::Codex(provider) = self.provider.as_ref() else {
            unreachable!()
        };
        let prepared = provider.prepare_realtime(
            &request,
            &self.credential,
            false,
            call_id,
            call_id.is_some(),
        )?;
        let response = provider
            .realtime_http(&prepared, &self.credential, self.cancel.clone())
            .await?;
        if response.status.is_success() && call_id.is_none() {
            self.accepted().await;
        }
        Ok(response)
    }
    pub async fn media(&self, config: MediaConfig) -> crate::runtime::Result<Arc<MediaSession>> {
        let ProviderExecutor::Codex(provider) = self.provider.as_ref() else {
            unreachable!()
        };
        provider.realtime_media(&self.credential, config).await
    }
    async fn new_turn(
        &self,
        supplied: &RequestContext,
        payload: Bytes,
    ) -> Result<(Turn, Bytes), ExecutionError> {
        self.authorize(supplied).await?;
        let mut context = supplied.clone();
        context.request_id = Uuid::new_v4();
        context.execution_session_id = self.context.execution_session_id.clone();
        context.session_id = self.context.session_id.clone();
        let mut request = self.request.clone();
        request.payload = payload.clone();
        request.original_payload = payload;
        let interceptors = self
            .coordinator
            .interceptors
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if interceptors
            .before_auth(&mut request, &context, self.cancel.clone())
            .await?
            .is_some()
            || interceptors
                .after_auth(&mut request, &context, "codex", self.cancel.clone())
                .await?
                .is_some()
        {
            return Err(failure(
                StatusCode::BAD_REQUEST,
                "request_rejected",
                "Realtime turn rejected by interceptor",
            ));
        }
        let value: Value = serde_json::from_slice(&request.payload).unwrap_or(Value::Null);
        if value
            .pointer("/response/model")
            .and_then(Value::as_str)
            .is_some_and(|model| {
                crate::runtime::realtime::selection_model(model)
                    != self.prepared.upstream_model.as_ref()
            })
            || value
                .pointer("/response/service_tier")
                .and_then(Value::as_str)
                .is_some_and(|tier| tier != self.prepared.service_tier.as_ref())
        {
            return Err(failure(
                StatusCode::FORBIDDEN,
                "scope_denied",
                "Realtime interceptor changed the frozen session billing identity",
            ));
        }
        let mut prepared = self.prepared.clone();
        prepared.observation = None;
        prepared.original_payload = request.payload.clone();
        prepared.translated_payload = request.payload.clone();
        let context = Arc::new(context);
        let owner = ExecutionOwner::Retained {
            credential: self.credential.clone(),
            home: self.home.clone(),
            reused: false,
            completion: None,
        };
        let task = ExecutionTask::start_owned(owner, context.clone(), &mut prepared).await?;
        let turn = self.coordinator.realtime_turn(
            task,
            &request,
            &context,
            &prepared,
            self.home.is_some(),
            true,
        );
        Ok((turn, request.payload))
    }
    pub async fn before_input(
        &self,
        payload: &[u8],
        supplied: &RequestContext,
    ) -> Result<Option<Bytes>, ExecutionError> {
        self.authorize(supplied).await?;
        let Ok(value) = serde_json::from_slice::<Value>(payload) else {
            return Ok(None);
        };
        let model = value
            .pointer("/session/model")
            .or_else(|| value.pointer("/response/model"))
            .and_then(Value::as_str);
        if model.is_some_and(|model| {
            crate::runtime::realtime::selection_model(model)
                != self.prepared.upstream_model.as_ref()
        }) || value
            .pointer("/response/service_tier")
            .or_else(|| value.pointer("/session/service_tier"))
            .and_then(Value::as_str)
            .is_some_and(|tier| tier != self.prepared.service_tier.as_ref())
        {
            return Err(failure(
                StatusCode::FORBIDDEN,
                "realtime_client_secret_scope_mismatch",
                "Realtime session model or service tier cannot change; reconnect",
            ));
        }
        let kind = value["type"].as_str().unwrap_or("");
        let mut turns = self.turns.lock().await;
        let starts = kind == "response.create"
            || (matches!(
                kind,
                "input_audio_buffer.append" | "input_audio_buffer.commit"
            ) && turns.active.is_empty()
                && turns.queued.is_empty());
        if starts {
            let (turn, payload) = match turns.initial.take() {
                Some(turn) => (self.activate_initial(turn), None),
                None => {
                    let (turn, payload) = self
                        .new_turn(supplied, Bytes::copy_from_slice(payload))
                        .await?;
                    (turn, Some(payload))
                }
            };
            turn.observation.mark_accepted();
            turns.queued.push_back(turn);
            return Ok(payload);
        }
        Ok(None)
    }
    pub(crate) async fn observe_output(
        &self,
        payload: &[u8],
    ) -> Result<Option<TerminalDelivery>, ExecutionError> {
        let Ok(value) = serde_json::from_slice::<Value>(payload) else {
            return Ok(None);
        };
        let kind = value["type"].as_str().unwrap_or("");
        if !matches!(
            kind,
            "response.created"
                | "response.done"
                | "response.completed"
                | "response.failed"
                | "response.cancelled"
        ) {
            return Ok(None);
        }
        let id = value
            .pointer("/response/id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let mut turns = self.turns.lock().await;
        if turns.terminal.contains(&id) {
            return Ok(None);
        }
        if !turns.active.contains_key(&id) {
            let turn = if let Some(turn) = turns.queued.pop_front() {
                turn
            } else if let Some(turn) = turns.initial.take() {
                self.activate_initial(turn)
            } else {
                self.new_turn(
                    &self.context,
                    Bytes::from_static(b"{\"type\":\"response.create\"}"),
                )
                .await?
                .0
            };
            turn.observation.mark_accepted();
            turns.active.insert(id.clone(), turn);
        }
        if kind == "response.created" {
            return Ok(None);
        }
        let turn = turns.active.remove(&id).unwrap();
        turns.terminal.insert(id);
        drop(turns);
        turn.task.capture_websocket_event(payload);
        if let Some(detail) = crate::usage::parse_codex(&value) {
            turn.observation.replace_primary_detail(detail);
        }
        turn.observation.mark_terminal();
        let failed = matches!(kind, "response.failed" | "response.cancelled")
            || matches!(
                value.pointer("/response/status").and_then(Value::as_str),
                Some("failed" | "cancelled" | "incomplete")
            );
        if failed {
            if let Some(error) = crate::providers::codex::terminal_error(&self.prepared, &value) {
                turn.observation.record_failure(Arc::new(error));
            } else {
                turn.observation.mark_failed();
            }
        }
        let delivery = TerminalDelivery {
            _in_flight: turn.in_flight,
        };
        turn.task.finish_turn(failed).await.map_err(|_| {
            failure(
                StatusCode::SERVICE_UNAVAILABLE,
                "execution_completion_failed",
                "Realtime completion failed",
            )
        })?;
        Ok(Some(delivery))
    }
    pub async fn close(&self) {
        self.cancel.cancel();
        self.closed.cancelled().await;
    }
}

#[cfg(test)]
mod tests;
