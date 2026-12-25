use super::*;
use futures_util::stream::SplitSink;

struct Write {
    message: Message,
    prepared: Option<PreparedExecution>,
    ack: oneshot::Sender<Result<(), ExecutionError>>,
}
pub(super) struct SocketEvent {
    pub(super) message: Message,
    pub(super) raw_payload: Option<Bytes>,
    pub(super) prepared: Option<Arc<PreparedExecution>>,
}

pub(super) struct Socket {
    writes: mpsc::Sender<Write>,
    events: mpsc::Receiver<Result<SocketEvent, std::io::Error>>,
    cancel: CancellationToken,
}
impl Drop for Socket {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
impl Socket {
    pub(super) fn is_closed(&self) -> bool {
        self.cancel.is_cancelled()
    }
    pub(super) async fn send(&mut self, message: Message) -> Result<(), ExecutionError> {
        self.write(message, None).await
    }
    pub(super) async fn send_turn(
        &mut self,
        message: Message,
        prepared: PreparedExecution,
    ) -> Result<(), ExecutionError> {
        self.write(message, Some(prepared)).await
    }
    async fn write(
        &mut self,
        message: Message,
        prepared: Option<PreparedExecution>,
    ) -> Result<(), ExecutionError> {
        let (ack, result) = oneshot::channel();
        tokio::select! { _ = self.cancel.cancelled()=>return Err(super::super::streaming::truncation()), sent=self.writes.send(Write { message, prepared, ack })=>sent.map_err(|_|super::super::streaming::truncation())? };
        tokio::select! { _ = self.cancel.cancelled()=>Err(super::super::streaming::truncation()), result=result=>result.map_err(|_|super::super::streaming::truncation())? }
    }
    pub(super) async fn next(&mut self) -> Option<Result<SocketEvent, std::io::Error>> {
        self.events.recv().await
    }
}
struct TrackedTurn {
    prepared: Arc<PreparedExecution>,
    request: Value,
    parent: Option<String>,
    items: OutputItems,
    task: Option<crate::core::execution::ExecutionTask>,
    input: Option<WebsocketInput>,
    emitted: bool,
    bootstrap: super::super::streaming::Bootstrap,
    receipt: Option<super::super::session_instructions::Receipt>,
}
impl TrackedTurn {
    fn new(
        prepared: PreparedExecution,
        task: Option<crate::core::execution::ExecutionTask>,
    ) -> Self {
        let request = serde_json::from_slice(&prepared.translated_payload).unwrap_or(Value::Null);
        let wire: Value = serde_json::from_slice(&prepared.request.body).unwrap_or(Value::Null);
        let parent = wire["previous_response_id"].as_str().map(str::to_owned);
        let bootstrap = super::super::streaming::Bootstrap::new(&prepared);
        // Retained turns have no handshake. Never inherit connection or arbitrary error-frame headers.
        if let Some(observation) = &prepared.observation {
            observation.observe_response_headers_if_missing(&HeaderMap::new());
        }
        Self {
            prepared: Arc::new(prepared),
            request,
            parent,
            items: OutputItems::default(),
            bootstrap,
            receipt: None,
            task,
            input: None,
            emitted: false,
        }
    }
    async fn finish(self, failed: bool, uncertain: bool) -> crate::runtime::Result<()> {
        if let Some(observation) = &self.prepared.observation {
            if uncertain {
                observation.mark_accepted();
            }
            if failed {
                observation.mark_failed();
            }
        }
        if let Some(task) = self.task {
            task.finish_turn(failed).await
        } else {
            Ok(())
        }
    }
}
#[derive(Default)]
struct DuplexState {
    observer: Option<Arc<PreparedExecution>>,
    duplex: bool,
    pending: VecDeque<TrackedTurn>,
    submitted: VecDeque<TrackedTurn>,
    accepted: VecDeque<(String, TrackedTurn)>,
    active: BTreeMap<String, TrackedTurn>,
    settings: VecDeque<(String, PreparedExecution)>,
    latest: String,
    automatic: std::collections::HashSet<String>,
    waiting_parent: Option<String>,
    socket_id: u64,
    instruction_chain: Arc<super::super::session_instructions::Chain>,
}
impl DuplexState {
    fn parent(&self, id: &str) -> Option<PreparedExecution> {
        let id = if id.is_empty() { &self.latest } else { id };
        self.active
            .get(id)
            .map(|turn| turn.prepared.as_ref().clone())
            .or_else(|| {
                self.settings
                    .iter()
                    .rev()
                    .find(|(candidate, _)| candidate == id)
                    .map(|(_, prepared)| prepared.clone())
            })
    }
    fn ready_for_create(&self) -> bool {
        self.submitted.is_empty()
            && self.active.is_empty()
            && self.automatic.is_empty()
            && (self.accepted.is_empty() || self.waiting_parent.is_some())
    }
    fn track(
        &mut self,
        prepared: PreparedExecution,
        task: Option<crate::core::execution::ExecutionTask>,
        wire: &mut Value,
    ) -> Result<TrackedTurn, ExecutionError> {
        let receipt = if let Some(crate::providers::PreparedState::Codex(frozen)) = &prepared.state
        {
            Some(
                self.instruction_chain
                    .sent(self.socket_id, &frozen.instruction_turn, wire)?,
            )
        } else {
            None
        };
        let mut turn = TrackedTurn::new(prepared, task);
        if !self.duplex || self.observer.is_none() {
            self.observer = Some(turn.prepared.clone());
        }
        turn.receipt = receipt;
        Ok(turn)
    }
}
async fn send_control(
    sink: &mut SplitSink<WebSocket, Message>,
    session: &Session,
    state: &AsyncMutex<DuplexState>,
    control: Control,
    cancel: &CancellationToken,
) -> (
    oneshot::Sender<Result<WebsocketInputDisposition, ExecutionError>>,
    Result<WebsocketInputDisposition, ExecutionError>,
) {
    let result = async {
        if let Some(authorize) = control.authorize { authorize(session.credential_id.clone(), session.caller_scope.clone()).await?; }
        let value: Value = serde_json::from_slice(&control.payload).map_err(|error|request_error(StatusCode::BAD_REQUEST,error.to_string()))?;
        let kind = value["type"].as_str().unwrap_or("");
        let bytes = if kind == "response.interrupt" {
            let state = session.control_state.lock().unwrap_or_else(|error|error.into_inner());
            let target = value["response_id"].as_str().unwrap_or("");
            if target.is_empty() || target != state.0 || state.1.contains(target) { return Err(request_error(StatusCode::BAD_REQUEST,"no matching active upstream response")); }
            control.payload
        } else {
            let runtime = session.runtime.lock().unwrap_or_else(|error|error.into_inner()).clone().ok_or_else(||request_error(StatusCode::CONFLICT,"no active upstream websocket"))?;
            let supplied = control.context.ok_or_else(||request_error(StatusCode::BAD_REQUEST,"missing trusted websocket caller"))?;
            let accessible = runtime.access(&supplied).await?;
            if runtime.retirement.is_cancelled() || !accessible {
                if kind == "response.steer" { return Err(request_error(StatusCode::FORBIDDEN,"websocket credential is no longer enabled or in scope")); }
                let request = control.request.ok_or_else(||request_error(StatusCode::BAD_REQUEST,"missing original websocket request"))?;
                runtime.retirement.cancel();
                return Ok(WebsocketInputDisposition::Handoff(vec![WebsocketInput::new(request, supplied)]));
            }
            let state_guard = state.lock().await;
            if state_guard.pending.len() + state_guard.submitted.len() + state_guard.accepted.len() >= 16 { return Err(request_error(StatusCode::TOO_MANY_REQUESTS,"too many outstanding response.create requests")); }
            let parent_id = value["previous_response_id"].as_str().unwrap_or("");
            if kind != "response.steer" && state_guard.waiting_parent.as_deref().is_some_and(|waiting| waiting != parent_id && !(kind == "response.append" && parent_id.is_empty() && waiting == state_guard.latest)) {
                return Err(request_error(StatusCode::BAD_REQUEST,"response.create must continue the response waiting for required input"));
            }
            let parent = state_guard.parent(parent_id).ok_or_else(||request_error(StatusCode::CONFLICT,"upstream websocket replay requires full context"))?;
            if let Some(crate::providers::PreparedState::Codex(frozen)) = &parent.state
                && let Some(request) = &control.request
                && !frozen.instruction_turn.allows_control(request, &supplied)
            { return Err(request_error(StatusCode::BAD_REQUEST, "websocket session instruction scope changed")); }
            let mut payload = control.payload;
            if kind == "response.append" && parent_id.is_empty() {
                let mut value = value.clone(); value["previous_response_id"] = json!(state_guard.latest);
                payload = serde_json::to_vec(&value).map_err(|error|request_error(StatusCode::BAD_REQUEST,error.to_string()))?.into();
            }
            drop(state_guard);
            let input = control.request.map(|request| WebsocketInput::new(request, supplied.clone()));
            let (prepared, task) = runtime.prepare_turn(payload, supplied, &parent, kind == "response.steer", cancel.clone()).await?;
            let mut wire: Value = serde_json::from_slice(&prepared.request.body).map_err(|error|request_error(StatusCode::BAD_REQUEST,error.to_string()))?;
            let mut state = state.lock().await;
            let mut turn = state.track(prepared, Some(task), &mut wire)?;
            let bytes = Bytes::from(wire.to_string());
            turn.input = input;
            if kind == "response.steer" { state.submitted.push_back(turn); } else { state.pending.push_back(turn); }
            bytes
        };
        let payload = std::str::from_utf8(&bytes).map_err(|error|request_error(StatusCode::BAD_REQUEST,error.to_string()))?;
        tokio::select! { _ = cancel.cancelled()=>Err(cancelled()), result=sink.send(Message::text(payload))=>result.map(|_|WebsocketInputDisposition::Forwarded).map_err(|error|request_error(StatusCode::BAD_GATEWAY,error.to_string())) }
    }.await;
    (control.ack, result)
}

pub(super) fn drive_socket(socket: WebSocket, session: Arc<Session>) -> Socket {
    let (mut sink, mut source) = socket.split();
    let cancel = session.cancel.child_token();
    let (writes, mut write_rx) = mpsc::channel::<Write>(16);
    let (controls, mut control_rx) = mpsc::channel::<Control>(16);
    let (events, event_rx) = mpsc::channel(4096);
    *session
        .controls
        .lock()
        .unwrap_or_else(|error| error.into_inner()) = Some(controls);
    let runtime = session
        .runtime
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    static NEXT_SOCKET_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let state = Arc::new(AsyncMutex::new(DuplexState {
        socket_id: NEXT_SOCKET_ID.fetch_add(1, Ordering::Relaxed),
        instruction_chain: session.instruction_chain.clone(),
        duplex: runtime.as_ref().is_some_and(|runtime| runtime.duplex),
        ..DuplexState::default()
    }));
    let changed = Arc::new(tokio::sync::Notify::new());
    let shutdown = runtime
        .as_ref()
        .map(|runtime| runtime.shutdown())
        .unwrap_or_default();
    let operation_cancel = runtime
        .as_ref()
        .map(|runtime| runtime.cancel.clone())
        .unwrap_or_default();
    let retirement = runtime
        .as_ref()
        .map(|runtime| runtime.retirement.clone())
        .unwrap_or_default();
    let writer_cancel = cancel.clone();
    let writer_session = session.clone();
    let writer_state = state.clone();
    let writer_shutdown = shutdown.clone();
    let writer_operation = operation_cancel.clone();
    let writer_changed = changed.clone();
    let writer_cutover = runtime
        .as_ref()
        .map(|runtime| runtime.cutover.clone())
        .unwrap_or_default();
    let writer_events = events.clone();
    let writer_runtime = runtime.clone();
    let (writer_done, writer_join) = oneshot::channel();
    let writer = async move {
        let _guard = writer_cancel.clone().drop_guard();
        let mut queued = VecDeque::<Control>::new();
        loop {
            if writer_cutover.is_cancelled() {
                break;
            }
            enum Outgoing {
                Write(Option<Write>),
                Control(Option<Control>),
            }
            let next = if !queued.is_empty() && writer_state.lock().await.ready_for_create() {
                Outgoing::Control(queued.pop_front())
            } else {
                tokio::select! { biased; _ = writer_cutover.cancelled()=>break, _ = writer_cancel.cancelled()=>break, _ = writer_shutdown.cancelled()=>break, _ = writer_operation.cancelled()=>break, _ = writer_changed.notified()=>continue, control=control_rx.recv()=>Outgoing::Control(control), write=write_rx.recv()=>Outgoing::Write(write) }
            };
            match next {
                Outgoing::Write(Some(write)) => {
                    let mut message = write.message;
                    if let Some(prepared) = write.prepared {
                        let mut task = None;
                        if let Some(crate::providers::PreparedState::Codex(prepared_state)) =
                            &prepared.state
                        {
                            if let Some(runtime) = &prepared_state.session_runtime {
                                if let Err(error) = runtime.authorize(&runtime.context()).await {
                                    let _ = write.ack.send(Err(error));
                                    continue;
                                }
                                if runtime.duplex {
                                    task = runtime.take_initial();
                                }
                            }
                        }
                        let mut wire: Value =
                            serde_json::from_slice(&message.into_data()).unwrap_or(Value::Null);
                        let tracked = writer_state.lock().await.track(prepared, task, &mut wire);
                        match tracked {
                            Ok(turn) => {
                                if let Some(observation) = &turn.prepared.observation {
                                    observation.mark_accepted();
                                }
                                writer_state.lock().await.pending.push_back(turn);
                            }
                            Err(error) => {
                                let _ = write.ack.send(Err(error));
                                continue;
                            }
                        }
                        message = Message::text(wire.to_string());
                    }
                    let result = tokio::select! { _ = writer_cancel.cancelled()=>Err(super::super::streaming::truncation()), result=sink.send(message)=>result.map_err(|error| { let mut failure = super::super::streaming::truncation(); failure.message = error.to_string().into(); failure }) };
                    let failed = result.is_err();
                    let _ = write.ack.send(result);
                    if failed {
                        break;
                    }
                }
                Outgoing::Control(Some(mut control)) => {
                    let value: Value =
                        serde_json::from_slice(&control.payload).unwrap_or(Value::Null);
                    let runtime = writer_session
                        .runtime
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .clone();
                    let eligible = if let (Some(runtime), Some(context)) =
                        (&runtime, control.context.as_ref())
                    {
                        match runtime.access(context).await {
                            Ok(accessible) => accessible && !runtime.retirement.is_cancelled(),
                            Err(_) => false,
                        }
                    } else {
                        true
                    };
                    if matches!(
                        value["type"].as_str(),
                        Some("response.create" | "response.append")
                    ) && eligible
                        && !writer_state.lock().await.ready_for_create()
                    {
                        if queued.len() >= 16 {
                            let _ = control.ack.send(Err(request_error(
                                StatusCode::TOO_MANY_REQUESTS,
                                "too many outstanding response.create requests",
                            )));
                        } else {
                            let (ack, result) = oneshot::channel();
                            let previous = std::mem::replace(&mut control.ack, ack);
                            let _ = previous.send(Ok(WebsocketInputDisposition::Forwarded));
                            drop(result);
                            queued.push_back(control);
                        }
                        continue;
                    }
                    let deferred = control.ack.is_closed();
                    let (ack, mut result) = send_control(
                        &mut sink,
                        &writer_session,
                        &writer_state,
                        control,
                        &writer_cancel,
                    )
                    .await;
                    if let Ok(WebsocketInputDisposition::Handoff(inputs)) = &mut result {
                        let mut trigger = std::mem::take(inputs);
                        if deferred {
                            inputs.append(&mut trigger);
                        }
                        for queued in queued.drain(..) {
                            if let (Some(request), Some(context)) = (queued.request, queued.context)
                            {
                                inputs.push(WebsocketInput::new(request, context));
                            }
                        }
                        inputs.append(&mut trigger);
                        if deferred && let Some(runtime) = &runtime {
                            runtime.defer_handoff(std::mem::take(inputs));
                        }
                    }
                    let failed = result
                        .as_ref()
                        .is_err_and(|error| error.status.is_server_error());
                    if deferred {
                        if let Err(error) = &result {
                            let mut body = serde_json::from_slice::<Value>(&error.body).unwrap_or_else(|_|json!({"error":{"type":"invalid_request_error","message":error.message}}));
                            body["type"] = json!("error");
                            body["status"] = json!(error.status.as_u16());
                            if !tokio::select! {
                                _ = writer_cancel.cancelled() => false,
                                result = writer_events.send(Ok(SocketEvent {
                                    message: Message::text(body.to_string()),
                                    prepared: None,
                                    raw_payload: None,
                                })) => result.is_ok(),
                            } {
                                break;
                            }
                        }
                    }
                    if let Err(Ok(WebsocketInputDisposition::Handoff(inputs))) = ack.send(result)
                        && let Some(runtime) = &runtime
                    {
                        runtime.defer_handoff(inputs);
                    }
                    if failed {
                        break;
                    }
                }
                _ => break,
            }
        }
        if let Some(runtime) = writer_session
            .runtime
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
        {
            runtime.defer_handoff(
                queued
                    .into_iter()
                    .filter_map(|control| {
                        Some(WebsocketInput::new(control.request?, control.context?))
                    })
                    .collect(),
            );
        }
        while let Ok(control) = control_rx.try_recv() {
            let _ = control.ack.send(Ok(WebsocketInputDisposition::Forwarded));
            if let (Some(request), Some(context)) = (control.request, control.context) {
                if let Some(runtime) = &writer_runtime {
                    runtime.defer_handoff(vec![WebsocketInput::new(request, context)]);
                }
            }
        }
        let _ =
            tokio::select! { result=sink.close()=>result, _ = writer_cancel.cancelled()=>Ok(()) };
        let _ = writer_done.send(());
        Ok(())
    };
    if let Some(runtime) = &runtime {
        runtime.spawn(writer);
    } else {
        tokio::spawn(writer);
    }
    if let Some(runtime) = &runtime {
        runtime.reader_started();
    }
    let reader_cancel = cancel.clone();
    let reader_runtime = runtime.clone();
    let reader_writes = writes.clone();
    let reader = async move {
        let mut failure = None;
        let mut retirement_seen = false;
        loop {
            if retirement_seen {
                let state = state.lock().await;
                if state.pending.is_empty()
                    && state.submitted.is_empty()
                    && state.accepted.is_empty()
                    && state.active.is_empty()
                {
                    break;
                }
            }
            let message = tokio::select! { biased; _ = reader_cancel.cancelled()=>None, _ = shutdown.cancelled()=>None, _ = operation_cancel.cancelled()=>None, _ = retirement.cancelled(), if !retirement_seen => {retirement_seen=true;continue;}, message=source.next()=>message };
            let Some(message) = message else {
                break;
            };
            let message = match message {
                Ok(message) => message,
                Err(error) => {
                    failure = Some(error.to_string());
                    break;
                }
            };
            if let Message::Ping(payload) = message {
                let (ack, _) = oneshot::channel();
                if !tokio::select! { _ = reader_cancel.cancelled()=>false, sent=reader_writes.send(Write { message: Message::Pong(payload), prepared: None, ack })=>sent.is_ok() }
                {
                    break;
                }
                continue;
            }
            if matches!(message, Message::Close(_)) {
                break;
            }
            if message.to_text().is_err() {
                continue;
            }
            let text_frame = matches!(&message, Message::Text(_));
            let raw_payload = message.into_data();
            let value = serde_json::from_slice::<Value>(&raw_payload).ok();
            let observer = state.lock().await.observer.clone();
            if text_frame
                && let Some(prepared) = observer
                && let Some(observer) = prepared
                    .observation
                    .as_ref()
                    .and_then(|o| o.websocket_observer())
            {
                observer
                    .observe(
                        &prepared.upstream_model,
                        &prepared.source_format,
                        &prepared.metadata,
                        &raw_payload,
                        value
                            .as_ref()
                            .and_then(|value| value["type"].as_str())
                            .unwrap_or(""),
                    )
                    .await;
            }
            let Some(mut value) = value else {
                continue;
            };
            super::super::streaming::normalize_event(&mut value);
            let kind = value["type"].as_str().unwrap_or("").to_owned();
            let id = value["response"]["id"]
                .as_str()
                .or_else(|| value["response_id"].as_str())
                .unwrap_or("")
                .to_owned();
            let mut finished = None;
            let mut superseded = Vec::new();
            let mut event_prepared = None;
            {
                let mut state = state.lock().await;
                if kind == "response.steer.accepted" {
                    if let Some(turn) = state.submitted.pop_front() {
                        state.accepted.push_back((
                            value["steer"]["id"].as_str().unwrap_or("").to_owned(),
                            turn,
                        ));
                    }
                } else if kind == "response.steer.failed" {
                    let steer_id = value["steer"]["id"].as_str().unwrap_or("");
                    let parent = value["steer"]["previous_response_id"]
                        .as_str()
                        .unwrap_or(&state.latest)
                        .to_owned();
                    finished = if let Some(index) =
                        state.accepted.iter().position(|(id, _)| id == steer_id)
                    {
                        state.accepted.remove(index).map(|(_, turn)| (turn, false))
                    } else {
                        state
                            .submitted
                            .iter()
                            .position(|turn| {
                                turn.parent
                                    .as_deref()
                                    .is_none_or(|id| id.is_empty() || id == parent)
                            })
                            .and_then(|index| state.submitted.remove(index))
                            .map(|turn| (turn, false))
                    };
                } else if kind == "response.steer.pending" {
                    state.waiting_parent = Some(
                        value["steer"]["previous_response_id"]
                            .as_str()
                            .unwrap_or(&state.latest)
                            .to_owned(),
                    );
                } else if kind == "response.created" {
                    let automatic = state.pending.is_empty();
                    let parent = value["response"]["previous_response_id"]
                        .as_str()
                        .unwrap_or(&state.latest)
                        .to_owned();
                    let turn = if let Some(turn) = state.pending.pop_front() {
                        Some(turn)
                    } else {
                        let index = state.accepted.iter().position(|(_, turn)| {
                            turn.parent
                                .as_deref()
                                .is_none_or(|id| id.is_empty() || id == parent)
                        });
                        index.and_then(|index| state.accepted.remove(index).map(|(_, turn)| turn))
                    };
                    let Some(turn) = turn else {
                        failure = Some("automatic successor has no admitted operation".to_owned());
                        break;
                    };
                    if automatic {
                        state.automatic.insert(id.clone());
                    }
                    let mut index = 0;
                    while index < state.accepted.len() {
                        if state.accepted[index]
                            .1
                            .parent
                            .as_deref()
                            .is_none_or(|id| id.is_empty() || id == parent)
                        {
                            if let Some((_, turn)) = state.accepted.remove(index) {
                                superseded.push(turn);
                            }
                        } else {
                            index += 1;
                        }
                    }
                    state.waiting_parent = None;
                    if let Some(observation) = &turn.prepared.observation {
                        observation.mark_accepted();
                    }
                    state.latest.clone_from(&id);
                    state
                        .settings
                        .push_back((id.clone(), turn.prepared.as_ref().clone()));
                    if state.settings.len() > 16 {
                        state.settings.pop_front();
                    }
                    state.active.insert(id.clone(), turn);
                    session
                        .control_state
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .0
                        .clone_from(&id);
                }
                if !kind.starts_with("response.steer.") {
                    let event_id = if id.is_empty() {
                        state.latest.clone()
                    } else {
                        id.clone()
                    };
                    if matches!(kind.as_str(), "codex.rate_limits" | "error")
                        && let Some(observer) = state
                            .active
                            .get(&event_id)
                            .or_else(|| state.pending.front())
                            .and_then(|turn| turn.prepared.observation.as_ref())
                    {
                        let headers = super::super::quota::event_headers(&value);
                        if !headers.is_empty() {
                            observer.merge_response_headers(headers);
                        }
                    }
                    if let Some(turn) = state.active.get_mut(&event_id) {
                        event_prepared = Some(turn.prepared.clone());
                        if let Some(receipt) = &mut turn.receipt {
                            receipt.observe(&value);
                        }
                        if let Some(task) = &turn.task {
                            task.capture_websocket_event(&raw_payload);
                        }
                        turn.items.observe(
                            &value,
                            &turn.request,
                            turn.prepared.observation.as_ref(),
                        );
                        let error = super::super::streaming::rejection(
                            &turn.prepared,
                            &value,
                            &HeaderMap::new(),
                            &turn.items,
                        );
                        if turn.bootstrap.active && turn.bootstrap.over_budget(&raw_payload, true) {
                            turn.bootstrap.active = false;
                            turn.emitted = true;
                        }
                        if let Some(error) = &error {
                            if let Err(error) = super::super::streaming::invalidate_replay(
                                &turn.prepared,
                                error,
                                &reader_cancel,
                            )
                            .await
                            {
                                failure = Some(error.to_string());
                                break;
                            }
                            if turn.items.empty_incomplete(&value) {
                                value = json!({"type":"error","status":error.status.as_u16(),"error":{"message":error.message,"type":"server_error"}});
                            }
                        } else {
                            turn.bootstrap
                                .hold(Some(&value), &raw_payload, Vec::new(), true);
                            turn.emitted |= !turn.bootstrap.active;
                        }
                        if matches!(
                            kind.as_str(),
                            "response.completed"
                                | "response.incomplete"
                                | "response.failed"
                                | "error"
                        ) {
                            if let Some(observation) = &turn.prepared.observation {
                                if matches!(kind.as_str(), "response.failed" | "error") {
                                    observation.mark_failed();
                                }
                            }
                            turn.items.fill_terminal_output(&mut value);
                            if let Err(error) = super::super::streaming::record_replay(
                                &turn.prepared,
                                &value,
                                &reader_cancel,
                            )
                            .await
                            {
                                failure = Some(error.to_string());
                                break;
                            }
                            finished = state.active.remove(&event_id).map(|turn| (turn, false));
                            state.automatic.remove(&event_id);
                            let mut control = session
                                .control_state
                                .lock()
                                .unwrap_or_else(|error| error.into_inner());
                            if control.0 == event_id {
                                control.0.clear();
                            }
                            control.1.insert(event_id);
                        }
                    } else if matches!(
                        kind.as_str(),
                        "error" | "response.failed" | "response.completed" | "response.incomplete"
                    ) {
                        if let Some(mut turn) = state.pending.pop_front() {
                            event_prepared = Some(turn.prepared.clone());
                            turn.items.observe(
                                &value,
                                &turn.request,
                                turn.prepared.observation.as_ref(),
                            );
                            if let Some(receipt) = &mut turn.receipt {
                                receipt.observe(&value);
                            }
                            let error = super::super::streaming::rejection(
                                &turn.prepared,
                                &value,
                                &HeaderMap::new(),
                                &turn.items,
                            );
                            if let Some(error) = &error {
                                if let Err(error) = super::super::streaming::invalidate_replay(
                                    &turn.prepared,
                                    error,
                                    &reader_cancel,
                                )
                                .await
                                {
                                    failure = Some(error.to_string());
                                    break;
                                }
                                if turn.items.empty_incomplete(&value) {
                                    value = json!({"type":"error","status":error.status.as_u16(),"error":{"message":error.message,"type":"server_error"}});
                                }
                            }
                            if let Some(observation) = &turn.prepared.observation {
                                observation.mark_accepted();
                            }
                            turn.items.fill_terminal_output(&mut value);
                            if let Err(error) = super::super::streaming::record_replay(
                                &turn.prepared,
                                &value,
                                &reader_cancel,
                            )
                            .await
                            {
                                failure = Some(error.to_string());
                                break;
                            }
                            finished = Some((turn, false));
                        }
                    }
                }
            }
            for turn in superseded {
                if let Err(error) = turn.finish(false, false).await {
                    failure.get_or_insert(error.to_string());
                }
            }
            if failure.is_some() {
                break;
            }
            if let Some((mut turn, uncertain)) = finished {
                if let (Some(runtime), Some(input), Some(mut error)) = (
                    reader_runtime.as_ref(),
                    turn.input.as_ref(),
                    super::super::errors::terminal(
                        &value,
                        super::super::streaming::model_level_cooling(&turn.prepared),
                    ),
                ) && !turn.emitted
                    && (!turn.bootstrap.active || turn.bootstrap.retry(&mut error))
                    && runtime.can_reject_turn(input, &error)
                    && !uncertain
                {
                    runtime.cutover.cancel();
                    error.accepted = true;
                    error.replay = crate::core::ReplayDisposition::StructuredRejection;
                    if let Some(observation) = &turn.prepared.observation {
                        observation.mark_failed();
                    }
                    if let (Some(input), Some(task)) = (turn.input.take(), turn.task.take()) {
                        if let Err(error) = runtime.reject_turn(input, task, error).await {
                            failure = Some(error.to_string());
                        }
                        break;
                    }
                }
                if let Err(error) = turn
                    .finish(
                        matches!(
                            kind.as_str(),
                            "response.failed" | "error" | "response.steer.failed"
                        ),
                        uncertain,
                    )
                    .await
                {
                    failure = Some(error.to_string());
                    break;
                }
            }
            changed.notify_one();
            if let Some(turn) = state.lock().await.pending.front_mut() {
                turn.emitted |= !turn.bootstrap.active;
            }
            let message = if kind.starts_with("response.steer.") {
                let Ok(raw_text) = std::str::from_utf8(&raw_payload) else {
                    continue;
                };
                Message::text(raw_text)
            } else {
                Message::text(value.to_string())
            };
            let event = SocketEvent {
                message,
                raw_payload: Some(raw_payload),
                prepared: event_prepared,
            };
            if !tokio::select! {
                _ = reader_cancel.cancelled() => false,
                _ = operation_cancel.cancelled() => false,
                _ = shutdown.cancelled() => false,
                sent = events.send(Ok(event)) => sent.is_ok(),
            } {
                break;
            }
        }
        let deliberate_cancel = reader_cancel.is_cancelled()
            || operation_cancel.is_cancelled()
            || shutdown.is_cancelled()
            || session.cancel.is_cancelled();
        reader_cancel.cancel();
        let _ = writer_join.await;
        let mut state = state.lock().await;
        let mut remaining = std::mem::take(&mut state.pending);
        remaining.extend(std::mem::take(&mut state.submitted));
        remaining.extend(
            std::mem::take(&mut state.accepted)
                .into_iter()
                .map(|(_, turn)| turn),
        );
        remaining.extend(std::mem::take(&mut state.active).into_values());
        drop(state);
        if !deliberate_cancel && !remaining.is_empty() {
            failure.get_or_insert_with(|| super::super::streaming::truncation().to_string());
        }
        for turn in remaining {
            if !deliberate_cancel && let Some(observer) = &turn.prepared.observation {
                observer.record_failure(Arc::new(super::super::streaming::truncation()));
            }
            if let Err(error) = turn.finish(true, true).await {
                failure.get_or_insert(error.to_string());
            }
        }
        session.active.store(false, Ordering::Release);
        // A body may be stalled; reporting completion must not depend on delivery.
        if let Some(runtime) = reader_runtime {
            runtime.reader_drained();
        }
        if let Some(failure) = failure {
            let _ = events.try_send(Err(std::io::Error::other(failure.clone())));
            return Err(crate::runtime::RuntimeError::Storage(failure));
        }
        Ok(())
    };
    if let Some(runtime) = &runtime {
        runtime.spawn(reader);
    } else {
        tokio::spawn(reader);
    }
    Socket {
        writes,
        events: event_rx,
        cancel,
    }
}
