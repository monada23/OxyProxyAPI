use super::*;
use crate::{plugin::interceptors::WebsocketResponseObserver, transport::WebSocketUpgrade};
use futures_util::{SinkExt, StreamExt, stream};
use serde_json::json;
use std::{
    fmt,
    sync::atomic::{AtomicBool, Ordering},
};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard, mpsc, oneshot};
use tokio::time::Instant;
use wreq::ws::{WebSocket, message::Message};

struct Control {
    payload: Bytes,
    ack: oneshot::Sender<Result<(), String>>,
}
struct Write {
    message: Message,
    ack: oneshot::Sender<Result<(), String>>,
}
struct Socket {
    writes: mpsc::Sender<Write>,
    events: mpsc::Receiver<Result<Bytes, String>>,
    cancel: CancellationToken,
}
impl Drop for Socket {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}
impl Socket {
    async fn send(
        &self,
        message: Message,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        let (ack, result) = oneshot::channel();
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(cancelled()),
            _ = self.cancel.cancelled() => return Err(error(StatusCode::BAD_GATEWAY, "xAI websocket closed")),
            sent = self.writes.send(Write { message, ack }) => sent.map_err(|_| error(StatusCode::BAD_GATEWAY, "xAI websocket closed"))?,
        }
        tokio::select! {
            _ = cancel.cancelled() => Err(cancelled()),
            result = result => result.map_err(|_| error(StatusCode::BAD_GATEWAY, "xAI websocket closed"))?.map_err(|e| error(StatusCode::BAD_GATEWAY, e)),
        }
    }
}
struct Connection {
    socket: Option<Socket>,
    headers: HeaderMap,
    target: Option<(String, Arc<str>, u64, ProxyConfig)>,
    ids: HashMap<String, String>,
    sequence: u64,
    transcript: Vec<Value>,
    compacted: bool,
    last_used: Instant,
}
pub(super) struct Session {
    connection: Arc<AsyncMutex<Connection>>,
    controls: mpsc::Sender<Control>,
    control_rx: Arc<AsyncMutex<mpsc::Receiver<Control>>>,
    active: AtomicBool,
    active_ids: Mutex<(String, String)>,
    pub cancel: CancellationToken,
    credential_id: Mutex<Arc<str>>,
}
pub(super) struct Reservation {
    session: Arc<Session>,
    connection: Mutex<Option<OwnedMutexGuard<Connection>>>,
    retained: bool,
    downstream_previous: Mutex<String>,
    input: Mutex<Vec<Value>>,
    reset: AtomicBool,
}
impl fmt::Debug for Reservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("XaiReservation")
            .field("retained", &self.retained)
            .finish_non_exhaustive()
    }
}
impl Reservation {
    pub fn prepare(&self, body: &mut Value, source: &Value) -> Result<(), ExecutionError> {
        let guard = self.connection.lock().unwrap_or_else(|e| e.into_inner());
        let connection = guard
            .as_ref()
            .ok_or_else(|| error(StatusCode::CONFLICT, "xAI websocket reservation consumed"))?;
        let previous = source
            .get("previous_response_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        *self
            .downstream_previous
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = previous.into();
        let mut replayed = false;
        if !previous.is_empty() {
            let mapped = connection
                .ids
                .get(previous)
                .map(String::as_str)
                .unwrap_or(previous);
            if mapped.is_empty() {
                prepend_transcript(body, &connection.transcript);
                body.as_object_mut().unwrap().remove("previous_response_id");
                replayed = true;
            } else {
                body["previous_response_id"] = json!(mapped);
                body.as_object_mut().unwrap().remove("instructions");
            }
        } else if source.get("type").and_then(Value::as_str) == Some("response.append")
            && connection.compacted
        {
            prepend_transcript(body, &connection.transcript);
            replayed = true;
        }
        self.reset.store(
            body.get("previous_response_id")
                .and_then(Value::as_str)
                .is_none_or(|s| s.trim().is_empty())
                && (source.get("type").and_then(Value::as_str) != Some("response.append")
                    || replayed),
            Ordering::Relaxed,
        );
        *self.input.lock().unwrap_or_else(|e| e.into_inner()) = body
            .get("input")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        Ok(())
    }
    pub fn prepare_compaction(
        &self,
        body: &mut Value,
        source: &Value,
    ) -> Result<(), ExecutionError> {
        let guard = self.connection.lock().unwrap_or_else(|e| e.into_inner());
        let connection = guard
            .as_ref()
            .ok_or_else(|| error(StatusCode::CONFLICT, "xAI websocket reservation consumed"))?;
        if !connection.transcript.is_empty() {
            body["input"] = json!(connection.transcript);
            body.as_object_mut().unwrap().remove("previous_response_id");
            return Ok(());
        }
        if body
            .get("input")
            .and_then(Value::as_array)
            .is_some_and(|items| !items.is_empty())
        {
            body.as_object_mut().unwrap().remove("previous_response_id");
            return Ok(());
        }
        let previous = source
            .get("previous_response_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        let mapped = connection
            .ids
            .get(previous)
            .map(String::as_str)
            .unwrap_or(previous);
        if mapped.is_empty() {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "xai websocket compaction context is empty",
            ));
        }
        body["previous_response_id"] = json!(mapped);
        Ok(())
    }
    pub fn complete_compaction(
        &self,
        response_id: String,
        item: Value,
    ) -> Result<(), ExecutionError> {
        let mut guard = self.connection.lock().unwrap_or_else(|e| e.into_inner());
        let connection = guard
            .as_mut()
            .ok_or_else(|| error(StatusCode::CONFLICT, "xAI websocket reservation consumed"))?;
        connection.transcript = vec![item];
        connection.compacted = true;
        connection.ids.insert(response_id, String::new());
        connection.last_used = Instant::now();
        Ok(())
    }
}
fn prepend_transcript(body: &mut Value, prefix: &[Value]) {
    let mut input = prefix.to_vec();
    if let Some(current) = body.get("input").and_then(Value::as_array) {
        input.extend(current.iter().cloned());
    }
    body["input"] = json!(input);
}
struct Turn {
    connection: OwnedMutexGuard<Connection>,
    session: Arc<Session>,
    retained: bool,
    terminal: bool,
    downstream_previous: String,
    upstream_previous: String,
    upstream_id: String,
    downstream_id: String,
    input: Vec<Value>,
    reset: bool,
    warmup: bool,
    patch_active: bool,
    output: BTreeMap<i64, Value>,
    fallback: Vec<Value>,
    capture: Option<crate::logging::AttemptCapture>,
    observer: Option<ObservedTurn>,
}
struct ObservedTurn {
    hook: WebsocketResponseObserver,
    model: Arc<str>,
    source_format: Arc<str>,
    metadata: BTreeMap<String, Value>,
}
impl Drop for Turn {
    fn drop(&mut self) {
        self.session.active.store(false, Ordering::Release);
        self.connection.last_used = Instant::now();
        if !self.terminal || !self.retained {
            self.connection.socket.take();
        }
        *self
            .session
            .active_ids
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = (String::new(), String::new());
    }
}
impl XaiProvider {
    pub(super) async fn reserve_websocket(
        &self,
        handshake: &PreparedRequest,
        credential: &CredentialSnapshot,
        context: &RequestContext,
        request: &ExecutionRequest,
        cancel: &CancellationToken,
    ) -> Result<Reservation, ExecutionError> {
        let explicit = replay::explicit_session(request, context);
        let retained = context
            .execution_session_id
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        let key: Arc<str> = explicit
            .map(Arc::from)
            .unwrap_or_else(|| Arc::from(context.request_id.to_string()));
        let session = {
            let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            sessions.retain(|_, s| {
                if s.cancel.is_cancelled() {
                    return false;
                }
                if let Ok(c) = s.connection.try_lock() {
                    if c.last_used.elapsed() >= Duration::from_secs(86400) {
                        s.cancel.cancel();
                        return false;
                    }
                }
                true
            });
            let create = || {
                let (tx, rx) = mpsc::channel(16);
                Arc::new(Session {
                    connection: Arc::new(AsyncMutex::new(Connection {
                        socket: None,
                        headers: HeaderMap::new(),
                        target: None,
                        ids: HashMap::new(),
                        sequence: 0,
                        transcript: Vec::new(),
                        compacted: false,
                        last_used: Instant::now(),
                    })),
                    controls: tx,
                    control_rx: Arc::new(AsyncMutex::new(rx)),
                    active: AtomicBool::new(false),
                    active_ids: Mutex::new((String::new(), String::new())),
                    cancel: CancellationToken::new(),
                    credential_id: Mutex::new(credential.id.clone()),
                })
            };
            if explicit.is_some() {
                sessions.entry(key).or_insert_with(create).clone()
            } else {
                create()
            }
        };
        let mut connection = tokio::select! {
            _ = cancel.cancelled() => return Err(cancelled()),
            _ = session.cancel.cancelled() => return Err(cancelled()),
            guard = session.connection.clone().lock_owned() => guard,
        };
        let target = (
            handshake.url.to_string(),
            credential.id.clone(),
            credential.credential_version,
            proxy(handshake, credential),
        );
        if connection.target.as_ref() != Some(&target) {
            let changed = connection.target.is_some();
            connection.socket.take();
            connection.target = Some(target);
            if changed {
                for value in connection.ids.values_mut() {
                    value.clear();
                }
            }
            *session
                .credential_id
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = credential.id.clone();
        }
        if connection
            .socket
            .as_ref()
            .is_some_and(|socket| socket.cancel.is_cancelled())
        {
            connection.socket.take();
        }
        Ok(Reservation {
            session,
            connection: Mutex::new(Some(connection)),
            retained,
            downstream_previous: Mutex::new(String::new()),
            input: Mutex::new(Vec::new()),
            reset: AtomicBool::new(true),
        })
    }
    async fn connect(
        &self,
        handshake: &PreparedRequest,
        connection: &mut Connection,
        session: &Arc<Session>,
        cancel: &CancellationToken,
        capture: Option<&crate::logging::AttemptCapture>,
    ) -> Result<(), ExecutionError> {
        let proxy = connection
            .target
            .as_ref()
            .map(|t| t.3.clone())
            .unwrap_or(ProxyConfig::Inherit);
        let request = crate::transport::request_from_prepared(
            handshake,
            TransportProfile::Standard,
            proxy,
            ConnectionPool::Shared,
            vec![],
        );
        match self
            .transport
            .websocket(request, cancel.clone())
            .await
            .map_err(|e| {
                capture::error(capture, &e.to_string());
                error(StatusCode::BAD_GATEWAY, e.to_string())
            })? {
            WebSocketUpgrade::Connected { socket, headers } => {
                if let Some(capture) = capture {
                    let _ = capture.response_metadata(101, &headers);
                }
                connection.socket = Some(drive_socket(socket, session.clone()));
                connection.headers = headers;
                Ok(())
            }
            WebSocketUpgrade::Rejected(response) => {
                if let Some(capture) = capture {
                    let _ = capture.response_metadata(response.status.as_u16(), &response.headers);
                    let _ = capture.record_error("upstream websocket handshake rejected");
                }
                let status = response.status;
                let headers = response.headers;
                let body = collect(response.body, cancel).await?;
                if let Some(capture) = capture {
                    let _ = capture.append_response_chunk(&body);
                }
                Err(response::status_error(status, headers, body, false))
            }
        }
    }
    pub(super) async fn execute_websocket(
        &self,
        prepared: PreparedExecution,
        state: Arc<PreparedState>,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let reservation = state.reservation.as_ref().ok_or_else(|| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "missing frozen xAI websocket reservation",
            )
        })?;
        let mut connection = reservation
            .connection
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| error(StatusCode::CONFLICT, "xAI websocket turn already executed"))?;
        let handshake = state.websocket_request.as_ref().ok_or_else(|| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "missing frozen xAI websocket handshake",
            )
        })?;
        let required =
            prepared.metadata.get("required_upstream_websocket") == Some(&Value::Bool(true));
        if required && connection.socket.is_none() {
            return Err(error(
                StatusCode::CONFLICT,
                "upstream websocket replay requires full context",
            ));
        }
        let mut capture_request = handshake.clone();
        capture_request.body = prepared.request.body.clone();
        let mut capture = capture::begin(
            &context,
            &capture_request,
            &credential,
            true,
            connection
                .socket
                .as_ref()
                .map(|_| prepared.request.body.as_ref()),
        );
        if connection.socket.is_none() {
            self.connect(
                handshake,
                &mut connection,
                &reservation.session,
                &cancel,
                capture.as_ref(),
            )
            .await?;
        }
        let payload = std::str::from_utf8(&prepared.request.body)
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        if let Err(err) = connection
            .socket
            .as_ref()
            .unwrap()
            .send(Message::text(payload), &cancel)
            .await
        {
            capture::error(capture.as_ref(), &err.to_string());
            connection.socket.take();
            if required {
                return Err(error(
                    StatusCode::CONFLICT,
                    "upstream websocket replay requires full context",
                ));
            }
            if !reservation.retained || cancel.is_cancelled() {
                return Err(err);
            }
            capture = capture::begin(&context, &capture_request, &credential, true, None);
            self.connect(
                handshake,
                &mut connection,
                &reservation.session,
                &cancel,
                capture.as_ref(),
            )
            .await?;
            connection
                .socket
                .as_ref()
                .unwrap()
                .send(Message::text(payload), &cancel)
                .await
                .map_err(|err| {
                    capture::error(capture.as_ref(), &err.to_string());
                    err
                })?;
        }
        if let Some(observer) = prepared.observation.as_ref() {
            observer.mark_accepted();
        }
        reservation.session.active.store(true, Ordering::Release);
        let request: Value = serde_json::from_slice(&prepared.translated_payload)
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        let upstream_previous = request
            .get("previous_response_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let headers = connection.headers.clone();
        let turn = Turn {
            capture,
            observer: prepared
                .observation
                .as_ref()
                .and_then(|o| o.websocket_observer())
                .map(|hook| ObservedTurn {
                    hook,
                    model: prepared.upstream_model.clone(),
                    source_format: prepared.source_format.clone(),
                    metadata: prepared.metadata.clone(),
                }),
            connection,
            session: reservation.session.clone(),
            retained: reservation.retained,
            terminal: false,
            downstream_previous: reservation
                .downstream_previous
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            upstream_previous,
            upstream_id: String::new(),
            downstream_id: String::new(),
            input: reservation
                .input
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            reset: reservation.reset.load(Ordering::Relaxed),
            warmup: request.get("generate").is_some_and(|v| !json_bool(v)),
            patch_active: !state.patch_names.is_empty(),
            output: BTreeMap::new(),
            fallback: Vec::new(),
        };
        let input = stream::unfold(
            (turn, cancel.clone(), false, None),
            |(mut turn, cancel, done, mut pending): (
                Turn,
                CancellationToken,
                bool,
                Option<Value>,
            )| async move {
                if done {
                    return None;
                }
                loop {
                    let mut value = if let Some(value) = pending.take() {
                        value
                    } else {
                        let socket = turn.connection.socket.as_mut()?;
                        let bytes = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => return None,
                            _ = turn.session.cancel.cancelled() => return None,
                            event = socket.events.recv() => match event {
                                Some(Ok(bytes)) => bytes,
                                error => { let message = match error { Some(Err(e)) => e, _ => "xAI websocket closed before terminal event".into() }; capture::error(turn.capture.as_ref(), &message); return Some((Err::<Bytes, std::io::Error>(std::io::Error::other(message)), (turn, cancel, true, None))); }
                            }
                        };
                        if let Some(capture) = turn.capture.as_ref() {
                            let _ = capture.append_response_chunk(&bytes);
                        }
                        let value = serde_json::from_slice::<Value>(&bytes).ok();
                        if let Some(observer) = &turn.observer {
                            let event_type = value
                                .as_ref()
                                .and_then(|value| value["type"].as_str())
                                .unwrap_or("");
                            observer
                                .hook
                                .observe(
                                    &observer.model,
                                    &observer.source_format,
                                    &observer.metadata,
                                    &bytes,
                                    event_type,
                                )
                                .await;
                        }
                        let Some(value) = value else {
                            continue;
                        };
                        value
                    };
                    let upstream = value
                        .pointer("/response/id")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    if !upstream.is_empty() && turn.upstream_id.is_empty() {
                        turn.upstream_id = upstream.to_owned();
                        turn.downstream_id = upstream.to_owned();
                        if turn.connection.ids.contains_key(upstream)
                            || (!turn.upstream_previous.is_empty()
                                && upstream == turn.upstream_previous)
                        {
                            turn.connection.sequence += 1;
                            turn.downstream_id =
                                format!("{upstream}-xai-{}", turn.connection.sequence);
                        }
                        let downstream = turn.downstream_id.clone();
                        let upstream = turn.upstream_id.clone();
                        turn.connection
                            .ids
                            .insert(upstream.clone(), upstream.clone());
                        turn.connection
                            .ids
                            .insert(downstream.clone(), upstream.clone());
                        *turn
                            .session
                            .active_ids
                            .lock()
                            .unwrap_or_else(|e| e.into_inner()) = (upstream, downstream);
                    }
                    let ty = value.get("type").and_then(Value::as_str).unwrap_or("");
                    if value.get("error").is_some_and(|v| !v.is_null())
                        && !matches!(ty, "error" | "response.failed")
                    {
                        let status = [
                            "/status",
                            "/status_code",
                            "/error/code",
                            "/error/status",
                            "/code",
                        ]
                        .iter()
                        .find_map(|p| {
                            value
                                .pointer(p)
                                .and_then(|v| {
                                    v.as_u64()
                                        .or_else(|| v.as_str().and_then(|v| v.parse().ok()))
                                })
                                .filter(|s| (400..=599).contains(s))
                        })
                        .unwrap_or_else(|| {
                            if value
                                .pointer("/error/message")
                                .and_then(Value::as_str)
                                .is_some_and(|m| {
                                    m.contains("\"code\":\"400\"")
                                        || m.contains("Request validation error")
                                })
                            {
                                400
                            } else {
                                500
                            }
                        });
                        value = json!({"type":"error","status":status,"error":value["error"]});
                    }
                    let ty = value.get("type").and_then(Value::as_str).unwrap_or("");
                    if ty == "response.output_item.done" {
                        if let Some(item) = value.get("item") {
                            if let Some(index) = value.get("output_index").and_then(Value::as_i64) {
                                turn.output.insert(index, item.clone());
                            } else {
                                turn.fallback.push(item.clone());
                            }
                        }
                    }
                    let terminal = matches!(ty, "response.completed" | "response.done")
                        || turn.patch_active
                            && matches!(ty, "response.incomplete" | "response.failed");
                    let failure = ty == "error";
                    if turn.warmup && ty == "response.created" {
                        pending = Some(warmup_completed(&value));
                    }
                    if matches!(ty, "response.completed" | "response.done") {
                        if !value
                            .pointer("/response/output")
                            .and_then(Value::as_array)
                            .is_some_and(|items| !items.is_empty())
                        {
                            value["response"]["output"] = json!(
                                turn.output
                                    .values()
                                    .chain(turn.fallback.iter())
                                    .collect::<Vec<_>>()
                            );
                        }
                        if turn.reset {
                            turn.connection.transcript.clear();
                            turn.connection.compacted = false;
                        }
                        let input = std::mem::take(&mut turn.input);
                        turn.connection.transcript.extend(input);
                        if let Some(output) =
                            value.pointer("/response/output").and_then(Value::as_array)
                        {
                            turn.connection.transcript.extend(output.iter().cloned());
                        }
                    }
                    if terminal {
                        turn.terminal = true;
                    }
                    rewrite_ids(
                        &mut value,
                        &turn.upstream_id,
                        &turn.downstream_id,
                        &turn.upstream_previous,
                        &turn.downstream_previous,
                    );
                    let bytes = Bytes::from(format!("data: {value}\n\n"));
                    return Some((Ok(bytes), (turn, cancel, terminal || failure, pending)));
                }
            },
        );
        let mut response = response::http(
            prepared,
            state,
            crate::transport::TransportResponse {
                status: StatusCode::OK,
                headers,
                body: Body::from_stream(input),
            },
            cancel,
        )
        .await?;
        response
            .metadata
            .insert("upstream_websocket".into(), Value::Bool(true));
        Ok(response)
    }
    pub fn close_execution_session(&self, id: &str) {
        let mut sessions = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if id == "*" {
            for session in sessions.values() {
                session.cancel.cancel();
            }
            sessions.clear();
        } else if let Some(session) = sessions.remove(id) {
            session.cancel.cancel();
        }
    }
    pub fn close_auth_execution_sessions(&self, id: &str) {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, session| {
                if session
                    .credential_id
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                    == id
                {
                    session.cancel.cancel();
                    false
                } else {
                    true
                }
            });
    }
    pub async fn interrupt_execution_session(
        &self,
        id: &str,
        payload: Bytes,
        cancel: CancellationToken,
    ) -> Result<(), ExecutionError> {
        let value: Value = serde_json::from_slice(&payload)
            .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
        if !matches!(
            value.get("type").and_then(Value::as_str),
            Some("response.interrupt" | "response.cancel")
        ) {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "expected response.interrupt or response.cancel",
            ));
        }
        let session = self
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned()
            .filter(|s| s.active.load(Ordering::Acquire))
            .ok_or_else(|| error(StatusCode::CONFLICT, "no active upstream websocket"))?;
        let (tx, rx) = oneshot::channel();
        tokio::select! { _ = cancel.cancelled() => return Err(cancelled()), _ = session.cancel.cancelled() => return Err(cancelled()), result = session.controls.send(Control { payload, ack: tx }) => result.map_err(|_| error(StatusCode::CONFLICT, "upstream websocket closed"))? }
        tokio::select! { _ = cancel.cancelled() => Err(cancelled()), result = rx => result.map_err(|_| error(StatusCode::CONFLICT, "upstream websocket closed"))?.map_err(|e| error(StatusCode::BAD_GATEWAY, e)) }
    }
}
// The source reader has a 4096-frame bridge; ping/control service does not depend on body polling.
fn drive_socket(socket: WebSocket, session: Arc<Session>) -> Socket {
    let (mut sink, mut source) = socket.split();
    let (writes, mut write_rx) = mpsc::channel::<Write>(16);
    let (events, event_rx) = mpsc::channel(4096);
    let cancel = session.cancel.child_token();
    let writer_cancel = cancel.clone();
    let writer_session = session.clone();
    tokio::spawn(async move {
        let mut controls = tokio::select! { _ = writer_cancel.cancelled() => return, receiver = writer_session.control_rx.clone().lock_owned() => receiver };
        loop {
            let command = tokio::select! {
                biased;
                _ = writer_cancel.cancelled() => break,
                control = controls.recv() => match control {
                    Some(control) => {
                        let mut value: Value = serde_json::from_slice(&control.payload).unwrap_or(Value::Null);
                        let ids = writer_session.active_ids.lock().unwrap_or_else(|e| e.into_inner()).clone();
                        let target = value.get("response_id").and_then(Value::as_str).unwrap_or("");
                        if !writer_session.active.load(Ordering::Acquire) || (!target.is_empty() && target != ids.0 && target != ids.1) { let _ = control.ack.send(Err("no matching active upstream response".into())); continue; }
                        if !target.is_empty() { value["response_id"] = json!(ids.0); }
                        Write { message: Message::text(value.to_string()), ack: control.ack }
                    }
                    None => break,
                },
                command = write_rx.recv() => match command { Some(command) => command, None => break },
            };
            let result = tokio::select! { _ = writer_cancel.cancelled() => break, result = sink.send(command.message) => result.map_err(|e| e.to_string()) };
            let failed = result.is_err();
            let _ = command.ack.send(result);
            if failed {
                writer_cancel.cancel();
                break;
            }
        }
    });
    let reader_cancel = cancel.clone();
    let reader_writes = writes.clone();
    tokio::spawn(async move {
        loop {
            let event = tokio::select! { _ = reader_cancel.cancelled() => break, event = source.next() => event };
            let event = match event {
                Some(Ok(Message::Ping(payload))) => {
                    let (ack, _) = oneshot::channel();
                    tokio::select! { _ = reader_cancel.cancelled() => break, _ = reader_writes.send(Write { message: Message::Pong(payload), ack }) => {} }
                    continue;
                }
                Some(Ok(Message::Pong(_))) => continue,
                Some(Ok(Message::Text(text))) => {
                    let text = text.trim();
                    if text.is_empty() {
                        continue;
                    }
                    if let Ok(value) = serde_json::from_str::<Value>(text) {
                        if let Some(id) = value
                            .pointer("/response/id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            let mut ids =
                                session.active_ids.lock().unwrap_or_else(|e| e.into_inner());
                            if ids.0.is_empty() {
                                *ids = (id.to_owned(), id.to_owned());
                            }
                        }
                    }
                    Ok(Bytes::copy_from_slice(text.as_bytes()))
                }
                Some(Ok(Message::Binary(_))) => {
                    Err("xai websockets executor: unexpected binary message".into())
                }
                Some(Ok(Message::Close(_))) | None => {
                    Err("xAI websocket closed before terminal event".into())
                }
                Some(Err(err)) => Err(err.to_string()),
            };
            let failed = event.is_err();
            tokio::select! { _ = reader_cancel.cancelled() => break, sent = events.send(event) => if sent.is_err() { break; } }
            if failed {
                break;
            }
        }
        reader_cancel.cancel();
    });
    Socket {
        writes,
        events: event_rx,
        cancel,
    }
}
fn json_bool(value: &Value) -> bool {
    match value {
        Value::Bool(v) => *v,
        Value::String(v) => matches!(v.as_str(), "1" | "t" | "T" | "TRUE" | "true" | "True"),
        Value::Number(n) => n.as_i64().is_some_and(|v| v != 0),
        _ => false,
    }
}
fn warmup_completed(created: &Value) -> Value {
    let mut response = created
        .get("response")
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or_else(|| json!({}));
    response["status"] = json!("completed");
    if response.get("output").is_none() {
        response["output"] = json!([]);
    }
    if response.get("usage").is_none() {
        response["usage"] = json!({"input_tokens":0,"input_tokens_details":{"cached_tokens":0},"output_tokens":0,"output_tokens_details":{"reasoning_tokens":0},"total_tokens":0});
    }
    let mut completed = json!({"type":"response.completed","response":response});
    if let Some(sequence) = created.get("sequence_number").and_then(Value::as_i64) {
        completed["sequence_number"] = json!(sequence + 1);
    }
    completed
}
fn rewrite_ids(
    value: &mut Value,
    upstream: &str,
    downstream: &str,
    upstream_previous: &str,
    downstream_previous: &str,
) {
    match value {
        Value::Object(map) => {
            for (key, value) in map.iter_mut() {
                if let Some(text) = value.as_str() {
                    if matches!(key.as_str(), "id" | "item_id")
                        && !upstream.is_empty()
                        && upstream != downstream
                        && text.contains(upstream)
                    {
                        *value = json!(text.replace(upstream, downstream));
                    } else if key == "previous_response_id"
                        && !upstream_previous.is_empty()
                        && !downstream_previous.is_empty()
                        && text == upstream_previous
                    {
                        *value = json!(downstream_previous);
                    }
                } else {
                    rewrite_ids(
                        value,
                        upstream,
                        downstream,
                        upstream_previous,
                        downstream_previous,
                    );
                }
            }
        }
        Value::Array(values) => {
            for value in values {
                rewrite_ids(
                    value,
                    upstream,
                    downstream,
                    upstream_previous,
                    downstream_previous,
                );
            }
        }
        _ => {}
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn id_rewriting_does_not_modify_content() {
        let mut value = json!({"response":{"id":"r","previous_response_id":"p","output":[{"id":"r_msg","content":"r"}]}});
        rewrite_ids(&mut value, "r", "r-xai-1", "p", "p-xai-1");
        assert_eq!(value["response"]["id"], "r-xai-1");
        assert_eq!(value["response"]["output"][0]["content"], "r");
        assert_eq!(value["response"]["output"][0]["id"], "r-xai-1_msg");
    }
    #[test]
    fn warmup_retains_source_response_without_inventing_cost() {
        let value = warmup_completed(
            &json!({"type":"response.created","sequence_number":8,"response":{"id":"warm","status":"in_progress"}}),
        );
        assert_eq!(value["sequence_number"], 9);
        assert_eq!(value["response"]["status"], "completed");
        assert!(
            value["response"]["usage"]
                .get("cost_in_usd_ticks")
                .is_none()
        );
    }
}
