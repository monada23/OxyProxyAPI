use crate::core::coordinator::{WebsocketInput, WebsocketInputDisposition};
#[path = "socket.rs"]
mod socket;
use super::streaming::{OutputItems, frame_output, response_pair, translate_event};
use super::*;
use crate::{translate::codex::StreamState, transport::WebSocketUpgrade};
use futures_util::{SinkExt, StreamExt, stream};
use http::HeaderValue;
use serde_json::json;
use socket::{Socket, drive_socket};
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicBool, Ordering},
};
use tokio::sync::{mpsc, oneshot};
use wreq::ws::{WebSocket, message::Message};
pub type SessionAuthorizer = Arc<
    dyn Fn(
            Arc<str>,
            Arc<str>,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), ExecutionError>> + Send>>
        + Send
        + Sync,
>;
struct Control {
    payload: Bytes,
    authorize: Option<SessionAuthorizer>,
    context: Option<Arc<RequestContext>>,
    request: Option<ExecutionRequest>,
    ack: oneshot::Sender<Result<WebsocketInputDisposition, ExecutionError>>,
}
struct Connection {
    socket: Option<Socket>,
    headers: HeaderMap,
    previous_response_id: String,
    active_response_id: String,
    terminal_ids: std::collections::HashSet<String>,
}
pub(super) struct Session {
    credential_id: Arc<str>,
    credential_version: u64,
    url: String,
    proxy: ProxyConfig,
    connection: Arc<AsyncMutex<Connection>>,
    controls: Mutex<Option<mpsc::Sender<Control>>>,
    caller_scope: Arc<str>,
    control_state: Mutex<(String, std::collections::HashSet<String>)>,
    runtime: Mutex<Option<Arc<crate::core::coordinator::session_turn::SessionRuntime>>>,
    cancel: CancellationToken,
    active: AtomicBool,
    instruction_chain: Arc<super::session_instructions::Chain>,
}
struct Turn {
    session: Arc<Session>,
    connection: tokio::sync::OwnedMutexGuard<Connection>,
    terminal: bool,
    capture: Option<crate::logging::AttemptCapture>,
    emitted: bool,
    bootstrap: super::streaming::Bootstrap,
    pending_error: Option<ExecutionError>,
    last_terminal: bool,
    current_prepared: Option<Arc<PreparedExecution>>,
}
impl Drop for Turn {
    fn drop(&mut self) {
        self.session.active.store(false, Ordering::Release);
        if !self.terminal {
            capture::error(
                self.capture.as_ref(),
                "Codex websocket turn ended before a terminal response event",
            );
            self.connection.socket.take();
            self.connection.active_response_id.clear();
        }
    }
}
impl CodexProvider {
    pub fn close_execution_session(&self, id: &str) {
        if let Some(session) = self
            .session_store
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id)
        {
            session.cancel.cancel()
        }
    }
    pub fn close_auth_execution_sessions(&self, id: &str) {
        self.session_store
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, session| {
                if session.credential_id.as_ref() == id {
                    session.cancel.cancel();
                    false
                } else {
                    true
                }
            })
    }
    pub(crate) fn execution_session_authority(
        &self,
        id: &str,
    ) -> Option<Arc<crate::core::coordinator::session_turn::SessionRuntime>> {
        self.session_store
            .sessions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(id)
            .and_then(|session| {
                session
                    .runtime
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .clone()
            })
    }

    pub(crate) async fn send_websocket_input(
        &self,
        id: &str,
        request: ExecutionRequest,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<WebsocketInputDisposition, ExecutionError> {
        let session = self
            .session_store
            .sessions
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(id)
            .cloned()
            .ok_or_else(|| request_error(StatusCode::CONFLICT, "no active upstream websocket"))?;
        let runtime = session
            .runtime
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
            .ok_or_else(|| request_error(StatusCode::CONFLICT, "no active upstream websocket"))?;
        runtime.check_owner(&context)?;
        if runtime.owns_home_socket() {
            runtime.authorize(&context).await?;
            let mut input = WebsocketInput::new(request, context);
            input.same_socket = true;
            return Ok(WebsocketInputDisposition::Handoff(vec![input]));
        }
        if !runtime.duplex || !session.active.load(Ordering::Acquire) {
            return Err(request_error(
                StatusCode::CONFLICT,
                "no active upstream websocket",
            ));
        }
        let controls = session
            .controls
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
            .ok_or_else(|| request_error(StatusCode::CONFLICT, "no active upstream websocket"))?;
        let (ack, result) = oneshot::channel();
        tokio::select! { _ = cancel.cancelled()=>return Err(cancelled()), sent=controls.send(Control { payload: request.payload.clone(), authorize: None, context: Some(context), request:Some(request), ack })=>sent.map_err(|_|request_error(StatusCode::CONFLICT,"no active upstream websocket"))? };
        tokio::select! { _ = cancel.cancelled()=>Err(cancelled()), result=result=>result.map_err(|_|request_error(StatusCode::CONFLICT,"upstream websocket closed"))? }
    }
    pub async fn send_execution_control(
        &self,
        id: &str,
        payload: Bytes,
        cancel: CancellationToken,
        authorize: Option<SessionAuthorizer>,
    ) -> Result<(), ExecutionError> {
        let value: Value = serde_json::from_slice(&payload)
            .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
        if value.get("type").and_then(Value::as_str) != Some("response.interrupt") {
            return Err(request_error(
                StatusCode::BAD_REQUEST,
                "unsupported websocket control frame",
            ));
        }
        let session = self
            .session_store
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned()
            .ok_or_else(|| request_error(StatusCode::CONFLICT, "no active upstream websocket"))?;
        if !session.active.load(Ordering::Acquire) {
            return Err(request_error(
                StatusCode::CONFLICT,
                "no active upstream websocket",
            ));
        }
        let controls = session
            .controls
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
            .ok_or_else(|| request_error(StatusCode::CONFLICT, "no active upstream websocket"))?;
        let (tx, rx) = oneshot::channel();
        tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),_ = session.cancel.cancelled()=>return Err(request_error(StatusCode::CONFLICT,"no active upstream websocket")),r=controls.send(Control{payload,authorize,context:None,request:None,ack:tx})=>r.map_err(|_|request_error(StatusCode::CONFLICT,"no active upstream websocket"))?};
        tokio::select! {_ = cancel.cancelled()=>Err(cancelled()),r=rx=>r.map_err(|_|request_error(StatusCode::CONFLICT,"upstream websocket closed"))?.map(|_|())}
    }
    pub(super) async fn execute_websocket(
        &self,
        mut prepared: PreparedExecution,
        credential: Arc<CredentialSnapshot>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let state = match prepared.state.as_ref() {
            Some(crate::providers::PreparedState::Codex(state)) => state.clone(),
            _ => {
                return Err(request_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "missing frozen Codex websocket request",
                ));
            }
        };
        let handshake = state.websocket_request.as_ref().ok_or_else(|| {
            request_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "missing frozen Codex websocket handshake",
            )
        })?;
        let url = handshake.url.to_string();
        let proxy = proxy(handshake, &credential, &self.config);
        let retained = context.execution_session_id.is_some();
        let id = context
            .execution_session_id
            .clone()
            .unwrap_or_else(|| Arc::from(context.request_id.to_string()));
        let session = {
            let mut sessions = self
                .session_store
                .sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(old) = sessions.get(&id) {
                if old.credential_id != credential.id
                    || old.credential_version != credential.credential_version
                    || old.url != url
                    || old.proxy != proxy
                    || old.caller_scope != context.caller_scope
                    || old.cancel.is_cancelled()
                {
                    old.cancel.cancel();
                    sessions.remove(&id);
                }
            }
            sessions
                .entry(id.clone())
                .or_insert_with(|| {
                    let controls = Mutex::new(None);
                    Arc::new(Session {
                        credential_id: credential.id.clone(),
                        credential_version: credential.credential_version,
                        url: url.clone(),
                        proxy: proxy.clone(),
                        connection: Arc::new(AsyncMutex::new(Connection {
                            socket: None,
                            headers: HeaderMap::new(),
                            previous_response_id: String::new(),
                            active_response_id: String::new(),
                            terminal_ids: Default::default(),
                        })),
                        controls,
                        caller_scope: context.caller_scope.clone(),
                        control_state: Mutex::new((String::new(), Default::default())),
                        runtime: Mutex::new(state.session_runtime.clone()),
                        cancel: CancellationToken::new(),
                        active: AtomicBool::new(false),
                        instruction_chain: Arc::new(super::session_instructions::Chain::default()),
                    })
                })
                .clone()
        };
        *session
            .runtime
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = state.session_runtime.clone();
        let duplex = state
            .session_runtime
            .as_ref()
            .is_some_and(|runtime| runtime.duplex);
        let mut connection = tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),_ = session.cancel.cancelled()=>return Err(cancelled()),c=session.connection.clone().lock_owned()=>c};
        if connection.socket.as_ref().is_some_and(Socket::is_closed) {
            connection.socket.take();
        }
        let reused = connection.socket.is_some();
        let mut attempt = None;
        if connection.socket.is_none() {
            let request = crate::transport::request_from_prepared(
                handshake,
                TransportProfile::Chrome133,
                proxy,
                ConnectionPool::for_credential(&credential),
                vec![],
            );
            attempt = if state.instruction_turn.managed() {
                None
            } else {
                capture::begin(&context, handshake, &credential, true, None)
            };
            match self
                .transport
                .websocket(request, cancel.clone())
                .await
                .map_err(|error| {
                    capture::error(
                        attempt.as_ref(),
                        "Codex websocket handshake transport failed",
                    );
                    transport_error(error)
                })? {
                WebSocketUpgrade::Connected { socket, headers } => {
                    prepared.observe_response_headers(&headers);
                    if let Some(capture) = attempt.as_ref() {
                        let _ = capture
                            .response_metadata(StatusCode::SWITCHING_PROTOCOLS.as_u16(), &headers);
                    }
                    connection.socket = Some(drive_socket(socket, session.clone()));
                    connection.headers = headers;
                    connection.previous_response_id.clear();
                    connection.terminal_ids.clear();
                }
                WebSocketUpgrade::Rejected(response) => {
                    let response = capture::response(attempt.clone(), response);
                    if response.status == StatusCode::UPGRADE_REQUIRED
                        && prepared.metadata.get("required_upstream_websocket")
                            != Some(&Value::Bool(true))
                    {
                        drop(connection);
                        self.close_execution_session(&id);
                        if let Some(observation) = &prepared.observation {
                            observation.observe_executor_type("CodexExecutor".into());
                        }
                        drop(response);
                        prepared.translated_payload = state.http_payload.clone();
                        prepared.request = state.http_request.clone();
                        return self
                            .execute_http(prepared, credential, context, cancel)
                            .await;
                    }
                    prepared.observe_response_headers(&response.headers);
                    let body = collect(response.body, &cancel).await.map_err(|error| {
                        capture::error(
                            attempt.as_ref(),
                            "Codex websocket rejection body read failed",
                        );
                        error
                    })?;
                    let error = upstream_error(
                        response.status,
                        response.headers,
                        body,
                        state.model_level_cooling,
                    );
                    super::streaming::invalidate_replay(&prepared, &error, &cancel).await?;
                    return Err(error);
                }
            }
        }
        let request: Value = serde_json::from_slice(&prepared.translated_payload)
            .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
        if let Some(previous) = request
            .get("previous_response_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            if previous != connection.previous_response_id {
                return Err(request_error(
                    StatusCode::CONFLICT,
                    "upstream websocket replay requires full context",
                ));
            }
        }
        let payload = std::str::from_utf8(&prepared.request.body)
            .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        if reused && !state.instruction_turn.managed() {
            attempt = capture::begin(
                &context,
                handshake,
                &credential,
                true,
                Some(payload.as_bytes()),
            );
        } else if let Some(capture) = attempt.as_ref() {
            let _ = capture.websocket_event("api.websocket.request", payload.as_bytes());
        }
        let socket = connection.socket.as_mut().ok_or_else(|| {
            request_error(
                StatusCode::BAD_GATEWAY,
                "upstream websocket is disconnected",
            )
        })?;
        if let Err(error) = tokio::select! {_ = cancel.cancelled()=>Err(cancelled()),r=socket.send_turn(Message::text(payload), prepared.clone())=>r}
        {
            capture::error(attempt.as_ref(), "Codex websocket request send failed");
            connection.socket.take();
            return Err(error);
        }
        session.active.store(true, Ordering::Release);
        let headers = connection.headers.clone();
        let streaming = prepared.stream;
        let response_cancel = cancel.clone();
        let turn = Turn {
            session: session.clone(),
            connection,
            terminal: false,
            capture: attempt,
            emitted: false,
            bootstrap: super::streaming::Bootstrap::new(&prepared),
            pending_error: None,
            last_terminal: false,
            current_prepared: None,
        };
        let output = stream::unfold(
            (
                turn,
                StreamState::default(),
                OutputItems::default(),
                VecDeque::<Bytes>::new(),
                prepared,
                request,
                cancel,
                false,
                retained,
                duplex,
            ),
            move |(
                mut turn,
                mut translator,
                items,
                mut queue,
                prepared,
                request,
                cancel,
                mut done,
                retained,
                duplex,
            )| async move {
                loop {
                    if let Some(bytes) = queue.pop_front() {
                        turn.emitted = true;
                        return Some((
                            Ok::<Bytes, std::io::Error>(bytes),
                            (
                                turn, translator, items, queue, prepared, request, cancel, done,
                                retained, duplex,
                            ),
                        ));
                    }
                    if let Some(error) = turn.pending_error.take() {
                        return Some((
                            Err(std::io::Error::other(error)),
                            (
                                turn, translator, items, queue, prepared, request, cancel, true,
                                retained, duplex,
                            ),
                        ));
                    }
                    if done {
                        return None;
                    }
                    enum Incoming {
                        Cancel,
                        Flush,
                        Message(Option<Result<socket::SocketEvent, std::io::Error>>),
                    }
                    let incoming = {
                        let connection = &mut *turn.connection;
                        let Some(socket) = connection.socket.as_mut() else {
                            return None;
                        };
                        tokio::select! {biased;_ = cancel.cancelled()=>Incoming::Cancel,_ = turn.session.cancel.cancelled()=>Incoming::Cancel,_ = tokio::time::sleep_until(turn.bootstrap.deadline), if turn.bootstrap.active && turn.bootstrap.timed => Incoming::Flush,message=socket.next()=>Incoming::Message(message)}
                    };
                    match incoming {
                        Incoming::Flush => {
                            turn.bootstrap.active = false;
                            queue.extend(turn.bootstrap.held.drain(..));
                            continue;
                        }
                        Incoming::Cancel => {
                            capture::error(turn.capture.as_ref(), "Codex websocket turn cancelled");
                            turn.connection.socket.take();
                            return None;
                        }
                        Incoming::Message(None) => {
                            if turn.last_terminal {
                                return None;
                            }
                            queue.extend(turn.bootstrap.held.drain(..));
                            turn.pending_error = Some(super::streaming::truncation());
                            done = true;
                            continue;
                        }
                        Incoming::Message(Some(Err(error))) => {
                            capture::error(
                                turn.capture.as_ref(),
                                "Codex websocket response read failed",
                            );
                            let mut failure = super::streaming::truncation();
                            failure.message = error.to_string().into();
                            queue.extend(turn.bootstrap.held.drain(..));
                            turn.pending_error = Some(failure);
                            done = true;
                            continue;
                        }
                        Incoming::Message(Some(Ok(event))) => {
                            let socket::SocketEvent {
                                message,
                                raw_payload,
                                prepared: event_prepared,
                            } = event;
                            match message {
                                Message::Ping(payload) => {
                                    if let Some(capture) = turn.capture.as_ref() {
                                        let _ =
                                            capture.websocket_event("api.websocket.ping", &payload);
                                    }
                                    if let Some(socket) = turn.connection.socket.as_mut() {
                                        if socket.send(Message::Pong(payload)).await.is_err() {
                                            capture::error(
                                                turn.capture.as_ref(),
                                                "Codex websocket pong send failed",
                                            );
                                            turn.connection.socket.take();
                                            return None;
                                        }
                                    }
                                    continue;
                                }
                                Message::Pong(payload) => {
                                    if let Some(capture) = turn.capture.as_ref() {
                                        let _ =
                                            capture.websocket_event("api.websocket.pong", &payload);
                                    }
                                    continue;
                                }
                                Message::Close(_) => {
                                    if let Some(capture) = turn.capture.as_ref() {
                                        let _ = capture.websocket_event("api.websocket.close", b"");
                                    }
                                    queue.extend(turn.bootstrap.held.drain(..));
                                    turn.pending_error = Some(super::streaming::truncation());
                                    done = true;
                                    continue;
                                }
                                _ => {}
                            }
                            let payload = message.into_data();
                            if let Some(capture) = turn.capture.as_ref() {
                                let _ = capture.append_response_chunk(
                                    raw_payload.as_deref().unwrap_or(&payload),
                                );
                            }
                            let Ok(mut value) = serde_json::from_slice::<Value>(&payload) else {
                                continue;
                            };
                            let response_prepared = event_prepared.as_deref().unwrap_or(&prepared);
                            let pair = response_pair(response_prepared);
                            if let Some(event_prepared) = &event_prepared {
                                if turn
                                    .current_prepared
                                    .as_ref()
                                    .is_some_and(|current| !Arc::ptr_eq(current, event_prepared))
                                {
                                    turn.bootstrap =
                                        super::streaming::Bootstrap::new(response_prepared);
                                }
                                turn.current_prepared = Some(event_prepared.clone());
                            }
                            if turn.bootstrap.active && turn.bootstrap.over_budget(&payload, true) {
                                turn.bootstrap.active = false;
                            }
                            if (!duplex
                                || prepared.metadata.get("native_websocket_bootstrap")
                                    == Some(&Value::Bool(true)))
                                && let Some(mut error) = super::errors::terminal(
                                    &value,
                                    super::streaming::model_level_cooling(response_prepared),
                                )
                            {
                                let retry = !turn.emitted
                                    && prepared.metadata.get("native_websocket_bootstrap")
                                        == Some(&Value::Bool(true))
                                    && if turn.bootstrap.active {
                                        turn.bootstrap.retry(&mut error)
                                    } else {
                                        !turn.bootstrap.enabled
                                    };
                                error.accepted = true;
                                if retry {
                                    error.replay =
                                        crate::core::ReplayDisposition::StructuredRejection;
                                } else {
                                    queue.extend(turn.bootstrap.held.drain(..));
                                }
                                turn.pending_error = Some(error);
                                done = true;
                                continue;
                            }
                            let ty = value
                                .get("type")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            if ty.starts_with("response.steer.") {
                                let mut frame = b"data: ".to_vec();
                                frame.extend_from_slice(&payload);
                                frame.extend_from_slice(b"\n\n");
                                queue.push_back(Bytes::from(frame));
                                continue;
                            }
                            if ty == "response.created" {
                                turn.last_terminal = false;
                                turn.connection.active_response_id = value
                                    .pointer("/response/id")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_owned()
                            }
                            // The independent reader owns observation and successor settlement.
                            let terminal = matches!(
                                ty.as_str(),
                                "response.completed"
                                    | "response.incomplete"
                                    | "response.failed"
                                    | "error"
                            );
                            if terminal {
                                turn.last_terminal = true;
                                if matches!(ty.as_str(), "response.failed" | "error") {
                                    capture::error(
                                        turn.capture.as_ref(),
                                        "Codex upstream websocket turn failed",
                                    );
                                }
                                items.fill_terminal_output(&mut value);
                                let id = value
                                    .pointer("/response/id")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_owned();
                                if !id.is_empty() {
                                    turn.connection.terminal_ids.insert(id.clone());
                                    turn.connection.previous_response_id = id;
                                }
                                turn.connection.active_response_id.clear();
                                turn.terminal = !duplex;
                                if !duplex {
                                    turn.session.active.store(false, Ordering::Release);
                                }
                                if !duplex && (!retained || ty == "error") {
                                    turn.connection.socket.take();
                                }
                                done = !duplex;
                            }
                            if prepared.stream {
                                let mut frame = b"data: ".to_vec();
                                frame.extend_from_slice(
                                    &serde_json::to_vec(&value).unwrap_or_default(),
                                );
                                match translate_event(
                                    response_prepared,
                                    pair,
                                    &mut translator,
                                    frame.into(),
                                    &cancel,
                                )
                                .await
                                {
                                    Ok(chunks) => {
                                        let chunks = chunks
                                            .into_iter()
                                            .filter(|v| !v.is_empty())
                                            .map(|v| frame_output(pair, v))
                                            .collect();
                                        queue.extend(turn.bootstrap.hold(
                                            Some(&value),
                                            &payload,
                                            chunks,
                                            true,
                                        ));
                                    }
                                    Err(error) => {
                                        queue.extend(turn.bootstrap.held.drain(..));
                                        turn.pending_error = Some(error);
                                        done = true;
                                    }
                                }
                            } else if terminal {
                                let raw: Bytes =
                                    serde_json::to_vec(&value).unwrap_or_default().into();
                                let result = match super::streaming::translate_nonstream(
                                    response_prepared,
                                    pair,
                                    raw,
                                    &cancel,
                                )
                                .await
                                {
                                    Ok(bytes) => bytes,
                                    Err(error) => {
                                        turn.pending_error = Some(error);
                                        done = true;
                                        continue;
                                    }
                                };
                                queue.push_back(result);
                            }
                        }
                    }
                }
            },
        );
        if !retained {
            self.session_store
                .sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&id);
        }
        let mut headers = headers;
        headers.remove(http::header::UPGRADE);
        headers.remove(http::header::CONNECTION);
        headers.remove("sec-websocket-accept");
        headers.insert(
            http::header::CONTENT_TYPE,
            HeaderValue::from_static(if streaming {
                "text/event-stream"
            } else {
                "application/json"
            }),
        );
        let body = Body::from_stream(output);
        let body = if streaming {
            body
        } else {
            let body = collect(body, &response_cancel).await.map_err(|mut error| {
                error.accepted = true;
                error.stream_truncated = true;
                error
            })?;
            if body.is_empty() {
                let mut error = request_error(
                    StatusCode::BAD_GATEWAY,
                    "Codex websocket closed before a terminal response event",
                );
                error.accepted = true;
                error.stream_truncated = true;
                return Err(error);
            }
            if let Ok(value) = serde_json::from_slice::<Value>(&body) {
                if let Some(mut error) = super::errors::terminal(&value, state.model_level_cooling)
                {
                    error.accepted = true;
                    return Err(error);
                }
            }
            Body::from(body)
        };
        Ok(ExecutionResponse {
            status: StatusCode::OK,
            headers,
            body,
            incomplete: false,
            metadata: BTreeMap::from([("upstream_websocket".into(), Value::Bool(true))]),
        })
    }
}
