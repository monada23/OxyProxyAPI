use super::ResponsesFramer;
use crate::{
    core::{
        ExecutionError, ExecutionResponse,
        coordinator::{WebsocketInput, WebsocketInputDisposition},
        execution::ResponseTransformFuture,
        stream_preparation::{AttemptStreamPreparation, StreamPreparationFuture},
    },
    http::public::{
        request::{PublicRequest, read_request},
        state::PublicState,
    },
};
use axum::{
    body::Body,
    extract::{
        State,
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
    },
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt, stream};
use http::{HeaderMap, Method, Request, StatusCode, Uri};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    sync::{Arc, RwLock},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub async fn upgrade(
    State(state): State<Arc<PublicState>>,
    upgrade: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
    request: axum::extract::Request,
) -> Response {
    let uri = request.uri().clone();
    let headers = request.headers().clone();
    let public = match read_request(&state, request).await {
        Ok(public) => public,
        Err(error) => return error.response("openai-response"),
    };
    let upgrade = match upgrade {
        Ok(upgrade) => upgrade,
        Err(error) => {
            let response = error.into_response();
            public.capture_response(response.status(), response.headers(), &[]);
            public.finish_capture(&state).await;
            return response;
        }
    };
    let socket_state = state.clone();
    let authority = public.authority.clone();
    if let Some(capture) = &public.request_capture {
        capture.defer_finish();
    }
    let capture = public.request_capture.clone();
    let mut capture_guard = CaptureGuard {
        logger: state.logger.clone(),
        capture: capture.clone(),
    };
    let mut response = upgrade.on_upgrade(move |socket| async move {
        session(socket_state, socket, uri, headers, authority, capture).await;
        capture_guard.finish().await;
    });
    if let Some(turn) = public
        .inbound_headers()
        .get("x-codex-turn-state")
        .filter(|v| !v.as_bytes().trim_ascii().is_empty())
    {
        response
            .headers_mut()
            .insert("x-codex-turn-state", turn.clone());
    }
    public.capture_response(response.status(), response.headers(), &[]);
    response
}
struct CaptureGuard {
    logger: Arc<crate::logging::Logger>,
    capture: Option<Arc<crate::logging::RequestCapture>>,
}
impl CaptureGuard {
    async fn finish(&mut self) {
        if let Some(capture) = &self.capture {
            capture.release_deferred_finish();
            if let Err(error) = self.logger.finish(capture).await {
                tracing::warn!(%error, "failed to finish websocket request capture");
            }
        }
        self.capture = None;
    }
}
impl Drop for CaptureGuard {
    fn drop(&mut self) {
        if let Some(capture) = self.capture.take() {
            capture.release_deferred_finish();
            let logger = self.logger.clone();
            tokio::spawn(async move {
                if let Err(error) = logger.finish(&capture).await {
                    tracing::warn!(%error, "failed to finish websocket request capture");
                }
            });
        }
    }
}

struct SessionGuard {
    coordinator: Arc<crate::core::coordinator::Coordinator>,
    id: Arc<str>,
}
impl Drop for SessionGuard {
    fn drop(&mut self) {
        self.coordinator.close_execution_session(&self.id);
    }
}
struct Active {
    native: bool,
    response_id: String,
    terminal: bool,
}
enum Control {
    Handoff(Vec<WebsocketInput>),
    Interrupt(Value),
    Error(Value),
}
async fn frame_request(
    state: &Arc<PublicState>,
    uri: &Uri,
    headers: &HeaderMap,
    payload: Bytes,
    capture: Option<Arc<crate::logging::RequestCapture>>,
) -> Result<PublicRequest, Value> {
    let mut request = Request::new(Body::from(payload));
    *request.method_mut() = Method::POST;
    *request.uri_mut() = uri.clone();
    *request.headers_mut() = headers.clone();
    request
        .extensions_mut()
        .insert(crate::http::public::request::SkipRequestCapture);
    let remove: Vec<_> = request
        .headers()
        .keys()
        .filter(|name| {
            matches!(
                name.as_str(),
                "connection" | "upgrade" | "content-length" | "content-encoding"
            ) || name.as_str().starts_with("sec-websocket-")
        })
        .cloned()
        .collect();
    for name in remove {
        request.headers_mut().remove(name);
    }
    let mut public = read_request(state, request)
        .await
        .map_err(|error| ws_error(error.status, &error.message, &HeaderMap::new()))?;
    public.request_capture = capture;
    Ok(public)
}
async fn session(
    state: Arc<PublicState>,
    socket: WebSocket,
    uri: Uri,
    headers: HeaderMap,
    authority: crate::core::coordinator::ExecutionAuthority,
    capture: Option<Arc<crate::logging::RequestCapture>>,
) {
    let id: Arc<str> = Arc::from(Uuid::new_v4().to_string());
    let _session = SessionGuard {
        coordinator: state.coordinator.clone(),
        id: id.clone(),
    };
    let cancel = CancellationToken::new();
    let _guard = cancel.clone().drop_guard();
    let (sink, mut source) = socket.split();
    let writer_capture = capture.clone();
    let mut sink = sink.with(move |message: Message| {
        match &message {
            Message::Text(text) => {
                record_websocket_event(&writer_capture, "websocket.response", text.as_bytes())
            }
            Message::Binary(bytes) => {
                record_websocket_event(&writer_capture, "websocket.response", bytes)
            }
            Message::Ping(bytes) => {
                record_websocket_event(&writer_capture, "websocket.ping.sent", bytes)
            }
            Message::Pong(bytes) => {
                record_websocket_event(&writer_capture, "websocket.pong.sent", bytes)
            }
            Message::Close(frame) => record_websocket_event(
                &writer_capture,
                "websocket.close.sent",
                frame.as_ref().map_or(&[], |frame| frame.reason.as_bytes()),
            ),
        }
        futures_util::future::ready(Ok::<_, axum::Error>(message))
    });
    let (input_tx, mut input) = mpsc::channel::<Bytes>(16);
    let (control_tx, mut controls) = mpsc::channel::<Control>(1);
    let active: Arc<RwLock<Option<Active>>> = Arc::default();
    let model: Arc<RwLock<String>> = Arc::default();
    let reader_capture = capture.clone();
    let reader_state = state.clone();
    let reader_cancel = cancel.clone();
    let reader_active = active.clone();
    let reader_model = model.clone();
    let reader_uri = uri.clone();
    let reader_headers = headers.clone();
    let reader_id = id.clone();
    let reader = tokio::spawn(async move {
        let _guard = reader_cancel.clone().drop_guard();
        while let Some(message) =
            tokio::select! {_ = reader_cancel.cancelled()=>None, message=source.next()=>message}
        {
            let payload = match message {
                Ok(Message::Text(text)) => Bytes::copy_from_slice(text.as_bytes()),
                Ok(Message::Binary(bytes)) => bytes,
                Ok(Message::Close(frame)) => {
                    record_websocket_event(
                        &reader_capture,
                        "websocket.close",
                        frame.as_ref().map_or(&[], |frame| frame.reason.as_bytes()),
                    );
                    break;
                }
                Ok(Message::Ping(bytes)) => {
                    record_websocket_event(&reader_capture, "websocket.ping", &bytes);
                    continue;
                }
                Ok(Message::Pong(bytes)) => {
                    record_websocket_event(&reader_capture, "websocket.pong", &bytes);
                    continue;
                }
                Err(error) => {
                    record_websocket_event(
                        &reader_capture,
                        "websocket.disconnect",
                        error.to_string().as_bytes(),
                    );
                    break;
                }
            };
            record_websocket_event(&reader_capture, "websocket.request", &payload);
            let value = serde_json::from_slice::<Value>(&payload).unwrap_or(Value::Null);
            let native_turn = reader_active
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .is_some_and(|turn| turn.native);
            if native_turn
                && matches!(
                    value["type"].as_str(),
                    Some("response.create" | "response.append")
                )
            {
                let inherited = reader_model
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let public = match frame_request(
                    &reader_state,
                    &reader_uri,
                    &reader_headers,
                    payload.clone(),
                    reader_capture.clone(),
                )
                .await
                {
                    Ok(public) => public,
                    Err(error) => {
                        if control_tx.send(Control::Error(error)).await.is_err() {
                            break;
                        }
                        continue;
                    }
                };
                let mut context = (*public.context(
                    Arc::<str>::from(inherited.clone()),
                    public.path.clone(),
                    "openai-response",
                    "openai-response",
                ))
                .clone();
                context.execution_session_id = Some(reader_id.clone());
                context.session_id = Some(reader_id.clone());
                let execution = public.execution(
                    Arc::<str>::from(inherited),
                    payload,
                    "openai-response",
                    "openai-response",
                    true,
                    "generate",
                );
                match reader_state
                    .coordinator
                    .websocket_input(
                        &reader_id,
                        execution,
                        Arc::new(context),
                        reader_cancel.clone(),
                    )
                    .await
                {
                    Ok(WebsocketInputDisposition::Forwarded) => {}
                    Ok(WebsocketInputDisposition::Handoff(input)) => {
                        if control_tx.send(Control::Handoff(input)).await.is_err() {
                            break;
                        }
                    }
                    Err(error) => {
                        if control_tx
                            .send(Control::Error(ws_error(
                                error.status,
                                &error.message,
                                &error.headers,
                            )))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
                continue;
            }
            if value["type"] == "response.steer" {
                let inherited = reader_model
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let public = match frame_request(
                    &reader_state,
                    &reader_uri,
                    &reader_headers,
                    payload.clone(),
                    reader_capture.clone(),
                )
                .await
                {
                    Ok(public) => public,
                    Err(error) => {
                        if control_tx.send(Control::Error(error)).await.is_err() {
                            break;
                        }
                        continue;
                    }
                };
                let mut context = (*public.context(
                    Arc::<str>::from(inherited.clone()),
                    public.path.clone(),
                    "openai-response",
                    "openai-response",
                ))
                .clone();
                context.execution_session_id = Some(reader_id.clone());
                context.session_id = Some(reader_id.clone());
                let execution = public.execution(
                    Arc::<str>::from(inherited),
                    payload,
                    "openai-response",
                    "openai-response",
                    true,
                    "generate",
                );
                if let Err(error) = reader_state
                    .coordinator
                    .steer_execution_session(
                        &reader_id,
                        execution,
                        Arc::new(context),
                        reader_cancel.clone(),
                    )
                    .await
                {
                    if control_tx
                        .send(Control::Error(ws_error(
                            error.status,
                            &error.message,
                            &error.headers,
                        )))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                continue;
            }
            if value["type"] == "response.interrupt" {
                let inherited = reader_model
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let public = match frame_request(
                    &reader_state,
                    &reader_uri,
                    &reader_headers,
                    payload.clone(),
                    reader_capture.clone(),
                )
                .await
                {
                    Ok(public) => public,
                    Err(error) => {
                        if control_tx.send(Control::Error(error)).await.is_err() {
                            break;
                        }
                        continue;
                    }
                };
                if value
                    .get("response_id")
                    .and_then(Value::as_str)
                    .is_none_or(|id| id.trim().is_empty())
                {
                    if control_tx
                        .send(Control::Error(ws_error(
                            StatusCode::BAD_REQUEST,
                            "response.interrupt requires response_id",
                            &HeaderMap::new(),
                        )))
                        .await
                        .is_err()
                    {
                        break;
                    }
                    continue;
                }
                let mut context = (*public.context(
                    Arc::<str>::from(inherited),
                    public.path.clone(),
                    "openai-response",
                    "openai-response",
                ))
                .clone();
                context.execution_session_id = Some(reader_id.clone());
                context.session_id = Some(reader_id.clone());
                match reader_state
                    .coordinator
                    .interrupt_execution_session(
                        &reader_id,
                        payload,
                        Arc::new(context),
                        reader_cancel.clone(),
                    )
                    .await
                {
                    Ok(()) => {}
                    Err(error) => {
                        let local = reader_active
                            .read()
                            .unwrap_or_else(|e| e.into_inner())
                            .as_ref()
                            .is_some_and(|turn| !turn.native && !turn.terminal);
                        let message = if local && error.status == StatusCode::CONFLICT {
                            Control::Interrupt(value)
                        } else {
                            Control::Error(ws_error(
                                StatusCode::BAD_REQUEST,
                                &error.message,
                                &error.headers,
                            ))
                        };
                        if control_tx.send(message).await.is_err() {
                            break;
                        }
                    }
                }
                continue;
            }
            if tokio::select! {_ = reader_cancel.cancelled()=>false, sent=input_tx.send(payload)=>sent.is_ok()}
                == false
            {
                break;
            }
        }
    });
    let mut transcript = Transcript::default();
    let mut pinned = String::new();
    let mut native = false;
    let mut keepalive_seconds = 0;
    let mut committed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut next_ping = tokio::time::Instant::now();
    let mut handoffs = VecDeque::<WebsocketInput>::new();
    let mut pending_inputs = VecDeque::new();
    'connection: loop {
        // Keepalive is frozen by the operation owner, never inferred from client metadata.
        let (payload, handoff) = if let Some(input) = handoffs.pop_front() {
            if !input.same_socket {
                native = false;
                pinned.clear();
            }
            (input.request.payload.clone(), Some(input))
        } else if let Some(payload) = pending_inputs.pop_front() {
            (payload, None)
        } else {
            (
                tokio::select! {
                    _ = cancel.cancelled()=>break,
                    _ = tokio::time::sleep_until(next_ping), if keepalive_seconds>0 => {committed.store(true, std::sync::atomic::Ordering::SeqCst);if sink.send(Message::Ping(Bytes::new())).await.is_err(){break;} next_ping+=std::time::Duration::from_secs(keepalive_seconds);continue;},
                    control=controls.recv()=>{if let Some(control)=control {let value=match control {Control::Handoff(input)=>{handoffs.extend(input);continue 'connection;},Control::Error(value)=>value,Control::Interrupt(_)=>ws_error(StatusCode::BAD_REQUEST,"no active response to interrupt",&HeaderMap::new())}; if sink.send(Message::Text(value.to_string().into())).await.is_err(){break;}}continue;},
                    payload=input.recv()=>match payload {Some(payload)=>payload,None=>break},
                },
                None,
            )
        };
        let mut public =
            match frame_request(&state, &uri, &headers, payload.clone(), capture.clone()).await {
                Ok(public) => public,
                Err(value) => {
                    if sink
                        .send(Message::Text(value.to_string().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                    continue;
                }
            };
        if let Some(input) = &handoff {
            public.request_id = input.context.request_id;
            public.request_capture = input.context.request_capture.clone();
        }
        let value = match transcript.normalize(&payload, native) {
            Ok(value) => value,
            Err(message) => {
                let value = ws_error(StatusCode::BAD_REQUEST, &message, &HeaderMap::new());
                if sink
                    .send(Message::Text(value.to_string().into()))
                    .await
                    .is_err()
                {
                    break;
                }
                continue;
            }
        };
        let current_model = value["model"].as_str().unwrap_or("").to_owned();
        let (handoff_request, handoff_context, retry) = match handoff {
            Some(input) => (Some(input.request), Some(input.context), input.retry),
            None => (None, None, None),
        };
        let mut value = value;
        let config = state
            .config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        let (_, _, templates) = state.catalogs.codex_snapshot();
        let preparation = super::boundary::prepare(
            &mut value,
            public.inbound_headers(),
            config
                .get("client.codex.optimize-multi-agent-v2")
                .and_then(serde_json::Value::as_bool)
                == Some(true),
            config
                .get("upstream.codex.orphan-delegation-compatibility")
                .and_then(serde_json::Value::as_bool)
                == Some(true),
            &state,
            &public,
            &templates,
            &cancel,
        );
        {
            tokio::pin!(preparation);
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break 'connection,
                    _ = &mut preparation => break,
                    payload = input.recv() => match payload {
                        Some(payload) => pending_inputs.push_back(payload),
                        None => break 'connection,
                    },
                    control = controls.recv() => {
                        if let Some(control) = control {
                            let value = match control {
                                Control::Handoff(input) => { handoffs.extend(input); continue; }
                                Control::Error(value) => value,
                                Control::Interrupt(_) => ws_error(StatusCode::BAD_REQUEST, "no active response to interrupt", &HeaderMap::new()),
                            };
                            if sink.send(Message::Text(value.to_string().into())).await.is_err() {
                                break 'connection;
                            }
                        }
                    },
                }
            }
        }
        super::http::sanitize_tool_outputs(&mut value);
        let mut execution = if let Some(mut request) = handoff_request {
            request.model = Arc::from(current_model.clone());
            request.payload = Bytes::from(value.to_string());
            request
        } else {
            public.execution(
                Arc::<str>::from(current_model.clone()),
                Bytes::from(value.to_string()),
                "openai-response",
                "openai-response",
                true,
                "generate",
            )
        };
        execution
            .metadata
            .insert("downstream_websocket".into(), json!(true));
        if native
            && (value["previous_response_id"]
                .as_str()
                .is_some_and(|id| !id.trim().is_empty())
                || value["type"] == "response.append")
        {
            execution
                .metadata
                .insert("required_upstream_websocket".into(), json!(true));
        }
        if !pinned.is_empty() {
            execution.metadata.insert("auth_id".into(), json!(pinned));
        }
        let mut context = if let Some(context) = handoff_context {
            (*context).clone()
        } else {
            (*public.context(
                Arc::<str>::from(current_model.clone()),
                public.path.clone(),
                "openai-response",
                "openai-response",
            ))
            .clone()
        };
        context.requested_model = Arc::from(current_model);
        context.execution_session_id = Some(id.clone());
        context.session_id = Some(id.clone());
        let turn_cancel = cancel.child_token();
        committed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        *active.write().unwrap_or_else(|e| e.into_inner()) = Some(Active {
            native,
            response_id: String::new(),
            terminal: false,
        });
        let codex = super::http::codex_client(&headers);
        let context = Arc::new(context);
        let execution = state.coordinator.execute_websocket_turn(
            execution,
            context.clone(),
            turn_cancel.clone(),
            if codex {
                crate::core::execution::ResponseTransform::Streaming(codex_websocket_stream)
            } else {
                crate::core::execution::ResponseTransform::Streaming(prepared_websocket_stream)
            },
            authority.clone(),
            committed.clone(),
            retry,
        );
        tokio::pin!(execution);
        let response = loop {
            tokio::select! {
                _ = cancel.cancelled()=>break 'connection,
                result=&mut execution=>break result,
                control=controls.recv()=>{if let Some(control)=control {let value=match control {Control::Handoff(input)=>{handoffs.extend(input);continue;},Control::Error(value)=>value,Control::Interrupt(_)=>{turn_cancel.cancel();ws_error(StatusCode::BAD_REQUEST,"no active response to interrupt",&HeaderMap::new())}};committed.store(true, std::sync::atomic::Ordering::SeqCst);if sink.send(Message::Text(value.to_string().into())).await.is_err(){break 'connection;}}},
                _ = tokio::time::sleep_until(next_ping), if keepalive_seconds>0 => {committed.store(true, std::sync::atomic::Ordering::SeqCst);if sink.send(Message::Ping(Bytes::new())).await.is_err(){break 'connection;} next_ping+=std::time::Duration::from_secs(keepalive_seconds);},
            }
        };
        let response = match response {
            Ok(response) => response,
            Err(error) => {
                active.write().unwrap_or_else(|e| e.into_inner()).take();
                let overload = is_overload(&error);
                if error.status.is_client_error() || error.request_scoped || overload {
                    if sink
                        .send(Message::Text(
                            ws_error(
                                error.status,
                                if error.body.is_empty() {
                                    &error.message
                                } else {
                                    std::str::from_utf8(&error.body).unwrap_or(&error.message)
                                },
                                &error.headers,
                            )
                            .to_string()
                            .into(),
                        ))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                if overload {
                    let _ = sink
                        .send(Message::Close(Some(CloseFrame {
                            code: 1013,
                            reason: "server is overloaded".into(),
                        })))
                        .await;
                    break;
                }
                if error.status == StatusCode::CONFLICT && native {
                    let _ = sink
                        .send(Message::Close(Some(CloseFrame {
                            code: 1012,
                            reason: "upstream websocket replay requires full context".into(),
                        })))
                        .await;
                    break;
                }
                if error.status.is_server_error() {
                    break;
                }
                continue;
            }
        };
        native = response.metadata.get("upstream_websocket") == Some(&Value::Bool(true));
        keepalive_seconds = response
            .metadata
            .get("public_stream_keepalive_seconds")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        next_ping =
            tokio::time::Instant::now() + std::time::Duration::from_secs(keepalive_seconds.max(1));
        if let Some(auth) = response
            .metadata
            .get("selected_auth_id")
            .and_then(Value::as_str)
        {
            pinned = auth.to_owned();
        }
        if let Some(active) = active.write().unwrap_or_else(|e| e.into_inner()).as_mut() {
            active.native = native;
        }
        let terminal_handoff = if native
            && response.metadata.get("provider").and_then(Value::as_str) == Some("codex")
        {
            match state.coordinator.websocket_handoff(&id, &context).await {
                Ok(receive) => receive,
                Err(error) => {
                    let _ = sink
                        .send(Message::Text(
                            ws_error(error.status, &error.message, &error.headers)
                                .to_string()
                                .into(),
                        ))
                        .await;
                    break;
                }
            }
        } else {
            None
        };
        if terminal_handoff.is_some() && !handoffs.is_empty() {
            if let Err(error) = state
                .coordinator
                .retire_execution_session(&id, &context)
                .await
            {
                let _ = sink
                    .send(Message::Text(
                        ws_error(error.status, &error.message, &error.headers)
                            .to_string()
                            .into(),
                    ))
                    .await;
                break;
            }
        }
        transcript.request = value;
        let mut body = response.body.into_data_stream();
        let mut completed = false;
        loop {
            tokio::select! {
                _ = cancel.cancelled()=>break 'connection,
                control=controls.recv()=>if let Some(control)=control {match control {
                    Control::Handoff(input)=>handoffs.extend(input),
                    Control::Error(value)=>{committed.store(true, std::sync::atomic::Ordering::SeqCst);if sink.send(Message::Text(value.to_string().into())).await.is_err(){break 'connection;}},
                    Control::Interrupt(payload)=>{
                        let can_interrupt = active
                            .read()
                            .unwrap_or_else(|e| e.into_inner())
                            .as_ref()
                            .is_some_and(|turn| {
                                !turn.native
                                    && !turn.terminal
                                    && turn.response_id
                                        == payload["response_id"].as_str().unwrap_or("")
                            });
                        let value = if can_interrupt {
                            turn_cancel.cancel();
                            completed = true;
                            json!({"type":"response.incomplete","response":{"id":payload["response_id"],"status":"incomplete","incomplete_details":{"reason":"interrupted"},"output":transcript.output}})
                        } else {
                            ws_error(StatusCode::BAD_REQUEST,"no active response to interrupt",&HeaderMap::new())
                        };
                        committed.store(true, std::sync::atomic::Ordering::SeqCst);
                        if sink.send(Message::Text(value.to_string().into())).await.is_err(){break 'connection;}
                        if can_interrupt {break;}
                    }
                }},
                chunk=body.next()=>match chunk {
                    Some(Ok(bytes))=>{
                        let value=serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null);
                        let kind=value["type"].as_str().unwrap_or("");
                        if kind=="response.created" {completed=false;if let Some(turn)=active.write().unwrap_or_else(|e|e.into_inner()).as_mut(){turn.response_id=value["response"]["id"].as_str().unwrap_or("").to_owned();turn.terminal=false;}}
                        if matches!(kind,"response.completed"|"response.done"|"response.incomplete") {completed=true;transcript.complete(&value);if let Some(turn)=active.write().unwrap_or_else(|e|e.into_inner()).as_mut(){turn.terminal=true;}}
                        if kind=="response.failed" {if let Some(turn)=active.write().unwrap_or_else(|e|e.into_inner()).as_mut(){turn.terminal=true;}}
                        committed.store(true, std::sync::atomic::Ordering::SeqCst);
                        if sink.send(Message::Text(String::from_utf8_lossy(&bytes).into_owned().into())).await.is_err(){break 'connection;}
                    },
                    Some(Err(error))=>{
                        if !active.read().unwrap_or_else(|e|e.into_inner()).as_ref().is_some_and(|turn| turn.terminal) {
                            let failure = crate::core::stream_preparation::StreamPreparationFailure::from_body_error(&error);
                            let value = failure.as_ref().map_or_else(
                                || ws_error(StatusCode::BAD_GATEWAY, &error.to_string(), &HeaderMap::new()),
                                |failure| {
                                    let message = if failure.error.body.is_empty() {
                                        failure.error.message.as_ref()
                                    } else {
                                        std::str::from_utf8(&failure.error.body).unwrap_or(&failure.error.message)
                                    };
                                    ws_error(failure.error.status, message, &failure.error.headers)
                                },
                            );
                            committed.store(true, std::sync::atomic::Ordering::SeqCst);
                            let _ = sink.send(Message::Text(value.to_string().into())).await;
                        }
                        break 'connection;
                    },
                    None=>break,
                },
                _ = tokio::time::sleep_until(next_ping), if keepalive_seconds>0 => {committed.store(true, std::sync::atomic::Ordering::SeqCst);if sink.send(Message::Ping(Bytes::new())).await.is_err(){break 'connection;} next_ping+=std::time::Duration::from_secs(keepalive_seconds);},
            }
        }
        let mut handed_off = false;
        if let Some(receive) = terminal_handoff {
            if let Ok(inputs) = receive.await {
                handed_off = !inputs.is_empty();
                for input in inputs.into_iter().rev() {
                    handoffs.push_front(input);
                }
            }
        }
        active.write().unwrap_or_else(|e| e.into_inner()).take();
        if !completed && !handed_off {
            break;
        }
    }
    cancel.cancel();
    reader.abort();
    let _ = reader.await;
    let _ = sink.close().await;
}

fn record_websocket_event(
    capture: &Option<Arc<crate::logging::RequestCapture>>,
    event: &str,
    payload: &[u8],
) {
    if let Some(capture) = capture
        && let Err(error) = capture.websocket_event(event, payload)
    {
        tracing::warn!(%error, "failed to capture websocket event");
    }
}

pub fn websocket_stream(response: ExecutionResponse) -> ResponseTransformFuture {
    Box::pin(frame_response(response, false))
}
pub fn codex_websocket_stream(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    Box::pin(prepared_frame_response(preparation, true))
}
fn prepared_websocket_stream(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    Box::pin(prepared_frame_response(preparation, false))
}
async fn prepared_frame_response(
    preparation: AttemptStreamPreparation,
    codex: bool,
) -> Result<ExecutionResponse, crate::core::stream_preparation::StreamPreparationFailure> {
    preparation
        .map_response(|response| Ok(framed_response(response, codex)))?
        .bootstrap()
        .await
}
async fn frame_response(
    response: ExecutionResponse,
    codex: bool,
) -> Result<ExecutionResponse, ExecutionError> {
    Ok(framed_response(response, codex))
}
fn framed_response(mut response: ExecutionResponse, codex: bool) -> ExecutionResponse {
    response.body = Body::from_stream(stream::unfold(
        (
            response.body.into_data_stream(),
            ResponsesFramer {
                multiple_responses: true,
                ..ResponsesFramer::new(codex)
            },
            VecDeque::new(),
            false,
        ),
        |(mut body, mut framer, mut queue, mut ended)| async move {
            loop {
                if let Some(bytes) = queue.pop_front() {
                    return Some((Ok::<_, io::Error>(bytes), (body, framer, queue, ended)));
                }
                if ended {
                    return None;
                }
                let frames = match body.next().await {
                    Some(Ok(bytes)) => framer.push(&bytes),
                    Some(Err(error)) => {
                        return Some((Err(io::Error::other(error)), (body, framer, queue, true)));
                    }
                    None => {
                        ended = true;
                        framer.flush()
                    }
                };
                for frame in frames {
                    let payload = crate::http::public::sse::event_data(&frame);
                    if !payload.is_empty() && payload != b"[DONE]" {
                        queue.push_back(Bytes::from(payload));
                    }
                }
                if ended && framer.terminal_event.is_empty() {
                    return Some((
                        Err(io::Error::other("stream closed before response.completed")),
                        (body, framer, queue, true),
                    ));
                }
            }
        },
    ));
    response
}

fn ws_error(status: StatusCode, message: &str, headers: &HeaderMap) -> Value {
    let parsed = serde_json::from_str::<Value>(message).ok();
    let error=parsed.as_ref().and_then(|value|value.get("error")).cloned().or(parsed).unwrap_or_else(||json!({"type":if status.is_server_error(){"server_error"}else{"invalid_request_error"},"message":message}));
    let mut value = json!({"type":"error","status":status.as_u16(),"error":error});
    let mut safe = serde_json::Map::new();
    for (name, header) in crate::http::common::filtered_upstream_headers(headers).iter() {
        if let Ok(header) = header.to_str() {
            safe.insert(name.to_string(), json!(header));
        }
    }
    if !safe.is_empty() {
        value["headers"] = Value::Object(safe);
    }
    value
}
fn is_overload(error: &ExecutionError) -> bool {
    serde_json::from_slice::<Value>(&error.body)
        .ok()
        .is_some_and(|value| {
            [
                "/error/type",
                "/type",
                "/response/error/type",
                "/body/error/type",
            ]
            .iter()
            .any(|path| {
                value
                    .pointer(path)
                    .and_then(Value::as_str)
                    .is_some_and(|value| value.eq_ignore_ascii_case("service_unavailable_error"))
            }) || [
                "/error/code",
                "/code",
                "/response/error/code",
                "/body/error/code",
            ]
            .iter()
            .any(|path| {
                value
                    .pointer(path)
                    .and_then(Value::as_str)
                    .is_some_and(|value| value.eq_ignore_ascii_case("server_is_overloaded"))
            })
        })
}

#[derive(Default)]
struct Transcript {
    request: Value,
    output: Vec<Value>,
    response_id: String,
    pending: HashSet<String>,
}
impl Transcript {
    fn normalize(&self, raw: &[u8], incremental: bool) -> Result<Value, String> {
        let mut value: Value =
            serde_json::from_slice(raw).map_err(|_| "invalid JSON websocket request".to_owned())?;
        let kind = value["type"].as_str().unwrap_or("").trim();
        if !matches!(kind, "response.create" | "response.append") {
            return Err(format!("unsupported websocket request type: {kind}"));
        }
        let first = self.request.is_null();
        if first && kind == "response.append" {
            return Err("websocket request received before response.create".into());
        }
        if (!first || value.get("input").is_some()) && !value["input"].is_array() {
            return Err("websocket request requires array field: input".into());
        }
        if value.get("input").is_none() {
            value["input"] = json!([]);
        }
        let explicit_parent = value["previous_response_id"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_owned();
        let input = value["input"].as_array().unwrap();
        let replacement = explicit_parent.is_empty()
            && (input.iter().any(|item| {
                matches!(
                    item["type"].as_str(),
                    Some("function_call" | "custom_tool_call")
                ) || item["type"] == "message" && item["role"] == "assistant"
            }) || !self.pending.iter().all(|call| {
                input.iter().any(|item| {
                    matches!(
                        item["type"].as_str(),
                        Some("function_call_output" | "custom_tool_call_output")
                    ) && item["call_id"] == *call
                })
            }));
        let full_transcript = input.iter().any(|item| {
            matches!(
                item["type"].as_str(),
                Some("compaction" | "compaction_summary")
            )
        });
        if !first {
            for field in ["model", "instructions"] {
                if value.get(field).is_none()
                    && let Some(previous) = self.request.get(field)
                {
                    value[field] = previous.clone();
                }
            }
            if incremental {
                if value["type"] == "response.append"
                    && explicit_parent.is_empty()
                    && !self.response_id.is_empty()
                {
                    value["previous_response_id"] = json!(self.response_id);
                }
                value["stream"] = json!(true);
                return Ok(value);
            }
            value
                .as_object_mut()
                .ok_or("invalid JSON websocket request")?
                .remove("previous_response_id");
            if !replacement && !full_transcript {
                let mut merged = self.request["input"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                merged.extend(self.output.iter().cloned().map(|mut item| {
                    if let Some(metadata) = item
                        .get_mut("internal_chat_message_metadata_passthrough")
                        .and_then(Value::as_object_mut)
                    {
                        metadata.remove("content_token_count");
                        if metadata.is_empty() {
                            item.as_object_mut()
                                .unwrap()
                                .remove("internal_chat_message_metadata_passthrough");
                        }
                    }
                    item
                }));
                merged.extend(value["input"].as_array().unwrap().iter().cloned());
                let mut calls = HashSet::new();
                merged.retain(|item| {
                    !matches!(
                        item["type"].as_str(),
                        Some("function_call" | "custom_tool_call")
                    ) || item["call_id"]
                        .as_str()
                        .is_none_or(|id| id.is_empty() || calls.insert(id.to_owned()))
                });
                let mut ids: HashMap<String, (usize, bool)> = HashMap::new();
                let outputs: HashSet<_> = merged
                    .iter()
                    .filter(|item| {
                        matches!(
                            item["type"].as_str(),
                            Some("function_call_output" | "custom_tool_call_output")
                        )
                    })
                    .filter_map(|item| item["call_id"].as_str().map(str::to_owned))
                    .collect();
                for (index, item) in merged.iter().enumerate() {
                    if let Some(id) = item["id"].as_str().filter(|id| !id.is_empty()) {
                        let referenced = item["call_id"]
                            .as_str()
                            .is_some_and(|call| outputs.contains(call));
                        if referenced || ids.get(id).is_none_or(|(_, previous)| !*previous) {
                            ids.insert(id.to_owned(), (index, referenced));
                        }
                    }
                }
                value["input"] = Value::Array(
                    merged
                        .into_iter()
                        .enumerate()
                        .filter(|(index, item)| {
                            item["id"].as_str().is_none_or(|id| {
                                id.is_empty() || ids.get(id).is_some_and(|(keep, _)| keep == index)
                            })
                        })
                        .map(|(_, item)| item)
                        .collect(),
                );
            }
        }
        if first && value["model"].as_str().unwrap_or("").trim().is_empty() {
            return Err("missing model in response.create request".into());
        }
        let object = value
            .as_object_mut()
            .ok_or("invalid JSON websocket request")?;
        object.remove("type");
        object.insert("stream".into(), json!(true));
        Ok(value)
    }
    fn complete(&mut self, value: &Value) {
        self.output = value["response"]["output"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if matches!(
            value["type"].as_str(),
            Some("response.completed" | "response.done")
        ) && self.output.iter().any(|item| {
            matches!(
                item["type"].as_str(),
                Some("compaction" | "compaction_summary")
            )
        }) {
            self.request["input"] = json!([]);
            self.request
                .as_object_mut()
                .unwrap()
                .remove("previous_response_id");
        }
        self.response_id = value["response"]["id"].as_str().unwrap_or("").to_owned();
        self.pending = self
            .output
            .iter()
            .filter(|item| {
                matches!(
                    item["type"].as_str(),
                    Some("function_call" | "custom_tool_call")
                )
            })
            .filter_map(|item| item["call_id"].as_str().map(str::to_owned))
            .collect();
    }
}
