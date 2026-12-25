use super::*;
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use futures_util::StreamExt;
use wreq::ws::message::Message as UpstreamMessage;

struct SocketGuard(Arc<RealtimeSession>);
impl Drop for SocketGuard {
    fn drop(&mut self) {
        self.0.cancel.cancel();
    }
}
pub(super) async fn upgrade(
    State(state): State<Arc<RealtimeState>>,
    upgrade: Result<WebSocketUpgrade, axum::extract::ws::rejection::WebSocketUpgradeRejection>,
    path: Result<axum::extract::Path<String>, axum::extract::rejection::PathRejection>,
    request: Request,
) -> Response {
    let uri = request.uri().clone();
    let authenticated = match auth::authenticate(&state, request, true).await {
        Ok(value) => value,
        Err(error) => return error,
    };
    let upgrade = match upgrade {
        Ok(upgrade) => upgrade,
        Err(_) => {
            let mut response = if uri.path().starts_with("/v1/live/") {
                live_error(
                    uri.path(),
                    StatusCode::UPGRADE_REQUIRED,
                    "WebSocket upgrade required",
                )
            } else {
                error(
                    StatusCode::UPGRADE_REQUIRED,
                    "WebSocket upgrade required",
                    "invalid_request_error",
                    "websocket_upgrade_required",
                )
            };
            response
                .headers_mut()
                .insert(header::UPGRADE, HeaderValue::from_static("websocket"));
            return response;
        }
    };
    let path_id = path.ok().map(|axum::extract::Path(id)| id);
    let query_id = authenticated
        .public
        .query
        .iter()
        .find(|(name, _)| name == "call_id")
        .map(|(_, value)| value.trim())
        .filter(|id| !id.is_empty());
    let call_id = if authenticated.public.path.starts_with("/v1/realtime/calls/")
        || authenticated.public.path.starts_with("/v1/live/")
    {
        Some(path_id.as_deref().unwrap_or("").trim())
    } else {
        query_id
    };
    let mut lease = None;
    let runtime = if let Some(call_id) = call_id {
        if !valid_id(call_id) {
            return live_error(
                uri.path(),
                StatusCode::BAD_REQUEST,
                "Invalid Codex live call ID",
            );
        }
        let claimed = match state
            .calls
            .claim(call_id, authenticated.access(), Utc::now())
        {
            CallClaim::Acquired(lease) => lease,
            CallClaim::Missing => {
                return live_error(
                    uri.path(),
                    StatusCode::NOT_FOUND,
                    "Codex live session not found",
                );
            }
            CallClaim::Forbidden => {
                return error(
                    StatusCode::FORBIDDEN,
                    if authenticated.secret.is_some() {
                        "Realtime client secret is not valid for this call"
                    } else {
                        "Realtime call belongs to another API principal"
                    },
                    "invalid_request_error",
                    if authenticated.secret.is_some() {
                        "realtime_client_secret_scope_mismatch"
                    } else {
                        "realtime_call_scope_mismatch"
                    },
                );
            }
            CallClaim::Busy => {
                return live_error(
                    uri.path(),
                    StatusCode::CONFLICT,
                    "Codex live session already joining",
                );
            }
        };
        let runtime = state
            .sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(call_id)
            .cloned();
        lease = Some(claimed);
        let Some(runtime) = runtime else {
            return live_error(
                uri.path(),
                StatusCode::NOT_FOUND,
                "Codex live session not found",
            );
        };
        if let Err(error) = runtime
            .authorize(&authenticated.public.context(
                runtime.context().requested_model.clone(),
                authenticated.public.path.clone(),
                "realtime",
                "codex",
            ))
            .await
        {
            return execution_error(&error, "openai");
        }
        runtime
    } else {
        let requested = authenticated
            .public
            .query
            .iter()
            .find(|(name, _)| name == "model")
            .map(|(_, model)| model.trim())
            .filter(|model| !model.is_empty())
            .unwrap_or("gpt-realtime");
        let selected = selection_model(requested);
        if authenticated
            .secret
            .as_ref()
            .is_some_and(|secret| selection_model(payload::model(&secret.session)) != selected)
        {
            return error(
                StatusCode::FORBIDDEN,
                "Realtime client secret is not valid for the requested model",
                "invalid_request_error",
                "realtime_client_secret_scope_mismatch",
            );
        }
        let mut execution = authenticated.public.execution(
            Arc::<str>::from(selected.clone()),
            Bytes::new(),
            "realtime",
            "codex",
            true,
            "realtime",
        );
        execution
            .metadata
            .insert("realtime_requested_model".into(), json!(requested));
        let mut context = (*authenticated.public.context(
            Arc::<str>::from(selected),
            authenticated.public.path.clone(),
            "realtime",
            "codex",
        ))
        .clone();
        context.execution_session_id = Some(Arc::from(uuid::Uuid::new_v4().to_string()));
        match state
            .public
            .coordinator
            .open_realtime(
                execution,
                Arc::new(context),
                authenticated.public.authority.clone(),
                state.public.coordinator.tasks.cancel.child_token(),
            )
            .await
        {
            Ok(runtime) => runtime,
            Err(error) => return execution_error(&error, "openai"),
        }
    };
    let mut guard = lease.is_none().then(|| SocketGuard(runtime.clone()));
    let socket = match runtime
        .websocket(
            call_id,
            authenticated.public.headers.clone(),
            authenticated.public.path.clone(),
        )
        .await
    {
        Ok(crate::transport::WebSocketUpgrade::Connected { socket, .. }) => socket,
        Ok(crate::transport::WebSocketUpgrade::Rejected(response)) => {
            if lease.is_none() {
                runtime.close().await;
            }
            let status = response.status;
            let body = to_bytes(response.body, 16 << 20).await.unwrap_or_default();
            if status == StatusCode::UNAUTHORIZED {
                let mut downstream = Response::new(Body::from(body));
                *downstream.status_mut() = status;
                *downstream.headers_mut() = response_headers(&response.headers);
                return downstream;
            }
            let mut downstream = if call_id.is_some() {
                live_error(
                    &authenticated.public.path,
                    status,
                    "Codex live sideband upstream unavailable",
                )
            } else if matches!(status, StatusCode::NOT_FOUND | StatusCode::NOT_IMPLEMENTED) {
                error(
                    StatusCode::NOT_IMPLEMENTED,
                    "Direct Realtime WebSocket is not supported by the Codex OAuth upstream",
                    "not_supported_error",
                    "realtime_capability_not_supported",
                )
            } else {
                error(
                    status,
                    "Codex Realtime WebSocket upstream unavailable",
                    "api_error",
                    "realtime_websocket_upstream_unavailable",
                )
            };
            for name in ["retry-after", "x-request-id", "openai-request-id"] {
                for value in response.headers.get_all(name) {
                    downstream.headers_mut().append(name, value.clone());
                }
            }
            return downstream;
        }
        Err(error) => {
            if lease.is_none() {
                runtime.close().await;
            }
            return execution_error(&error, "openai");
        }
    };
    let mut socket = socket;
    if lease.is_none() {
        runtime.accepted().await;
        if let Some(secret) = &authenticated.secret {
            let mut session = secret.session.clone();
            for field in ["model", "id", "object", "expires_at", "client_secret"] {
                session.as_object_mut().unwrap().remove(field);
            }
            if socket
                .send(UpstreamMessage::text(
                    json!({"type":"session.update","session":session}).to_string(),
                ))
                .await
                .is_err()
            {
                runtime.close().await;
                return error(
                    StatusCode::BAD_GATEWAY,
                    "Failed to apply Realtime client secret session",
                    "api_error",
                    "realtime_upstream_unavailable",
                );
            }
        }
    }
    let protocol = socket
        .protocol()
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let upgrade = if let Some(protocol) = protocol {
        upgrade.protocols([protocol])
    } else {
        upgrade
    };
    let response = upgrade
        .max_message_size(16 << 20)
        .on_upgrade(move |downstream| async move {
            let _guard = guard.take().unwrap_or_else(|| SocketGuard(runtime.clone()));
            relay(downstream, socket, runtime, lease).await;
        });
    response
}

async fn relay(
    mut downstream: WebSocket,
    mut upstream: wreq::ws::WebSocket,
    runtime: Arc<RealtimeSession>,
    lease: Option<crate::runtime::realtime::CallLease>,
) {
    let cancel = runtime.cancel.clone();
    let context = runtime.context();
    loop {
        tokio::select! { biased;
            _ = cancel.cancelled() => break,
            message = downstream.next() => {
                let Some(Ok(message)) = message else { break };
                let (payload, mut outgoing) = match message {
                    Message::Text(text) => (Some(Bytes::copy_from_slice(text.as_bytes())), UpstreamMessage::text(text.to_string())),
                    Message::Binary(bytes) => (Some(bytes.clone()), UpstreamMessage::Binary(bytes)),
                    Message::Ping(_) | Message::Pong(_) => continue,
                    Message::Close(frame) => { let _ = upstream.send(UpstreamMessage::Close(frame.map(|frame| wreq::ws::message::CloseFrame { code: frame.code.into(), reason: frame.reason.to_string().into() }))).await; break; }
                };
                if let Some(payload) = payload {
                    match runtime.before_input(&payload, &context).await {
                        Ok(Some(payload)) => { outgoing = if matches!(outgoing, UpstreamMessage::Text(_)) { UpstreamMessage::text(String::from_utf8_lossy(&payload).into_owned()) } else { UpstreamMessage::Binary(payload) }; },
                        Ok(None) => {},
                        Err(error) => { send_error(&mut downstream, execution_error(&error, "openai")).await; break; }
                    }
                }
                if tokio::select! { biased; _ = cancel.cancelled() => true, result = upstream.send(outgoing) => result.is_err() } { break; }
            },
            message = upstream.next() => {
                let Some(Ok(message)) = message else { break };
                let payload = match &message {
                    UpstreamMessage::Text(text) => Some(text.as_bytes()),
                    UpstreamMessage::Binary(bytes) => Some(bytes.as_ref()),
                    _ => None,
                };
                let delivery = if let Some(payload) = payload {
                    match runtime.observe_output(payload).await {
                        Ok(delivery) => delivery,
                        Err(error) => { send_error(&mut downstream, execution_error(&error,"openai")).await; break; }
                    }
                } else { None };
                let outgoing = match message {
                    UpstreamMessage::Text(text) => Message::Text(text.to_string().into()),
                    UpstreamMessage::Binary(bytes) => Message::Binary(bytes),
                    UpstreamMessage::Close(frame) => { let _ = downstream.send(Message::Close(frame.map(|frame| CloseFrame { code: frame.code.into(), reason: frame.reason.to_string().into() }))).await; break; },
                    UpstreamMessage::Ping(_) | UpstreamMessage::Pong(_) => continue,
                };
                if tokio::select! { biased; _ = cancel.cancelled() => true, result = downstream.send(outgoing) => result.is_err() } { break; }
                drop(delivery);
            }
        }
    }
    drop(upstream);
    drop(downstream);
    if let Some(lease) = lease {
        let _ = lease.complete().await;
    }
    runtime.close().await;
}
async fn send_error(socket: &mut WebSocket, response: Response) {
    let bytes = to_bytes(response.into_body(), 64 << 10)
        .await
        .unwrap_or_default();
    let mut value: Value = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| json!({"error":{"message":"Realtime session failed"}}));
    value["type"] = json!("error");
    let _ = socket.send(Message::Text(value.to_string().into())).await;
}
