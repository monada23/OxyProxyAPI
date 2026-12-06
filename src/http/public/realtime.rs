//! Codex live/realtime HTTP contract, ported from CLIProxyAPI 1c0d1cd5 (MIT).
mod auth;
mod payload;
mod socket;

use super::{errors::execution_error, request::{PublicRequest, read_request}, state::PublicState};
use crate::{core::coordinator::realtime::RealtimeSession, http::common::json_response, runtime::realtime::{CallAccess, CallClaim, CallOwner, CallRegistration, CallRoute, Calls, ClientSecrets}};
use axum::{Router, body::{Body, to_bytes}, extract::{Request, State}, response::Response, routing::{get, post}};
use bytes::Bytes;
use chrono::Utc;
use http::{HeaderMap, HeaderValue, StatusCode, header};
use serde_json::{Value, json};
use std::{collections::HashMap, sync::{Arc, Mutex}};

struct RealtimeState {
    public: Arc<PublicState>,
    secrets: ClientSecrets,
    issuers: auth::Issuers,
    calls: Arc<Calls>,
    sessions: Mutex<HashMap<String, Arc<RealtimeSession>>>,
}
pub fn routes(public: Arc<PublicState>) -> Router {
    let max = public.config.read().unwrap_or_else(|e| e.into_inner()).get("codex.live-media-relay.max-sessions").and_then(Value::as_u64).filter(|n| *n > 0).unwrap_or(32) as usize;
    let state = Arc::new(RealtimeState { public, secrets: ClientSecrets::default(), issuers: Mutex::default(), calls: Arc::new(Calls::new(max)), sessions: Mutex::default() });
    let calls = state.calls.clone();
    let cancel = state.public.coordinator.tasks.cancel.clone();
    state.public.coordinator.tasks.spawn_service(async move { calls.run_cleanup(cancel).await });
    Router::new()
        .route("/v1/live", post(create_call))
        .route("/v1/live/{call_id}", get(socket::upgrade))
        .route("/v1/realtime", get(socket::upgrade).post(create_call))
        .route("/v1/realtime/calls", post(create_call))
        .route("/v1/realtime/calls/{call_id}", get(socket::upgrade))
        .route("/v1/realtime/client_secrets", post(auth::create))
        .route("/v1/realtime/sessions", post(auth::create))
        .route("/v1/realtime/transcription_sessions", post(capability))
        .route("/v1/realtime/translations", get(capability).post(capability))
        .route("/v1/realtime/translations/client_secrets", post(capability))
        .route("/v1/realtime/calls/{call_id}/hangup", post(hangup))
        .route("/v1/realtime/calls/{call_id}/accept", post(capability))
        .route("/v1/realtime/calls/{call_id}/reject", post(capability))
        .route("/v1/realtime/calls/{call_id}/refer", post(capability))
        .with_state(state)
}
pub use crate::runtime::realtime::selection_model;
fn valid_id(id: &str) -> bool { !id.is_empty() && id.len() <= 128 && id.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte,b'_'|b'-')) }
fn error(status: StatusCode, message: &str, kind: &str, code: &str) -> Response { json_response(status, &json!({"error":{"message":message,"type":kind,"param":null,"code":code}})) }
fn live_error(path: &str, status: StatusCode, message: &str) -> Response {
    if path.starts_with("/v1/realtime") {
        let kind = if status == StatusCode::UNAUTHORIZED { "authentication_error" } else if status.is_client_error() { "invalid_request_error" } else { "api_error" };
        error(status, message, kind, "realtime_request_failed")
    } else { json_response(status, &json!({"error":message})) }
}
fn response_headers(source: &HeaderMap) -> HeaderMap {
    let mut destination = HeaderMap::new();
    for name in ["content-type","location","retry-after","x-request-id","openai-request-id"] { for value in source.get_all(name) { destination.append(name, value.clone()); } }
    destination
}
async fn capability(State(state): State<Arc<RealtimeState>>, request: Request) -> Response {
    let ephemeral = request.uri().path() == "/v1/realtime/translations";
    let authenticated = match auth::authenticate(&state, request, ephemeral).await { Ok(value) => value, Err(error) => return error };
    let path = authenticated.public.path.as_ref();
    let capability = if path.contains("translations") { "Realtime translation sessions".to_owned() } else if path.ends_with("transcription_sessions") { "Realtime transcription-only sessions".to_owned() } else { format!("Realtime SIP {}", path.rsplit('/').next().unwrap_or("control")) };
    error(StatusCode::NOT_IMPLEMENTED, &format!("{capability} are not supported by the ChatGPT/Codex OAuth upstream"), "not_supported_error", "realtime_capability_not_supported")
}
struct SetupGuard(Arc<RealtimeSession>, bool);
impl Drop for SetupGuard { fn drop(&mut self) { if !self.1 { self.0.cancel.cancel(); } } }
async fn create_call(State(state): State<Arc<RealtimeState>>, request: Request) -> Response {
    let authenticated = match auth::authenticate(&state, request, true).await { Ok(value) => value, Err(error) => return error };
    let public = &authenticated.public;
    let (mut body, content_type, model) = match payload::call(public, authenticated.secret.as_ref()).await { Ok(value) => value, Err(error) => return error };
    let mut execution = public.execution(Arc::<str>::from(model.clone()), body.clone(), "realtime", "codex", true, "realtime");
    execution.headers.insert(header::CONTENT_TYPE, content_type.clone());
    let mut context = (*public.context(Arc::<str>::from(model.clone()), public.path.clone(), "realtime", "codex")).clone();
    context.execution_session_id = Some(Arc::from(uuid::Uuid::new_v4().to_string()));
    let runtime = match state.public.coordinator.open_realtime(execution, Arc::new(context), public.authority.clone(), state.public.coordinator.tasks.cancel.child_token()).await { Ok(value) => value, Err(error) => return execution_error(&error,"openai") };
    let mut guard = SetupGuard(runtime.clone(), false);
    body = runtime.payload();
    let mut retained = false;
    let result = async {
        let config = state.public.config.read().unwrap_or_else(|e| e.into_inner()).clone();
        let media = if let Some(config) = payload::media_config(&public.path, &config)? {
            let offer = payload::sdp(&public.path, &body, content_type.to_str().unwrap_or(""))?;
            let media = runtime.media(config).await.map_err(|_| live_error(&public.path, StatusCode::BAD_GATEWAY, "Failed to initialize Codex live media relay"))?;
            media.bind_realtime(runtime.clone()).await;
            let close_media = media.clone(); let close_runtime = runtime.clone();
            state.public.coordinator.tasks.spawn(async move {
                tokio::select! { _ = close_media.cancel.cancelled() => {}, _ = close_runtime.cancel.cancelled() => {} }
                close_runtime.cancel.cancel(); close_media.close().await
            });
            let prepared = async {
                let answer = media.accept_offer(&offer).await.map_err(|_| live_error(&public.path, StatusCode::BAD_REQUEST, "Invalid Codex live SDP offer"))?;
                let offer = media.upstream_offer().await.map_err(|_| live_error(&public.path, StatusCode::BAD_GATEWAY, "Failed to prepare Codex live SDP offer"))?;
                body = payload::replace_sdp(&public.path, &body, content_type.to_str().unwrap_or(""), offer)?;
                Ok::<_,Response>(answer)
            }.await;
            match prepared { Ok(answer) => Some((media,answer)), Err(error) => { let _ = media.close().await; return Err(error); } }
        } else { None };
        let response = runtime.http(body, Some(&content_type), None).await.map_err(|error| execution_error(&error,"openai"));
        let response = match response { Ok(response) => response, Err(error) => { if let Some((media,_)) = &media { let _ = media.close().await; } return Err(error); } };
        let status = response.status;
        let mut headers = response_headers(&response.headers);
        let response_body = to_bytes(response.body, 16 << 20).await.map_err(|_| live_error(&public.path, StatusCode::BAD_GATEWAY, "Failed to read Codex live response"))?;
        let mut downstream_body = response_body.clone();
        if status.is_success() {
            runtime.accepted().await;
            let id = response.headers.get(header::LOCATION).and_then(|value| value.to_str().ok()).and_then(payload::call_id);
            if media.is_some() && id.is_none() { if let Some((media,_)) = &media { let _ = media.close().await; } return Err(live_error(&public.path, StatusCode::BAD_GATEWAY, "Codex live response is missing a valid call ID")); }
            if let Some((media,answer)) = &media {
                let answer_sdp = payload::sdp(&public.path, &response_body, response.headers.get(header::CONTENT_TYPE).and_then(|v|v.to_str().ok()).unwrap_or(""));
                let applied = match answer_sdp { Ok(answer) => media.apply_upstream_answer(&answer).await, Err(error) => { let _ = media.close().await; return Err(error); } };
                if applied.is_err() { let _ = media.close().await; return Err(live_error(&public.path, StatusCode::BAD_GATEWAY,"Invalid Codex live upstream SDP answer")); }
                downstream_body = Bytes::copy_from_slice(answer.as_bytes()); headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/sdp"));
            }
            if let Some(id) = id {
                if public.path.starts_with("/v1/realtime") { headers.insert(header::LOCATION, HeaderValue::from_str(&format!("/v1/realtime/calls/{id}")).unwrap()); }
                let call = state.calls.insert(CallRegistration {
                    call_id: id.clone(), route: CallRoute { credential_id: runtime.credential_id(), model: Arc::from(model), session_id: runtime.context().session_id.clone().unwrap_or_default(), parent_session_id: runtime.context().parent_session_id.clone().unwrap_or_default(), context: Some(runtime.context()) },
                    owner: CallOwner { principal: public.caller_scope.clone(), provider: public.access.provider.clone(), client_secret_principal: authenticated.secret.as_ref().map(|secret| Arc::from(secret.principal.as_str())).unwrap_or_default() },
                    session: authenticated.secret.as_ref().map(|secret|secret.session.clone()).unwrap_or(Value::Null), media: media.as_ref().map(|(media,_)|media.clone()), cancel: runtime.cancel.clone(),
                }, Utc::now()).await.map_err(|_| live_error(&public.path, StatusCode::TOO_MANY_REQUESTS,"Realtime media capacity exhausted"))?;
                state.sessions.lock().unwrap_or_else(|e|e.into_inner()).insert(id.clone(), runtime.clone());
                let cleanup_state = state.clone(); let cleanup_runtime = runtime.clone();
                state.public.coordinator.tasks.spawn(async move {
                    if let Some(media) = &call.media { tokio::select! { _ = call.cancel.cancelled() => {}, _ = media.cancel.cancelled() => {} } } else { call.cancel.cancelled().await; }
                    let _ = cleanup_state.calls.complete(&call).await;
                    cleanup_runtime.close().await;
                    let mut sessions = cleanup_state.sessions.lock().unwrap_or_else(|e|e.into_inner());
                    if sessions.get(&id).is_some_and(|current|Arc::ptr_eq(current,&cleanup_runtime)) { sessions.remove(&id); }
                    Ok(())
                });
                retained = true;
            }
        } else if let Some((media,_)) = &media { let _ = media.close().await; }
        let mut downstream = Response::new(Body::from(downstream_body)); *downstream.status_mut() = status; *downstream.headers_mut() = headers;
        Ok(downstream)
    }.await;
    guard.1 = retained;
    if !retained { runtime.close().await; }
    result.unwrap_or_else(|error|error)
}
async fn hangup(State(state): State<Arc<RealtimeState>>, request: Request) -> Response {
    let authenticated = match auth::authenticate(&state, request, false).await { Ok(value) => value, Err(error) => return error };
    let public = &authenticated.public;
    let id = public.path.trim_end_matches("/hangup").rsplit('/').next().unwrap_or("");
    if !valid_id(id) { return error(StatusCode::BAD_REQUEST,"Invalid Realtime call ID","invalid_request_error","invalid_call_id"); }
    let call = state.calls.get(id, authenticated.access(), Utc::now());
    let Some(call) = call else {
        let exists = state.sessions.lock().unwrap_or_else(|e| e.into_inner()).contains_key(id);
        return if exists { error(StatusCode::FORBIDDEN,"Realtime call belongs to another API principal","invalid_request_error","realtime_call_scope_mismatch") } else { error(StatusCode::NOT_FOUND,"Realtime call not found","invalid_request_error","realtime_call_not_found") };
    };
    let runtime = state.sessions.lock().unwrap_or_else(|e|e.into_inner()).get(id).cloned();
    let Some(runtime) = runtime else { return error(StatusCode::NOT_FOUND,"Realtime call not found","invalid_request_error","realtime_call_not_found"); };
    if let Err(error) = runtime.authorize(&public.context(call.route.model.clone(), public.path.clone(), "realtime", "codex")).await { return execution_error(&error,"openai"); }
    let response = match runtime.http(public.body.clone(), public.headers.get(header::CONTENT_TYPE), Some(id)).await { Ok(response) => response, Err(error) => return execution_error(&error,"openai") };
    let status = response.status; let mut headers = response_headers(&response.headers); headers.remove(header::LOCATION);
    let body = match to_bytes(response.body,16 << 20).await { Ok(body) => body, Err(_) => return error(StatusCode::BAD_GATEWAY,"Failed to read Realtime hangup response","api_error","realtime_upstream_unavailable") };
    if status.is_success() { let _ = state.calls.complete(&call).await; runtime.close().await; }
    let mut downstream = Response::new(Body::from(body)); *downstream.status_mut() = status; *downstream.headers_mut() = headers; downstream
}
