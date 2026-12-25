// CLIProxyAPI internal/wstunnel (MIT), access-key isolated many-to-many device tunnel.
mod protocol;
mod wire;

use crate::{
    config::Config,
    http::common::{authentication_candidates, json_response},
    runtime::RuntimeTasks,
};
use axum::{body::Body, extract::Request, response::Response};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, StatusCode, header};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch},
};
use tokio_util::sync::CancellationToken;

const PEER_BUDGET: usize = protocol::MAX_MESSAGE;
const TENANT_BUDGET: usize = 256 << 20;
type Tenant = [u8; 32];

#[derive(Clone, Serialize)]
struct ServerInfo {
    uuid: String,
    name: String,
    #[serde(rename = "type")]
    kind: String,
}
struct Outbound {
    opcode: u8,
    data: Bytes,
    _peer: OwnedSemaphorePermit,
    _tenant: OwnedSemaphorePermit,
}
struct Peer {
    tenant: Tenant,
    generation: Arc<()>,
    info: ServerInfo,
    server: bool,
    send: mpsc::Sender<Outbound>,
    bytes: Arc<Semaphore>,
    tenant_bytes: Arc<Semaphore>,
    cancel: CancellationToken,
    close: Mutex<Option<(u16, String)>>,
}
impl Peer {
    fn enqueue(&self, opcode: u8, data: Bytes) -> bool {
        if self.cancel.is_cancelled() {
            return false;
        }
        let Ok(peer) = self.bytes.clone().try_acquire_many_owned(data.len() as u32) else {
            return false;
        };
        let Ok(tenant) = self
            .tenant_bytes
            .clone()
            .try_acquire_many_owned(data.len() as u32)
        else {
            return false;
        };
        self.send
            .try_send(Outbound {
                opcode,
                data,
                _peer: peer,
                _tenant: tenant,
            })
            .is_ok()
    }
    fn close(&self, code: u16, reason: &str) {
        let mut close = self.close.lock().unwrap_or_else(|e| e.into_inner());
        if self.cancel.is_cancelled() {
            return;
        }
        if code != 0 {
            *close = Some((code, reason.to_owned()));
        }
        self.cancel.cancel();
    }
    fn error(&self, code: &str, message: &str, target: &str, request: &str) {
        self.enqueue(
            1,
            protocol::error(code, message, target, request)
                .to_string()
                .into(),
        );
    }
}
struct Realm {
    generation: Arc<()>,
    reserved: HashMap<String, Arc<()>>,
    peers: BTreeMap<String, Arc<Peer>>,
    bytes: Arc<Semaphore>,
}
impl Default for Realm {
    fn default() -> Self {
        Self {
            generation: Arc::new(()),
            reserved: HashMap::new(),
            peers: BTreeMap::new(),
            bytes: Arc::new(Semaphore::new(TENANT_BUDGET)),
        }
    }
}
impl Realm {
    fn servers(&self) -> Vec<&ServerInfo> {
        self.peers
            .values()
            .filter(|p| p.server)
            .map(|p| &p.info)
            .collect()
    }
}
#[derive(Default)]
struct State {
    closed: bool,
    allowed: HashSet<Tenant>,
    realms: HashMap<Tenant, Realm>,
}
#[derive(Default)]
pub struct Hub {
    state: Mutex<State>,
}

struct Reservation {
    hub: Weak<Hub>,
    tenant: Tenant,
    uuid: String,
    generation: Arc<()>,
    token: Arc<()>,
}
impl Drop for Reservation {
    fn drop(&mut self) {
        let Some(hub) = self.hub.upgrade() else {
            return;
        };
        let mut state = hub.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(realm) = state.realms.get_mut(&self.tenant) {
            if Arc::ptr_eq(&realm.generation, &self.generation)
                && realm
                    .reserved
                    .get(&self.uuid)
                    .is_some_and(|token| Arc::ptr_eq(token, &self.token))
            {
                realm.reserved.remove(&self.uuid);
            }
            if realm.peers.is_empty()
                && realm.reserved.is_empty()
                && realm.bytes.available_permits() == TENANT_BUDGET
            {
                state.realms.remove(&self.tenant);
            }
        }
    }
}

impl Hub {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Call at the same publication boundary as the live config; Home never borrows local keys.
    pub fn update_config(&self, config: &Config) {
        let keys: Vec<_> = if config.get("home.enabled").and_then(Value::as_bool) == Some(true) {
            Vec::new()
        } else {
            config.value["api-keys"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        };
        self.update_allowed_api_keys(&keys);
    }

    pub fn update_allowed_api_keys(&self, keys: &[String]) {
        let allowed: HashSet<Tenant> = keys
            .iter()
            .map(|key| key.trim())
            .filter(|key| !key.is_empty())
            .map(|key| Sha256::digest(key.as_bytes()).into())
            .collect();
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return;
        }
        state.allowed = allowed;
        let revoked: Vec<_> = state
            .realms
            .keys()
            .filter(|key| !state.allowed.contains(*key))
            .copied()
            .collect();
        for key in revoked {
            if let Some(realm) = state.realms.get_mut(&key) {
                realm.reserved.clear();
                for (_, peer) in std::mem::take(&mut realm.peers) {
                    peer.close(1008, "api key revoked");
                }
                if realm.bytes.available_permits() == TENANT_BUDGET {
                    state.realms.remove(&key);
                }
            }
        }
    }

    pub fn close(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return;
        }
        state.closed = true;
        state.allowed.clear();
        for (_, realm) in state.realms.drain() {
            for peer in realm.peers.values() {
                peer.close(1001, "server shutting down");
            }
        }
    }

    fn reserve(
        self: &Arc<Self>,
        tenant: Tenant,
        uuid: String,
    ) -> Result<Reservation, (StatusCode, &'static str)> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            return Err((StatusCode::SERVICE_UNAVAILABLE, "tunnel hub is closed"));
        }
        if !state.allowed.contains(&tenant) {
            return Err((StatusCode::UNAUTHORIZED, "invalid or missing api key"));
        }
        let realm = state.realms.entry(tenant).or_default();
        if realm.reserved.contains_key(&uuid) || realm.peers.contains_key(&uuid) {
            return Err((StatusCode::CONFLICT, "device uuid already connected"));
        }
        let token = Arc::new(());
        realm.reserved.insert(uuid.clone(), token.clone());
        Ok(Reservation {
            hub: Arc::downgrade(self),
            tenant,
            uuid,
            generation: realm.generation.clone(),
            token,
        })
    }

    fn commit(&self, reservation: &Reservation, peer: Arc<Peer>) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.closed {
            peer.close(1001, "server shutting down");
            return;
        }
        let valid = state.allowed.contains(&reservation.tenant)
            && state.realms.get(&reservation.tenant).is_some_and(|realm| {
                Arc::ptr_eq(&realm.generation, &reservation.generation)
                    && realm
                        .reserved
                        .get(&reservation.uuid)
                        .is_some_and(|token| Arc::ptr_eq(token, &reservation.token))
            });
        if !valid {
            peer.close(1008, "api key revoked");
            return;
        }
        let realm = state.realms.get_mut(&reservation.tenant).unwrap();
        realm.reserved.remove(&reservation.uuid);
        if !peer.server {
            if !peer.enqueue(
                1,
                json!({"type":"server_list","servers":realm.servers()})
                    .to_string()
                    .into(),
            ) {
                peer.close(1008, "control queue overflow");
                return;
            }
        }
        realm.peers.insert(peer.info.uuid.clone(), peer.clone());
        if peer.server {
            Self::broadcast(realm, "server_online", &peer.info);
        }
    }

    fn broadcast(realm: &mut Realm, kind: &str, info: &ServerInfo) {
        let data = Bytes::from(json!({"type":kind,"server":info}).to_string());
        realm.peers.retain(|_, peer| {
            if !peer.server && !peer.enqueue(1, data.clone()) {
                peer.close(1008, "control queue overflow");
                false
            } else {
                true
            }
        });
    }

    fn unregister(&self, peer: &Arc<Peer>) {
        peer.close(0, "");
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(realm) = state
            .realms
            .get_mut(&peer.tenant)
            .filter(|realm| Arc::ptr_eq(&realm.generation, &peer.generation))
        else {
            return;
        };
        if realm
            .peers
            .get(&peer.info.uuid)
            .is_some_and(|old| Arc::ptr_eq(old, peer))
        {
            realm.peers.remove(&peer.info.uuid);
            if peer.server {
                Self::broadcast(realm, "server_offline", &peer.info);
            }
        }
        if realm.peers.is_empty()
            && realm.reserved.is_empty()
            && realm.bytes.available_permits() == TENANT_BUDGET
        {
            state.realms.remove(&peer.tenant);
        }
    }

    fn control(&self, sender: &Peer, raw: &[u8]) {
        let request = match protocol::control_value(raw) {
            Ok(request) => request,
            Err(message) => {
                sender.error("invalid_control_frame", message, "", "");
                return;
            }
        };
        if sender.server {
            sender.error(
                "unsupported_role_action",
                "only client peers can request server_list",
                "",
                &request,
            );
            return;
        }
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(realm) = state
            .realms
            .get(&sender.tenant)
            .filter(|realm| Arc::ptr_eq(&realm.generation, &sender.generation))
        else {
            return;
        };
        if !realm
            .peers
            .get(&sender.info.uuid)
            .is_some_and(|peer| std::ptr::eq(peer.as_ref(), sender))
        {
            return;
        }
        let mut value = json!({"type":"server_list"});
        if !request.is_empty() {
            value["request_id"] = json!(request);
        }
        value["servers"] = json!(realm.servers());
        if !sender.enqueue(1, value.to_string().into()) {
            sender.close(1008, "control queue overflow");
        }
    }

    fn data(&self, sender: &Peer, raw: Bytes) {
        let (source, destination) = match protocol::data(&raw) {
            Ok(view) => view,
            Err((code, message)) => {
                sender.error(code, &message, "", "");
                return;
            }
        };
        if source != sender.info.uuid {
            sender.error(
                "source_uuid_mismatch",
                "frame source uuid does not match authenticated device uuid",
                "",
                "",
            );
            return;
        }
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(realm) = state
            .realms
            .get(&sender.tenant)
            .filter(|realm| Arc::ptr_eq(&realm.generation, &sender.generation))
        else {
            return;
        };
        if !realm
            .peers
            .get(source)
            .is_some_and(|peer| std::ptr::eq(peer.as_ref(), sender))
        {
            return;
        }
        let Some(target) = realm.peers.get(destination) else {
            sender.error(
                "target_not_found",
                "target peer is not connected",
                destination,
                "",
            );
            return;
        };
        if target.server == sender.server {
            sender.error(
                "invalid_target_role",
                "cannot route data between peers of the same role",
                destination,
                "",
            );
            return;
        }
        if !target.enqueue(2, raw.clone()) {
            sender.error(
                "target_buffer_full",
                "target peer send buffer is full",
                destination,
                "",
            );
        }
    }

    pub async fn handle(
        self: Arc<Self>,
        mut request: Request<Body>,
        tasks: Arc<RuntimeTasks>,
    ) -> Response {
        let fail = |status, message: &str| json_response(status, &json!({"error":message}));
        if request.method() != http::Method::GET {
            let mut response = fail(StatusCode::METHOD_NOT_ALLOWED, "method not allowed");
            response
                .headers_mut()
                .insert(header::ALLOW, http::HeaderValue::from_static("GET"));
            return response;
        }
        let mut query: [Option<Cow<'_, [u8]>>; 6] = [None, None, None, None, None, None];
        for pair in request.uri().query().unwrap_or("").split('&') {
            if pair.contains(';') {
                continue;
            }
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let Some(key) = decode_query_component(key) else {
                continue;
            };
            let index = match key.as_ref() {
                b"key" => 0,
                b"auth_token" => 1,
                b"role" => 2,
                b"uuid" => 3,
                b"name" => 4,
                b"type" => 5,
                _ => continue,
            };
            if query[index].is_none() {
                query[index] = decode_query_component(value);
            }
        }
        let tenant = {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed {
                return fail(StatusCode::SERVICE_UNAVAILABLE, "tunnel hub is closed");
            }
            authentication_candidates(request.headers(), None)
                .into_iter()
                .map(|(key, _)| Sha256::digest(&key).into())
                .chain(
                    query[..2]
                        .iter()
                        .flatten()
                        .filter_map(|value| std::str::from_utf8(value).ok())
                        .map(str::trim)
                        .filter(|key| !key.is_empty())
                        .map(|key| Sha256::digest(key.as_bytes()).into()),
                )
                .find(|hash: &Tenant| state.allowed.contains(hash))
        };
        let Some(tenant) = tenant else {
            return fail(StatusCode::UNAUTHORIZED, "invalid or missing api key");
        };
        let field = |index: usize, header: &str| {
            query[index]
                .as_deref()
                .filter(|value| {
                    std::str::from_utf8(value).map_or(true, |value| !value.trim().is_empty())
                })
                .or_else(|| request.headers().get(header).map(|value| value.as_bytes()))
                .and_then(|value| std::str::from_utf8(value).ok())
                .unwrap_or("")
        };
        let role = field(2, "x-tunnel-role").trim().to_ascii_lowercase();
        if role != "client" && role != "server" {
            return fail(
                StatusCode::BAD_REQUEST,
                "invalid or missing role: must be client or server",
            );
        }
        let uuid = field(3, "x-tunnel-uuid").trim();
        if !protocol::uuid(uuid.as_bytes()) {
            return fail(StatusCode::BAD_REQUEST, "invalid or missing uuid");
        }
        let name = field(4, "x-tunnel-name");
        if !protocol::label(name) {
            return fail(StatusCode::BAD_REQUEST, "invalid or missing name");
        }
        let kind = if role == "server" {
            field(5, "x-tunnel-type")
        } else {
            ""
        };
        if role == "server" && !protocol::label(kind) {
            return fail(StatusCode::BAD_REQUEST, "invalid or missing type");
        }
        let info = ServerInfo {
            uuid: uuid.to_owned(),
            name: name.trim().to_owned(),
            kind: kind.trim().to_owned(),
        };
        let reservation = match self.reserve(tenant, info.uuid.clone()) {
            Ok(reservation) => reservation,
            Err((status, message)) => return fail(status, message),
        };
        let accept = match handshake(request.headers()) {
            Ok(accept) => accept,
            Err(response) => return response,
        };
        if request
            .extensions()
            .get::<hyper::upgrade::OnUpgrade>()
            .is_none()
        {
            return handshake_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "websocket: response does not implement http.Hijacker",
            );
        }
        let upgraded = hyper::upgrade::on(&mut request);
        let hub = self.clone();
        let shutdown = tasks.cancel.clone();
        tasks.spawn(async move {
            let upgraded = tokio::select! { _ = shutdown.cancelled() => return Ok(()), result = upgraded => match result { Ok(io) => io, Err(_) => return Ok(()) } };
            let (send, receive) = mpsc::channel(256);
            let tenant_bytes = {
                let state = hub.state.lock().unwrap_or_else(|e| e.into_inner());
                state.realms.get(&tenant).filter(|realm| Arc::ptr_eq(&realm.generation, &reservation.generation)).map(|realm| realm.bytes.clone()).unwrap_or_else(|| Arc::new(Semaphore::new(TENANT_BUDGET)))
            };
            let peer = Arc::new(Peer { tenant, generation: reservation.generation.clone(), info, server: role == "server", send, bytes: Arc::new(Semaphore::new(PEER_BUDGET)), tenant_bytes, cancel: CancellationToken::new(), close: Mutex::new(None) });
            hub.commit(&reservation, peer.clone());
            drop(reservation);
            hub.run(hyper_util::rt::TokioIo::new(upgraded), peer, receive, shutdown).await;
            Ok(())
        });
        Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::CONNECTION, "Upgrade")
            .header(header::UPGRADE, "websocket")
            .header("sec-websocket-accept", accept)
            .body(Body::empty())
            .unwrap()
    }

    async fn run(
        self: Arc<Self>,
        socket: impl AsyncRead + AsyncWrite + Unpin,
        peer: Arc<Peer>,
        mut queue: mpsc::Receiver<Outbound>,
        shutdown: CancellationToken,
    ) {
        let (input, mut output) = tokio::io::split(socket);
        let (pong_send, mut pong_receive) = watch::channel::<Option<Bytes>>(None);
        {
            let read = async {
                let mut reader = wire::Reader::new(input);
                loop {
                    let message = tokio::select! { biased; _ = shutdown.cancelled() => { peer.close(1001, "server shutting down"); break; }, _ = peer.cancel.cancelled() => break, message = reader.next() => message };
                    match message {
                        Ok(wire::Incoming::Text(raw)) => self.control(&peer, &raw),
                        Ok(wire::Incoming::Binary(raw)) => self.data(&peer, raw),
                        Ok(wire::Incoming::Ping(raw)) => {
                            pong_send.send_replace(Some(raw));
                        }
                        Ok(wire::Incoming::Close(code)) => {
                            peer.close(code.unwrap_or(1005), "");
                            break;
                        }
                        Err(wire::ReadError::Close(code, reason)) => {
                            peer.close(code, reason);
                            break;
                        }
                        Err(wire::ReadError::Io) => break,
                    }
                }
            };
            let write = async {
                let mut ping = tokio::time::interval_at(
                    tokio::time::Instant::now() + Duration::from_secs(30),
                    Duration::from_secs(30),
                );
                loop {
                    tokio::select! {
                        biased;
                        _ = peer.cancel.cancelled() => {
                            queue.close();
                            while queue.try_recv().is_ok() {}
                            let close = peer.close.lock().unwrap_or_else(|e| e.into_inner()).clone();
                            if let Some((code, reason)) = close {
                                let mut payload = Vec::with_capacity(2 + reason.len());
                                if code != 1005 { payload.extend_from_slice(&code.to_be_bytes()); payload.extend_from_slice(reason.as_bytes()); }
                                let _ = wire::write(&mut output, 8, &payload).await;
                            }
                            break;
                        },
                        frame = queue.recv() => {
                            let Some(frame) = frame else { break; };
                            if wire::write(&mut output, frame.opcode, &frame.data).await.is_err() { break; }
                        },
                        changed = pong_receive.changed() => {
                            if changed.is_err() { break; }
                            let payload = pong_receive.borrow_and_update().clone();
                            if let Some(payload) = payload && wire::write(&mut output, 10, &payload).await.is_err() { break; }
                        },
                        _ = ping.tick() => if wire::write(&mut output, 9, &[]).await.is_err() { break; },
                    }
                }
            };
            tokio::pin!(read, write);
            tokio::select! {
                _ = &mut read => { self.unregister(&peer); let protocol_error = peer.close.lock().unwrap_or_else(|e| e.into_inner()).as_ref().is_some_and(|(code, _)| *code == 1002); let _ = tokio::time::timeout(if protocol_error { Duration::from_millis(100) } else { Duration::from_secs(1) }, &mut write).await; },
                _ = &mut write => { self.unregister(&peer); },
            }
            // Reclaim empty realms after queued/in-flight byte permits have been released.
        }
        drop(queue);
        self.unregister(&peer);
    }
}

fn decode_query_component(value: &str) -> Option<Cow<'_, [u8]>> {
    let raw = value.as_bytes();
    if !raw.iter().any(|byte| matches!(byte, b'%' | b'+')) {
        return Some(Cow::Borrowed(raw));
    }
    let mut decoded = Vec::with_capacity(raw.len());
    let mut index = 0;
    while index < raw.len() {
        match raw[index] {
            b'%' => {
                let high = char::from(*raw.get(index + 1)?).to_digit(16)? as u8;
                let low = char::from(*raw.get(index + 2)?).to_digit(16)? as u8;
                decoded.push(high << 4 | low);
                index += 3;
            }
            byte => {
                decoded.push(if byte == b'+' { b' ' } else { byte });
                index += 1;
            }
        }
    }
    Some(Cow::Owned(decoded))
}

fn token(headers: &HeaderMap, name: &str, wanted: &str) -> bool {
    headers
        .get_all(name)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|value| value.trim().eq_ignore_ascii_case(wanted))
}
fn handshake_error(status: StatusCode, message: &str) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header("x-content-type-options", "nosniff")
        .header("sec-websocket-version", "13")
        .body(Body::from(format!("{message}\n")))
        .unwrap()
}
fn handshake(headers: &HeaderMap) -> Result<String, Response> {
    if !token(headers, "connection", "upgrade") {
        return Err(handshake_error(
            StatusCode::BAD_REQUEST,
            "websocket: the client is not using the websocket protocol: 'upgrade' token not found in 'Connection' header",
        ));
    }
    if !token(headers, "upgrade", "websocket") {
        let mut response = handshake_error(
            StatusCode::UPGRADE_REQUIRED,
            "websocket: the client is not using the websocket protocol: 'websocket' token not found in 'Upgrade' header",
        );
        response
            .headers_mut()
            .insert(header::UPGRADE, http::HeaderValue::from_static("websocket"));
        return Err(response);
    }
    if !token(headers, "sec-websocket-version", "13") {
        return Err(handshake_error(
            StatusCode::BAD_REQUEST,
            "websocket: unsupported version: 13 not found in 'Sec-Websocket-Version' header",
        ));
    }
    let key = headers
        .get("sec-websocket-key")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if STANDARD.decode(key).map_or(true, |bytes| bytes.len() != 16) {
        return Err(handshake_error(
            StatusCode::BAD_REQUEST,
            "websocket: not a websocket handshake: 'Sec-WebSocket-Key' header must be Base64 encoded value of 16-byte in length",
        ));
    }
    let digest = btls::hash::hash(
        btls::hash::MessageDigest::sha1(),
        format!("{key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11").as_bytes(),
    )
    .map_err(|_| {
        handshake_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "websocket: handshake failed",
        )
    })?;
    Ok(STANDARD.encode(digest))
}
