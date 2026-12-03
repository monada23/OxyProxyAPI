use super::{Manager, Message, PENDING_CAPACITY, RelayError};
use axum::extract::ws::{Message as Frame, WebSocket};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::{
    collections::{HashMap, hash_map::Entry},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;

const READ_TIMEOUT: Duration = Duration::from_secs(60);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const HEARTBEAT: Duration = Duration::from_secs(30);
struct Pending {
    sender: tokio::sync::Mutex<Option<mpsc::Sender<Message>>>,
    cancel: CancellationToken,
    done: CancellationToken,
}
pub(super) struct Outgoing {
    frame: Frame,
    ack: oneshot::Sender<Result<(), RelayError>>,
}
pub(super) struct Session {
    pub id: String,
    pub provider: String,
    manager: Weak<Manager>,
    closed: CancellationToken,
    pending: Mutex<HashMap<String, Arc<Pending>>>,
    outgoing: mpsc::Sender<Outgoing>,
}
impl Session {
    pub fn new(
        id: String,
        provider: String,
        manager: Weak<Manager>,
    ) -> (Arc<Self>, mpsc::Receiver<Outgoing>) {
        let (outgoing, receiver) = mpsc::channel(PENDING_CAPACITY);
        (
            Arc::new(Self {
                id,
                provider,
                manager,
                closed: CancellationToken::new(),
                pending: Mutex::new(HashMap::new()),
                outgoing,
            }),
            receiver,
        )
    }
    async fn write(&self, message: Message, cancel: &CancellationToken) -> Result<(), RelayError> {
        let text =
            serde_json::to_string(&message).map_err(|error| RelayError(error.to_string()))?;
        let (ack, receipt) = oneshot::channel();
        tokio::select! {
            biased;
            _ = self.closed.cancelled() => return Err(RelayError::closed()),
            _ = cancel.cancelled() => return Err(RelayError::cancelled()),
            result = self.outgoing.send(Outgoing { frame: Frame::Text(text.into()), ack }) => result.map_err(|_| RelayError::closed())?,
        }
        tokio::select! {
            _ = self.closed.cancelled() => Err(RelayError::closed()),
            _ = cancel.cancelled() => Err(RelayError::cancelled()),
            result = receipt => result.map_err(|_| RelayError::closed())?,
        }
    }
    pub async fn request(
        self: &Arc<Self>,
        message: Message,
        cancel: CancellationToken,
    ) -> Result<mpsc::Receiver<Message>, RelayError> {
        if message.id.is_empty() {
            return Err(RelayError("wsrelay: message id is required".into()));
        }
        if self.closed.is_cancelled() {
            return Err(RelayError::closed());
        }
        let id = message.id.clone();
        let (sender, receiver) = mpsc::channel(PENDING_CAPACITY);
        let pending = Arc::new(Pending {
            sender: tokio::sync::Mutex::new(Some(sender)),
            cancel: cancel.clone(),
            done: CancellationToken::new(),
        });
        {
            let mut requests = self.pending.lock().unwrap_or_else(|p| p.into_inner());
            if self.closed.is_cancelled() {
                return Err(RelayError::closed());
            }
            match requests.entry(id.clone()) {
                Entry::Occupied(_) => {
                    return Err(RelayError(format!("wsrelay: duplicate message id {id}")));
                }
                Entry::Vacant(entry) => {
                    entry.insert(pending.clone());
                }
            }
        }
        let weak = Arc::downgrade(self);
        let request_id = id.clone();
        let request = pending.clone();
        tokio::spawn(async move {
            tokio::select! { biased; _ = request.done.cancelled() => return, _ = request.cancel.cancelled() => {} }
            if let Some(session) = weak.upgrade() {
                session
                    .pending
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&request_id);
            }
            request.sender.lock().await.take();
            request.done.cancel();
        });
        if let Err(error) = self.write(message, &cancel).await {
            self.pending
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&id);
            pending.done.cancel();
            pending.sender.lock().await.take();
            return Err(error);
        }
        Ok(receiver)
    }
    async fn dispatch(&self, message: Message) -> Result<(), RelayError> {
        if message.kind == "ping" {
            return self
                .write(
                    Message {
                        id: message.id,
                        kind: "pong".into(),
                        payload: None,
                    },
                    &CancellationToken::new(),
                )
                .await;
        }
        let pending = self
            .pending
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&message.id)
            .cloned();
        if let Some(pending) = pending {
            let terminal = matches!(
                message.kind.as_str(),
                "http_response" | "error" | "stream_end"
            );
            let id = message.id.clone();
            let mut sender = pending.sender.lock().await;
            if let Some(channel) = sender.as_ref() {
                tokio::select! {
                    biased;
                    _ = self.closed.cancelled() => return Ok(()),
                    _ = pending.cancel.cancelled() => return Ok(()),
                    _ = channel.send(message) => {},
                }
            }
            if terminal {
                sender.take();
                pending.done.cancel();
                self.pending
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&id);
            }
        }
        Ok(())
    }
    pub fn close(&self, cause: RelayError) {
        if self.closed.is_cancelled() {
            return;
        }
        // The map lock makes cleanup and request insertion one lifecycle boundary.
        let pending = {
            let mut pending = self.pending.lock().unwrap_or_else(|p| p.into_inner());
            if self.closed.is_cancelled() {
                return;
            }
            self.closed.cancel();
            std::mem::take(&mut *pending)
        };
        for (_, pending) in pending {
            pending.done.cancel();
            let cause = cause.clone();
            tokio::spawn(async move {
                if let Some(sender) = pending.sender.lock().await.take() {
                    if !pending.cancel.is_cancelled() {
                        let _ = sender
                            .send(Message {
                                id: String::new(),
                                kind: "error".into(),
                                payload: json!({"error": cause.to_string()}).as_object().cloned(),
                            })
                            .await;
                    }
                }
            });
        }
        if let Some(manager) = self.manager.upgrade() {
            manager.remove(self, &cause);
        }
    }
    pub async fn run(self: Arc<Self>, socket: WebSocket, mut outgoing: mpsc::Receiver<Outgoing>) {
        let (mut sink, mut source) = socket.split();
        let writer_session = self.clone();
        let writer = tokio::spawn(async move {
            let mut heartbeat = tokio::time::interval_at(Instant::now() + HEARTBEAT, HEARTBEAT);
            loop {
                let (frame, ack) = tokio::select! {
                    biased;
                    _ = writer_session.closed.cancelled() => break,
                    message = outgoing.recv() => match message { Some(message) => (message.frame, Some(message.ack)), None => break },
                    _ = heartbeat.tick() => (Frame::Ping(bytes::Bytes::from_static(b"ping")), None),
                };
                let result = match timeout(WRITE_TIMEOUT, sink.send(frame)).await {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(error)) => Err(RelayError(error.to_string())),
                    Err(_) => Err(RelayError("wsrelay: write timeout".into())),
                };
                if let Some(ack) = ack {
                    let _ = ack.send(result.clone());
                }
                if let Err(error) = result {
                    writer_session.close(error);
                    break;
                }
            }
            // Dropping the sink also closes a peer which is not reading control frames.
        });
        let mut deadline = Instant::now() + READ_TIMEOUT;
        let cause = loop {
            let frame = tokio::select! {
                biased;
                _ = self.closed.cancelled() => break RelayError::closed(),
                _ = tokio::time::sleep_until(deadline) => break RelayError("wsrelay: read timeout".into()),
                frame = source.next() => frame,
            };
            let message = match frame {
                Some(Ok(Frame::Pong(_))) => {
                    deadline = Instant::now() + READ_TIMEOUT;
                    continue;
                }
                Some(Ok(Frame::Ping(_))) => continue,
                Some(Ok(Frame::Close(_))) | None => break RelayError::closed(),
                Some(Ok(Frame::Text(text))) => serde_json::from_str::<Message>(&text),
                Some(Ok(Frame::Binary(bytes))) => serde_json::from_slice::<Message>(&bytes),
                Some(Err(error)) => break RelayError(error.to_string()),
            };
            match message {
                Ok(message) => {
                    if let Err(error) = self.dispatch(message).await {
                        break error;
                    }
                }
                Err(error) => break RelayError(error.to_string()),
            }
        };
        self.close(cause);
        writer.abort();
        let _ = writer.await;
    }
}
