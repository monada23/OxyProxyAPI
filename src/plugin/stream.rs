use super::{CallbackScope, HostCallContext, HostDispatcher, NativePlugin, PluginError};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Deserialize, Serialize, thiserror::Error)]
#[error("{message}")]
pub struct StreamError {
    #[serde(default)]
    pub code: String,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub retryable: bool,
    #[serde(default)]
    pub http_status: u16,
    #[serde(default)]
    pub retry_after_seconds: Option<u64>,
    #[serde(default)]
    pub credential_scoped: bool,
}

#[derive(Debug)]
pub struct StreamChunk {
    pub payload: Bytes,
    pub error: Option<StreamError>,
}

struct StreamEntry {
    sender: mpsc::Sender<StreamChunk>,
    terminal: oneshot::Sender<StreamError>,
    closed: CancellationToken,
    cancel: CancellationToken,
}

#[derive(Default)]
pub struct StreamRegistry {
    streams: Mutex<HashMap<String, StreamEntry>>,
    next: AtomicU64,
}

impl StreamRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }
}

pub struct StreamBridge {
    registry: Arc<StreamRegistry>,
    runtime: tokio::runtime::Handle,
    downstream: Arc<HostDispatcher>,
}

struct StreamCleanup {
    registry: Arc<StreamRegistry>,
    id: String,
    callback: Mutex<Option<CallbackScope>>,
    finished: CancellationToken,
}

impl StreamCleanup {
    fn run(&self) {
        if let Ok(mut streams) = self.registry.streams.lock()
            && let Some(entry) = streams.remove(&self.id)
        {
            entry.closed.cancel();
        }
        let mut callback = self.callback.lock().unwrap_or_else(|e| e.into_inner());
        drop(callback.take());
        self.finished.cancel();
    }
}

pub struct PluginStream {
    pub headers: Value,
    pub attribution: Option<Value>,
    receiver: mpsc::Receiver<StreamChunk>,
    terminal: Option<oneshot::Receiver<StreamError>>,
    cleanup: Arc<StreamCleanup>,
    cancel: CancellationToken,
    inline: Option<VecDeque<Bytes>>,
}

impl PluginStream {
    pub async fn recv(&mut self) -> Option<Result<Bytes, StreamError>> {
        self.recv_chunk()
            .await
            .map(|chunk| chunk.error.map_or(Ok(chunk.payload), Err))
    }

    pub async fn recv_chunk(&mut self) -> Option<StreamChunk> {
        if let Some(chunks) = &mut self.inline {
            return chunks.pop_front().map(|payload| StreamChunk {
                payload,
                error: None,
            });
        }
        let chunk = tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                self.cleanup.run();
                self.receiver.close();
                self.terminal.take();
                return None;
            }
            chunk = self.receiver.recv() => chunk,
        };
        if chunk.is_some() {
            return chunk;
        }
        let error = match self.terminal.take() {
            Some(terminal) => terminal.await.ok(),
            None => None,
        };
        self.cleanup.run();
        error.map(|error| StreamChunk {
            payload: Bytes::new(),
            error: Some(error),
        })
    }
}
impl Drop for PluginStream {
    fn drop(&mut self) {
        self.cleanup.run();
        self.cancel.cancel();
    }
}

impl StreamBridge {
    pub fn new(runtime: tokio::runtime::Handle, downstream: Arc<HostDispatcher>) -> Arc<Self> {
        Self::with_registry(runtime, downstream, StreamRegistry::new())
    }

    pub fn with_registry(
        runtime: tokio::runtime::Handle,
        downstream: Arc<HostDispatcher>,
        registry: Arc<StreamRegistry>,
    ) -> Arc<Self> {
        Arc::new(Self {
            registry,
            runtime,
            downstream,
        })
    }

    pub fn registry(&self) -> Arc<StreamRegistry> {
        self.registry.clone()
    }

    pub fn dispatcher(self: &Arc<Self>) -> Arc<HostDispatcher> {
        let bridge = self.clone();
        Arc::new(move |context, method, bytes| bridge.dispatch(context, method, bytes))
    }

    fn dispatch(
        &self,
        context: HostCallContext,
        method: &str,
        bytes: &[u8],
    ) -> Result<Vec<u8>, String> {
        if !matches!(method, "host.stream.emit" | "host.stream.close") {
            return (self.downstream)(context, method, bytes);
        }
        #[derive(Default, Deserialize)]
        struct Request {
            #[serde(default)]
            stream_id: Option<String>,
            #[serde(default)]
            error: Option<String>,
            #[serde(default)]
            error_detail: Option<StreamError>,
        }
        #[derive(Default, Deserialize)]
        struct EmitRequest {
            #[serde(flatten)]
            request: Request,
            #[serde(default)]
            payload: Option<String>,
        }
        let (request, payload) = if method == "host.stream.close" {
            let request: Option<Request> = serde_json::from_slice(bytes)
                .map_err(|e| format!("decode stream close request: {e}"))?;
            (request.unwrap_or_default(), None)
        } else {
            let request: Option<EmitRequest> = serde_json::from_slice(bytes)
                .map_err(|e| format!("decode stream emit request: {e}"))?;
            let request = request.unwrap_or_default();
            (request.request, request.payload)
        };
        let payload = if method == "host.stream.emit" {
            STANDARD
                .decode(payload.unwrap_or_default())
                .map_err(|e| e.to_string())?
        } else {
            Vec::new()
        };
        let id = request.stream_id.unwrap_or_default();
        let message = request.error.unwrap_or_default();
        let error = if let Some(mut detail) = request.error_detail {
            detail.code = detail.code.trim().to_owned();
            detail.retryable = false;
            detail.message = if !detail.message.trim().is_empty() {
                detail.message.trim()
            } else if !message.trim().is_empty() {
                message.trim()
            } else {
                "plugin stream failed"
            }
            .to_owned();
            Some(detail)
        } else {
            (!message.is_empty()).then(|| StreamError {
                code: String::new(),
                message,
                retryable: false,
                http_status: 0,
                retry_after_seconds: None,
                credential_scoped: false,
            })
        };
        if method == "host.stream.close" {
            let entry = self
                .registry
                .streams
                .lock()
                .map_err(|_| "stream registry poisoned")?
                .remove(&id);
            if let Some(entry) = entry {
                entry.closed.cancel();
                // The terminal error follows every accepted chunk, even when the queue is full.
                if let Some(error) = error {
                    let _ = entry.terminal.send(error);
                }
            }
        } else {
            if id.is_empty() {
                return Err("stream id is required".into());
            }
            let (sender, closed, cancel) = {
                let streams = self
                    .registry
                    .streams
                    .lock()
                    .map_err(|_| "stream registry poisoned")?;
                let entry = streams
                    .get(&id)
                    .ok_or_else(|| format!("stream {id} is not open"))?;
                (
                    entry.sender.clone(),
                    entry.closed.clone(),
                    entry.cancel.clone(),
                )
            };
            let chunk = StreamChunk {
                payload: Bytes::from(payload),
                error,
            };
            self.runtime.block_on(async {
                let permit = tokio::select! {
                    biased;
                    _ = context.cancellation.cancelled() => return Err("context canceled".to_owned()),
                    _ = cancel.cancelled() => return Err("context canceled".to_owned()),
                    _ = closed.cancelled() => return Err(format!("stream {id} is not open")),
                    permit = sender.reserve() => permit.map_err(|_| format!("stream {id} is not open"))?,
                };
                let streams = self.registry.streams.lock().map_err(|_| "stream registry poisoned")?;
                if !streams.contains_key(&id) {
                    return Err(format!("stream {id} is not open"));
                }
                if context.cancellation.is_cancelled() || cancel.is_cancelled() {
                    return Err("context canceled".to_owned());
                }
                permit.send(chunk);
                Ok(())
            })?;
        }
        Ok(br#"{"ok":true,"result":{}}"#.to_vec())
    }

    pub async fn execute_stream(
        self: &Arc<Self>,
        plugin: &NativePlugin,
        cancel: CancellationToken,
        request: Value,
    ) -> Result<PluginStream, PluginError> {
        self.execute_stream_scoped(plugin, cancel, request, None, None)
            .await
    }

    pub async fn execute_stream_with_context(
        self: &Arc<Self>,
        plugin: &NativePlugin,
        cancel: CancellationToken,
        request: Value,
        context: Arc<crate::core::RequestContext>,
    ) -> Result<PluginStream, PluginError> {
        self.execute_stream_scoped(plugin, cancel, request, Some(context), None)
            .await
    }

    pub(super) async fn execute_stream_scoped(
        self: &Arc<Self>,
        plugin: &NativePlugin,
        cancel: CancellationToken,
        mut request: Value,
        context: Option<Arc<crate::core::RequestContext>>,
        proxy: Option<&str>,
    ) -> Result<PluginStream, PluginError> {
        let cancel = cancel.child_token();
        let id = self
            .registry
            .next
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1)
            .to_string();
        let object = request
            .as_object_mut()
            .ok_or_else(|| PluginError::Call("executor request must be an object".into()))?;
        object.insert("stream_id".into(), Value::String(id.clone()));
        let callback = plugin.open_callback(cancel.clone())?;
        if let Some(proxy) = proxy.map(str::trim).filter(|proxy| !proxy.is_empty()) {
            callback.bind_http_proxy(Arc::from(proxy))?;
        }
        if let Some(context) = context {
            callback.bind_request(context)?;
        }
        let cancel = callback.cancellation();
        let (sender, receiver) = mpsc::channel(16);
        let (close, terminal) = oneshot::channel();
        self.registry
            .streams
            .lock()
            .map_err(|_| PluginError::Call("stream registry poisoned".into()))?
            .insert(
                id.clone(),
                StreamEntry {
                    sender,
                    terminal: close,
                    closed: CancellationToken::new(),
                    cancel: cancel.clone(),
                },
            );
        let cleanup = Arc::new(StreamCleanup {
            registry: self.registry.clone(),
            id,
            callback: Mutex::new(Some(callback.clone())),
            finished: CancellationToken::new(),
        });
        let watched_cleanup = cleanup.clone();
        let watched_cancel = cancel.clone();
        self.runtime.spawn(async move {
            tokio::select! {
                _ = watched_cancel.cancelled() => watched_cleanup.run(),
                _ = watched_cleanup.finished.cancelled() => {}
            }
        });
        let mut stream = PluginStream {
            headers: json!({}),
            attribution: None,
            receiver,
            terminal: Some(terminal),
            cleanup,
            cancel: cancel.clone(),
            inline: None,
        };
        let mut response: Value = plugin
            .rpc_with_scope(&callback, "executor.execute_stream", &request)
            .await?;
        drop(callback);
        stream.headers = response
            .get_mut("headers")
            .map(Value::take)
            .unwrap_or_else(|| json!({}));
        stream.attribution = response.get_mut("attribution").map(Value::take);
        #[derive(Default, Deserialize)]
        struct InlineChunk {
            #[serde(default, rename = "Payload", alias = "payload")]
            payload: Option<String>,
            #[serde(default, rename = "Err", alias = "err")]
            error: Option<Value>,
        }
        let chunks: Option<Vec<Option<InlineChunk>>> = serde_json::from_value(
            response
                .get_mut("chunks")
                .map(Value::take)
                .unwrap_or(Value::Null),
        )?;
        if let Some(chunks) = chunks
            && !chunks.is_empty()
        {
            let mut inline = VecDeque::with_capacity(chunks.len());
            for chunk in chunks {
                let chunk = chunk.unwrap_or_default();
                // Go cannot unmarshal a non-null value into the SDK's nil error interface.
                if chunk.error.is_some() {
                    return Err(PluginError::Call(
                        "cannot unmarshal inline chunk Err into Go error interface".into(),
                    ));
                }
                let payload = STANDARD
                    .decode(chunk.payload.unwrap_or_default())
                    .map_err(|error| PluginError::Call(error.to_string()))?;
                inline.push_back(Bytes::from(payload));
            }
            stream.cleanup.run();
            stream.inline = Some(inline);
            stream.receiver.close();
            stream.terminal = None;
        }
        Ok(stream)
    }
}
