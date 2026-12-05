use super::{CallbackScope, HostCallContext, HostDispatcher, NativePlugin, PluginError};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Clone, Debug, Deserialize, Serialize, thiserror::Error)]
#[error("{message}")]
pub struct StreamError {
    pub code: String,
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

struct StreamEntry {
    sender: mpsc::Sender<Result<Bytes, StreamError>>,
    cancel: CancellationToken,
}

pub struct StreamBridge {
    streams: Mutex<HashMap<(usize, String), StreamEntry>>,
    runtime: tokio::runtime::Handle,
    downstream: Arc<HostDispatcher>,
}

pub struct PluginStream {
    pub headers: Value,
    pub attribution: Option<Value>,
    pub(crate) receiver: mpsc::Receiver<Result<Bytes, StreamError>>,
    bridge: Arc<StreamBridge>,
    instance: usize,
    id: String,
    cancel: CancellationToken,
    _callback: CallbackScope,
}

impl PluginStream {
    pub async fn recv(&mut self) -> Option<Result<Bytes, StreamError>> {
        self.receiver.recv().await
    }
}
impl Drop for PluginStream {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Ok(mut streams) = self.bridge.streams.lock() {
            streams.remove(&(self.instance, self.id.clone()));
        }
    }
}

impl StreamBridge {
    pub fn new(runtime: tokio::runtime::Handle, downstream: Arc<HostDispatcher>) -> Arc<Self> {
        Arc::new(Self {
            streams: Mutex::new(HashMap::new()),
            runtime,
            downstream,
        })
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
        #[derive(Deserialize)]
        struct Request {
            stream_id: String,
            #[serde(default)]
            payload: Option<String>,
            #[serde(default)]
            error: String,
            #[serde(default)]
            error_detail: Option<StreamError>,
        }
        let request: Request = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        let key = (context.instance_id, request.stream_id);
        let (sender, cancel) = {
            let mut streams = self
                .streams
                .lock()
                .map_err(|_| "stream registry poisoned")?;
            if method == "host.stream.close" {
                let Some(entry) = streams.remove(&key) else {
                    return Ok(br#"{"ok":true,"result":{}}"#.to_vec());
                };
                (entry.sender, entry.cancel)
            } else {
                let entry = streams
                    .get(&key)
                    .ok_or("stream is not open for this instance")?;
                (entry.sender.clone(), entry.cancel.clone())
            }
        };
        let error = request.error_detail.or_else(|| {
            (!request.error.is_empty()).then(|| StreamError {
                code: "plugin_error".into(),
                message: request.error,
                retryable: false,
                http_status: 500,
                retry_after_seconds: None,
                credential_scoped: false,
            })
        });
        let chunk = if let Some(error) = error {
            Some(Err(error))
        } else if method == "host.stream.emit" {
            Some(Ok(Bytes::from(
                STANDARD
                    .decode(request.payload.unwrap_or_default())
                    .map_err(|e| e.to_string())?,
            )))
        } else {
            None
        };
        if let Some(chunk) = chunk {
            self.runtime.block_on(async {
                tokio::select! {
                    _ = cancel.cancelled() => Err("stream canceled".to_owned()),
                    _ = context.cancellation.cancelled() => Err("callback canceled".to_owned()),
                    sent = sender.send(chunk) => sent.map_err(|_| "stream closed".to_owned()),
                }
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
        self.execute_stream_inner(plugin, cancel, request, None)
            .await
    }

    pub async fn execute_stream_with_context(
        self: &Arc<Self>,
        plugin: &NativePlugin,
        cancel: CancellationToken,
        request: Value,
        context: Arc<crate::core::RequestContext>,
    ) -> Result<PluginStream, PluginError> {
        self.execute_stream_inner(plugin, cancel, request, Some(context))
            .await
    }

    async fn execute_stream_inner(
        self: &Arc<Self>,
        plugin: &NativePlugin,
        cancel: CancellationToken,
        mut request: Value,
        context: Option<Arc<crate::core::RequestContext>>,
    ) -> Result<PluginStream, PluginError> {
        let cancel = cancel.child_token();
        let id = Uuid::new_v4().to_string();
        let instance = plugin.instance_id();
        let object = request
            .as_object_mut()
            .ok_or_else(|| PluginError::Call("executor request must be an object".into()))?;
        object.insert("stream_id".into(), Value::String(id.clone()));
        let callback = plugin.open_callback(cancel.clone())?;
        if let Some(context) = context {
            callback.bind_request(context)?;
        }
        let (sender, receiver) = mpsc::channel(16);
        self.streams
            .lock()
            .map_err(|_| PluginError::Call("stream registry poisoned".into()))?
            .insert(
                (instance, id.clone()),
                StreamEntry {
                    sender,
                    cancel: callback.cancellation(),
                },
            );
        let mut stream = PluginStream {
            headers: json!({}),
            attribution: None,
            receiver,
            bridge: self.clone(),
            instance,
            id,
            cancel: cancel.clone(),
            _callback: callback.clone(),
        };
        let response: Value = plugin
            .rpc_with_scope(&callback, "executor.execute_stream", &request)
            .await?;
        stream.headers = response
            .get("headers")
            .cloned()
            .unwrap_or_else(|| json!({}));
        stream.attribution = response.get("attribution").cloned();
        if let Some(chunks) = response
            .get("chunks")
            .and_then(Value::as_array)
            .filter(|chunks| !chunks.is_empty())
        {
            let entry = self
                .streams
                .lock()
                .map_err(|_| PluginError::Call("stream registry poisoned".into()))?
                .remove(&(instance, stream.id.clone()))
                .ok_or_else(|| {
                    PluginError::Call("stream was closed before initial chunks".into())
                })?;
            let chunks = chunks.clone();
            tokio::spawn(async move {
                for chunk in chunks {
                    let payload = chunk
                        .get("Payload")
                        .or_else(|| chunk.get("payload"))
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let decoded =
                        STANDARD
                            .decode(payload)
                            .map(Bytes::from)
                            .map_err(|error| StreamError {
                                code: "invalid_payload".into(),
                                message: error.to_string(),
                                retryable: false,
                                http_status: 500,
                                retry_after_seconds: None,
                                credential_scoped: false,
                            });
                    tokio::select! { _ = entry.cancel.cancelled() => break, result = entry.sender.send(decoded) => if result.is_err() { break; } }
                }
            });
        }
        Ok(stream)
    }
}
