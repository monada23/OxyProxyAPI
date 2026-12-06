use std::collections::VecDeque;

use super::*;

pub const STREAM_CHUNK_HEADER_INIT_INDEX: i64 = -1;
const MAX_HISTORY_CHUNKS: usize = 64;
const MAX_HISTORY_BYTES: usize = 1024 * 1024;

#[derive(Default)]
pub struct StreamChunkHistory {
    chunks: VecDeque<Bytes>,
    bytes: usize,
}

impl StreamChunkHistory {
    /// Record only transformed payloads actually delivered, never dropped or merely probed chunks.
    pub fn record_delivered(&mut self, chunk: Bytes) {
        if chunk.is_empty() {
            return;
        }
        if chunk.len() > MAX_HISTORY_BYTES {
            self.chunks.clear();
            self.bytes = 0;
            return;
        }
        while self.chunks.len() >= MAX_HISTORY_CHUNKS
            || self.bytes + chunk.len() > MAX_HISTORY_BYTES
        {
            if let Some(oldest) = self.chunks.pop_front() {
                self.bytes -= oldest.len();
            }
        }
        self.bytes += chunk.len();
        // Copy the window, so a tiny Bytes slice cannot retain an unbounded backing allocation.
        self.chunks.push_back(Bytes::copy_from_slice(&chunk));
    }

    pub fn len(&self) -> usize {
        self.chunks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty()
    }

    pub fn byte_len(&self) -> usize {
        self.bytes
    }
}

pub struct StreamChunkInterceptRequest<'a> {
    pub request_id: &'a str,
    pub source_format: &'a str,
    pub model: &'a str,
    pub requested_model: &'a str,
    pub request_headers: &'a HeaderMap,
    pub response_headers: &'a HeaderMap,
    pub original_request: &'a [u8],
    pub request_body: &'a [u8],
    pub body: &'a Bytes,
    pub history_chunks: &'a StreamChunkHistory,
    pub chunk_index: i64,
    pub metadata: &'a BTreeMap<String, Value>,
}

pub struct StreamChunkInterceptResponse {
    pub headers: HeaderMap,
    pub body: Bytes,
    pub drop_chunk: bool,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "PascalCase")]
struct WireResponse {
    headers: Option<BTreeMap<String, Option<Vec<String>>>>,
    body: Option<String>,
    clear_headers: Option<Vec<String>>,
    drop_chunk: bool,
}

impl RequestInterceptors {
    pub async fn intercept_stream_chunk(
        &self,
        request: StreamChunkInterceptRequest<'_>,
        context: Arc<RequestContext>,
        cancel: CancellationToken,
    ) -> StreamChunkInterceptResponse {
        let mut current = StreamChunkInterceptResponse {
            headers: request.response_headers.clone(),
            body: request.body.clone(),
            drop_chunk: false,
        };
        let active = self
            .stream_active
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        for adapter in active.iter() {
            if !adapter.is_active()
                || self.skips(adapter.native.id())
                || adapter
                    .registration
                    .capabilities
                    .get("response_stream_interceptor")
                    .and_then(Value::as_bool)
                    != Some(true)
            {
                continue;
            }
            let schema = adapter.registration.schema_version;
            let init = request.chunk_index == STREAM_CHUNK_HEADER_INIT_INDEX;
            let history = if (init || schema < 5) && !request.history_chunks.is_empty() {
                Value::Array(
                    request
                        .history_chunks
                        .chunks
                        .iter()
                        .map(|chunk| Value::String(STANDARD.encode(chunk)))
                        .collect(),
                )
            } else {
                Value::Null
            };
            // Go slice fields have no omitempty: omitted snapshots must be JSON null, not absent.
            let input = json!({
                "RequestID": request.request_id, "SourceFormat": request.source_format,
                "Model": request.model, "RequestedModel": request.requested_model,
                "RequestHeaders": wire_headers(request.request_headers),
                "ResponseHeaders": wire_headers(&current.headers),
                "OriginalRequest": if init || schema < 3 { wire_bytes(request.original_request) } else { Value::Null },
                "RequestBody": if init || schema < 3 { wire_bytes(request.request_body) } else { Value::Null },
                "Body": wire_bytes(&current.body), "HistoryChunks": history,
                "ChunkIndex": request.chunk_index, "Metadata": request.metadata,
            });
            let value = match adapter
                .invoke_with_context(
                    cancel.clone(),
                    "response.intercept_stream_chunk",
                    input,
                    context.clone(),
                )
                .await
            {
                Ok(value) => value,
                Err(error) => {
                    adapter.report_failure(&error);
                    continue;
                }
            };
            let decoded = (|| -> Result<_, PluginError> {
                let response: WireResponse = serde_json::from_value(value)?;
                let mut clear = response.clear_headers.unwrap_or_default();
                let headers = response.headers.map(|headers| {
                    headers
                        .into_iter()
                        .map(|(name, values)| {
                            if values.as_ref().is_none_or(Vec::is_empty) {
                                clear.push(name.clone());
                            }
                            (name, values.unwrap_or_default())
                        })
                        .collect()
                });
                let headers = decode_headers(headers)?;
                let clear = clear
                    .into_iter()
                    .map(|name| {
                        HeaderName::from_bytes(name.as_bytes())
                            .map_err(|error| PluginError::Call(error.to_string()))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let body = response
                    .body
                    .filter(|body| !body.is_empty())
                    .map(|body| {
                        STANDARD
                            .decode(body)
                            .map(Bytes::from)
                            .map_err(|error| PluginError::Call(error.to_string()))
                    })
                    .transpose()?;
                Ok((headers, clear, body, response.drop_chunk))
            })();
            let (headers, clear, body, drop_chunk) = match decoded {
                Ok(decoded) => decoded,
                Err(error) => {
                    tracing::warn!(plugin = adapter.native.id(), %error, "invalid stream interceptor response");
                    continue;
                }
            };
            for name in clear {
                current.headers.remove(name);
            }
            for name in headers.keys() {
                current.headers.remove(name);
                for value in headers.get_all(name) {
                    current.headers.append(name, value.clone());
                }
            }
            if let Some(body) = body.filter(|body| !body.is_empty()) {
                current.body = body;
            }
            if drop_chunk {
                current.drop_chunk = true;
                break;
            }
        }
        current
    }
}

/// Per-attempt capture/chain state; delivery acknowledgement stays separate from probing.
/// Call finish only on clean EOF, never on a source error.
pub struct StreamInterception {
    chain: RequestInterceptors,
    capture: AfterAuthCapture,
    context: Arc<RequestContext>,
    request_id: String,
    headers: HeaderMap,
    initialized: bool,
    chunk_index: i64,
    history: StreamChunkHistory,
}

impl StreamInterception {
    pub fn new(
        chain: RequestInterceptors,
        capture: AfterAuthCapture,
        context: Arc<RequestContext>,
        response_headers: HeaderMap,
    ) -> Self {
        let request_id = capture
            .request
            .metadata
            .get("request_id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| context.request_id.to_string());
        Self {
            chain,
            capture,
            context,
            request_id,
            headers: response_headers,
            initialized: false,
            chunk_index: 0,
            history: StreamChunkHistory::default(),
        }
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub fn history(&self) -> &StreamChunkHistory {
        &self.history
    }

    pub fn record_delivered(&mut self, chunk: Bytes) {
        self.history.record_delivered(chunk);
    }

    pub async fn payload(&mut self, body: Bytes, cancel: CancellationToken) -> Option<Bytes> {
        if body.is_empty() {
            return None;
        }
        self.finish(cancel.clone()).await;
        let result = self.intercept(&body, self.chunk_index, cancel).await;
        self.chunk_index += 1;
        self.headers = result.headers;
        (!result.drop_chunk).then_some(result.body)
    }

    /// Initializes on first nonempty payload or clean EOF; header-init body/drop are ignored.
    pub async fn finish(&mut self, cancel: CancellationToken) {
        if !self.initialized {
            let result = self
                .intercept(&Bytes::new(), STREAM_CHUNK_HEADER_INIT_INDEX, cancel)
                .await;
            self.headers = result.headers;
            self.initialized = true;
        }
    }

    async fn intercept(
        &self,
        body: &Bytes,
        chunk_index: i64,
        cancel: CancellationToken,
    ) -> StreamChunkInterceptResponse {
        let request = &self.capture.request;
        self.chain
            .intercept_stream_chunk(
                StreamChunkInterceptRequest {
                    request_id: &self.request_id,
                    source_format: &request.response_format,
                    model: &request.model,
                    requested_model: &self.context.requested_model,
                    request_headers: &request.headers,
                    response_headers: &self.headers,
                    original_request: &self.capture.original_request,
                    request_body: &request.payload,
                    body,
                    history_chunks: &self.history,
                    chunk_index,
                    metadata: &request.metadata,
                },
                self.context.clone(),
                cancel,
            )
            .await
    }
}

fn wire_bytes(bytes: &[u8]) -> Value {
    if bytes.is_empty() {
        Value::Null
    } else {
        Value::String(STANDARD.encode(bytes))
    }
}

fn wire_headers(headers: &HeaderMap) -> Option<BTreeMap<String, Vec<String>>> {
    if headers.is_empty() {
        return None;
    }
    let mut result = BTreeMap::<String, Vec<String>>::new();
    for (name, value) in headers {
        result
            .entry(name.to_string())
            .or_default()
            .push(String::from_utf8_lossy(value.as_bytes()).into_owned());
    }
    Some(result)
}
