use super::{Manager, Message, PENDING_CAPACITY, RelayError};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use bytes::{Bytes, BytesMut};
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct HTTPRequest {
    pub method: String,
    pub url: String,
    pub headers: HeaderMap,
    pub body: Bytes,
}
#[derive(Clone, Debug)]
pub struct HTTPResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
    pub stream_body: Bytes,
}
impl Default for HTTPResponse {
    fn default() -> Self {
        Self {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Bytes::new(),
            stream_body: Bytes::new(),
        }
    }
}
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct NonStreamError {
    pub response: Option<HTTPResponse>,
    pub error: RelayError,
}
#[derive(Debug)]
pub struct StreamEvent {
    pub kind: String,
    pub payload: Bytes,
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub error: Option<RelayError>,
}
impl Manager {
    pub async fn non_stream(
        &self,
        provider: &str,
        request: HTTPRequest,
        cancel: CancellationToken,
    ) -> Result<HTTPResponse, NonStreamError> {
        let request_cancel = cancel.child_token();
        let _guard = request_cancel.clone().drop_guard();
        let receiver = self
            .send(provider, encode(request), request_cancel)
            .await
            .map_err(|error| NonStreamError {
                response: None,
                error,
            })?;
        consume(receiver, &cancel).await
    }
    pub async fn stream(
        &self,
        provider: &str,
        request: HTTPRequest,
        cancel: CancellationToken,
    ) -> Result<mpsc::Receiver<StreamEvent>, RelayError> {
        let request_cancel = cancel.child_token();
        let mut receiver = self
            .send(provider, encode(request), request_cancel.clone())
            .await?;
        let (sender, output) = mpsc::channel(PENDING_CAPACITY);
        tokio::spawn(async move {
            let _guard = request_cancel.drop_guard();
            loop {
                let message = tokio::select! {
                    biased;
                    _ = sender.closed() => return,
                    _ = cancel.cancelled() => {
                        while let Ok(message) = receiver.try_recv() {
                            if let Some(event) = event(message) { let terminal = is_terminal(&event.kind); if sender.try_send(event).is_err() || terminal { return; } }
                        }
                        return;
                    }
                    message = receiver.recv() => message,
                };
                let Some(message) = message else {
                    let _ = sender
                        .send(StreamEvent {
                            kind: String::new(),
                            payload: Bytes::new(),
                            status: StatusCode::OK,
                            headers: HeaderMap::new(),
                            error: Some(RelayError("wsrelay: stream closed".into())),
                        })
                        .await;
                    return;
                };
                let Some(event) = event(message) else {
                    continue;
                };
                let terminal = is_terminal(&event.kind);
                match sender.try_send(event) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(event)) => tokio::select! {
                        _ = cancel.cancelled() => return,
                        _ = sender.closed() => return,
                        _ = sender.send(event) => {},
                    },
                    Err(mpsc::error::TrySendError::Closed(_)) => return,
                }
                if terminal {
                    return;
                }
            }
        });
        Ok(output)
    }
}
fn encode(request: HTTPRequest) -> Message {
    let mut headers = Map::new();
    for name in request.headers.keys() {
        headers.insert(
            name.to_string(),
            Value::Array(
                request
                    .headers
                    .get_all(name)
                    .iter()
                    .map(|value| {
                        Value::String(String::from_utf8_lossy(value.as_bytes()).into_owned())
                    })
                    .collect(),
            ),
        );
    }
    Message { id: uuid::Uuid::new_v4().to_string(), kind: "http_request".into(), payload: json!({"method":request.method,"url":request.url,"headers":headers,"body":String::from_utf8_lossy(&request.body),"sent_at":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::AutoSi,true)}).as_object().cloned() }
}
fn decode(payload: Option<&Map<String, Value>>) -> HTTPResponse {
    let Some(payload) = payload else {
        return HTTPResponse {
            status: StatusCode::BAD_GATEWAY,
            ..Default::default()
        };
    };
    let mut response = HTTPResponse::default();
    if let Some(status) = payload
        .get("status")
        .and_then(Value::as_u64)
        .and_then(|status| u16::try_from(status).ok())
        .and_then(|status| StatusCode::from_u16(status).ok())
    {
        response.status = status;
    }
    if let Some(headers) = payload.get("headers").and_then(Value::as_object) {
        for (name, value) in headers {
            let Ok(name) = HeaderName::from_bytes(name.as_bytes()) else {
                continue;
            };
            if let Some(value) = value.as_str() {
                if let Ok(value) = HeaderValue::from_str(value) {
                    response.headers.insert(name, value);
                }
            } else if let Some(values) = value.as_array() {
                for value in values.iter().filter_map(Value::as_str) {
                    if let Ok(value) = HeaderValue::from_str(value) {
                        response.headers.append(name.clone(), value);
                    }
                }
            }
        }
    }
    if let Some(body) = payload.get("body").and_then(Value::as_str) {
        response.body = Bytes::copy_from_slice(body.as_bytes());
    }
    response
}
fn chunk(payload: Option<&Map<String, Value>>) -> Bytes {
    payload
        .and_then(|payload| payload.get("data"))
        .and_then(Value::as_str)
        .map(|data| Bytes::copy_from_slice(data.as_bytes()))
        .unwrap_or_default()
}
fn error(payload: Option<&Map<String, Value>>) -> RelayError {
    let Some(payload) = payload else {
        return RelayError("wsrelay: unknown error".into());
    };
    let message = payload
        .get("error")
        .and_then(Value::as_str)
        .filter(|message| !message.is_empty())
        .unwrap_or("wsrelay: upstream error");
    RelayError(format!(
        "{message} (status={})",
        payload.get("status").and_then(Value::as_i64).unwrap_or(0)
    ))
}
fn is_terminal(kind: &str) -> bool {
    matches!(kind, "http_response" | "error" | "stream_end")
}
fn event(message: Message) -> Option<StreamEvent> {
    let mut event = StreamEvent {
        kind: message.kind,
        payload: Bytes::new(),
        status: StatusCode::OK,
        headers: HeaderMap::new(),
        error: None,
    };
    match event.kind.as_str() {
        "stream_start" | "http_response" => {
            let response = decode(message.payload.as_ref());
            event.status = response.status;
            event.headers = response.headers;
            if event.kind == "http_response" {
                event.payload = response.body;
            }
        }
        "stream_chunk" => event.payload = chunk(message.payload.as_ref()),
        "error" => event.error = Some(error(message.payload.as_ref())),
        "stream_end" => {}
        _ => return None,
    }
    Some(event)
}
fn collect(message: &Message, response: &mut Option<HTTPResponse>, body: &mut BytesMut) {
    match message.kind.as_str() {
        "stream_start" => {
            *response = Some(decode(message.payload.as_ref()));
            body.clear();
        }
        "stream_chunk" => {
            response.get_or_insert_with(HTTPResponse::default);
            body.extend_from_slice(&chunk(message.payload.as_ref()));
        }
        "http_response" => {
            let terminal = decode(message.payload.as_ref());
            if !terminal.body.is_empty() && body.is_empty() {
                body.extend_from_slice(&terminal.body);
                *response = Some(terminal);
            }
        }
        _ => {}
    }
}
fn partial(response: Option<HTTPResponse>, body: BytesMut) -> Option<HTTPResponse> {
    if body.is_empty() {
        return None;
    }
    let mut response = response.unwrap_or_default();
    response.body = body.freeze();
    Some(response)
}
async fn consume(
    mut receiver: mpsc::Receiver<Message>,
    cancel: &CancellationToken,
) -> Result<HTTPResponse, NonStreamError> {
    let mut response = None;
    let mut body = BytesMut::new();
    loop {
        let message = tokio::select! {
            biased;
            _ = cancel.cancelled() => {
                while let Ok(message) = receiver.try_recv() { collect(&message, &mut response, &mut body); }
                return Err(NonStreamError { response: partial(response, body), error: RelayError::cancelled() });
            }
            message = receiver.recv() => message,
        };
        let Some(message) = message else {
            if cancel.is_cancelled() {
                return Err(NonStreamError {
                    response: partial(response, body),
                    error: RelayError::cancelled(),
                });
            }
            if let Some(mut response) = response {
                response.body = body.freeze();
                return Ok(response);
            }
            return Err(NonStreamError {
                response: None,
                error: RelayError("wsrelay: connection closed during response".into()),
            });
        };
        match message.kind.as_str() {
            "http_response" => {
                let mut terminal = decode(message.payload.as_ref());
                if !body.is_empty() {
                    if terminal.body.is_empty() {
                        terminal.body = body.freeze();
                    } else {
                        terminal.stream_body = body.freeze();
                    }
                }
                return Ok(terminal);
            }
            "error" => {
                return Err(NonStreamError {
                    response: partial(response, body),
                    error: error(message.payload.as_ref()),
                });
            }
            "stream_start" | "stream_chunk" => collect(&message, &mut response, &mut body),
            "stream_end" => {
                let mut response = response.unwrap_or_default();
                response.body = body.freeze();
                return Ok(response);
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn cancellation_keeps_already_buffered_usage() {
        let (sender, receiver) = mpsc::channel(64);
        sender
            .send(Message {
                id: "id".into(),
                kind: "stream_start".into(),
                payload: json!({"status":201}).as_object().cloned(),
            })
            .await
            .unwrap();
        sender
            .send(Message {
                id: "id".into(),
                kind: "stream_chunk".into(),
                payload: json!({"data":"{\"usageMetadata\":{\"totalTokenCount\":10}}"})
                    .as_object()
                    .cloned(),
            })
            .await
            .unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let failure = consume(receiver, &cancel).await.unwrap_err();
        let response = failure.response.unwrap();
        assert_eq!(response.status, StatusCode::CREATED);
        assert_eq!(
            response.body,
            "{\"usageMetadata\":{\"totalTokenCount\":10}}"
        );
    }
    #[tokio::test]
    async fn pinned_go_nonstream_oracle() {
        let oracle: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/runtime_fixtures/wsrelay_oracle.json"
        )))
        .unwrap();
        for expected in oracle["cases"].as_array().unwrap() {
            let (sender, receiver) = mpsc::channel(64);
            for (kind, payload) in [
                ("stream_start", json!({"status":201})),
                (
                    "stream_chunk",
                    json!({"data":"{\"usageMetadata\":{\"totalTokenCount\":10}}"}),
                ),
            ] {
                sender
                    .send(Message {
                        id: "fixture".into(),
                        kind: kind.into(),
                        payload: payload.as_object().cloned(),
                    })
                    .await
                    .unwrap();
            }
            let cancel = CancellationToken::new();
            let terminal = match expected["mode"].as_str().unwrap() {
                "error" => Some((
                    "error",
                    json!({"status":502,"error":"upstream disconnected"}),
                )),
                "http_response" => Some((
                    "http_response",
                    json!({"status":502,"body":"{\"error\":\"upstream failed\"}"}),
                )),
                "stream_end" => Some(("stream_end", json!({}))),
                "cancel" => {
                    cancel.cancel();
                    None
                }
                "closed" => None,
                mode => panic!("unknown oracle mode {mode}"),
            };
            if let Some((kind, payload)) = terminal {
                sender
                    .send(Message {
                        id: "fixture".into(),
                        kind: kind.into(),
                        payload: payload.as_object().cloned(),
                    })
                    .await
                    .unwrap();
            }
            drop(sender);
            let (response, error) = match consume(receiver, &cancel).await {
                Ok(response) => (Some(response), String::new()),
                Err(failure) => (failure.response, failure.error.to_string()),
            };
            let response = response.unwrap();
            assert_eq!(
                response.status.as_u16(),
                expected["status"].as_u64().unwrap() as u16
            );
            assert_eq!(
                response.body.as_ref(),
                expected["body"].as_str().unwrap().as_bytes()
            );
            assert_eq!(
                response.stream_body.as_ref(),
                expected["stream_body"].as_str().unwrap().as_bytes()
            );
            assert_eq!(error, expected["error"].as_str().unwrap());
        }
    }
}
