use crate::core::execution::{ResponseTransform, ResponseTransformFuture};
use crate::core::stream_preparation::{
    AttemptStreamPreparation, StreamFailureOrigin, StreamPreparationFailure,
    StreamPreparationFuture,
};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Path, State},
    response::Response,
    routing::{get, post},
};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, HeaderValue, StatusCode, header};
use serde_json::{Value, json};
use std::{io::Read, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

use super::{
    completions::{
        completions_request, transform_completions_response, transform_completions_stream_response,
    },
    errors::execution_error,
    models::{catalog_response, resolve_claude_model},
    request::{PublicRequest, read_request},
    state::PublicState,
};
use crate::{
    core::{
        ExecutionError, ExecutionRequest, ExecutionResponse, presentation::ResponsePresentation,
    },
    http::common::{filtered_upstream_headers, json_response},
};

pub fn routes(state: Arc<PublicState>) -> Router {
    Router::new()
        .route("/v1/models", get(models))
        .route("/v1/models/{*model}", get(model_detail))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/completions", post(completions))
        .route("/v1/decisions", post(decisions))
        .route("/v1/messages", post(claude_messages))
        .route("/v1/messages/count_tokens", post(claude_count_tokens))
        .merge(super::gemini::routes())
        .with_state(state)
}
async fn models(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    catalog_response(&state, &public, None, "openai").await
}
async fn model_detail(
    State(state): State<Arc<PublicState>>,
    Path(model): Path<String>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    catalog_response(&state, &public, Some(&model), "openai").await
}
async fn chat_completions(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    let value = match parse_object(&public.body) {
        Ok(v) => v,
        Err(e) => return invalid_request(&state, &public, &e).await,
    };
    let model = request_model(&value);
    let streaming = value.get("stream").and_then(Value::as_bool) == Some(true);
    let payload = if value.get("messages").is_none()
        && (value.get("input").is_some() || value.get("instructions").is_some())
    {
        match crate::translate::openai::translate_request_compat(
            "openai-response",
            &model,
            public.body.clone(),
            streaming,
            false,
        ) {
            Ok(value) => value.body,
            Err(error) => {
                return direct_json(
                    &state,
                    &public,
                    error.status,
                    &crate::http::common::error_body(error.status, &error.message, false),
                )
                .await;
            }
        }
    } else {
        public.body.clone()
    };
    let execution = public.execution(
        model.clone(),
        payload,
        "openai",
        "openai",
        streaming,
        "generate",
    );
    run(&state, &public, execution, &model, None).await
}
async fn completions(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    let value = match parse_object(&public.body) {
        Ok(v) => v,
        Err(e) => return invalid_request(&state, &public, &e).await,
    };
    let model = request_model(&value);
    let streaming = value.get("stream").and_then(Value::as_bool) == Some(true);
    let payload = Bytes::from(completions_request(&value).to_string());
    let execution = public.execution(
        model.clone(),
        payload,
        "openai",
        "openai",
        streaming,
        "generate",
    );
    run(
        &state,
        &public,
        execution,
        &model,
        Some(if streaming {
            ResponseTransform::Streaming(transform_completions_stream_response)
        } else {
            ResponseTransform::Function(transform_completions_response)
        }),
    )
    .await
}
async fn decisions(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    let public = match read_request(&state, request).await {
        Ok(v) => v,
        Err(e) => return e.response("openai"),
    };
    let value = match parse_object(&public.body) {
        Ok(v) => v,
        Err(_) => {
            return invalid_request(&state, &public, "request body must be a JSON object").await;
        }
    };
    let model = request_model(&value);
    let message = if value.get("model").and_then(Value::as_str).is_none() || model.is_empty() {
        Some("model must be a non-empty string")
    } else if !value
        .get("input")
        .is_some_and(|v| v.is_string() || v.is_array() || v.is_object())
    {
        Some("input must be a string or structured input")
    } else if !value
        .get("questions")
        .and_then(Value::as_array)
        .is_some_and(|v| !v.is_empty())
    {
        Some("questions must be a non-empty array")
    } else if value
        .get("stream")
        .is_some_and(|v| v != &Value::Bool(false))
    {
        Some("Decisions supports only non-streaming requests. Omit stream or set it to false.")
    } else if value["questions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| !v.is_object())
    {
        Some("each question must be a JSON object")
    } else {
        None
    };
    if let Some(message) = message {
        return invalid_request(&state, &public, message).await;
    }
    let execution = public.execution(
        model.clone(),
        public.body.clone(),
        "openai-decisions",
        "openai-decisions",
        false,
        "generate",
    );
    run(&state, &public, execution, &model, None).await
}
async fn claude_messages(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    claude(state, request, false).await
}
async fn claude_count_tokens(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    claude(state, request, true).await
}
async fn claude(state: Arc<PublicState>, request: axum::extract::Request, count: bool) -> Response {
    let public = match read_request(&state, request).await {
        Ok(v) => v,
        Err(e) => return e.response("claude"),
    };
    let mut value = match parse_object(&public.body) {
        Ok(v) => v,
        Err(e) => return invalid_request(&state, &public, &format!("Invalid request: {e}")).await,
    };
    let requested = request_model(&value);
    let resolved = resolve_claude_model(&requested);
    let payload = if resolved.as_ref() != requested.as_ref() {
        value["model"] = json!(resolved);
        Bytes::from(value.to_string())
    } else {
        public.body.clone()
    };
    let streaming = !count
        && value
            .get("stream")
            .is_some_and(|v| v != &Value::Bool(false));
    let execution = public.execution(
        Arc::<str>::from(resolved.as_ref()),
        payload,
        "claude",
        "claude",
        streaming,
        if count { "count_tokens" } else { "generate" },
    );
    run(
        &state,
        &public,
        execution,
        &requested,
        if !streaming && !count {
            Some(ResponseTransform::Function(transform_claude_response))
        } else {
            None
        },
    )
    .await
}

pub(crate) async fn run(
    state: &PublicState,
    public: &PublicRequest,
    execution: ExecutionRequest,
    requested: &str,
    transform: Option<ResponseTransform>,
) -> Response {
    let source = execution.source_format.clone();
    let streaming = execution.stream;
    let sse = streaming
        && (source.as_ref() != "gemini"
            || execution
                .metadata
                .get("alt")
                .and_then(Value::as_str)
                .unwrap_or("")
                .is_empty());
    let config = state
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    // Config normalizes requests.* (v8) into the same runtime keys as legacy YAML.
    let seconds = if sse {
        config.get("streaming.keepalive-seconds")
    } else if !streaming && execution.operation.as_ref() != "count_tokens" {
        config.get("nonstream-keepalive-interval")
    } else {
        None
    }
    .and_then(Value::as_u64)
    .unwrap_or(0);
    let before_first_token = !streaming
        || config
            .get("streaming.send-keepalive-before-ft")
            .and_then(Value::as_bool)
            == Some(true);
    let context = public.context(
        Arc::<str>::from(requested),
        public.path.clone(),
        source.clone(),
        execution.response_format.clone(),
    );
    let transform = transform.or_else(|| {
        if streaming {
            match source.as_ref() {
                "openai" => Some(ResponseTransform::Streaming(transform_chat_stream)),
                "claude" => Some(ResponseTransform::Streaming(transform_claude_stream)),
                _ => None,
            }
        } else {
            None
        }
    });
    let (error_response, error_frame): (
        fn(&ExecutionError) -> ExecutionResponse,
        fn(&ExecutionError) -> Bytes,
    ) = match source.as_ref() {
        "claude" => (
            claude_error_response,
            if streaming {
                claude_error_frame
            } else {
                claude_error_body
            },
        ),
        "gemini" => (
            openai_error_response,
            if streaming {
                if sse {
                    gemini_error_frame
                } else {
                    gemini_error_body
                }
            } else {
                openai_error_body
            },
        ),
        "interactions" => (
            openai_error_response,
            if streaming {
                interactions_error_frame
            } else {
                openai_error_body
            },
        ),
        _ => (
            openai_error_response,
            if streaming {
                openai_error_frame
            } else {
                openai_error_body
            },
        ),
    };
    let result = state
        .coordinator
        .execute_with_response_presentation(
            execution,
            context,
            CancellationToken::new(),
            transform.or(Some(ResponseTransform::Function(transform_json_response))),
            ResponsePresentation {
                interval: Duration::from_secs(seconds),
                before_first_token,
                heartbeat: Bytes::from_static(if !streaming {
                    b"\n"
                } else if matches!(source.as_ref(), "gemini" | "interactions") {
                    b"\n\n"
                } else {
                    b": keep-alive\n\n"
                }),
                headers: presentation_headers(sse),
                error_response,
                error_frame,
            },
            Some(public.authority.clone()),
        )
        .await;
    match result {
        Ok(result) => {
            let mut response = Response::new(result.body);
            *response.status_mut() = result.status;
            *response.headers_mut() = result.headers;
            response
        }
        Err(error) => execution_error(&error, &source),
    }
}
pub(crate) fn parse_object(body: &[u8]) -> Result<Value, String> {
    let value: Value = serde_json::from_slice(body).map_err(|_| "invalid JSON body".to_owned())?;
    if !value.is_object() {
        return Err("request body must be a JSON object".into());
    }
    Ok(value)
}
pub(crate) fn request_model(value: &Value) -> Arc<str> {
    Arc::from(
        value
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim(),
    )
}
pub(crate) async fn invalid_request(
    state: &PublicState,
    public: &PublicRequest,
    message: &str,
) -> Response {
    direct_json(
        state,
        public,
        StatusCode::BAD_REQUEST,
        &json!({"error":{"message":message,"type":"invalid_request_error"}}),
    )
    .await
}
pub(crate) async fn direct_json(
    state: &PublicState,
    public: &PublicRequest,
    status: StatusCode,
    value: &Value,
) -> Response {
    let response = json_response(status, value);
    public.capture_response(status, response.headers(), value.to_string().as_bytes());
    public.finish_capture(state).await;
    response
}
fn transform_claude_response(mut response: ExecutionResponse) -> ResponseTransformFuture {
    Box::pin(async move {
        response.headers.remove(header::CONTENT_LENGTH);
        response.body = Body::from_stream(stream::once(async move {
            let body = to_bytes(response.body, usize::MAX)
                .await
                .map_err(std::io::Error::other)?;
            let decoded = if body.starts_with(&[0x1f, 0x8b]) {
                let mut decoded = Vec::new();
                match flate2::read::MultiGzDecoder::new(body.as_ref()).read_to_end(&mut decoded) {
                    Ok(_) => Bytes::from(decoded),
                    Err(_) => body,
                }
            } else {
                body
            };
            Ok::<_, std::io::Error>(decoded)
        }));
        Ok(finalize_response(response, false))
    })
}

fn presentation_headers(sse: bool) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(if sse {
            "text/event-stream"
        } else {
            "application/json"
        }),
    );
    if sse {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
    }
    headers
}
pub(crate) fn finalize_response(mut response: ExecutionResponse, sse: bool) -> ExecutionResponse {
    response.headers = filtered_upstream_headers(&response.headers);
    for (name, value) in presentation_headers(sse) {
        if let Some(name) = name {
            response.headers.insert(name, value);
        }
    }
    response
}
fn transform_json_response(response: ExecutionResponse) -> ResponseTransformFuture {
    Box::pin(async move { Ok(finalize_response(response, false)) })
}
fn projected_error(error: &ExecutionError, format: &str) -> ExecutionResponse {
    let (parts, body) = execution_error(error, format).into_parts();
    let mut headers = parts.headers;
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    ExecutionResponse {
        status: parts.status,
        headers,
        body,
        incomplete: false,
        metadata: Default::default(),
    }
}
fn openai_error_response(error: &ExecutionError) -> ExecutionResponse {
    projected_error(error, "openai")
}
fn claude_error_response(error: &ExecutionError) -> ExecutionResponse {
    projected_error(error, "claude")
}
fn openai_error_body(error: &ExecutionError) -> Bytes {
    Bytes::from(crate::http::common::error_body(error.status, error_text(error), false).to_string())
}
fn claude_error_body(error: &ExecutionError) -> Bytes {
    Bytes::from(
        super::errors::claude_error(
            error.status,
            error_text(error),
            None,
            error.message.contains("thread_not_found"),
        )
        .to_string(),
    )
}
fn gemini_error_body(error: &ExecutionError) -> Bytes {
    Bytes::from(super::errors::gemini_error(error.status, error_text(error)).to_string())
}
fn error_text(error: &ExecutionError) -> &str {
    std::str::from_utf8(&error.body)
        .ok()
        .filter(|text| !text.trim().is_empty())
        .unwrap_or(&error.message)
}
fn openai_error_frame(error: &ExecutionError) -> Bytes {
    Bytes::from(format!(
        "\ndata: {}\n\n",
        String::from_utf8_lossy(&openai_error_body(error))
    ))
}
fn claude_error_frame(error: &ExecutionError) -> Bytes {
    Bytes::from(format!(
        "event: error\ndata: {}\n\n",
        String::from_utf8_lossy(&claude_error_body(error))
    ))
}
fn gemini_error_frame(error: &ExecutionError) -> Bytes {
    Bytes::from(format!(
        "{}\n\n",
        String::from_utf8_lossy(&gemini_error_body(error))
    ))
}
fn interactions_error_frame(error: &ExecutionError) -> Bytes {
    Bytes::from(format!(
        "event: error\ndata: {}\n\n",
        String::from_utf8_lossy(&openai_error_body(error))
    ))
}

fn transform_chat_stream(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    Box::pin(async move {
        let response = preparation.bootstrap().await?;
        transform_stream_errors(response, false).map_err(|error| {
            StreamPreparationFailure::new(error, StreamFailureOrigin::Presentation)
        })
    })
}
fn transform_claude_stream(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    Box::pin(async move {
        let response = preparation.bootstrap().await?;
        transform_stream_errors(response, true).map_err(|error| {
            StreamPreparationFailure::new(error, StreamFailureOrigin::Presentation)
        })
    })
}
#[derive(Default)]
pub(super) struct ChatStreamFraming {
    bare: Option<bool>,
    pending: bytes::BytesMut,
    decoder: super::sse::SseDecoder,
    pub(super) done: bool,
    pub(super) terminal_error: bool,
    finish_reason: bool,
}

impl ChatStreamFraming {
    pub(super) fn push(&mut self, bytes: &[u8]) -> bool {
        let trimmed = bytes.trim_ascii_start();
        if self.bare.is_none() && trimmed.is_empty() {
            return true;
        }
        let bare = *self
            .bare
            .get_or_insert_with(|| matches!(trimmed.first(), Some(b'{' | b'[')));
        if !bare {
            return self.decoder.push_bounded(bytes);
        }
        if self.pending.len().saturating_add(bytes.len()) > 8 << 20 {
            return false;
        }
        self.pending.extend_from_slice(bytes);
        true
    }

    pub(super) fn next_frame(&mut self, ended: bool) -> Option<Bytes> {
        if self.bare != Some(true) {
            return self.decoder.next_frame().or_else(|| {
                if !ended {
                    return None;
                }
                self.decoder.finish().map(|frame| {
                    let mut terminated = Vec::with_capacity(frame.len() + 2);
                    terminated.extend_from_slice(&frame);
                    terminated.extend_from_slice(b"\n\n");
                    Bytes::from(terminated)
                })
            });
        }
        if self.pending.trim_ascii().is_empty() {
            self.pending.clear();
            return None;
        }
        let length = if self.pending.trim_ascii() == b"[DONE]" {
            self.pending.len()
        } else {
            let mut values = serde_json::Deserializer::from_slice(&self.pending)
                .into_iter::<serde::de::IgnoredAny>();
            match values.next() {
                Some(Ok(_)) => values.byte_offset(),
                _ if ended => self.pending.len(),
                _ => return None,
            }
        };
        let payload = self.pending.split_to(length);
        let mut framed = Vec::with_capacity(payload.len() + 8);
        for line in payload.trim_ascii().split(|byte| *byte == b'\n') {
            framed.extend_from_slice(b"data: ");
            framed.extend_from_slice(line);
            framed.push(b'\n');
        }
        framed.push(b'\n');
        Some(framed.into())
    }

    pub(super) fn observe(&mut self, frame: &[u8]) -> Option<Value> {
        let data = super::sse::event_data(frame);
        if data.trim_ascii() == b"[DONE]" {
            self.done = true;
            return None;
        }
        let value = serde_json::from_slice::<Value>(&data).ok()?;
        self.finish_reason |=
            value
                .get("choices")
                .and_then(Value::as_array)
                .is_some_and(|choices| {
                    choices.iter().any(|choice| {
                        choice
                            .get("finish_reason")
                            .and_then(Value::as_str)
                            .is_some_and(|reason| !reason.is_empty())
                    })
                });
        self.terminal_error =
            value.get("choices").is_none() && value.get("error").is_some_and(Value::is_object);
        Some(value)
    }

    pub(super) fn close_frame(&self) -> Bytes {
        if self.finish_reason {
            Bytes::from_static(b"data: [DONE]\n\n")
        } else {
            let value = crate::http::common::error_body(
                StatusCode::BAD_GATEWAY,
                "upstream stream closed before any chunk carried finish_reason",
                false,
            );
            Bytes::from(format!("data: {value}\n\n"))
        }
    }
}

fn transform_stream_errors(
    mut response: ExecutionResponse,
    claude: bool,
) -> Result<ExecutionResponse, ExecutionError> {
    response.headers.remove(header::CONTENT_LENGTH);
    response.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    response
        .headers
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response.body = Body::from_stream(stream::unfold(
        (
            response.body.into_data_stream(),
            false,
            ChatStreamFraming::default(),
        ),
        move |(mut input, mut ended, mut framing)| async move {
            loop {
                if framing.done || framing.terminal_error {
                    return None;
                }
                if !claude {
                    if let Some(frame) = framing.next_frame(ended) {
                        framing.observe(&frame);
                        return Some((Ok::<_, std::io::Error>(frame), (input, ended, framing)));
                    }
                    if ended {
                        let frame = framing.close_frame();
                        framing.done = true;
                        return Some((Ok(frame), (input, true, framing)));
                    }
                } else if ended {
                    return None;
                }
                let error = match input.next().await {
                    Some(Ok(bytes)) if claude => {
                        return Some((Ok(bytes), (input, false, framing)));
                    }
                    Some(Ok(bytes)) => {
                        if framing.push(&bytes) {
                            continue;
                        }
                        "upstream SSE frame exceeds 8 MiB".to_owned()
                    }
                    Some(Err(error)) => error.to_string(),
                    None => {
                        ended = true;
                        continue;
                    }
                };
                let value = if claude {
                    super::errors::claude_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &error,
                        None,
                        false,
                    )
                } else {
                    crate::http::common::error_body(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &error,
                        false,
                    )
                };
                let bytes = if claude {
                    format!("event: error\ndata: {value}\n\n")
                } else {
                    format!("data: {value}\n\n")
                };
                framing.terminal_error = true;
                return Some((Ok(Bytes::from(bytes)), (input, true, framing)));
            }
        },
    ));
    Ok(finalize_response(response, true))
}

#[cfg(test)]
mod stream_eof_tests {
    use super::*;

    async fn output(chunks: Vec<Bytes>, completions: bool) -> String {
        let response = ExecutionResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Body::from_stream(stream::iter(
                chunks.into_iter().map(Ok::<_, std::io::Error>),
            )),
            incomplete: false,
            metadata: Default::default(),
        };
        let preparation = AttemptStreamPreparation::untracked(response);
        let response = if completions {
            transform_completions_stream_response(preparation)
                .await
                .unwrap()
        } else {
            transform_chat_stream(preparation).await.unwrap()
        };
        String::from_utf8(to_bytes(response.body, 1 << 20).await.unwrap().to_vec()).unwrap()
    }

    #[tokio::test]
    async fn clean_eof_requires_a_choice_finish_reason_or_upstream_done() {
        for completions in [false, true] {
            for (payload, succeeds) in [
                (r#"{"choices":[{"delta":{"content":"partial"}}]}"#, false),
                (
                    r#"{"choices":[{"delta":{"content":"partial"},"finish_reason":null}]}"#,
                    false,
                ),
                (
                    r#"{"choices":[{"delta":{"content":"partial"},"finish_reason":""}]}"#,
                    false,
                ),
                (
                    r#"{"choices":[],"finish_reason":"stop","usage":{"total_tokens":1}}"#,
                    false,
                ),
                (
                    r#"{"choices":[{"delta":{"content":"done"},"finish_reason":"stop"}]}"#,
                    true,
                ),
                (
                    r#"{"choices":[{"index":0,"delta":{}},{"index":1,"finish_reason":"tool_calls"}]}"#,
                    true,
                ),
                ("[DONE]", true),
            ] {
                for sse in [false, true] {
                    let wire = if sse {
                        format!("data: {payload}\r\n\r\n")
                    } else {
                        payload.to_owned()
                    };
                    for chunk_size in [1, 7, wire.len()] {
                        let chunks = wire
                            .as_bytes()
                            .chunks(chunk_size)
                            .map(Bytes::copy_from_slice)
                            .collect();
                        let out = output(chunks, completions).await;
                        assert_eq!(
                            out.matches("data: [DONE]").count(),
                            usize::from(succeeds),
                            "completions={completions}, sse={sse}, chunk_size={chunk_size}: {out}"
                        );
                        assert_eq!(
                            out.contains(
                                "upstream stream closed before any chunk carried finish_reason"
                            ),
                            !succeeds,
                            "{out}"
                        );
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn sse_terminal_detection_uses_whole_events_not_lines_or_transport_chunks() {
        for completions in [false, true] {
            for (wire, succeeds) in [
                (
                    "data: {\"choices\":[\r\ndata: {\"finish_reason\":\"stop\"}]}\r\n\r\ndata: {\"choices\":[],\"usage\":{}}\r\n\r\n",
                    true,
                ),
                (
                    "data: {\"choices\":[\rdata: {\"finish_reason\":\"stop\"}]}\r\rdata: {\"choices\":[],\"usage\":{}}\r\r",
                    true,
                ),
                ("data: [DONE]\r\r", true),
                ("data: {\"choices\":[{\"finish_reason\":\"stop", false),
                ("data: [DONE]\ndata: not-a-done-event\n\n", false),
                (
                    ": data: [DONE]\n\ndata: {\"choices\":[],\"usage\":{}}\n\n",
                    false,
                ),
                (
                    "data: {\"choices\":[{\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
                    true,
                ),
                ("data: [DONE]", true),
                ("", false),
            ] {
                let out = output(
                    wire.as_bytes()
                        .chunks(1)
                        .map(Bytes::copy_from_slice)
                        .collect(),
                    completions,
                )
                .await;
                // Invalid upstream data can mention DONE; only the separate terminal event counts.
                assert_eq!(
                    out.replace("\r\n", "\n")
                        .replace('\r', "\n")
                        .ends_with("data: [DONE]\n\n"),
                    succeeds,
                    "completions={completions}: {out}"
                );
                assert_eq!(
                    out.contains("upstream stream closed before any chunk carried finish_reason"),
                    !succeeds,
                    "{out}"
                );
                if !succeeds {
                    let error = out
                        .split("\n\n")
                        .filter_map(|frame| {
                            serde_json::from_slice::<Value>(&super::super::sse::event_data(
                                frame.as_bytes(),
                            ))
                            .ok()
                        })
                        .find(|value| value.get("error").is_some())
                        .expect("premature EOF must emit a separate structured error event");
                    assert_eq!(
                        error["error"]["message"],
                        "upstream stream closed before any chunk carried finish_reason"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn upstream_terminal_error_is_not_followed_by_success_or_a_second_error() {
        for completions in [false, true] {
            let wire = concat!(
                "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
                "data: {\"error\":{\"message\":\"context window filled\",\"code\":\"context_length_exceeded\"}}\n\n",
                "data: [DONE]\n\n",
            );
            let out = output(vec![Bytes::from_static(wire.as_bytes())], completions).await;
            assert_eq!(out.matches("\"error\":").count(), 1, "{out}");
            assert!(out.contains("context_length_exceeded"), "{out}");
            assert!(
                !out.contains("upstream stream closed before") && !out.contains("data: [DONE]"),
                "{out}"
            );
        }
    }
}
