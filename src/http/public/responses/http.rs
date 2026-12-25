use std::{collections::VecDeque, io, sync::Arc, time::Duration};

use axum::{Router, body::Body, extract::State, response::Response, routing::post};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, HeaderValue, StatusCode, header};
use serde_json::{Value, json};

use super::{ResponsesFramer, SseJsonValidationState, StreamError, error_chunk, sanitize_error};
use crate::{
    core::stream_preparation::{
        AttemptStreamPreparation, StreamFailureOrigin, StreamPreparationFailure,
        StreamPreparationFuture,
    },
    core::{ExecutionError, ExecutionResponse, presentation::ResponsePresentation},
    http::{
        common::{filtered_upstream_headers, json_response},
        public::{
            request::{PublicRequest, read_request},
            state::PublicState,
        },
    },
};

pub fn routes(state: Arc<PublicState>) -> Router {
    Router::new()
        .route(
            "/v1/responses",
            post(responses).get(super::websocket::upgrade),
        )
        .route("/v1/responses/compact", post(compact))
        .route(
            "/backend-api/codex/responses",
            post(responses).get(super::websocket::upgrade),
        )
        .route("/backend-api/codex/responses/compact", post(compact))
        .with_state(state)
}

async fn responses(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    execute(state, request, false).await
}
async fn compact(
    State(state): State<Arc<PublicState>>,
    request: axum::extract::Request,
) -> Response {
    execute(state, request, true).await
}
async fn execute(
    state: Arc<PublicState>,
    request: axum::extract::Request,
    compact: bool,
) -> Response {
    let public = match read_request(&state, request).await {
        Ok(public) => public,
        Err(error) => return error.response("openai-response"),
    };
    let cancel = state.coordinator.tasks.cancel.child_token();
    let guard = cancel.clone().drop_guard();
    let mut value = serde_json::from_slice::<Value>(&public.body).unwrap_or(Value::Null);
    let streaming = value.get("stream") == Some(&Value::Bool(true));
    if compact && streaming {
        return reject(
            &state,
            &public,
            "Streaming not supported for compact responses",
        )
        .await;
    }
    let config = state
        .config
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .clone();
    let (_, _, templates) = state.catalogs.codex_snapshot();
    let mut changed = super::boundary::prepare(
        &mut value,
        public.inbound_headers(),
        config
            .get("client.codex.optimize-multi-agent-v2")
            .and_then(Value::as_bool)
            == Some(true),
        config
            .get("upstream.codex.orphan-delegation-compatibility")
            .and_then(Value::as_bool)
            == Some(true),
        &state,
        &public,
        &templates,
        &cancel,
    )
    .await;
    if compact && let Some(value) = value.as_object_mut() {
        changed |= value.remove("stream").is_some();
    }
    changed |= sanitize_tool_outputs(&mut value);
    let payload = if changed {
        Bytes::from(value.to_string())
    } else {
        public.body.clone()
    };
    let model: Arc<str> = Arc::from(value.get("model").and_then(Value::as_str).unwrap_or(""));
    let mut execution = public.execution(
        model.clone(),
        payload,
        "openai-response",
        "openai-response",
        streaming,
        "generate",
    );
    let interval = config
        .get(if streaming {
            "streaming.keepalive-seconds"
        } else {
            "nonstream-keepalive-interval"
        })
        .and_then(Value::as_u64)
        .map(Duration::from_secs)
        .unwrap_or_default();
    let before_first_token = !streaming
        || config
            .get("streaming.send-keepalive-before-ft")
            .and_then(Value::as_bool)
            == Some(true);
    if compact {
        execution
            .metadata
            .insert("alt".into(), json!("responses/compact"));
    }
    let context = public.context(
        model,
        public.path.clone(),
        "openai-response",
        "openai-response",
    );
    let codex = codex_client(public.inbound_headers());
    let result = state
        .coordinator
        .execute_with_response_presentation(
            execution,
            context,
            cancel,
            streaming.then_some(crate::core::execution::ResponseTransform::Streaming(
                if codex {
                    presented_codex_stream
                } else {
                    presented_responses_stream
                },
            )),
            presentation(interval, before_first_token, streaming, codex),
            Some(public.authority.clone()),
        )
        .await;
    let _ = guard.disarm();
    match result {
        Ok(result) => into_response(result),
        Err(error) => error_response(&error, streaming),
    }
}

pub(super) fn presentation(
    interval: Duration,
    before_first_token: bool,
    streaming: bool,
    codex: bool,
) -> ResponsePresentation {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(if streaming {
            "text/event-stream"
        } else {
            "application/json"
        }),
    );
    if streaming {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
    }
    ResponsePresentation {
        interval,
        before_first_token,
        heartbeat: Bytes::from_static(if streaming { b": keep-alive\n\n" } else { b" " }),
        headers,
        error_response: response_error,
        error_frame: if !streaming {
            json_error_frame
        } else if codex {
            codex_error_frame
        } else {
            response_error_frame
        },
    }
}

fn response_error(error: &ExecutionError) -> ExecutionResponse {
    let text = if error.body.is_empty() {
        error.message.to_string()
    } else {
        String::from_utf8_lossy(&error.body).into_owned()
    };
    let value = serde_json::from_str::<Value>(&text)
        .ok()
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({"error":{"message":text,"type":if error.status.is_server_error() {"server_error"} else {"invalid_request_error"}}}));
    let mut headers = filtered_upstream_headers(&error.headers);
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    if let Some(retry) = error.retry_after {
        headers.insert(
            header::RETRY_AFTER,
            HeaderValue::from_str(&retry.as_secs().to_string()).unwrap(),
        );
    }
    ExecutionResponse {
        status: error.status,
        headers,
        body: Body::from(value.to_string()),
        incomplete: false,
        metadata: Default::default(),
    }
}

fn response_error_frame(error: &ExecutionError) -> Bytes {
    let value = error_chunk(error.status, &sanitize_error(&error.message), 0, false);
    Bytes::from(format!("event: error\ndata: {value}\n\n"))
}

fn codex_error_frame(error: &ExecutionError) -> Bytes {
    let value = error_chunk(error.status, &sanitize_error(&error.message), 0, true);
    Bytes::from(format!("event: response.failed\ndata: {value}\n\n"))
}

pub(super) fn into_response(result: ExecutionResponse) -> Response {
    let mut response = Response::new(result.body);
    *response.status_mut() = result.status;
    *response.headers_mut() = filtered_upstream_headers(&result.headers);
    if response
        .headers()
        .get(header::CONTENT_TYPE)
        .is_some_and(|value| value.as_bytes().starts_with(b"text/event-stream"))
    {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
    } else if !response.headers().contains_key(header::CONTENT_TYPE) {
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
    }
    response
}
pub(super) fn error_response(error: &ExecutionError, sanitize: bool) -> Response {
    let text = if !error.body.is_empty() {
        String::from_utf8_lossy(&error.body).into_owned()
    } else {
        error.message.to_string()
    };
    let text = if sanitize {
        sanitize_error(&text)
    } else {
        text
    };
    let value = serde_json::from_str::<Value>(&text).ok().filter(Value::is_object).unwrap_or_else(|| json!({"error":{"message":text,"type":if error.status.is_server_error() {"server_error"} else {"invalid_request_error"}}}));
    let mut response = json_response(error.status, &value);
    crate::http::common::write_upstream_headers(response.headers_mut(), &error.headers);
    if let Some(retry) = error.retry_after {
        response.headers_mut().insert(
            header::RETRY_AFTER,
            HeaderValue::from_str(&retry.as_secs().to_string()).unwrap(),
        );
    }
    response
}
async fn reject(state: &PublicState, public: &PublicRequest, message: &str) -> Response {
    let value = json!({"error":{"message":message,"type":"invalid_request_error"}});
    let response = json_response(StatusCode::BAD_REQUEST, &value);
    public.capture_response(
        response.status(),
        response.headers(),
        value.to_string().as_bytes(),
    );
    public.finish_capture(state).await;
    response
}
pub(super) fn codex_client(headers: &HeaderMap) -> bool {
    let originator = headers
        .get("originator")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    super::boundary::is_codex_client(headers)
        || ["codex desktop", "codex-tui", "codex_cli_rs"]
            .iter()
            .any(|v| originator == *v || originator.starts_with(&format!("{v}/")))
        || ["x-codex-window-id", "x-codex-turn-metadata"]
            .iter()
            .any(|name| {
                headers
                    .get(*name)
                    .is_some_and(|v| !v.as_bytes().trim_ascii().is_empty())
            })
}

pub fn responses_stream(
    response: ExecutionResponse,
) -> crate::core::execution::ResponseTransformFuture {
    Box::pin(async move {
        frame_stream(AttemptStreamPreparation::untracked(response), false, false)
            .await
            .map_err(|failure| failure.error)
    })
}
pub fn codex_stream(
    response: ExecutionResponse,
) -> crate::core::execution::ResponseTransformFuture {
    Box::pin(async move {
        frame_stream(AttemptStreamPreparation::untracked(response), true, false)
            .await
            .map_err(|failure| failure.error)
    })
}
fn presented_responses_stream(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    Box::pin(frame_stream(preparation, false, true))
}
fn presented_codex_stream(preparation: AttemptStreamPreparation) -> StreamPreparationFuture {
    Box::pin(frame_stream(preparation, true, true))
}
async fn frame_stream(
    preparation: AttemptStreamPreparation,
    codex: bool,
    presented: bool,
) -> Result<ExecutionResponse, StreamPreparationFailure> {
    preparation.map_response_with_delivery(|mut response, interception| {
        let protocol_headers = Arc::new(response.headers.clone());
        response.headers = filtered_upstream_headers(&response.headers);
        response.headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/event-stream"),
        );
        response.headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
        response.headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
        response.headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
        response.body = Body::from_stream(stream::unfold(
            (response.body.into_data_stream(), ResponsesFramer::new(codex), SseJsonValidationState::default(), VecDeque::<Bytes>::new(), false, None::<io::Error>, false),
            move |(mut input, mut framer, mut validator, mut pending, mut ended, mut failure, mut ready)| {
                let protocol_headers = protocol_headers.clone();
                let interception = interception.clone();
                async move {
                    loop {
                        if !ready && (framer.data_frames > 0 || !framer.terminal_event.is_empty() || ended) {
                            if let Some(error) = &framer.terminal_error
                                && pending.front().is_some_and(|frame| {
                                    serde_json::from_slice::<Value>(&crate::http::public::sse::event_data(frame))
                                        .ok().is_some_and(|value| {
                                            matches!(value["type"].as_str(), Some("error" | "response.error" | "response.failed"))
                                                || value.get("error").is_some()
                                        })
                                })
                            {
                                let error = StreamPreparationFailure::new(
                                    stream_failure(error.status, &error.message, protocol_headers.as_ref().clone()),
                                    StreamFailureOrigin::ProtocolValidation,
                                );
                                return Some((Err(io::Error::other(error)), (input, framer, validator, VecDeque::new(), true, None, true)));
                            }
                            if ended && !presented {
                                pending.extend(framer.finish(None));
                                failure = framer.terminal_error.as_ref().map(|error| io::Error::other(
                                    StreamPreparationFailure::new(
                                        stream_failure(error.status, &error.message, protocol_headers.as_ref().clone()),
                                        StreamFailureOrigin::ProtocolValidation,
                                    ),
                                ));
                            }
                            ready = true;
                        }
                        if ready {
                            if let Some(bytes) = pending.pop_front() {
                                return Some((Ok::<_, io::Error>(bytes), (input, framer, validator, pending, ended, failure, ready)));
                            }
                            if ended {
                                return failure.take().map(|error| (Err(error), (input, framer, validator, pending, ended, failure, ready)));
                            }
                        }
                        match input.next().await {
                            Some(Ok(bytes)) => {
                                if framer.pending.len()
                                    .saturating_add(framer.next_frame_prefix.len())
                                    .saturating_add(framer.next_field_suffix.len())
                                    .saturating_add(validator.pending.len())
                                    .saturating_add(bytes.len()) > 8 << 20
                                {
                                    let error = if ready {
                                        StreamPreparationFailure::message(
                                            StatusCode::INTERNAL_SERVER_ERROR,
                                            "upstream SSE frame exceeds 8 MiB",
                                            protocol_headers.as_ref().clone(),
                                            StreamFailureOrigin::ProtocolValidation,
                                        )
                                    } else {
                                        StreamPreparationFailure::new(
                                            stream_failure(StatusCode::BAD_GATEWAY, "upstream SSE frame exceeds 8 MiB", protocol_headers.as_ref().clone()),
                                            StreamFailureOrigin::ProtocolValidation,
                                        )
                                    };
                                    return Some((Err(io::Error::other(error)), (input, framer, validator, pending, true, None, true)));
                                }
                                let bytes = match validator.add_chunk(&bytes) {
                                    Ok(bytes) => bytes,
                                    Err(message) => {
                                        let failure = StreamPreparationFailure::new(
                                            stream_failure(StatusCode::BAD_GATEWAY, &message, protocol_headers.as_ref().clone()),
                                            StreamFailureOrigin::ProtocolValidation,
                                        );
                                        return Some((Err(io::Error::other(failure)), (input, framer, validator, pending, true, None, true)));
                                    }
                                };
                                if !bytes.is_empty() && let Some(state) = &interception {
                                    state.lock().await.record_delivered(bytes.clone());
                                }
                                pending.extend(framer.push(&bytes));
                                if !ready && framer.data_frames == 0 {
                                    pending.clear();
                                }
                            }
                            Some(Err(error)) if !ready && framer.data_frames == 0 => {
                                let failure = StreamPreparationFailure::from_body_error(&error).unwrap_or_else(|| {
                                    StreamPreparationFailure::new(
                                        stream_failure(StatusCode::BAD_GATEWAY, &error.to_string(), protocol_headers.as_ref().clone()),
                                        StreamFailureOrigin::ExecutorChunk,
                                    )
                                });
                                return Some((Err(io::Error::other(failure)), (input, framer, validator, pending, true, None, true)));
                            }
                            chunk => {
                                if chunk.is_none() {
                                    if let Err(message) = validator.finish() {
                                        let failure = StreamPreparationFailure::new(
                                            stream_failure(StatusCode::BAD_GATEWAY, &message, protocol_headers.as_ref().clone()),
                                            StreamFailureOrigin::ProtocolValidation,
                                        );
                                        return Some((Err(io::Error::other(failure)), (input, framer, validator, pending, true, None, true)));
                                    }
                                }
                                let error = chunk.and_then(Result::err);
                                let message = error.as_ref().map(ToString::to_string);
                                if !ready {
                                    pending.extend(framer.flush());
                                    if framer.data_frames == 0 {
                                        let failure = StreamPreparationFailure::new(
                                            stream_failure(StatusCode::BAD_GATEWAY, message.as_deref().unwrap_or("upstream stream closed before first payload"), protocol_headers.as_ref().clone()),
                                            StreamFailureOrigin::ProtocolValidation,
                                        );
                                        return Some((Err(io::Error::other(failure)), (input, framer, validator, pending, true, None, true)));
                                    }
                                } else {
                                    if presented {
                                        pending.extend(framer.flush());
                                        if framer.terminal_event.is_empty() {
                                            failure = Some(error.map(io::Error::other).unwrap_or_else(|| io::Error::other(
                                                StreamPreparationFailure::new(
                                                    stream_failure(StatusCode::BAD_GATEWAY, "upstream stream closed before a terminal event", protocol_headers.as_ref().clone()),
                                                    StreamFailureOrigin::ProtocolValidation,
                                                ),
                                            )));
                                        }
                                    } else {
                                        pending.extend(framer.finish(message.map(|message| StreamError { status: StatusCode::BAD_GATEWAY, message })));
                                        failure = framer.terminal_error.as_ref().map(|terminal| {
                                            error.map(io::Error::other).unwrap_or_else(|| io::Error::other(
                                                StreamPreparationFailure::new(
                                                    stream_failure(terminal.status, &terminal.message, protocol_headers.as_ref().clone()),
                                                    StreamFailureOrigin::ProtocolValidation,
                                                ),
                                            ))
                                        });
                                    }
                                }
                                ended = true;
                            }
                        }
                    }
                }
            },
        ));
        Ok(response)
    })?.bootstrap().await
}
fn stream_failure(status: StatusCode, message: &str, headers: HeaderMap) -> ExecutionError {
    let message = sanitize_error(message);
    let body = serde_json::from_str::<Value>(&message).ok().filter(|value| value.get("error").is_some()).unwrap_or_else(||json!({"error":{"message":message,"type":if status.is_server_error(){"server_error"}else{"invalid_request_error"}}}));
    ExecutionError {
        status,
        message: message.into(),
        body: Bytes::from(body.to_string()),
        headers,
        retry_after: None,
        request_scoped: true,
        credential_scoped: false,
        stream_truncated: true,
        transient_rate_limit: false,
        accepted: true,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}

pub(super) fn sanitize_tool_outputs(value: &mut Value) -> bool {
    let Some(items) = value.get_mut("input").and_then(Value::as_array_mut) else {
        return false;
    };
    let mut changed = false;
    let mut calls: Vec<(String, String)> = Vec::new();
    let mut missing_call_type = String::new();
    for item in items {
        let kind = item
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        if matches!(kind.as_str(), "function_call" | "custom_tool_call") {
            let id = item
                .get("call_id")
                .or_else(|| item.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            missing_call_type = if id.is_empty() {
                format!("{kind}_output")
            } else {
                String::new()
            };
            if !id.is_empty() {
                calls.push((format!("{kind}_output"), id.to_owned()));
            }
            continue;
        }
        if !matches!(
            kind.as_str(),
            "function_call_output" | "custom_tool_call_output"
        ) {
            missing_call_type.clear();
            continue;
        }
        if kind == "function_call_output"
            && item["namespace"] == "codex_app"
            && matches!(
                item["name"].as_str(),
                Some("create_thread" | "send_message_to_thread")
            )
        {
            missing_call_type.clear();
            continue;
        }
        let mut id = ["call_id", "tool_call_id", "callId"]
            .iter()
            .find_map(|field| {
                item.get(*field)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|id| !id.is_empty())
            })
            .map(str::to_owned);
        if id.is_none()
            && let Some(index) = calls.iter().rposition(|(output, _)| output == &kind)
        {
            id = Some(calls.remove(index).1);
        }
        if let Some(id) = id {
            if item["call_id"] != id {
                item["call_id"] = json!(id);
                changed = true;
            }
        } else if !(missing_call_type == kind
            && ["name", "id"].iter().all(|field| {
                item.get(*field)
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .is_empty()
            }))
        {
            let name = item
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .unwrap_or("tool");
            let output = &item["output"];
            let mut text = Vec::new();
            let mut extras = Vec::new();
            if let Some(parts) = output.as_array() {
                for part in parts {
                    if let Some(value) = part.as_str().or_else(|| {
                        ["text", "input_text", "output_text"]
                            .iter()
                            .find_map(|field| part.get(*field).and_then(Value::as_str))
                    }) {
                        if !value.trim().is_empty() {
                            text.push(value.trim().to_owned());
                        }
                    } else if part.is_object() {
                        extras.push(part.clone());
                    }
                }
            } else if let Some(value) = output.as_str() {
                text.push(value.trim().to_owned());
            } else if !output.is_null() {
                text.push(output.to_string());
            }
            let text = text.join("\n");
            let mut content = vec![
                json!({"type":"input_text","text":format!("Tool output from {name}:\n{}",if text.is_empty(){"(empty)"}else{&text})}),
            ];
            content.extend(extras);
            *item = json!({"type":"message","role":"user","content":content});
            changed = true;
        }
        missing_call_type.clear();
    }
    changed
}

fn json_error_frame(error: &ExecutionError) -> Bytes {
    let text = if error.body.is_empty() {
        error.message.as_ref()
    } else {
        std::str::from_utf8(&error.body).unwrap_or(&error.message)
    };
    Bytes::from(serde_json::from_str::<Value>(text).ok().filter(Value::is_object).unwrap_or_else(|| json!({"error":{"message":text,"type":if error.status.is_server_error(){"server_error"}else{"invalid_request_error"}}})).to_string())
}

#[cfg(test)]
mod tests {
    use super::codex_client;
    use http::{HeaderMap, HeaderValue};

    #[test]
    fn responses_client_identity_accepts_trimmed_official_agents_and_custom_launches() {
        for agent in [
            " Codex Desktop/1.0 ",
            " codex_cli_rs ",
            " codex-tui/1.0 ",
            " codex_exec/1.0 ",
        ] {
            let mut headers = HeaderMap::new();
            headers.insert("user-agent", HeaderValue::from_str(agent).unwrap());
            assert!(codex_client(&headers), "{agent}");
        }
        for (name, value) in [
            ("originator", " CODEX DESKTOP/1.0 "),
            ("x-codex-window-id", " window "),
            ("x-codex-turn-metadata", " {} "),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(name, HeaderValue::from_static(value));
            assert!(codex_client(&headers), "{name}");
        }
    }
}
