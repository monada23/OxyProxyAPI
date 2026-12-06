use super::*;
use crate::{
    core::ExecutionObservation,
    translate::codex::{self, Pair, StreamState},
    transport::TransportResponse,
};
use futures_util::{StreamExt, stream};
use serde_json::Value;
use std::collections::VecDeque;
#[derive(Default)]
pub(super) struct OutputItems {
    indexed: BTreeMap<i64, Value>,
    fallback: Vec<Value>,
    published: bool,
}
impl OutputItems {
    pub(super) fn observe(
        &mut self,
        value: &Value,
        request: &Value,
        observer: Option<&ExecutionObservation>,
    ) {
        let ty = value.get("type").and_then(Value::as_str).unwrap_or("");
        if ty == "response.output_item.done" {
            if let Some(item) = value.get("item") {
                if let Some(index) = value.get("output_index").and_then(Value::as_i64) {
                    self.indexed.insert(index, item.clone());
                } else {
                    self.fallback.push(item.clone());
                }
            }
        }
        if !matches!(
            ty,
            "response.completed" | "response.incomplete" | "response.failed"
        ) {
            return;
        }
        let Some(observer) = observer else { return };
        let mut items: Vec<Value> = self.indexed.values().cloned().collect();
        items.extend(self.fallback.iter().cloned());
        let response = value.get("response").unwrap_or(value);
        if let Some(detail) = crate::usage::parse_codex_with_output_items(response, &items) {
            observer.replace_primary_detail(detail)
        }
        if !self.published {
            if let Some(detail) =
                crate::usage::parse_codex_image_with_context(response, &items, request)
            {
                let detail = crate::usage::normalize_detail(&detail, "codex", "codex");
                if ![
                    "input_tokens",
                    "output_tokens",
                    "reasoning_tokens",
                    "cached_tokens",
                    "cache_read_tokens",
                    "cache_creation_tokens",
                    "total_tokens",
                ]
                .iter()
                .any(|key| detail.get(*key).and_then(Value::as_i64).unwrap_or_default() != 0)
                    && detail
                        .pointer("/token_breakdown/total_tokens")
                        .and_then(Value::as_i64)
                        .unwrap_or_default()
                        == 0
                {
                    observer.mark_terminal();
                    return;
                }
                let model = request
                    .get("tools")
                    .and_then(Value::as_array)
                    .and_then(|tools| {
                        tools.iter().find(|t| {
                            t.get("type").and_then(Value::as_str) == Some("image_generation")
                        })
                    })
                    .and_then(|tool| tool.get("model"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("gpt-image-2");
                observer.publish_additional(
                    Arc::from(model),
                    Arc::from(""),
                    Arc::from("images"),
                    detail,
                );
                self.published = true;
            }
        }
        observer.mark_terminal();
    }
    pub(super) fn fill_terminal_output(&self, value: &mut Value) {
        if let Some(output) = value
            .pointer_mut("/response/output")
            .and_then(Value::as_array_mut)
            .filter(|output| !output.is_empty())
        {
            for (index, item) in output.iter_mut().enumerate() {
                if item.get("id").is_none_or(|id| {
                    id.is_null() || id.as_str().is_some_and(|id| id.trim().is_empty())
                }) {
                    if let Some(id) = self
                        .indexed
                        .get(&(index as i64))
                        .and_then(|item| item.get("id"))
                        .filter(|id| id.as_str().is_some_and(|id| !id.trim().is_empty()))
                    {
                        item["id"] = id.clone();
                    }
                }
            }
        } else if !self.indexed.is_empty() || !self.fallback.is_empty() {
            let mut output: Vec<Value> = self.indexed.values().cloned().collect();
            output.extend(self.fallback.iter().cloned());
            value["response"]["output"] = Value::Array(output);
        }
    }
}
pub(super) fn response_pair(prepared: &PreparedExecution) -> Option<Pair> {
    let format = prepared
        .metadata
        .get("codex.response_format")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&prepared.source_format);
    Pair::from_format(format, codex::CODEX)
}
pub(super) fn translate_event(
    prepared: &PreparedExecution,
    pair: Option<Pair>,
    state: &mut StreamState,
    frame: Bytes,
) -> Vec<Bytes> {
    if let Some(pair) = pair {
        codex::translate_response(
            pair,
            &prepared.upstream_model,
            prepared.original_payload.clone(),
            prepared.translated_payload.clone(),
            frame,
            state,
        )
    } else {
        vec![frame]
    }
}
pub(super) fn frame_output(pair: Option<Pair>, bytes: Bytes) -> Bytes {
    if bytes.is_empty() {
        return bytes;
    }
    if matches!(pair, Some(Pair::Claude | Pair::Interactions)) {
        return bytes;
    }
    if bytes.starts_with(b"data:") || bytes.starts_with(b"event:") {
        let mut v = bytes.to_vec();
        if !v.ends_with(b"\n\n") {
            v.extend_from_slice(b"\n\n")
        }
        v.into()
    } else {
        let mut v = Vec::with_capacity(bytes.len() + 8);
        v.extend_from_slice(b"data: ");
        v.extend_from_slice(&bytes);
        v.extend_from_slice(b"\n\n");
        v.into()
    }
}

fn public_rejection(
    prepared: &PreparedExecution,
    value: &Value,
    headers: &HeaderMap,
) -> Option<ExecutionError> {
    let mut error = super::errors::terminal(value)?;
    for name in headers.keys() {
        if !error.headers.contains_key(name) {
            for value in headers.get_all(name) {
                error.headers.append(name.clone(), value.clone());
            }
        }
    }
    error.retry_after = error
        .retry_after
        .or_else(|| crate::core::request_scoped::retry_after(&error.headers));
    error.accepted = true;
    error.replay = crate::core::ReplayDisposition::StructuredRejection;
    if let Some(observer) = &prepared.observation {
        observer.mark_terminal();
    }
    Some(error)
}
pub(super) async fn response(
    prepared: PreparedExecution,
    response: TransportResponse,
    cancel: CancellationToken,
    capture: Option<crate::logging::AttemptCapture>,
) -> Result<ExecutionResponse, ExecutionError> {
    if let Some(observer) = prepared.observation.as_ref() {
        observer.mark_accepted()
    }
    let compact = prepared.request.url.path().ends_with("/compact");
    let pair = response_pair(&prepared);
    if compact {
        let body = collect(response.body, &cancel).await?;
        if let Some(observer) = prepared.observation.as_ref() {
            let value: Value = serde_json::from_slice(&body)
                .map_err(|e| request_error(StatusCode::BAD_GATEWAY, e.to_string()))?;
            if let Some(detail) = crate::usage::parse_codex(&value) {
                observer.replace_primary_detail(detail)
            }
            observer.mark_terminal()
        }
        return Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: Body::from(body),
            incomplete: false,
            metadata: BTreeMap::new(),
        });
    }
    let request: Value = serde_json::from_slice(&prepared.translated_payload)
        .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?;
    if !prepared.stream {
        return nonstream(prepared, response, cancel, request, pair).await;
    }
    let input = response.body.into_data_stream();
    let status = response.status;
    let mut headers = response.headers;
    headers.remove(http::header::CONTENT_LENGTH);
    headers.remove(http::header::CONTENT_ENCODING);
    // Preserve native rejection provenance before protocol translation can discard it.
    let error_headers = (prepared.metadata.get("public_http_generation")
        == Some(&Value::Bool(true)))
    .then(|| headers.clone());
    let output = stream::unfold(
        (
            input,
            codex::SseDecoder::default(),
            StreamState::default(),
            OutputItems::default(),
            VecDeque::<Bytes>::new(),
            prepared,
            request,
            cancel,
            false,
            false,
            error_headers,
            capture,
        ),
        move |(
            mut input,
            mut decoder,
            mut state,
            mut items,
            mut queue,
            prepared,
            request,
            cancel,
            mut ended,
            mut emitted,
            error_headers,
            capture,
        )| async move {
            loop {
                if let Some(bytes) = queue.pop_front() {
                    emitted = true;
                    return Some((
                        Ok::<Bytes, std::io::Error>(bytes),
                        (
                            input,
                            decoder,
                            state,
                            items,
                            queue,
                            prepared,
                            request,
                            cancel,
                            ended,
                            emitted,
                            error_headers,
                            capture,
                        ),
                    ));
                }
                if ended {
                    return None;
                }
                if let Some(frame) = decoder.next_frame() {
                    let payload = codex::event_data(&frame);
                    if payload.is_empty() {
                        queue.push_back(frame);
                        continue;
                    }
                    if payload == b"[DONE]" {
                        continue;
                    }
                    let Ok(mut value) = serde_json::from_slice::<Value>(&payload) else {
                        continue;
                    };
                    items.observe(&value, &request, prepared.observation.as_ref());
                    if !emitted
                        && let Some(headers) = &error_headers
                        && let Some(error) = public_rejection(&prepared, &value, headers)
                    {
                        return Some((
                            Err(std::io::Error::other(error)),
                            (
                                input,
                                decoder,
                                state,
                                items,
                                queue,
                                prepared,
                                request,
                                cancel,
                                true,
                                emitted,
                                error_headers,
                                capture,
                            ),
                        ));
                    }
                    let ty = value.get("type").and_then(Value::as_str).unwrap_or("");
                    let terminal = matches!(
                        ty,
                        "response.completed" | "response.incomplete" | "response.failed" | "error"
                    );
                    let frame = if terminal {
                        if matches!(ty, "response.failed" | "error") {
                            super::capture::error(capture.as_ref(), "Codex upstream stream failed");
                        }
                        items.fill_terminal_output(&mut value);
                        let mut frame = b"data: ".to_vec();
                        frame.extend_from_slice(&serde_json::to_vec(&value).unwrap_or_default());
                        Bytes::from(frame)
                    } else {
                        frame
                    };
                    queue.extend(
                        translate_event(&prepared, pair, &mut state, frame)
                            .into_iter()
                            .filter(|v| !v.is_empty())
                            .map(|v| frame_output(pair, v)),
                    );
                    if terminal {
                        ended = true
                    }
                    continue;
                }
                let next = tokio::select! {biased;_ = cancel.cancelled()=>{
                    super::capture::error(capture.as_ref(), "Codex HTTP stream cancelled");
                    return None;
                },r=input.next()=>r};
                match next {
                    Some(Ok(bytes)) => decoder.push(&bytes),
                    Some(Err(error)) => {
                        return Some((
                            Err(std::io::Error::other(error.to_string())),
                            (
                                input,
                                decoder,
                                state,
                                items,
                                queue,
                                prepared,
                                request,
                                cancel,
                                true,
                                emitted,
                                error_headers,
                                capture,
                            ),
                        ));
                    }
                    None => {
                        let mut terminal = false;
                        if let Some(frame) = decoder.finish() {
                            let payload = codex::event_data(&frame);
                            if let Ok(value) = serde_json::from_slice::<Value>(&payload) {
                                if !emitted
                                    && let Some(headers) = &error_headers
                                    && let Some(error) =
                                        public_rejection(&prepared, &value, headers)
                                {
                                    return Some((
                                        Err(std::io::Error::other(error)),
                                        (
                                            input,
                                            decoder,
                                            state,
                                            items,
                                            queue,
                                            prepared,
                                            request,
                                            cancel,
                                            true,
                                            emitted,
                                            error_headers,
                                            capture,
                                        ),
                                    ));
                                }
                                let ty = value.get("type").and_then(Value::as_str).unwrap_or("");
                                terminal = matches!(
                                    ty,
                                    "response.completed"
                                        | "response.incomplete"
                                        | "response.failed"
                                        | "error"
                                );
                                if matches!(ty, "response.failed" | "error") {
                                    super::capture::error(
                                        capture.as_ref(),
                                        "Codex upstream stream failed",
                                    );
                                }
                                items.observe(&value, &request, prepared.observation.as_ref());
                                queue.extend(
                                    translate_event(&prepared, pair, &mut state, frame)
                                        .into_iter()
                                        .filter(|v| !v.is_empty())
                                        .map(|v| frame_output(pair, v)),
                                );
                            }
                        }
                        if !terminal {
                            super::capture::error(
                                capture.as_ref(),
                                "Codex HTTP stream closed before a terminal response event",
                            );
                        }
                        ended = true;
                    }
                }
            }
        },
    );
    Ok(ExecutionResponse {
        status,
        headers,
        body: Body::from_stream(output),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}
async fn nonstream(
    prepared: PreparedExecution,
    response: TransportResponse,
    cancel: CancellationToken,
    request: Value,
    pair: Option<Pair>,
) -> Result<ExecutionResponse, ExecutionError> {
    let status = response.status;
    let mut headers = response.headers;
    let mut input = response.body.into_data_stream();
    let mut decoder = codex::SseDecoder::default();
    let mut items = OutputItems::default();
    let mut complete = None;
    let mut raw = Vec::new();
    loop {
        while let Some(frame) = decoder.next_frame() {
            let payload = codex::event_data(&frame);
            if let Ok(value) = serde_json::from_slice::<Value>(&payload) {
                items.observe(&value, &request, prepared.observation.as_ref());
                if matches!(
                    value.get("type").and_then(Value::as_str),
                    Some(
                        "response.completed" | "response.incomplete" | "response.failed" | "error"
                    )
                ) {
                    complete = Some(value);
                    break;
                }
            }
        }
        if complete.is_some() {
            break;
        }
        match tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),r=input.next()=>r} {
            Some(Ok(bytes)) => {
                raw.extend_from_slice(&bytes);
                decoder.push(&bytes)
            }
            Some(Err(error)) => {
                let mut e = request_error(StatusCode::BAD_GATEWAY, error.to_string());
                e.accepted = true;
                e.stream_truncated = true;
                return Err(e);
            }
            None => break,
        }
    }
    if complete.is_none() {
        if let Some(frame) = decoder.finish() {
            if let Ok(value) = serde_json::from_slice::<Value>(&codex::event_data(&frame)) {
                if matches!(
                    value.get("type").and_then(Value::as_str),
                    Some(
                        "response.completed" | "response.incomplete" | "response.failed" | "error"
                    )
                ) {
                    items.observe(&value, &request, prepared.observation.as_ref());
                    complete = Some(value)
                }
            }
        }
    }
    if complete.is_none() {
        if let Ok(value) = serde_json::from_slice::<Value>(&raw) {
            if value.get("output").is_some()
                && matches!(
                    value.get("status").and_then(Value::as_str),
                    Some("completed" | "incomplete" | "failed")
                )
            {
                let ty = format!("response.{}", value["status"].as_str().unwrap_or("failed"));
                let event = serde_json::json!({"type":ty,"response":value});
                items.observe(&event, &request, prepared.observation.as_ref());
                complete = Some(event)
            }
        }
    }
    let Some(mut value) = complete else {
        let mut e = request_error(
            StatusCode::BAD_GATEWAY,
            "Codex stream closed before a terminal response event",
        );
        e.accepted = true;
        e.stream_truncated = true;
        return Err(e);
    };
    items.fill_terminal_output(&mut value);
    let rejection = if prepared.metadata.get("public_http_generation") == Some(&Value::Bool(true)) {
        public_rejection(&prepared, &value, &headers)
    } else {
        super::errors::terminal(&value)
    };
    if let Some(mut error) = rejection {
        error.accepted = true;
        return Err(error);
    }
    let incomplete = value.get("type").and_then(Value::as_str) == Some("response.incomplete");
    let raw: Bytes = serde_json::to_vec(&value)
        .map_err(|e| request_error(StatusCode::BAD_GATEWAY, e.to_string()))?
        .into();
    let converted = if let Some(pair) = pair {
        codex::translate_nonstream(
            pair,
            &prepared.upstream_model,
            prepared.original_payload,
            prepared.translated_payload,
            raw,
        )
    } else {
        serde_json::to_vec(value.get("response").unwrap_or(&value))
            .map_err(|e| request_error(StatusCode::BAD_GATEWAY, e.to_string()))?
            .into()
    };
    headers.remove(http::header::CONTENT_LENGTH);
    headers.remove(http::header::CONTENT_ENCODING);
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    Ok(ExecutionResponse {
        status,
        headers,
        body: Body::from(converted),
        incomplete,
        metadata: BTreeMap::new(),
    })
}
pub(super) fn cancel_body(body: Body, cancel: CancellationToken) -> Body {
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), cancel),
        |(mut input, cancel)| async move {
            tokio::select! {_ = cancel.cancelled()=>None,r=input.next()=>r.map(|r|(r,(input,cancel)))}
        },
    ))
}

#[cfg(test)]
mod additional_usage_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn image_additional_requires_nonzero_tokens_and_publishes_once() {
        let request = json!({"tools":[{"type":"image_generation","model":"image-model"}]});
        for tokens in [0, 3] {
            let observer = ExecutionObservation::default();
            let event = json!({"type":"response.completed","response":{
                "usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0},
                "tool_usage":{"image_gen":{"input_tokens":tokens,"output_tokens":0,"total_tokens":tokens}},
                "output":[{"type":"image_generation_call","status":"completed","result":"image"}]
            }});
            let mut items = OutputItems::default();
            items.observe(&event, &request, Some(&observer));
            items.observe(&event, &request, Some(&observer));
            let usage = observer.take();
            assert!(usage.terminal);
            assert!(usage.primary_detail.is_some());
            assert_eq!(usage.additional.len(), usize::from(tokens != 0));
            if tokens != 0 {
                assert_eq!(usage.additional[0].model.as_ref(), "image-model");
                assert_eq!(usage.additional[0].detail["input_tokens"], tokens);
            }
        }
    }
}
