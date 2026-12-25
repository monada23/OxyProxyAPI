use super::{
    response::{self, Accumulator},
    wire,
};
use crate::{
    core::{
        CredentialSnapshot, ExecutionError, ExecutionObservation, ExecutionResponse,
        PreparedExecution,
    },
    logging::AttemptCapture,
    transport::{ConnectionPool, Transport, TransportProfile},
};
use axum::body::{Body, BodyDataStream};
use bytes::{Bytes, BytesMut};
use futures_util::StreamExt;
use http::{HeaderMap, StatusCode};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use tokio_util::sync::CancellationToken;

pub(super) struct Reader {
    input: BodyDataStream,
    pending: BytesMut,
    pub observation: Option<ExecutionObservation>,
    pub capture: Option<AttemptCapture>,
    pub cancel: CancellationToken,
}
impl Reader {
    pub async fn frame(&mut self) -> Result<Option<wire::Frame>, ExecutionError> {
        loop {
            if self.pending.len() >= 5 {
                let flag = self.pending[0];
                let length = u32::from_be_bytes(self.pending[1..5].try_into().unwrap()) as usize;
                if flag > 3 {
                    return Err(super::failure(
                        StatusCode::BAD_GATEWAY,
                        format!("invalid connect frame flag: 0x{flag:02x}"),
                    ));
                }
                if length > wire::MAX_FRAME {
                    return Err(super::failure(
                        StatusCode::BAD_GATEWAY,
                        format!(
                            "connect frame length {length} exceeds maximum limit ({})",
                            wire::MAX_FRAME
                        ),
                    ));
                }
                if self.pending.len() >= length + 5 {
                    let raw = self.pending.split_to(length + 5).freeze();
                    let mut frames = wire::parse_frames(&raw)
                        .map_err(|e| super::failure(StatusCode::BAD_GATEWAY, e))?;
                    return Ok(frames.pop());
                }
            }
            let chunk = tokio::select! {biased;_ = self.cancel.cancelled()=>return Err(super::failure(StatusCode::REQUEST_TIMEOUT,"context canceled")),chunk=self.input.next()=>chunk};
            match chunk {
                Some(Ok(chunk)) => {
                    if let Some(observation) = &self.observation {
                        observation.observe_first_byte();
                    }
                    if let Some(capture) = &self.capture {
                        let _ = capture.append_response_bytes(&chunk);
                    }
                    self.pending.extend_from_slice(&chunk);
                }
                Some(Err(error)) => {
                    if let Some(capture) = &self.capture {
                        let _ = capture.record_error(&error.to_string());
                    }
                    return Err(super::transport_error(error.to_string()));
                }
                None if self.pending.is_empty() => return Ok(None),
                None => {
                    return Err(super::failure(
                        StatusCode::BAD_GATEWAY,
                        if self.pending.len() < 5 {
                            "unexpected EOF reading Connect frame header"
                        } else {
                            "unexpected EOF reading Connect frame payload"
                        },
                    ));
                }
            }
        }
    }
}

pub(super) async fn execute(
    transport: &Transport,
    prepared: PreparedExecution,
    credential: Arc<CredentialSnapshot>,
    cancel: CancellationToken,
) -> Result<ExecutionResponse, ExecutionError> {
    let state = match prepared.state.as_ref() {
        Some(crate::providers::PreparedState::Devin(state)) => state.clone(),
        _ => {
            return Err(super::failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                "missing prepared Devin state",
            ));
        }
    };
    if state.count_tokens {
        if let Some(observation) = &prepared.observation {
            observation.mark_terminal();
        }
        return Ok(ExecutionResponse {
            status: StatusCode::OK,
            headers: HeaderMap::new(),
            body: Body::from(super::count_tokens(&state.current_payload)),
            incomplete: false,
            metadata: BTreeMap::new(),
        });
    }
    let request = &prepared.request;
    if let Some(capture) = &state.context.request_capture {
        let (token, _, _) = super::request::credentials(&credential, false)?;
        if !token.is_empty() {
            capture.add_redaction(&token);
        }
    }
    let capture =
        crate::providers::meta::capture::begin(&state.context, request, &credential, false, None);
    let transport_request = crate::transport::request_from_prepared(
        request,
        TransportProfile::Standard,
        super::proxy(request, &credential),
        ConnectionPool::Shared,
        vec!["Host".into(), "Connection".into(), "Content-Length".into()],
    );
    let response = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(super::failure(StatusCode::REQUEST_TIMEOUT, "context canceled")),
        response = transport.send_with_dispatch(transport_request) => match response {
            Ok(response) => response,
            Err(error) => {
                crate::providers::meta::capture::error(capture.as_ref(), &error.to_string());
                let mut failure = super::transport_error(error.to_string());
                failure.accepted = error.dispatch == crate::transport::DispatchStatus::MayHaveDispatched;
                if failure.accepted && let Some(observation) = &prepared.observation {
                    observation.mark_accepted();
                }
                return Err(failure);
            }
        }
    };
    prepared.observe_response_headers(&response.headers);
    if let Some(capture) = &capture {
        let _ = capture.response_metadata(response.status.as_u16(), &response.headers);
    }
    let status = response.status;
    let headers = response.headers;
    let mut reader = Reader {
        input: response.body.into_data_stream(),
        pending: BytesMut::new(),
        observation: prepared.observation.clone(),
        capture,
        cancel: cancel.clone(),
    };
    if !status.is_success() {
        let mut bytes = BytesMut::new();
        while bytes.len() < 1 << 20 {
            let chunk = tokio::select! {biased;_ = cancel.cancelled()=>return Err(super::failure(StatusCode::REQUEST_TIMEOUT,"context canceled")),chunk=reader.input.next()=>chunk};
            match chunk {
                Some(Ok(chunk)) => {
                    let n = chunk.len().min((1 << 20) - bytes.len());
                    if let Some(capture) = &reader.capture {
                        let _ = capture.append_response_bytes(&chunk[..n]);
                    }
                    bytes.extend_from_slice(&chunk[..n]);
                }
                Some(Err(error)) => {
                    crate::providers::meta::capture::error(
                        reader.capture.as_ref(),
                        &error.to_string(),
                    );
                    break;
                }
                None => break,
            }
        }
        let error = status_error(
            status,
            headers,
            bytes.freeze(),
            &credential,
            state.model_level_cooling,
        );
        crate::providers::meta::capture::error(reader.capture.as_ref(), &error.message);
        return Err(error);
    }
    if state.stream {
        let body = super::streaming::body(reader, state, credential).await?;
        return Ok(ExecutionResponse {
            status: StatusCode::OK,
            headers,
            body,
            incomplete: false,
            metadata: BTreeMap::new(),
        });
    }
    let mut accumulator = Accumulator::default();
    let result = async {
        while let Some(frame) = reader.frame().await? {
            if frame.flag & 2 != 0 {
                accumulator.eos = true;
                if let Some((status, message)) = wire::trailer_error(&frame.payload) {
                    if let Some(observation) = &reader.observation {
                        observation.mark_terminal();
                    }
                    return Err(status_error(
                        StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                        HeaderMap::new(),
                        Bytes::from(message),
                        &credential,
                        state.model_level_cooling,
                    ));
                }
                break;
            }
            if let Ok(delta) = wire::parse_delta(&frame.payload) {
                accumulator.push(&delta, reader.observation.as_ref());
            }
        }
        let interaction = accumulator.interaction(&state, &response::interaction_id())?;
        let raw = Bytes::from(interaction.to_string());
        let mut payload = super::hooks::nonstream(&state, raw, &cancel).await?;
        if !state.patch_names.is_empty() {
            let mut bridge = crate::providers::meta::patch::Bridge::for_request(
                &state.patch_names,
                &state.original_payload,
            );
            let value: Value = serde_json::from_slice(&payload)
                .map_err(|e| super::failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
            let events = bridge.transform(json!({"type":"response.completed","response":value}))?;
            if let Some(value) = events.last().and_then(|value| value.get("response")) {
                payload = Bytes::from(value.to_string());
            }
            bridge.finish()?;
        }
        if state.response_format.as_ref() == "openai-response" {
            let mut value: Value = serde_json::from_slice(&payload)
                .map_err(|e| super::failure(StatusCode::BAD_GATEWAY, e.to_string()))?;
            crate::providers::meta::ensure_usage_details(&mut value);
            payload = Bytes::from(value.to_string());
        }
        if state.compaction {
            payload = crate::providers::openai::compaction::response(
                crate::translate::common::thinking::parse_suffix(&state.requested_model).model,
                &payload,
                prepared.stream,
            )?;
        }
        Ok::<_, ExecutionError>((payload, interaction))
    }
    .await;
    match result {
        Ok((payload, interaction)) => {
            if let Some(observation) = &reader.observation {
                observation.mark_terminal();
            }
            let mut metadata = BTreeMap::new();
            if accumulator.usage.is_some() {
                metadata.insert("usage".into(), interaction["usage"].clone());
            }
            Ok(ExecutionResponse {
                status: StatusCode::OK,
                headers,
                body: Body::from(payload),
                incomplete: false,
                metadata,
            })
        }
        Err(mut error) => {
            if let Some(observation) = &reader.observation {
                observation.mark_failed();
                if cancel.is_cancelled() {
                    observation.mark_accepted();
                }
            }
            if !accumulator.eos
                && !cancel.is_cancelled()
                && !error.credential_scoped
                && error.status == StatusCode::BAD_GATEWAY
            {
                let message = error.message;
                error = accumulator.read_failure(message.into_string());
            }
            let (mut error, diagnostic) = accumulator.patch_failure(&state.patch_names, error);
            if cancel.is_cancelled() {
                error.accepted = true;
            } else {
                crate::providers::meta::capture::error(
                    reader.capture.as_ref(),
                    diagnostic.as_deref().unwrap_or(&error.message),
                );
            }
            Err(error)
        }
    }
}

pub(super) fn status_error(
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    credential: &CredentialSnapshot,
    model_cooling: bool,
) -> ExecutionError {
    let message = String::from_utf8_lossy(&body).into_owned();
    let mut error = super::failure(status, message.clone());
    error.body = body;
    error.headers = headers;
    error.request_scoped = false;
    if status == StatusCode::TOO_MANY_REQUESTS {
        error.retry_after = super::request::retry_after(&error.headers);
        let lower = message.to_ascii_lowercase();
        if lower.contains("quota")
            && lower.contains("exhausted")
            && (lower.contains("daily") || lower.contains("weekly"))
        {
            error.credential_scoped = !model_cooling;
            if error.retry_after.is_none() {
                let name = if lower.contains("weekly") {
                    "weekly_quota_reset_at"
                } else {
                    "daily_quota_reset_at"
                };
                error.retry_after = credential
                    .metadata
                    .get("quota_signals")
                    .and_then(|signals| signals.get(name))
                    .and_then(Value::as_str)
                    .and_then(super::request::parse_reset);
            }
        }
    }
    error
}

#[cfg(test)]
#[path = "execution_tests.rs"]
mod tests;
