use super::{ClaudeState, failure, state::ThreadProfile};
use crate::translate::claude::{SseDecoder, event_data};
use axum::body::Body;
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::StatusCode;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

const EVENT_LIMIT: usize = 52_428_800;
#[derive(Default)]
struct ThreadGate {
    id: String,
    pending: Vec<Bytes>,
    pending_bytes: usize,
    failed: bool,
    finished: bool,
}
impl ThreadGate {
    fn push(&mut self, frame: Bytes) -> Result<(Vec<Bytes>, Option<String>), std::io::Error> {
        let raw = event_data(&frame);
        let value = serde_json::from_slice::<Value>(&raw);
        if frame.len() > EVENT_LIMIT || self.pending_bytes + frame.len() > EVENT_LIMIT {
            return Err(std::io::Error::other(
                "Claude Thread completion exceeds buffer limit",
            ));
        }
        if raw.starts_with(b"{") && value.is_err() {
            return Err(std::io::Error::other(
                "malformed Claude Thread stream event",
            ));
        }
        let value = value.unwrap_or(Value::Null);
        if let Some(message) = policy_refusal(&value) {
            self.failed = true;
            self.pending.clear();
            self.pending_bytes = 0;
            return Err(std::io::Error::other(message));
        }
        let terminal = value["type"] == "message_delta"
            && value["delta"]["stop_reason"]
                .as_str()
                .is_some_and(|s| !s.is_empty());
        match value["type"].as_str().unwrap_or("") {
            "message_start" => self.id = value["message"]["id"].as_str().unwrap_or("").into(),
            "error" => {
                self.failed = true;
                self.pending.clear();
                self.pending_bytes = 0;
            }
            "message_stop" => self.finished = true,
            "message" if value["stop_reason"].as_str().is_some_and(|s| !s.is_empty()) => {
                self.finished = true;
                self.id = value["id"].as_str().unwrap_or("").into();
            }
            _ => {}
        }
        let commit =
            (self.finished && !self.failed && !self.id.is_empty()).then(|| self.id.clone());
        if terminal || !self.pending.is_empty() {
            self.pending_bytes += frame.len();
            self.pending.push(frame);
            if !self.finished {
                return Ok((vec![], None));
            }
            self.pending_bytes = 0;
            return Ok((std::mem::take(&mut self.pending), commit));
        }
        Ok((vec![frame], commit))
    }
}
pub fn policy_refusal(value: &Value) -> Option<String> {
    for root in [&value["delta"], value] {
        let Some(details) = root
            .get("stop_details")
            .filter(|v| v.is_object() || v.is_array())
        else {
            continue;
        };
        let category = details["category"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_lowercase();
        if root["stop_reason"]
            .as_str()
            .unwrap_or("")
            .trim()
            .eq_ignore_ascii_case("refusal")
            || details["type"]
                .as_str()
                .unwrap_or("")
                .trim()
                .eq_ignore_ascii_case("refusal")
            || matches!(
                category.as_str(),
                "cyber" | "bio" | "frontier_llm" | "reasoning_extraction" | "general_harms"
            )
        {
            let mut message = if category.is_empty() {
                "claude refusal".into()
            } else {
                format!("claude refusal ({category})")
            };
            let explanation = details["explanation"].as_str().unwrap_or("").trim();
            message.push_str(": ");
            message.push_str(if explanation.is_empty() {
                ""
            } else {
                explanation
            });
            if explanation.is_empty() {
                if category.is_empty() {
                    message.push_str(&details.to_string());
                } else {
                    message.truncate(message.len() - 2);
                }
            }
            return Some(message);
        }
    }
    None
}
pub fn withhold_thread(
    body: Body,
    store: ClaudeState,
    profile: ThreadProfile,
    cancel: CancellationToken,
) -> Body {
    let input = body.into_data_stream();
    Body::from_stream(stream::unfold(
        (
            input,
            SseDecoder::default(),
            ThreadGate::default(),
            false,
            false,
            store,
            profile,
            cancel,
        ),
        |(mut input, mut decoder, mut gate, mut ended, mut eof, store, profile, cancel)| async move {
            if ended || gate.finished {
                return None;
            }
            let result = loop {
                if let Some(frame) = decoder
                    .next_frame()
                    .or_else(|| if eof { decoder.finish() } else { None })
                {
                    match gate.push(frame) {
                        Ok((frames, id)) => {
                            if let Some(id) = id {
                                if let Err(error) =
                                    store.commit_thread(&profile, &id, &cancel).await
                                {
                                    break Err(std::io::Error::other(error.to_string()));
                                }
                            }
                            if !frames.is_empty() {
                                break Ok(frames
                                    .into_iter()
                                    .fold(bytes::BytesMut::new(), |mut out, frame| {
                                        out.extend_from_slice(&frame);
                                        out
                                    })
                                    .freeze());
                            }
                        }
                        Err(error) => break Err(error),
                    }
                } else {
                    if decoder.buffered_len() > EVENT_LIMIT {
                        break Err(std::io::Error::other(
                            "Claude Thread event exceeds buffer limit",
                        ));
                    }
                    if eof {
                        break Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "upstream stream closed before message_stop",
                        ));
                    }
                    match tokio::select! { _ = cancel.cancelled() => break Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "upstream stream closed before message_stop")), next = input.next() => next }
                    {
                        Some(Ok(bytes)) => decoder.push(&bytes),
                        Some(Err(error)) => break Err(std::io::Error::other(error.to_string())),
                        None => eof = true,
                    }
                }
            };
            if result.is_err() {
                ended = true;
            }
            Some((
                result,
                (input, decoder, gate, ended, eof, store, profile, cancel),
            ))
        },
    ))
}
pub fn refusal_error(message: String) -> crate::core::ExecutionError {
    let mut error = failure(StatusCode::BAD_REQUEST, message);
    error.accepted = true;
    error
}
#[cfg(test)]
mod tests {
    use super::*;
    fn event(value: Value) -> Bytes {
        Bytes::from(format!("data: {value}\n\n"))
    }
    #[test]
    fn terminal_is_withheld_and_error_discards_it() {
        let mut gate = ThreadGate::default();
        gate.push(event(
            serde_json::json!({"type":"message_start","message":{"id":"msg_1"}}),
        ))
        .unwrap();
        assert!(
            gate.push(event(
                serde_json::json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}})
            ))
            .unwrap()
            .0
            .is_empty()
        );
        let (frames, id) = gate
            .push(event(serde_json::json!({"type":"message_stop"})))
            .unwrap();
        assert_eq!(frames.len(), 2);
        assert_eq!(id.as_deref(), Some("msg_1"));
        let mut failed = ThreadGate::default();
        failed
            .push(event(
                serde_json::json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
            ))
            .unwrap();
        let (frames, id) = failed
            .push(event(serde_json::json!({"type":"error"})))
            .unwrap();
        assert_eq!(frames.len(), 1);
        assert!(id.is_none());
        assert!(failed.pending.is_empty());
    }
}
