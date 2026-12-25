use super::*;
use crate::{
    translate::codex::{self, Pair, StreamState},
    transport::TransportResponse,
};
use futures_util::{StreamExt, stream};
use serde_json::json;
use std::collections::{BTreeSet, HashSet, VecDeque};

pub(super) fn status_error(
    mut status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    speech: bool,
) -> ExecutionError {
    let lower = String::from_utf8_lossy(&body).to_ascii_lowercase();
    if status == StatusCode::FORBIDDEN
        && (lower.contains("bad-credentials")
            || lower.contains("access token could not be validated"))
    {
        status = StatusCode::UNAUTHORIZED;
    }
    let free = status == StatusCode::TOO_MANY_REQUESTS
        && (lower.contains("free-usage-exhausted") || lower.contains("included free usage"));
    let retry_after = if free {
        Some(Duration::from_secs(86400))
    } else {
        None
    };
    let model_unavailable = [
        "model_not_found",
        "model_not_supported",
        "model is not supported",
        "model is unsupported",
        "model not supported",
        "unsupported model",
        "model is not available",
        "model not available",
        "model is unavailable",
        "model unavailable",
        "not available for your plan",
        "not available for your account",
    ]
    .iter()
    .any(|s| lower.contains(s));
    ExecutionError {
        status,
        message: String::from_utf8_lossy(&body).into_owned().into(),
        body,
        headers,
        retry_after,
        credential_scoped: false,
        request_scoped: !model_unavailable
            && ((speech && status == StatusCode::NOT_FOUND)
                || matches!(
                    status,
                    StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
                )),
        stream_truncated: false,
        transient_rate_limit: false,
        accepted: false,
        replay: Default::default(),
        home_request_retry: None,
        home_scheduler_rejected: false,
    }
}
pub(super) fn terminal_error(value: &Value) -> Option<ExecutionError> {
    let ty = value.get("type").and_then(Value::as_str).unwrap_or("");
    if !matches!(ty, "error" | "response.failed")
        && !(ty.is_empty()
            && value.get("error").is_some_and(|v| !v.is_null())
            && value.get("output").is_none())
    {
        return None;
    }
    let nested = if ty == "response.failed" {
        value
            .pointer("/response/error")
            .or_else(|| value.get("error"))
    } else {
        value.get("error").or_else(|| value.pointer("/body/error"))
    };
    let mut err = nested
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or_else(|| json!({}));
    if let Some(message) = nested
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
    {
        err["message"] = json!(message);
    }
    for (field, paths) in [
        (
            "code",
            &["/response/error/code", "/code", "/body/error/code"][..],
        ),
        (
            "type",
            &["/response/error/type", "/error_type", "/body/error/type"][..],
        ),
        (
            "param",
            &["/response/error/param", "/param", "/body/error/param"][..],
        ),
        (
            "message",
            &["/response/error/message", "/message", "/body/error/message"][..],
        ),
    ] {
        if err
            .get(field)
            .is_none_or(|v| v.as_str().is_none_or(|s| s.trim().is_empty()))
        {
            if let Some(v) = paths.iter().find_map(|p| {
                value
                    .pointer(p)
                    .filter(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
            }) {
                err[field] = v.clone();
            }
        }
    }
    if err.get("message").is_none() {
        err["message"] = err
            .get("code")
            .or_else(|| err.get("type"))
            .cloned()
            .unwrap_or_else(|| json!("upstream stream failed without error details"));
    }
    let code = err
        .get("code")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let ty = err
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let message = err
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let explicit = [
        "/status",
        "/status_code",
        "/error/status",
        "/error/status_code",
        "/response/error/status",
        "/response/error/status_code",
        "/body/status",
        "/body/error/status",
    ]
    .iter()
    .find_map(|p| {
        value
            .pointer(p)
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
            })
            .filter(|s| (400..=599).contains(s))
    });
    let status = explicit
        .or_else(|| {
            err.get("code")
                .and_then(|v| v.as_u64())
                .filter(|s| (400..=599).contains(s))
        })
        .or_else(|| code.parse::<u64>().ok().filter(|s| (400..=599).contains(s)))
        .unwrap_or_else(|| {
            if ty == "authentication_error"
                || matches!(code.as_str(), "invalid_api_key" | "unauthorized")
                || code.starts_with("unauthenticated")
                || code.contains("bad-credentials")
                || message.contains("access token could not be validated")
            {
                401
            } else if ty == "permission_error"
                || matches!(
                    code.as_str(),
                    "forbidden" | "permission_denied" | "permission-denied"
                )
                || code.starts_with("permission_denied:")
                || code.starts_with("permission-denied:")
            {
                403
            } else if ty == "not_found_error"
                || matches!(code.as_str(), "not_found" | "model_not_found")
            {
                404
            } else if ty == "rate_limit_error"
                || matches!(code.as_str(), "rate_limit_exceeded" | "rate_limit")
                || [
                    "free-usage-exhausted",
                    "resource_exhausted",
                    "resource-exhausted",
                ]
                .iter()
                .any(|p| code.contains(p))
                || message.contains("free-usage-exhausted")
                || message.contains("included free usage")
            {
                429
            } else if matches!(
                ty.as_str(),
                "invalid_request_error"
                    | "invalid_request"
                    | "bad_request_error"
                    | "image_generation_user_error"
            ) || matches!(
                code.as_str(),
                "cyber_policy"
                    | "cyber_policy_violation"
                    | "bio_policy"
                    | "misalignment_policy_violation"
                    | "invalid_prompt"
                    | "content_policy_violation"
                    | "image_content_policy_violation"
                    | "invalid_value"
                    | "invalid_request_error"
                    | "invalid_argument"
                    | "invalid-argument"
                    | "context_length_exceeded"
                    | "context_too_large"
            ) {
                400
            } else if ty == "service_unavailable_error"
                || matches!(
                    code.as_str(),
                    "server_is_overloaded" | "service_unavailable"
                )
            {
                503
            } else {
                502
            }
        });
    let mut body = json!({"error":err});
    if let Some(seq) = value.get("sequence_number").filter(|v| v.is_number()) {
        body["sequence_number"] = seq.clone();
    }
    Some(status_error(
        StatusCode::from_u16(status as u16).unwrap_or(StatusCode::BAD_GATEWAY),
        HeaderMap::new(),
        Bytes::from(body.to_string()),
        false,
    ))
}
#[derive(Default)]
pub(super) struct Events {
    items: BTreeMap<i64, Value>,
    fallback: Vec<Value>,
    dropped: BTreeSet<i64>,
    dropped_ids: HashSet<String>,
    dispatcher_ids: HashMap<String, String>,
    patch: Option<crate::providers::meta::patch::Bridge>,
    terminal: bool,
    saw_data: bool,
    dispatchers: super::dispatcher::Dispatchers,
    failure: Option<Value>,
    model_final: bool,
}

// CPA accepts adjacent complete JSON data lines as well as ordinary multiline SSE.
#[derive(Default)]
struct SseDecoder {
    buffer: bytes::BytesMut,
}

impl SseDecoder {
    fn push(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }

    fn next_frame(&mut self) -> Option<Bytes> {
        let mut offset = 0;
        let mut data = false;
        while offset < self.buffer.len() {
            let end = self.buffer[offset..]
                .iter()
                .position(|byte| *byte == b'\n')?
                + offset;
            let line = &self.buffer[offset..end];
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            if line.is_empty() {
                return Some(self.buffer.split_to(end + 1).freeze());
            }
            if let Some(payload) = line.strip_prefix(b"data:") {
                let joined;
                let payload = if data {
                    joined = codex::event_data(&self.buffer[..=end]);
                    joined.as_slice()
                } else {
                    payload
                };
                if payload.trim_ascii() == b"[DONE]"
                    || serde_json::from_slice::<serde::de::IgnoredAny>(payload).is_ok()
                {
                    return Some(self.buffer.split_to(end + 1).freeze());
                }
                data = true;
            }
            offset = end + 1;
        }
        None
    }

    fn finish(&mut self) -> Option<Bytes> {
        (!self.buffer.is_empty()).then(|| self.buffer.split().freeze())
    }
}

fn observe_response_model(observer: &crate::core::ExecutionObservation, value: &Value) -> bool {
    let selected = [
        "/response/model",
        "/interaction/model",
        "/modelVersion",
        "/response/modelVersion",
        "/message/model",
        "/model",
    ]
    .into_iter()
    .find_map(|path| {
        value
            .pointer(path)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| s.len() <= 128)
            .map(|model| (path, model))
    });
    if let Some((_, model)) = selected {
        observer.observe_response_model(model);
    }
    let ty = value.get("type").and_then(Value::as_str).unwrap_or("");
    match selected.map(|(path, _)| path) {
        Some("/response/model") => matches!(
            ty,
            "response.completed" | "response.done" | "response.incomplete"
        ),
        Some("/modelVersion") => value
            .pointer("/candidates/0/finishReason")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty()),
        Some("/response/modelVersion") => value
            .pointer("/response/candidates/0/finishReason")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty()),
        Some("/message/model") => false,
        Some("/model") => {
            value.get("object").and_then(Value::as_str) == Some("chat.completion")
                || value
                    .pointer("/choices/0/finish_reason")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
                || matches!(
                    value.get("status").and_then(Value::as_str),
                    Some("completed" | "incomplete")
                )
        }
        _ => {
            matches!(
                value
                    .get("event_type")
                    .and_then(Value::as_str)
                    .unwrap_or(ty),
                "interaction.completed"
                    | "interaction.done"
                    | "interaction.failed"
                    | "interaction.cancelled"
            ) || matches!(
                value.pointer("/interaction/status").and_then(Value::as_str),
                Some("completed" | "incomplete" | "cancelled" | "failed")
            ) || selected.is_none() && ty == "message_stop"
        }
    }
}
impl Events {
    fn finish(&mut self) -> Result<(), ExecutionError> {
        if let Err(err) = self.dispatchers.finish() {
            self.failure = self.dispatchers.failure_event();
            return Err(err);
        }
        if let Some(bridge) = self.patch.as_mut() {
            if let Err(err) = bridge.finish_stream() {
                self.failure = bridge.failure_event();
                return Err(err);
            }
        }
        Ok(())
    }
    pub(super) async fn process(
        &mut self,
        mut value: Value,
        prepared: &PreparedExecution,
        state: &PreparedState,
        cancel: &CancellationToken,
    ) -> Result<Vec<Value>, ExecutionError> {
        let first_event = !self.saw_data;
        self.saw_data = true;
        let raw_ty = value.get("type").and_then(Value::as_str).unwrap_or("");
        if raw_ty == "response.done"
            && !(state.websocket_request.is_some()
                && prepared.metadata.get("downstream_websocket") == Some(&Value::Bool(true)))
        {
            value["type"] = json!(if value.pointer("/response/status").and_then(Value::as_str)
                == Some("incomplete")
            {
                "response.incomplete"
            } else {
                "response.completed"
            });
        }
        let ty = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if ty == "response.output_item.done" {
            if let Some(item) = value.get("item") {
                if let Some(index) = value.get("output_index").and_then(Value::as_i64) {
                    self.items.insert(index, item.clone());
                } else {
                    self.fallback.push(item.clone());
                }
            }
        }
        // Observe upstream snapshots before filtering internal tools or changing response IDs.
        if let Some(observer) = prepared.observation.as_ref() {
            if !self.model_final {
                self.model_final = observe_response_model(observer, &value);
            }
            let items: Vec<Value> = self
                .items
                .values()
                .chain(self.fallback.iter())
                .cloned()
                .collect();
            if let Some(detail) = crate::usage::parse_codex_with_output_items(&value, &items) {
                observer.replace_primary_detail(detail);
            }
        }
        let rejection = if state.websocket_request.is_some() {
            websocket_error(&value)
        } else {
            terminal_error(&value)
        };
        if let Some(mut err) = rejection {
            self.terminal = true;
            err.accepted = true;
            if first_event {
                err.replay = crate::core::ReplayDisposition::StructuredRejection;
            }
            if let Some(observer) = prepared.observation.as_ref() {
                observer.mark_terminal();
            }
            return Err(err);
        } else if state.websocket_request.is_some()
            && ty == "response.failed"
            && !state.patch_names.is_empty()
        {
            self.terminal = true;
        }
        if matches!(
            ty.as_str(),
            "response.completed" | "response.incomplete" | "response.done"
        ) {
            self.terminal = !(state.websocket_request.is_some()
                && ty == "response.incomplete"
                && state.patch_names.is_empty());
            let items: Vec<Value> = self
                .items
                .values()
                .chain(self.fallback.iter())
                .cloned()
                .collect();
            if !value
                .pointer("/response/output")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty())
            {
                if value.get("response").is_none() {
                    value["response"] = json!({});
                }
                value["response"]["output"] = json!(items);
            } else if let Some(output) = value
                .pointer_mut("/response/output")
                .and_then(Value::as_array_mut)
            {
                for (index, item) in output.iter_mut().enumerate() {
                    if item
                        .get("id")
                        .is_none_or(|v| v.as_str().is_none_or(|s| s.is_empty()))
                    {
                        if let Some(id) = self.items.get(&(index as i64)).and_then(|i| i.get("id"))
                        {
                            item["id"] = id.clone();
                        }
                    }
                }
            }
            if ty == "response.completed" {
                if let Some(key) = state.replay_key.as_ref() {
                    replay::remember(&state.replay, state.home.as_deref(), key, &value, cancel)
                        .await;
                }
            }
        }
        let mut output = Vec::new();
        let dispatched = match self.dispatchers.transform(value, state) {
            Ok(events) => events,
            Err(err) => {
                self.failure = self.dispatchers.failure_event();
                return Err(err);
            }
        };
        for mut value in dispatched {
            let ty = value
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            normalize_reasoning(&mut value);
            self.restore(&mut value, &state.normalization)?;
            if !self.filter(&mut value, &state.normalization) {
                continue;
            }
            crate::providers::meta::ensure_usage_details(&mut value);
            if ty == "response.reasoning_text.done" {
                let mut text = value.clone();
                text["type"] = json!("response.reasoning_summary_text.done");
                text["text"] = text
                    .pointer("/part/text")
                    .cloned()
                    .unwrap_or_else(|| json!(""));
                text.as_object_mut().unwrap().remove("part");
                output.extend(
                    self.patch
                        .get_or_insert_with(|| {
                            crate::providers::meta::patch::Bridge::for_request(
                                &state.patch_names,
                                &prepared.original_payload,
                            )
                        })
                        .transform(text)?,
                );
            }
            let bridge = self.patch.get_or_insert_with(|| {
                crate::providers::meta::patch::Bridge::for_request(
                    &state.patch_names,
                    &prepared.original_payload,
                )
            });
            match bridge.transform(value) {
                Ok(events) => output.extend(events),
                Err(err) => {
                    self.failure = bridge.failure_event();
                    return Err(err);
                }
            }
        }
        Ok(output)
    }
    fn unwrap_dispatcher(raw: &str, reference: &normalize::Namespace) -> Option<(String, String)> {
        let mut arguments: Value = serde_json::from_str(raw).ok()?;
        let child = arguments.get("name")?.as_str()?.trim().to_owned();
        if child.is_empty()
            || (!reference.children.is_empty() && !reference.children.contains(&child))
        {
            return None;
        }
        let args = if let Some(args) = arguments.get("arguments") {
            args.as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| args.to_string())
        } else {
            arguments.as_object_mut()?.remove("name");
            arguments.to_string()
        };
        Some((child, if args.is_empty() { "{}".into() } else { args }))
    }
    fn restore_item(item: &mut Value, state: &normalize::State) {
        if item.get("type").and_then(Value::as_str) != Some("function_call") {
            return;
        }
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if let Some(reference) = state.namespaces.get(&name) {
            if reference.name.is_empty() {
                if let Some((child, args)) = item
                    .get("arguments")
                    .and_then(Value::as_str)
                    .and_then(|raw| Self::unwrap_dispatcher(raw, reference))
                {
                    item["name"] = json!(child);
                    item["arguments"] = json!(args);
                }
            } else {
                item["name"] = json!(reference.name);
            }
            item["namespace"] = json!(reference.namespace);
        } else if name == state.web_alias
            && !state.web_alias.is_empty()
            && item
                .get("namespace")
                .and_then(Value::as_str)
                .is_none_or(|s| s.is_empty())
        {
            item["name"] = json!("web_search");
        }
    }
    fn restore(
        &mut self,
        value: &mut Value,
        state: &normalize::State,
    ) -> Result<(), ExecutionError> {
        let ty = value
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if ty == "response.output_item.added" {
            if let Some(item) = value.get_mut("item") {
                let name = item.get("name").and_then(Value::as_str).unwrap_or("");
                if let Some(reference) = state.namespaces.get(name).filter(|r| r.name.is_empty()) {
                    if let Some(id) = item
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        self.dispatcher_ids
                            .insert(id.into(), reference.namespace.clone());
                    }
                    item["namespace"] = json!(reference.namespace);
                } else if name == state.web_alias && !state.web_alias.is_empty() {
                    item["name"] = json!("web_search");
                }
            }
            return Ok(());
        }
        if ty == "response.function_call_arguments.done" {
            let reference = value
                .get("item_id")
                .and_then(Value::as_str)
                .and_then(|id| self.dispatcher_ids.get(id))
                .and_then(|namespace| state.namespaces.get(namespace));
            if let Some((_, args)) = reference.and_then(|r| {
                value
                    .get("arguments")
                    .and_then(Value::as_str)
                    .and_then(|raw| Self::unwrap_dispatcher(raw, r))
            }) {
                value["arguments"] = json!(args);
            }
            return Ok(());
        }
        if let Some(item) = value.get_mut("item") {
            Self::restore_item(item, state);
        }
        for path in ["/response/output", "/output"] {
            if let Some(items) = value.pointer_mut(path).and_then(Value::as_array_mut) {
                for item in items {
                    Self::restore_item(item, state);
                }
            }
        }
        Ok(())
    }
    fn internal(item: &Value, state: &normalize::State) -> bool {
        let ty = item.get("type").and_then(Value::as_str).unwrap_or("");
        if !matches!(ty, "function_call" | "custom_tool_call") {
            return false;
        }
        let name = item.get("name").and_then(Value::as_str).unwrap_or("");
        if !matches!(
            name,
            "x_user_search" | "x_semantic_search" | "x_keyword_search" | "x_thread_fetch"
        ) {
            return false;
        }
        let namespace = item.get("namespace").and_then(Value::as_str).unwrap_or("");
        if !namespace.is_empty() {
            return false;
        }
        item.get("call_id")
            .and_then(Value::as_str)
            .is_some_and(|id| id.trim().starts_with("xs_call"))
            || !state.declared.contains(&(
                String::new(),
                name.to_owned(),
                if ty == "function_call" {
                    "function"
                } else {
                    "custom"
                }
                .into(),
            ))
    }
    fn filter(&mut self, value: &mut Value, state: &normalize::State) -> bool {
        if !state.x_search {
            return true;
        }
        if value
            .get("item")
            .is_some_and(|item| Self::internal(item, state))
        {
            if let Some(index) = value.get("output_index").and_then(Value::as_i64) {
                self.dropped.insert(index);
            }
            if let Some(id) = value.pointer("/item/id").and_then(Value::as_str) {
                self.dropped_ids.insert(id.to_owned());
            }
            return false;
        }
        for path in ["/response/output", "/output"] {
            if let Some(items) = value.pointer_mut(path).and_then(Value::as_array_mut) {
                items.retain(|item| !Self::internal(item, state));
            }
        }
        if value
            .get("item_id")
            .and_then(Value::as_str)
            .is_some_and(|id| self.dropped_ids.contains(id))
        {
            return false;
        }
        if let Some(index) = value.get("output_index").and_then(Value::as_i64) {
            if self.dropped.contains(&index) {
                return false;
            }
            value["output_index"] = json!(index - self.dropped.range(..index).count() as i64);
        }
        true
    }
}
pub(super) fn normalize_reasoning(value: &mut Value) {
    let ty = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let mut summary = false;
    match ty.as_str() {
        "response.reasoning_text.delta" => {
            value["type"] = json!("response.reasoning_summary_text.delta");
            summary = true;
        }
        "response.reasoning_text.done" => {
            value["type"] = json!("response.reasoning_summary_part.done");
            value["part"] = json!({"type":"summary_text","text":value.get("text").cloned().unwrap_or_else(||json!(""))});
            value.as_object_mut().unwrap().remove("text");
            summary = true;
        }
        "response.content_part.added" | "response.content_part.done"
            if value.pointer("/part/type").and_then(Value::as_str) == Some("reasoning_text") =>
        {
            value["type"] = json!(if ty.ends_with("added") {
                "response.reasoning_summary_part.added"
            } else {
                "response.reasoning_summary_part.done"
            });
            value["part"]["type"] = json!("summary_text");
            summary = true;
        }
        _ => {}
    }
    if summary {
        if value.get("summary_index").is_none() {
            if let Some(index) = value.get("content_index") {
                value["summary_index"] = index.clone();
            }
        }
        value.as_object_mut().unwrap().remove("content_index");
    }
    fn item(value: &mut Value) {
        if value.get("type").and_then(Value::as_str) != Some("reasoning") {
            return;
        }
        if let Some(summary) = value.get_mut("summary").and_then(Value::as_array_mut) {
            for part in summary {
                if part.get("type").and_then(Value::as_str) == Some("reasoning_text") {
                    part["type"] = json!("summary_text");
                }
            }
        }
        if let Some(content) = value.get("content").and_then(Value::as_array) {
            let summary: Vec<Value> = content
                .iter()
                .filter(|part| part.get("type").and_then(Value::as_str) == Some("reasoning_text"))
                .map(|part| {
                    let mut part = part.clone();
                    part["type"] = json!("summary_text");
                    part
                })
                .collect();
            if !summary.is_empty() {
                value["summary"] = json!(summary);
                value.as_object_mut().unwrap().remove("content");
            }
        }
    }
    if let Some(v) = value.get_mut("item") {
        item(v);
    }
    for path in ["/response/output", "/output"] {
        if let Some(output) = value.pointer_mut(path).and_then(Value::as_array_mut) {
            for v in output {
                item(v);
            }
        }
    }
}
fn pair(state: &PreparedState) -> Option<Pair> {
    Pair::from_format(&state.response_format, "codex")
}
fn frame(value: &Value) -> Bytes {
    format!("data: {value}\n\n").into()
}
fn hook_input<'a>(
    prepared: &'a PreparedExecution,
    state: &'a PreparedState,
    body: Bytes,
    stream: bool,
) -> crate::plugin::TranslationInput<'a> {
    crate::plugin::TranslationInput {
        from: if matches!(
            state.kind,
            RequestKind::Images | RequestKind::Video | RequestKind::Speech
        ) {
            "openai"
        } else {
            "codex"
        },
        to: &state.response_format,
        model: &prepared.upstream_model,
        original_request: &prepared.original_payload,
        request: &prepared.translated_payload,
        body,
        stream,
    }
}
pub(super) async fn translate(
    prepared: &PreparedExecution,
    state: &PreparedState,
    value: Value,
    stream: &mut StreamState,
    cancel: &CancellationToken,
) -> Vec<Bytes> {
    let mut raw = if state.compaction_trigger {
        Bytes::from(format!(
            "event: {}\ndata: {value}\n\n",
            value
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("message")
        ))
    } else {
        frame(&value)
    };
    if let Some(hooks) = state.hooks.as_ref() {
        raw = hooks
            .normalize_response_before(hook_input(prepared, state, raw, true), cancel.clone())
            .await;
    }
    let replacement = if pair(state).is_none() && state.response_format.as_ref() != "codex" {
        if let Some(hooks) = state.hooks.as_ref() {
            hooks
                .translate_response(
                    hook_input(prepared, state, raw.clone(), true),
                    cancel.clone(),
                )
                .await
        } else {
            None
        }
    } else {
        None
    };
    let mut frames = if let Some(body) = replacement {
        vec![body]
    } else if state.websocket_request.is_some()
        && prepared.metadata.get("downstream_websocket") == Some(&Value::Bool(true))
        && matches!(state.response_format.as_ref(), "openai-response" | "codex")
    {
        vec![raw]
    } else if let Some(pair) = pair(state) {
        codex::translate_response(
            pair,
            &prepared.upstream_model,
            prepared.original_payload.clone(),
            prepared.translated_payload.clone(),
            raw,
            stream,
        )
        .into_iter()
        .filter(|b| !b.is_empty())
        .map(|b| {
            if matches!(pair, Pair::Claude | Pair::Interactions) || b.ends_with(b"\n\n") {
                b
            } else if b.starts_with(b"data:") || b.starts_with(b"event:") {
                let mut bytes = b.to_vec();
                bytes.extend_from_slice(b"\n\n");
                bytes.into()
            } else {
                let mut bytes = Vec::with_capacity(b.len() + 8);
                bytes.extend_from_slice(b"data: ");
                bytes.extend_from_slice(&b);
                bytes.extend_from_slice(b"\n\n");
                bytes.into()
            }
        })
        .collect()
    } else {
        vec![raw]
    };
    if let Some(hooks) = state.hooks.as_ref() {
        for frame in &mut frames {
            *frame = hooks
                .normalize_response_after(
                    hook_input(prepared, state, frame.clone(), true),
                    cancel.clone(),
                )
                .await;
        }
    }
    frames
}
async fn translate_whole(
    prepared: &PreparedExecution,
    state: &PreparedState,
    mut body: Bytes,
    cancel: &CancellationToken,
) -> Bytes {
    if let Some(hooks) = state.hooks.as_ref() {
        body = hooks
            .normalize_response_before(hook_input(prepared, state, body, false), cancel.clone())
            .await;
    }
    let replacement = if pair(state).is_none()
        && !matches!(
            state.kind,
            RequestKind::Images | RequestKind::Video | RequestKind::Speech
        )
        && state.response_format.as_ref() != "codex"
    {
        if let Some(hooks) = state.hooks.as_ref() {
            hooks
                .translate_response(
                    hook_input(prepared, state, body.clone(), false),
                    cancel.clone(),
                )
                .await
        } else {
            None
        }
    } else {
        None
    };
    let mut body = if let Some(body) = replacement {
        body
    } else if matches!(
        state.kind,
        RequestKind::Images | RequestKind::Video | RequestKind::Speech
    ) {
        body
    } else if let Some(pair) = pair(state) {
        codex::translate_nonstream(
            pair,
            &prepared.upstream_model,
            prepared.original_payload.clone(),
            prepared.translated_payload.clone(),
            body,
        )
    } else {
        serde_json::from_slice::<Value>(&body)
            .ok()
            .and_then(|v| v.get("response").map(|v| Bytes::from(v.to_string())))
            .unwrap_or(body)
    };
    if let Some(hooks) = state.hooks.as_ref() {
        body = hooks
            .normalize_response_after(hook_input(prepared, state, body, false), cancel.clone())
            .await;
    }
    body
}
pub(super) async fn http(
    prepared: PreparedExecution,
    state: Arc<PreparedState>,
    response: TransportResponse,
    cancel: CancellationToken,
) -> Result<ExecutionResponse, ExecutionError> {
    if let Some(observer) = prepared.observation.as_ref() {
        observer.mark_accepted();
    }
    if matches!(
        state.kind,
        RequestKind::Images | RequestKind::Video | RequestKind::Speech | RequestKind::Compact
    ) {
        use http_body_util::BodyExt;
        let body = response.body.map_frame(|frame| {
            if frame.data_ref().is_some_and(|bytes| !bytes.is_empty()) {
                if let Some(observer) = prepared.observation.as_ref() {
                    observer.observe_first_byte();
                }
            }
            frame
        });
        let body = tokio::select! {
            _ = cancel.cancelled() => return Err(cancelled()),
            result = body.collect() => result
                .map_err(|err| error(StatusCode::BAD_GATEWAY, err.to_string()))?
                .to_bytes(),
        };
        if let Ok(value) = serde_json::from_slice::<Value>(&body) {
            if let Some(observer) = prepared.observation.as_ref() {
                observe_response_model(observer, &value);
                let request: Value =
                    serde_json::from_slice(&prepared.translated_payload).unwrap_or(Value::Null);
                let detail = match state.kind {
                    RequestKind::Images => crate::usage::parse_openai_image(&value, &request),
                    RequestKind::Video => crate::usage::parse_xai_video(&value, &request),
                    RequestKind::Compact => crate::usage::parse_codex(&value),
                    _ => crate::usage::parse_openai(&value),
                };
                if let Some(detail) = detail {
                    observer.replace_primary_detail(detail);
                }
                observer.mark_terminal();
            }
        } else if let Some(observer) = prepared.observation.as_ref() {
            observer.mark_terminal();
        }
        if state.kind == RequestKind::Compact {
            if let Some(key) = state.replay_key.as_ref() {
                replay::clear(&state.replay, state.home.as_deref(), key, &cancel).await;
            }
            if state.compaction_trigger {
                let value: Value = serde_json::from_slice(&body)
                    .map_err(|e| error(StatusCode::BAD_GATEWAY, e.to_string()))?;
                if let Some(reservation) = state.reservation.as_ref() {
                    let (id, item) = compaction::validate(&value)?;
                    reservation.complete_compaction(id, item)?;
                }
                let mut translation = StreamState::default();
                let mut bytes = Vec::new();
                for event in compaction::events(&prepared, &value) {
                    for frame in
                        translate(&prepared, &state, event, &mut translation, &cancel).await
                    {
                        bytes.extend_from_slice(&frame);
                    }
                }
                let mut headers = response.headers;
                headers.remove(http::header::CONTENT_LENGTH);
                headers.remove(http::header::CONTENT_ENCODING);
                headers.insert(
                    http::header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream"),
                );
                return Ok(ExecutionResponse {
                    status: response.status,
                    headers,
                    body: Body::from(bytes),
                    incomplete: false,
                    metadata: if state.reservation.is_some() {
                        BTreeMap::from([("upstream_websocket".into(), Value::Bool(true))])
                    } else {
                        BTreeMap::new()
                    },
                });
            }
        }
        let body = translate_whole(&prepared, &state, body, &cancel).await;
        return Ok(ExecutionResponse {
            status: response.status,
            headers: response.headers,
            body: Body::from(body),
            incomplete: false,
            metadata: BTreeMap::new(),
        });
    }
    if !prepared.stream {
        return nonstream(prepared, state, response, cancel).await;
    }
    let mut headers = response.headers;
    headers.remove(http::header::CONTENT_LENGTH);
    headers.remove(http::header::CONTENT_ENCODING);
    headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    let output = stream::unfold(
        (
            response.body.into_data_stream(),
            SseDecoder::default(),
            Events::default(),
            StreamState::default(),
            VecDeque::<Result<Bytes, std::io::Error>>::new(),
            prepared,
            state,
            cancel,
            false,
            false,
        ),
        |(
            mut input,
            mut decoder,
            mut events,
            mut translation,
            mut queue,
            prepared,
            state,
            cancel,
            mut eof,
            mut finished,
        )| async move {
            loop {
                if cancel.is_cancelled() {
                    return None;
                }
                if let Some(bytes) = queue.pop_front() {
                    if events.terminal && queue.is_empty() && bytes.is_ok() {
                        if let Some(observer) = prepared.observation.as_ref() {
                            observer.mark_terminal();
                        }
                    }
                    return Some((
                        bytes,
                        (
                            input,
                            decoder,
                            events,
                            translation,
                            queue,
                            prepared,
                            state,
                            cancel,
                            eof,
                            finished,
                        ),
                    ));
                }
                if finished {
                    return None;
                }
                if let Some(raw) = decoder.next_frame() {
                    let payload = codex::event_data(&raw);
                    if payload.is_empty() || payload == b"[DONE]" {
                        continue;
                    }
                    let value = match serde_json::from_slice::<Value>(&payload) {
                        Ok(mut value) => {
                            if value.get("type").is_none() {
                                if let Some(name) = String::from_utf8_lossy(&raw)
                                    .lines()
                                    .find_map(|line| line.strip_prefix("event:").map(str::trim))
                                    .filter(|s| matches!(*s, "error" | "response.failed"))
                                {
                                    value["type"] = json!(name);
                                }
                            }
                            value
                        }
                        Err(_) => {
                            if raw.starts_with(b"event: error") {
                                queue.push_back(Err(std::io::Error::other(
                                    String::from_utf8_lossy(&payload).into_owned(),
                                )));
                                finished = true;
                            }
                            continue;
                        }
                    };
                    match events.process(value, &prepared, &state, &cancel).await {
                        Ok(values) => {
                            for value in values {
                                queue.extend(
                                    translate(&prepared, &state, value, &mut translation, &cancel)
                                        .await
                                        .into_iter()
                                        .map(Ok),
                                );
                            }
                            if events.terminal {
                                finished = true;
                            }
                        }
                        Err(err) => {
                            if let Some(value) = events.failure.take() {
                                queue.extend(
                                    translate(&prepared, &state, value, &mut translation, &cancel)
                                        .await
                                        .into_iter()
                                        .map(Ok),
                                );
                            }
                            queue.push_back(Err(std::io::Error::other(err)));
                            finished = true;
                        }
                    }
                    continue;
                }
                if eof {
                    finished = true;
                    let patch_error = events.finish().err();
                    if let Some(value) = events.failure.take() {
                        queue.extend(
                            translate(&prepared, &state, value, &mut translation, &cancel)
                                .await
                                .into_iter()
                                .map(Ok),
                        );
                    }
                    let error = patch_error.map(std::io::Error::other).unwrap_or_else(|| std::io::Error::other(if events.saw_data { "xai stream error: stream closed before response.completed or response.incomplete" } else { "xai stream error: empty upstream stream" }));
                    queue.push_back(Err(error));
                    continue;
                }
                let next = tokio::select! {biased;_=cancel.cancelled()=>return None,next=input.next()=>next};
                match next {
                    Some(Ok(bytes)) => {
                        if !bytes.is_empty() {
                            if let Some(observer) = prepared.observation.as_ref() {
                                observer.observe_first_byte();
                            }
                        }
                        decoder.push(&bytes);
                    }
                    Some(Err(err)) => {
                        let patch_error = events.finish().err();
                        if let Some(value) = events.failure.take() {
                            queue.extend(
                                translate(&prepared, &state, value, &mut translation, &cancel)
                                    .await
                                    .into_iter()
                                    .map(Ok),
                            );
                        }
                        let error = patch_error
                            .map(std::io::Error::other)
                            .unwrap_or_else(|| std::io::Error::other(err));
                        queue.push_back(Err(error));
                        finished = true;
                    }
                    None => {
                        if let Some(tail) = decoder.finish() {
                            decoder.push(&tail);
                            decoder.push(b"\n\n");
                        }
                        eof = true;
                    }
                }
            }
        },
    );
    Ok(ExecutionResponse {
        status: response.status,
        headers,
        body: Body::from_stream(output),
        incomplete: false,
        metadata: BTreeMap::new(),
    })
}
async fn nonstream(
    prepared: PreparedExecution,
    state: Arc<PreparedState>,
    response: TransportResponse,
    cancel: CancellationToken,
) -> Result<ExecutionResponse, ExecutionError> {
    let mut input = response.body.into_data_stream();
    let mut decoder = SseDecoder::default();
    let mut events = Events::default();
    let mut eof = false;
    loop {
        if let Some(raw) = decoder.next_frame() {
            let payload = codex::event_data(&raw);
            if payload.is_empty() || payload == b"[DONE]" {
                continue;
            }
            let Ok(mut value) = serde_json::from_slice::<Value>(&payload) else {
                continue;
            };
            if value.get("type").is_none() {
                if let Some(name) = String::from_utf8_lossy(&raw)
                    .lines()
                    .find_map(|line| line.strip_prefix("event:").map(str::trim))
                    .filter(|s| matches!(*s, "error" | "response.failed"))
                {
                    value["type"] = json!(name);
                }
            }
            for value in events.process(value, &prepared, &state, &cancel).await? {
                if matches!(
                    value.get("type").and_then(Value::as_str),
                    Some("response.completed" | "response.incomplete")
                ) {
                    let incomplete =
                        value.get("type").and_then(Value::as_str) == Some("response.incomplete");
                    if let Some(observer) = prepared.observation.as_ref() {
                        observer.mark_terminal();
                    }
                    let body =
                        translate_whole(&prepared, &state, Bytes::from(value.to_string()), &cancel)
                            .await;
                    return Ok(ExecutionResponse {
                        status: response.status,
                        headers: response.headers,
                        body: Body::from(body),
                        incomplete,
                        metadata: BTreeMap::new(),
                    });
                }
            }
            continue;
        }
        if eof {
            events.finish()?;
            let mut err = error(
                StatusCode::BAD_GATEWAY,
                if events.saw_data {
                    "xai stream error: stream closed before response.completed or response.incomplete"
                } else {
                    "xai stream error: empty upstream stream"
                },
            );
            err.accepted = true;
            err.stream_truncated = true;
            return Err(err);
        }
        match tokio::select! {_=cancel.cancelled()=>return Err(cancelled()),next=input.next()=>next}
        {
            Some(Ok(bytes)) => {
                if !bytes.is_empty() {
                    if let Some(observer) = prepared.observation.as_ref() {
                        observer.observe_first_byte();
                    }
                }
                decoder.push(&bytes);
            }
            Some(Err(err)) => {
                let mut err = error(StatusCode::BAD_GATEWAY, err.to_string());
                err.accepted = true;
                err.stream_truncated = true;
                return Err(err);
            }
            None => {
                if let Some(tail) = decoder.finish() {
                    decoder.push(&tail);
                    decoder.push(b"\n\n");
                }
                eof = true;
            }
        }
    }
}
pub(super) fn cancel_body(body: Body, cancel: CancellationToken) -> Body {
    Body::from_stream(stream::unfold(
        (body.into_data_stream(), cancel),
        |(mut input, cancel)| async move {
            tokio::select! {_=cancel.cancelled()=>None,next=input.next()=>next.map(|bytes|(bytes,(input,cancel)))}
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bad_credentials_and_free_quota() {
        let err = status_error(
            StatusCode::FORBIDDEN,
            HeaderMap::new(),
            Bytes::from_static(b"{\"code\":\"bad-credentials\"}"),
            false,
        );
        assert_eq!(err.status, StatusCode::UNAUTHORIZED);
        let err = status_error(
            StatusCode::TOO_MANY_REQUESTS,
            HeaderMap::new(),
            Bytes::from_static(b"{\"code\":\"subscription:free-usage-exhausted\"}"),
            false,
        );
        assert_eq!(err.retry_after, Some(Duration::from_secs(86400)));
    }
    #[test]
    fn speech_voice_fault_not_model_fault() {
        assert!(
            status_error(
                StatusCode::NOT_FOUND,
                HeaderMap::new(),
                Bytes::from_static(b"unknown voice"),
                true
            )
            .request_scoped
        );
        assert!(
            !status_error(
                StatusCode::NOT_FOUND,
                HeaderMap::new(),
                Bytes::from_static(b"model_not_found"),
                true
            )
            .request_scoped
        );
    }
    #[test]
    fn reasoning_oracle() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/xai/oracle.json"
        ))
        .unwrap();
        for case in fixture["reasoning"].as_array().unwrap() {
            let mut value = case["input"].clone();
            normalize_reasoning(&mut value);
            assert_eq!(value, case["output"]);
        }
    }
}

#[cfg(test)]
mod source_error_fixtures {
    use super::*;
    #[test]
    fn terminal_status_body_and_retry_match_go() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/xai/errors.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let err = terminal_error(&case["input"]).unwrap();
            assert_eq!(
                err.status.as_u16() as u64,
                case["status"].as_u64().unwrap(),
                "{}",
                case["input"]
            );
            assert_eq!(
                serde_json::from_slice::<Value>(&err.body).unwrap(),
                case["body"]
            );
            assert_eq!(
                err.retry_after.map(|d| d.as_secs()),
                case["retry_after"].as_u64()
            );
        }
    }
}

fn websocket_error(value: &Value) -> Option<ExecutionError> {
    let integer = |value: &Value| {
        value
            .as_i64()
            .or_else(|| value.as_str().and_then(|s| s.trim().parse().ok()))
    };
    let mut headers = HeaderMap::new();
    let mut seen = HashSet::new();
    for path in [
        "/headers",
        "/body/headers",
        "/error/headers",
        "/body/error/headers",
        "/response/error/headers",
    ] {
        if let Some(values) = value.pointer(path).and_then(Value::as_object) {
            for (name, value) in values {
                let name = name.trim().to_ascii_lowercase();
                if name.is_empty() || !seen.insert(name.clone()) {
                    continue;
                }
                let text = value.as_str().map(str::to_owned).or_else(|| {
                    (value.is_number() || value.is_boolean()).then(|| value.to_string())
                });
                if let Some(text) = text.filter(|s| !s.trim().is_empty()) {
                    if let (Ok(name), Ok(value)) = (
                        http::header::HeaderName::from_bytes(name.as_bytes()),
                        HeaderValue::from_str(text.trim()),
                    ) {
                        headers.insert(name, value);
                    }
                }
            }
        }
    }
    let connection_limit = [
        "/error/code",
        "/error/type",
        "/body/error/code",
        "/body/error/type",
        "/code",
        "/error",
    ]
    .iter()
    .any(|path| {
        value
            .pointer(path)
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim() == "websocket_connection_limit_reached")
    });
    let explicit = [
        "/status",
        "/status_code",
        "/body/status",
        "/body/status_code",
        "/error/status",
        "/error/status_code",
        "/body/error/status",
        "/body/error/status_code",
        "/response/error/status",
        "/response/error/status_code",
    ]
    .iter()
    .find_map(|path| {
        value
            .pointer(path)
            .and_then(integer)
            .filter(|s| (400..=599).contains(s))
    });
    let selected = ["/body/error", "/error", "/response/error"]
        .iter()
        .find_map(|path| value.pointer(path).filter(|v| !v.is_null()))
        .cloned();
    let mut nested = selected.unwrap_or_else(|| {
        let mut error = json!({});
        for key in ["code", "message", "param"] {
            if let Some(field) = value.get(key) {
                error[key] = field.clone();
            }
        }
        if let Some(kind) = value.get("error_type") {
            error["type"] = kind.clone();
        }
        error
    });
    if !nested.is_object() {
        nested = json!({"message":nested.as_str().unwrap_or("")});
    }
    let code = nested["code"]
        .as_str()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let kind = nested["type"]
        .as_str()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    let message = nested["message"]
        .as_str()
        .unwrap_or("")
        .to_ascii_lowercase();
    let usage_limit = kind == "usage_limit_reached"
        || value
            .pointer("/body/error/type")
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("usage_limit_reached"));
    let billing = kind == "insufficient_quota"
        || matches!(
            code.as_str(),
            "insufficient_quota" | "credit_balance_exhausted"
        );
    let capacity = !usage_limit
        && !billing
        && matches!(
            code.as_str(),
            "" | "turn_rate_limit_exceeded" | "model_at_capacity" | "model_is_at_capacity"
        )
        && (code == "turn_rate_limit_exceeded"
            || code.contains("model_at_capacity")
            || code.contains("model_is_at_capacity")
            || message.contains("model") && message.contains("at capacity"));
    let inferred = if connection_limit || usage_limit || billing || capacity {
        429
    } else if code == "context_length_exceeded"
        || code == "context_too_large"
        || message.contains("context window")
        || message.contains("context length")
        || message.contains("too many tokens")
    {
        400
    } else {
        terminal_error(value)
            .map(|err| err.status.as_u16() as i64)
            .unwrap_or(502)
    };
    let codex_status = if value["type"] == "error" {
        explicit.or_else(|| (!headers.is_empty()).then_some(inferred))
    } else {
        None
    };
    let Some(status) = codex_status else {
        if value.get("error").is_none() {
            return None;
        }
        let status = [
            "/status",
            "/status_code",
            "/error/code",
            "/error/status",
            "/code",
        ]
        .iter()
        .find_map(|path| value.pointer(path).and_then(integer).filter(|s| *s > 0))
        .unwrap_or_else(|| {
            let message = value
                .pointer("/error/message")
                .and_then(Value::as_str)
                .unwrap_or("");
            if message.contains("\"code\":\"400\"") || message.contains("Request validation error")
            {
                400
            } else {
                500
            }
        });
        return Some(status_error(
            StatusCode::from_u16(status as u16).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            HeaderMap::new(),
            Bytes::from(json!({"type":"error","status":status,"error":value["error"]}).to_string()),
            false,
        ));
    };
    if nested["message"]
        .as_str()
        .is_none_or(|s| s.trim().is_empty())
    {
        nested["message"] = json!(match code.as_str() {
            "bio_policy" => "This content was flagged for possible biological risk.",
            "cyber_policy" | "cyber_policy_violation" =>
                "This request has been flagged for possible cybersecurity risk.",
            "misalignment_policy_violation" =>
                "This request was blocked due to a misalignment policy violation.",
            "invalid_prompt" => "Invalid request.",
            _ if !code.is_empty() => nested["code"].as_str().unwrap_or(""),
            _ if !kind.is_empty() => nested["type"].as_str().unwrap_or(""),
            _ => StatusCode::from_u16(status as u16)
                .ok()
                .and_then(|s| s.canonical_reason())
                .unwrap_or(""),
        });
    }
    let mut body = json!({"type":"error","status":status,"error":nested});
    if let Some(sequence) = value.get("sequence_number") {
        body["sequence_number"] = json!(integer(sequence).unwrap_or(0));
    }
    if let Some(raw) = value.get("body") {
        body["body"] = raw.clone();
    }
    let effective_status = if billing { 429 } else { status };
    let mut err = status_error(
        StatusCode::from_u16(effective_status as u16).unwrap_or(StatusCode::BAD_GATEWAY),
        headers,
        Bytes::from(body.to_string()),
        false,
    );
    err.credential_scoped = usage_limit || billing;
    err.transient_rate_limit = capacity && effective_status == 429;
    if err.retry_after.is_none() {
        err.retry_after = if effective_status == 429 {
            [&body["error"], &body, &body["body"]["error"]]
                .iter()
                .filter(|quota| {
                    quota["type"]
                        .as_str()
                        .is_some_and(|s| s.trim().eq_ignore_ascii_case("usage_limit_reached"))
                })
                .find_map(|quota| {
                    integer(&quota["resets_at"])
                        .filter(|at| *at > chrono::Utc::now().timestamp())
                        .map(|at| {
                            Duration::from_secs((at - chrono::Utc::now().timestamp()).max(0) as u64)
                        })
                        .or_else(|| {
                            integer(&quota["resets_in_seconds"])
                                .filter(|seconds| *seconds > 0)
                                .map(|seconds| Duration::from_secs(seconds as u64))
                        })
                })
        } else {
            None
        };
        if err.retry_after.is_none() && connection_limit {
            err.retry_after = Some(Duration::ZERO);
        }
        if err.retry_after.is_none()
            && matches!(
                effective_status,
                408 | 429 | 500 | 502 | 503 | 504 | 520..=526
            )
        {
            err.retry_after = err
                .headers
                .get(http::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|s| {
                    s.trim()
                        .parse::<u64>()
                        .ok()
                        .map(Duration::from_secs)
                        .or_else(|| {
                            chrono::DateTime::parse_from_rfc2822(s.trim())
                                .ok()
                                .map(|at| {
                                    Duration::from_secs(
                                        (at.timestamp() - chrono::Utc::now().timestamp()).max(0)
                                            as u64,
                                    )
                                })
                        })
                });
        }
    }
    Some(err)
}

#[cfg(test)]
mod websocket_error_fixtures {
    use super::*;
    #[test]
    fn source_quota_reset_connection_and_header_precedence() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/xai/websocket_errors.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let err = websocket_error(&case["input"]).unwrap();
            assert_eq!(
                err.status.as_u16() as u64,
                case["status"].as_u64().unwrap(),
                "{}",
                case["input"]
            );
            assert_eq!(
                serde_json::from_slice::<Value>(&err.body).unwrap(),
                case["body"]
            );
            assert_eq!(
                err.retry_after.map(|d| d.as_secs()),
                case["retry_after"].as_u64()
            );
            assert_eq!(
                err.credential_scoped,
                case["credential_scoped"].as_bool().unwrap()
            );
            assert_eq!(
                err.transient_rate_limit,
                case["transient"].as_bool().unwrap()
            );
            if let Some(headers) = case["headers"].as_object() {
                assert_eq!(err.headers.len(), headers.len());
                for (name, values) in headers {
                    assert_eq!(
                        err.headers[name.as_str()].to_str().unwrap(),
                        values[0].as_str().unwrap()
                    );
                }
            } else {
                assert!(err.headers.is_empty());
            }
        }
    }
}

#[cfg(test)]
mod sse_line_compatibility {
    use super::*;

    #[test]
    fn complete_data_is_ready_without_blank_line_or_upstream_eof() {
        let mut decoder = SseDecoder::default();
        decoder.push(b"event: response.created\r\ndata: {\"type\":\"response.created\"}\r\n");
        let frame = decoder.next_frame().unwrap();
        assert_eq!(codex::event_data(&frame), br#"{"type":"response.created"}"#);
        assert!(frame.starts_with(b"event: response.created"));
        assert!(decoder.next_frame().is_none());
        decoder.push(b"data: {\"type\":\"response.completed\"}\n");
        assert_eq!(
            codex::event_data(&decoder.next_frame().unwrap()),
            br#"{"type":"response.completed"}"#
        );
    }

    #[test]
    fn multiline_json_waits_for_its_remaining_data_lines() {
        let mut decoder = SseDecoder::default();
        decoder.push(b"data: {\"type\":\"response.completed\",\n");
        assert!(decoder.next_frame().is_none());
        decoder.push(b"data: \"response\":{\"id\":\"r\"}}\n");
        let payload = codex::event_data(&decoder.next_frame().unwrap());
        assert_eq!(
            serde_json::from_slice::<Value>(&payload).unwrap(),
            json!({"type":"response.completed","response":{"id":"r"}})
        );
    }
}
