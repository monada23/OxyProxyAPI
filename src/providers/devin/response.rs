use super::{
    request::PreparedState,
    wire::{self, Delta, Usage},
};
use crate::core::{ExecutionError, ExecutionObservation};
use http::StatusCode;
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Default)]
pub(super) struct Accumulator {
    content: Vec<u8>,
    after_tool: Vec<u8>,
    thought: Vec<u8>,
    signature: Vec<u8>,
    signature_type: String,
    tools: Vec<wire::Tool>,
    pub usage: Option<Usage>,
    pub stop: u64,
    pub eos: bool,
}
impl Accumulator {
    pub fn generated(&self) -> bool {
        !self.content.is_empty()
            || !self.after_tool.is_empty()
            || !self.thought.is_empty()
            || !self.signature.is_empty()
            || !self.tools.is_empty()
    }
    pub fn push(&mut self, delta: &Delta, observation: Option<&ExecutionObservation>) {
        if delta.stop_reason != 0 {
            self.stop = delta.stop_reason;
        }
        if let Some(usage) = &delta.usage {
            self.usage = Some(merge_usage(self.usage.take(), usage.clone()));
        }
        if !delta.dimensions.is_empty()
            && self
                .usage
                .as_ref()
                .is_none_or(|u| u.prompt == 0 || u.completion == 0 || u.cached == 0)
        {
            if let Some((input, output, cached)) = wire::dimension_usage(&delta.dimensions) {
                let usage = self.usage.get_or_insert_with(Usage::default);
                if usage.prompt == 0 {
                    usage.prompt = input;
                }
                if usage.completion == 0 {
                    usage.completion = output;
                }
                if usage.cached == 0 {
                    usage.cached = cached;
                }
            }
        }
        if let Some(observation) = observation {
            if !delta.content_bytes.is_empty()
                || !delta.thinking_bytes.is_empty()
                || !delta.tools.is_empty()
            {
                observation.observe_token_event();
            }
            if let Some(usage) = &self.usage {
                if let Some(mut detail) =
                    crate::usage::parse_interactions(&json!({"usage":usage_value(usage)}))
                {
                    if !usage.model.is_empty() {
                        detail["response_model"] = json!(usage.model);
                    }
                    observation.replace_primary_detail(detail);
                }
            }
        }
        self.signature.extend_from_slice(&delta.signature);
        if !delta.signature_type.is_empty() {
            self.signature_type = delta.signature_type.clone();
        }
        self.thought.extend_from_slice(&delta.thinking_bytes);
        for call in &delta.tools {
            let index = self
                .tools
                .iter()
                .position(|t| !call.id.is_empty() && t.id == call.id)
                .or_else(|| {
                    (call.id.is_empty() && !self.tools.is_empty()).then(|| self.tools.len() - 1)
                });
            if let Some(i) = index {
                let tool = &mut self.tools[i];
                if tool.id.is_empty() {
                    tool.id = call.id.clone();
                }
                if !call.name.is_empty() {
                    tool.name = call.name.clone();
                }
                tool.custom |= call.custom;
                if !call.arguments.is_empty() {
                    tool.arguments.push_str(&call.arguments);
                }
                if !call.invalid_json.is_empty() {
                    tool.invalid_json.push_str(&call.invalid_json);
                }
                if !call.invalid_error.is_empty() {
                    tool.invalid_error = call.invalid_error.clone();
                }
            } else if self.tools.len() < 128 {
                self.tools.push(call.clone());
            }
        }
        if self.tools.is_empty() {
            self.content.extend_from_slice(&delta.content_bytes);
        } else {
            self.after_tool.extend_from_slice(&delta.content_bytes);
        }
        if let Some(observation) = observation
            && (self.generated() || self.usage.as_ref().is_some_and(|u| u.completion > 0))
        {
            observation.mark_accepted();
        }
    }
    pub fn patch_failure(
        &self,
        names: &[String],
        mut error: ExecutionError,
    ) -> (ExecutionError, Option<String>) {
        let calls = self
            .tools
            .iter()
            .filter(|tool| tool.name.is_empty() || names.contains(&tool.name))
            .collect::<Vec<_>>();
        if names.is_empty() || calls.is_empty() {
            return (error, None);
        }
        let index = calls
            .iter()
            .position(|tool| {
                !tool.invalid_json.is_empty() && recover_patch(&tool.invalid_json).is_none()
            })
            .unwrap_or(calls.len() - 1);
        let call = calls[index];
        let raw = if call.arguments.is_empty() {
            &call.invalid_json
        } else {
            &call.arguments
        };
        let shape = if raw.is_empty() {
            "empty"
        } else if raw.trim_start().starts_with("*** Begin Patch") {
            "raw_patch"
        } else if raw.trim_start().starts_with('{') {
            "json_object"
        } else {
            "other"
        };
        let reason = if !self.eos {
            "devin_stream_ended_before_eos"
        } else {
            "devin_response_failed"
        };
        let parse = if call.invalid_error.starts_with("invalid character") {
            "invalid_character"
        } else if call.invalid_error.starts_with("unexpected end")
            || call.invalid_error.starts_with("unexpected EOF")
        {
            "unexpected_end"
        } else {
            "other"
        };
        let message = "Invalid apply_patch tool arguments received from upstream.";
        let diagnostic = format!(
            "{message} reason={reason:?} apply_patch_calls={} call[{index}]={{invalid_json_str={} bytes={} shape={shape} devin_parse_error={parse:?}}}",
            calls.len(),
            !call.invalid_json.is_empty(),
            call.arguments.len() + call.invalid_json.len()
        );
        error.message = message.into();
        error.body = bytes::Bytes::from_static(
            b"Invalid apply_patch tool arguments received from upstream.",
        );
        error.status = StatusCode::BAD_GATEWAY;
        (error, Some(diagnostic))
    }
    pub fn read_failure(&self, message: impl Into<String>) -> ExecutionError {
        let mut error = super::failure(StatusCode::BAD_GATEWAY, message);
        error.request_scoped = false;
        error.accepted = self.generated() || self.usage.as_ref().is_some_and(|u| u.completion > 0);
        error.stream_truncated = error.accepted;
        if !error.accepted {
            error.body = bytes::Bytes::from(
                json!({"error":{"code":"transient_transport","message":error.message}}).to_string(),
            );
        }
        error
    }
    pub fn validate(&self) -> Result<(), ExecutionError> {
        if !self.eos {
            return Err(self
                .read_failure("devin upstream stream terminated prematurely before EOS trailer"));
        }
        if !self.generated()
            && self.stop != 11
            && self.usage.as_ref().is_none_or(|u| u.completion == 0)
        {
            return Err(
                self.read_failure("devin upstream returned an empty completion (0 output tokens)")
            );
        }
        Ok(())
    }
    pub fn interaction(&self, state: &PreparedState, id: &str) -> Result<Value, ExecutionError> {
        self.validate()?;
        let mut steps = Vec::new();
        if !self.thought.is_empty() || !self.signature.is_empty() {
            let mut step = json!({"type":"thought"});
            if !self.thought.is_empty() {
                step["content"] =
                    json!([{"type":"text","text":String::from_utf8_lossy(&self.thought)}]);
            }
            if !self.signature.is_empty() {
                step["signature"] = json!(String::from_utf8_lossy(&self.signature));
                step["thought_signature"] = step["signature"].clone();
                if !self.signature_type.is_empty() {
                    step["signature_type"] = json!(self.signature_type);
                }
            }
            steps.push(step);
        }
        if !self.content.is_empty() {
            steps.push(json!({"type":"model_output","content":[{"type":"text","text":String::from_utf8_lossy(&self.content)}]}));
        }
        for tool in &self.tools {
            let id = encode_tool_id(&tool.id);
            let raw = if tool.invalid_json.is_empty() {
                tool.arguments.clone()
            } else {
                let combined = format!("{}{}", tool.arguments, tool.invalid_json);
                if state.patch_names.iter().any(|name| name == &tool.name) {
                    if tool.arguments.is_empty() {
                        recover_patch(&combined).ok_or_else(patch_error)?
                    } else {
                        return Err(patch_error());
                    }
                } else {
                    combined
                }
            };
            let args = if raw.is_empty() {
                json!({})
            } else {
                serde_json::from_str(&raw).unwrap_or_else(|_| json!(raw))
            };
            steps.push(json!({"type":"function_call","name":tool.name,"id":id,"call_id":id,"arguments":args}));
        }
        if !self.after_tool.is_empty() {
            steps.push(json!({"type":"model_output","content":[{"type":"text","text":String::from_utf8_lossy(&self.after_tool)}]}));
        }
        let (status, finish) = completion(self.stop);
        let mut value = json!({"id":id,"model":state.requested_model,"status":status,"steps":steps,"usage":{"total_input_tokens":0,"total_output_tokens":0,"total_cached_tokens":0}});
        if let Some(finish) = finish {
            value["finish_reason"] = json!(finish);
        }
        if let Some(usage) = &self.usage {
            value["usage"] = usage_value(usage);
        }
        Ok(value)
    }
}
pub(super) fn completion(stop: u64) -> (&'static str, Option<&'static str>) {
    match stop {
        1 | 3 => ("incomplete", Some("length")),
        11 => ("incomplete", Some("content_filter")),
        _ => ("completed", None),
    }
}
pub(super) fn interaction_id() -> String {
    format!("interaction_{}", &Uuid::new_v4().to_string()[..12])
}
pub(super) fn merge_usage(old: Option<Usage>, new: Usage) -> Usage {
    let Some(mut out) = old else { return new };
    if new.prompt > 0 {
        out.prompt = new.prompt;
    }
    if new.completion > 0 {
        out.completion = new.completion;
    }
    if new.cached > 0 {
        out.cached = new.cached;
    }
    if new.cache_write > 0 {
        out.cache_write = new.cache_write;
    }
    if !new.model.is_empty() {
        out.model = new.model;
    }
    if !new.request_id.is_empty() {
        out.request_id = new.request_id;
    }
    out.headers.extend(new.headers);
    out
}
pub(super) fn usage_value(usage: &Usage) -> Value {
    let input = usage.prompt + usage.cached + usage.cache_write;
    let mut value = json!({"total_input_tokens":input,"total_output_tokens":usage.completion,"total_cached_tokens":usage.cached,"total_tokens":input+usage.completion});
    if usage.cache_write > 0 {
        value["cache_write_tokens"] = json!(usage.cache_write);
    }
    value
}
pub(super) fn encode_tool_id(id: &str) -> String {
    if id.is_empty()
        || (id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            && !id.starts_with("cpa_tid_v1_"))
    {
        return id.into();
    }
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    format!("cpa_tid_v1_{}", URL_SAFE_NO_PAD.encode(id))
}
pub(super) fn recover_patch(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let lines = raw
        .split('\n')
        .map(|line| line.strip_suffix('\r').unwrap_or(line))
        .collect::<Vec<_>>();
    if lines.len() < 3 || lines[0] != "*** Begin Patch" || *lines.last()? != "*** End Patch" {
        return None;
    }
    let (
        mut environment,
        mut mode,
        mut operations,
        mut body,
        mut moved,
        mut hunk,
        mut hunk_lines,
        mut eof,
    ) = (false, "", 0, false, false, false, false, false);
    for line in &lines[1..lines.len() - 1] {
        let can_close =
            !(matches!(mode, "add" | "update") && !body || mode == "update" && hunk && !hunk_lines);
        if line.starts_with("***") {
            if let Some(id) = line.strip_prefix("*** Environment ID: ") {
                if mode != "" || environment || id.trim().is_empty() {
                    return None;
                }
                environment = true;
            } else if let Some((kind, path)) = [
                ("*** Add File: ", "add"),
                ("*** Delete File: ", "delete"),
                ("*** Update File: ", "update"),
            ]
            .iter()
            .find_map(|(prefix, kind)| line.strip_prefix(prefix).map(|path| (*kind, path)))
            {
                if !can_close || path.trim().is_empty() {
                    return None;
                }
                mode = kind;
                body = mode == "delete";
                moved = false;
                hunk = false;
                hunk_lines = false;
                eof = false;
                operations += 1;
            } else if let Some(path) = line.strip_prefix("*** Move to: ") {
                if mode != "update" || moved || body || hunk || eof || path.trim().is_empty() {
                    return None;
                }
                moved = true;
            } else if *line == "*** End of File" {
                if mode != "update" || !hunk || !hunk_lines || eof {
                    return None;
                }
                eof = true;
            } else {
                return None;
            }
            continue;
        }
        match mode {
            "add" => {
                if !line.starts_with('+') {
                    return None;
                }
                body = true;
            }
            "update" => {
                if eof {
                    return None;
                }
                if *line == "@@" || line.starts_with("@@ ") {
                    if hunk && !hunk_lines {
                        return None;
                    }
                    hunk = true;
                    hunk_lines = false;
                } else if line.starts_with(['+', '-', ' ']) {
                    hunk = true;
                    hunk_lines = true;
                    body = true;
                } else {
                    return None;
                }
            }
            _ => return None,
        }
    }
    if operations == 0
        || matches!(mode, "add" | "update") && !body
        || mode == "update" && hunk && !hunk_lines
    {
        return None;
    }
    Some(json!({"input":raw}).to_string())
}
pub(super) fn patch_error() -> ExecutionError {
    let mut error = super::failure(
        StatusCode::BAD_GATEWAY,
        "Invalid apply_patch tool arguments received from upstream.",
    );
    error.accepted = true;
    error
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cache_aware_snapshots_replace_usage_and_keep_partial_text() {
        let mut accumulator = Accumulator::default();
        let observation = ExecutionObservation::default();
        for output in [2, 5] {
            let mut usage = Vec::new();
            wire::put_varint(2, 100, &mut usage);
            wire::put_varint(3, output, &mut usage);
            wire::put_varint(4, 5, &mut usage);
            wire::put_varint(5, 10, &mut usage);
            let mut frame = Vec::new();
            wire::put_string(3, "hi", &mut frame);
            wire::put_bytes(7, &usage, &mut frame);
            accumulator.push(&wire::parse_delta(&frame).unwrap(), Some(&observation));
        }
        let value = usage_value(accumulator.usage.as_ref().unwrap());
        assert_eq!(value["total_input_tokens"], 115);
        assert_eq!(value["total_tokens"], 120);
        assert!(accumulator.read_failure("disconnect").stream_truncated);
        assert!(observation.take().primary_detail.is_some());
    }
}
