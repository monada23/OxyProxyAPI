// Gemini-family semantic failures, ported from CPA's gemini_zero_output.go (MIT).
use bytes::Bytes;
use serde_json::{Value, json};

#[derive(Default)]
pub(crate) struct Inspection {
    pub finish_reason: String,
    pub candidate: bool,
    pub visible: bool,
    pub thought: bool,
    pub usage: bool,
    pub prompt_block: bool,
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap_or("")
}

pub(crate) fn inspect(value: &Value, allow_response_wrapper: bool) -> Inspection {
    let root = if allow_response_wrapper {
        value.get("response").unwrap_or(value)
    } else {
        value
    };
    let mut out = Inspection {
        usage: value
            .get("usageMetadata")
            .or_else(|| value.get("usage_metadata"))
            .or_else(|| root.get("usageMetadata"))
            .or_else(|| root.get("usage_metadata"))
            .is_some(),
        prompt_block: !text(&value["promptFeedback"]["blockReason"])
            .trim()
            .is_empty()
            || !text(&root["promptFeedback"]["blockReason"])
                .trim()
                .is_empty(),
        ..Default::default()
    };
    if let Some(candidates) = value
        .get("candidates")
        .or_else(|| root.get("candidates"))
        .and_then(Value::as_array)
    {
        out.candidate = !candidates.is_empty();
        for candidate in candidates {
            let reason = text(&candidate["finishReason"]).trim();
            if out.finish_reason.is_empty() && !reason.is_empty() {
                out.finish_reason = reason.to_owned();
            }
            out.visible |= candidate
                .pointer("/groundingMetadata/groundingChunks")
                .and_then(Value::as_array)
                .is_some_and(|v| !v.is_empty());
            if let Some(parts) = candidate
                .pointer("/content/parts")
                .and_then(Value::as_array)
            {
                for part in parts {
                    let mut media = false;
                    for key in ["functionCall", "function_call"] {
                        let call = &part[key];
                        media |= call.is_object()
                            && (!text(&call["name"]).trim().is_empty()
                                || !text(&call["id"]).trim().is_empty()
                                || call
                                    .get("partialArgs")
                                    .or_else(|| call.get("partial_args"))
                                    .and_then(Value::as_array)
                                    .is_some_and(|v| !v.is_empty())
                                || call["args"].as_object().is_some_and(|v| !v.is_empty()));
                    }
                    for (keys, fields) in [
                        (["inlineData", "inline_data"], &["data"][..]),
                        (["fileData", "file_data"], &["fileUri", "file_uri"][..]),
                        (["executableCode", "executable_code"], &["code"][..]),
                        (
                            ["codeExecutionResult", "code_execution_result"],
                            &["output", "outcome"][..],
                        ),
                        (["audioTranscription", "audio_transcription"], &["text"][..]),
                    ] {
                        media |= keys.iter().any(|key| {
                            part[*key].is_object()
                                && fields
                                    .iter()
                                    .any(|field| !text(&part[*key][*field]).trim().is_empty())
                        });
                    }
                    if part["thought"] == true {
                        out.thought |= !text(&part["text"]).is_empty() || media;
                    } else {
                        out.visible |= !text(&part["text"]).trim().is_empty() || media;
                    }
                }
            }
        }
    }
    out
}

pub(crate) fn abnormal(reason: &str) -> bool {
    matches!(
        reason.trim().to_ascii_uppercase().as_str(),
        "MALFORMED_FUNCTION_CALL" | "UNEXPECTED_TOOL_CALL" | "MALFORMED_RESPONSE"
    )
}

pub(crate) fn zero_output_message(format: &str, reason: &str) -> String {
    let reason = reason.trim().to_ascii_uppercase();
    if format == "claude" {
        let message = if reason.is_empty() {
            "Gemini stream closed with zero output".to_owned()
        } else {
            format!("Gemini response finished with {reason}")
        };
        json!({"type":"error","error":{"type":"api_error","message":message}}).to_string()
    } else if reason.is_empty() {
        "upstream stream closed with zero output".to_owned()
    } else {
        format!("upstream returned zero output with finishReason {reason}")
    }
}

pub(crate) fn check_nonstream(
    value: &Value,
    format: &str,
    allow_response_wrapper: bool,
) -> Option<String> {
    let inspection = inspect(value, allow_response_wrapper);
    (abnormal(&inspection.finish_reason) && !inspection.visible)
        .then(|| zero_output_message(format, &inspection.finish_reason))
}

pub(crate) fn prompt_block(value: &Value) -> Option<String> {
    if [
        value.get("candidates"),
        value.pointer("/response/candidates"),
    ]
    .into_iter()
    .flatten()
    .any(|v| v.as_array().is_some_and(|v| !v.is_empty()))
    {
        return None;
    }
    for root in [
        value.get("promptFeedback"),
        value.pointer("/response/promptFeedback"),
    ]
    .into_iter()
    .flatten()
    {
        let reason = text(&root["blockReason"]).trim();
        if !reason.is_empty() {
            let detail = text(&root["blockReasonMessage"]).trim();
            return Some(if detail.is_empty() {
                format!("upstream blocked the prompt: {reason}")
            } else {
                format!("upstream blocked the prompt: {reason} - {detail}")
            });
        }
    }
    None
}

pub(crate) fn error(message: String) -> crate::core::ExecutionError {
    let mut error = super::failure(http::StatusCode::BAD_GATEWAY, message);
    error.request_scoped = false;
    error
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    Continue,
    Emit,
    Fail,
    EmitErrorThenFail,
}

pub(crate) struct StreamGuard {
    format: String,
    allow_response_wrapper: bool,
    shells: Vec<Value>,
    candidate_shell: bool,
    visible: bool,
    emitted: bool,
    reason: String,
}
impl StreamGuard {
    pub(crate) fn new(format: &str, allow_response_wrapper: bool) -> Self {
        Self {
            format: format.to_owned(),
            allow_response_wrapper,
            shells: Vec::new(),
            candidate_shell: false,
            visible: false,
            emitted: false,
            reason: String::new(),
        }
    }
    pub(crate) fn mark_emitted(&mut self) {
        self.emitted = true;
    }
    pub(crate) fn failure(&self) -> crate::core::ExecutionError {
        error(zero_output_message(&self.format, &self.reason))
    }
    pub(crate) fn error_event(&self) -> Bytes {
        Bytes::from(format!(
            "event: error\ndata: {}\n\n",
            zero_output_message(&self.format, &self.reason)
        ))
    }
    fn failure_action(&self) -> Action {
        if self.emitted
            && self.format == "claude"
            && self.reason.eq_ignore_ascii_case("MALFORMED_FUNCTION_CALL")
        {
            Action::EmitErrorThenFail
        } else {
            Action::Fail
        }
    }
    pub(crate) fn observe(
        &mut self,
        value: &Value,
        allow_early_usage: bool,
    ) -> (Vec<Value>, Action) {
        let inspection = inspect(value, self.allow_response_wrapper);
        self.visible |= inspection.visible;
        if !self.reason.is_empty() {
            return (
                Vec::new(),
                if inspection.usage {
                    self.failure_action()
                } else {
                    Action::Continue
                },
            );
        }
        if abnormal(&inspection.finish_reason) && !self.visible {
            self.reason = inspection.finish_reason;
            self.shells.clear();
            return (
                Vec::new(),
                if inspection.usage {
                    self.failure_action()
                } else {
                    Action::Continue
                },
            );
        }
        if !(allow_early_usage && inspection.usage)
            && !self.emitted
            && inspection.finish_reason.is_empty()
            && !inspection.visible
            && !inspection.thought
            && !inspection.prompt_block
        {
            self.candidate_shell |= inspection.candidate || inspection.usage;
            self.shells.push(value.clone());
            return (Vec::new(), Action::Continue);
        }
        (std::mem::take(&mut self.shells), Action::Emit)
    }
    pub(crate) fn finalize(&mut self) -> (Vec<Value>, Action) {
        if !self.reason.is_empty() {
            return (Vec::new(), self.failure_action());
        }
        if !self.shells.is_empty() && !self.emitted && self.candidate_shell {
            self.shells.clear();
            return (Vec::new(), Action::Fail);
        }
        (std::mem::take(&mut self.shells), Action::Emit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidate_presence_exempts_prompt_block_but_not_empty_abnormal_output() {
        let mut value = json!({"response":{"promptFeedback":{"blockReason":"SAFETY","blockReasonMessage":"blocked"},"candidates":[{"content":{"parts":[{"functionCall":{}}]},"finishReason":"MALFORMED_RESPONSE"}]}});
        assert!(prompt_block(&value).is_none());
        assert!(check_nonstream(&value, "openai", true).is_some());
        value["response"]["candidates"][0]["content"]["parts"][0] =
            json!({"thought":true,"text":"private reasoning"});
        assert!(check_nonstream(&value, "openai", true).is_some());
        value["response"]["candidates"][0]["content"]["parts"][0] =
            json!({"functionCall":{"id":"call-1"}});
        assert!(check_nonstream(&value, "openai", true).is_none());
        value["response"]["candidates"] = json!([]);
        assert_eq!(
            prompt_block(&value).as_deref(),
            Some("upstream blocked the prompt: SAFETY - blocked")
        );
    }
}
