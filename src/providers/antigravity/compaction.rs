//! Public Responses compaction for the pinned Antigravity executor.
use super::*;
use crate::providers::openai::compaction as capsule;
use serde::de::{MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;
use std::{borrow::Cow, fmt};

#[derive(Clone, Debug)]
pub(super) struct State {
    pub stream: bool,
    pub model: Arc<str>,
}

pub(super) fn prepare(request: &mut ExecutionRequest) -> Result<Option<State>, ExecutionError> {
    if request.operation.as_ref() == "count_tokens" {
        return Ok(None);
    }
    let endpoint = request.metadata.get("alt").and_then(Value::as_str) == Some("responses/compact");
    if endpoint && request.stream {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "streaming not supported for /responses/compact",
        ));
    }
    let same_original = request.payload == request.original_payload;
    request.payload = capsule::expand(&request.payload, false)?;
    request.original_payload = if same_original {
        request.payload.clone()
    } else {
        capsule::expand(&request.original_payload, false)?
    };
    let original_trigger = capsule::triggered(&request.original_payload);
    let payload_trigger = capsule::triggered(&request.payload);
    if !endpoint && !payload_trigger && !original_trigger {
        return Ok(None);
    }
    let source = if (!payload_trigger && original_trigger) || request.payload.is_empty() {
        &request.original_payload
    } else {
        &request.payload
    };
    let state = State {
        stream: request.stream,
        model: thinking::parse_suffix(&request.model).model.into(),
    };
    request.payload = summary(source)?;
    request.original_payload = request.payload.clone();
    request.source_format = "openai-response".into();
    request.response_format = "openai-response".into();
    request.stream = false;
    request.metadata.remove("alt");
    Ok(Some(state))
}

fn summary(payload: &Bytes) -> Result<Bytes, ExecutionError> {
    let mut value: Value = serde_json::from_slice(payload)
        .map_err(|error| failure(StatusCode::BAD_REQUEST, error.to_string()))?;
    let Some(body) = value.as_object_mut() else {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "request must be a JSON object",
        ));
    };
    let mut input = match body.remove("input") {
        Some(Value::Array(mut input)) => {
            input.retain(|item| {
                !matches!(
                    item["type"].as_str().map(str::trim),
                    Some(
                        "reasoning" | "compaction" | "compaction_trigger" | "configuration_update"
                    )
                )
            });
            input
        }
        Some(Value::String(text)) if !text.is_empty() => vec![
            json!({"type":"message","role":"user","content":[{"type":"input_text","text":text}]}),
        ],
        _ => Vec::new(),
    };
    let mut allowed = body
        .get("tool_choice")
        .filter(|choice| {
            choice["type"]
                .as_str()
                .is_some_and(|kind| kind.trim().eq_ignore_ascii_case("allowed_tools"))
        })
        .cloned();
    if let Some(tools) = allowed
        .as_mut()
        .and_then(|choice| choice["tools"].as_array_mut())
    {
        tools.retain(|tool| {
            !matches!(
                tool["type"]
                    .as_str()
                    .unwrap_or("")
                    .trim()
                    .to_ascii_lowercase()
                    .as_str(),
                "web_search"
                    | "web_search_2025_08_26"
                    | "web_search_preview"
                    | "web_search_preview_2025_03_11"
            )
        });
    }
    if let Some(extra) = body
        .remove("additional_tools")
        .filter(|extra| extra.as_array().is_some_and(|tools| !tools.is_empty()))
    {
        input.push(json!({"type":"additional_tools","role":"developer","tools":extra}));
    }
    input.push(json!({"type":"message","role":"user","content":[{"type":"input_text","text":"Please provide a concise and comprehensive summary of the preceding conversation and task progress so far, including user goals, key findings, actions taken, and current status, so that work can continue smoothly."}]}));
    for field in [
        "type",
        "event_id",
        "stream",
        "tool_choice",
        "previous_response_id",
        "parallel_tool_calls",
        "truncation",
        "metadata",
        "text",
    ] {
        body.remove(field);
    }
    body.insert("input".into(), json!(input));
    body.insert(
        "tool_choice".into(),
        allowed.unwrap_or_else(|| json!({"type":"none"})),
    );
    body.insert("stream".into(), json!(false));
    Ok(Bytes::from(value.to_string()))
}

pub(super) fn disable_tools(body: &mut Value) {
    let has_tools = body
        .pointer("/request/tools")
        .and_then(Value::as_array)
        .is_some_and(|tools| !tools.is_empty());
    if has_tools || body.pointer("/request/toolConfig").is_some() {
        body["request"]["toolConfig"] = json!({"functionCallingConfig":{"mode":"NONE"}});
    }
}

pub(super) fn validate_initial_continuation(body: &Value) -> Result<(), ExecutionError> {
    if [
        "/continuationToken",
        "/continuation_token",
        "/request/continuationToken",
        "/request/continuation_token",
    ]
    .iter()
    .any(|path| {
        body.pointer(path)
            .and_then(Value::as_str)
            .is_some_and(|token| !token.trim().is_empty())
    }) {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "antigravity compaction cannot start from an upstream continuation token",
        ));
    }
    Ok(())
}

pub(super) fn response(state: &State, summary: &Bytes) -> Result<Bytes, ExecutionError> {
    let value: Value = serde_json::from_slice(summary)
        .map_err(|error| failure(StatusCode::BAD_GATEWAY, error.to_string()))?;
    for output in [value.get("output"), value.pointer("/response/output")]
        .into_iter()
        .flatten()
    {
        if output.as_array().is_some_and(|items| {
            items
                .iter()
                .any(|item| !matches!(item["type"].as_str(), Some("message" | "reasoning")))
        }) {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "antigravity compaction returned a non-summary output item",
            ));
        }
    }
    capsule::response(&state.model, summary, state.stream)
}

// Inspect raw members: a JSON Value would erase duplicate keys before validation.
struct Inspect<F>(F);
impl<'de, F> Visitor<'de> for Inspect<F>
where
    F: FnMut(Option<Cow<'de, str>>, &'de RawValue) -> bool,
{
    type Value = bool;
    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a tool control object or declaration array")
    }
    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<bool, A::Error> {
        let mut safe = true;
        while let Some(key) = map.next_key::<Key<'de>>()? {
            let value = map.next_value::<&'de RawValue>()?;
            safe &= (self.0)(Some(key.0), value);
        }
        Ok(safe)
    }
    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<bool, A::Error> {
        let mut safe = true;
        while let Some(value) = seq.next_element::<&'de RawValue>()? {
            safe &= (self.0)(None, value);
        }
        Ok(safe)
    }
}
struct Key<'a>(Cow<'a, str>);
impl<'de> serde::Deserialize<'de> for Key<'de> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = Key<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object key")
            }
            fn visit_borrowed_str<E: serde::de::Error>(
                self,
                value: &'de str,
            ) -> Result<Self::Value, E> {
                Ok(Key(Cow::Borrowed(value)))
            }
            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(Key(Cow::Owned(value.to_owned())))
            }
        }
        deserializer.deserialize_str(KeyVisitor)
    }
}
fn inspect<'a>(
    raw: &'a RawValue,
    object: bool,
    visit: impl FnMut(Option<Cow<'a, str>>, &'a RawValue) -> bool,
) -> bool {
    let mut deserializer = serde_json::Deserializer::from_str(raw.get());
    let visitor = Inspect(visit);
    if object {
        serde::Deserializer::deserialize_map(&mut deserializer, visitor)
    } else {
        serde::Deserializer::deserialize_seq(&mut deserializer, visitor)
    }
    .unwrap_or(false)
}

pub(super) fn validate_tools(payload: &[u8]) -> Result<(), ExecutionError> {
    let safe = serde_json::from_slice::<&RawValue>(payload)
        .is_ok_and(|raw| container_safe(raw, &mut 0, true));
    if !safe {
        return Err(failure(
            StatusCode::BAD_REQUEST,
            "antigravity compaction requires unambiguous, disabled tool controls",
        ));
    }
    Ok(())
}
fn container_safe(raw: &RawValue, seen: &mut u8, allow_request: bool) -> bool {
    let mut declarations = false;
    let mut disabled = false;
    let safe = inspect(raw, true, |name, value| {
        let bit = match name.as_deref().unwrap_or("") {
            "request" => 1,
            "tools" => 2,
            "additionalTools" | "additional_tools" => 4,
            "toolChoice" | "tool_choice" => 8,
            "toolConfig" | "tool_config" => 16,
            _ => return true,
        };
        if *seen & bit != 0 {
            return false;
        }
        *seen |= bit;
        match bit {
            1 => allow_request && container_safe(value, seen, false),
            4 | 8 => value.get() == "null",
            2 if value.get() != "null" => {
                let mut count = 0;
                let safe = inspect(value, false, |_, tool| {
                    count += 1;
                    let mut fields = 0;
                    inspect(tool, true, |name, value| {
                        fields += 1;
                        fields == 1
                            && matches!(
                                name.as_deref(),
                                Some("functionDeclarations" | "function_declarations")
                            )
                            && value.get().starts_with('[')
                    }) && fields == 1
                });
                declarations = safe && count != 0;
                safe
            }
            16 if value.get() != "null" => {
                let mut invocation = false;
                inspect(value, true, |name, value| match name.as_deref() {
                    Some(
                        "includeServerSideToolInvocations" | "include_server_side_tool_invocations",
                    ) => {
                        let safe = !invocation && matches!(value.get(), "false" | "null");
                        invocation = true;
                        safe
                    }
                    Some("functionCallingConfig" | "function_calling_config") => {
                        let safe = !disabled && calling_disabled(value);
                        disabled = safe;
                        safe
                    }
                    _ => false,
                })
            }
            _ => true,
        }
    });
    safe && (!declarations || disabled)
}
fn calling_disabled(raw: &RawValue) -> bool {
    let mut seen = std::collections::HashSet::new();
    let mut mode = false;
    inspect(raw, true, |name, value| {
        let name = match name {
            Some(name) if name == "allowed_function_names" => Cow::Borrowed("allowedFunctionNames"),
            Some(name) => name,
            None => return false,
        };
        let is_mode = name == "mode";
        if !seen.insert(name) {
            return false;
        }
        if is_mode {
            mode = true;
            if value.get().starts_with('"') {
                serde_json::from_str::<Key<'_>>(value.get()).is_ok_and(|mode| mode.0 == "NONE")
            } else {
                exact_three(value.get())
            }
        } else {
            true
        }
    }) && mode
}

fn exact_three(raw: &str) -> bool {
    let (mantissa, exponent) = match raw.find(['e', 'E']) {
        Some(index) => {
            let Ok(exponent) = raw[index + 1..].parse::<i64>() else {
                return false;
            };
            (&raw[..index], exponent)
        }
        None => (raw, 0),
    };
    let fraction = mantissa
        .find('.')
        .map_or(0, |index| mantissa.len() - index - 1) as i64;
    let mut found = false;
    let mut trailing = 0i64;
    for byte in mantissa.bytes().filter(|byte| *byte != b'.') {
        if !found {
            match byte {
                b'0' => {}
                b'3' => found = true,
                _ => return false,
            }
        } else if byte == b'0' {
            trailing += 1;
        } else {
            return false;
        }
    }
    found && exponent.checked_add(trailing) == Some(fraction)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn final_tool_controls_match_pinned_validation_without_erasing_duplicates() {
        for (payload, allowed) in [
            (
                r#"{"request":{"tools":[{"functionDeclarations":[{"name":"lookup"}]}],"toolConfig":{"functionCallingConfig":{"mode":"NONE"}}}}"#,
                true,
            ),
            (r#"{"request":{"contents":[]}}"#, true),
            (
                r#"{"tools":[{"function_declarations":[{"name":"lookup","parameters":{"properties":{"tools":{"type":"string"},"tools":{"type":"integer"},"toolConfig":{},"tool_config":{}}}}]}],"tool_config":{"function_calling_config":{"mode":3},"include_server_side_tool_invocations":false}}"#,
                true,
            ),
            (
                r#"{"request":{"tools":[{"functionDeclarations":[{"name":"lookup"}]}]}}"#,
                false,
            ),
            (
                r#"{"request":{"tools":[{"functionDeclarations":[]}],"toolConfig":{"functionCallingConfig":{"mode":"ANY"}}}}"#,
                false,
            ),
            (
                r#"{"tools":[{"googleSearch":{}}],"toolConfig":{"functionCallingConfig":{"mode":"NONE"}}}"#,
                false,
            ),
            (
                r#"{"tools":[{"functionDeclarations":[]}],"toolConfig":{"functionCallingConfig":{"mode":"NONE"}},"tool_config":{"function_calling_config":{"mode":"AUTO"}}}"#,
                false,
            ),
            (
                r#"{"request":{},"\u0072equest":{"tools":[{"googleSearch":{}}]}}"#,
                false,
            ),
            (
                r#"{"request":{"tools":[],"tools":[{"googleSearch":{}}]}}"#,
                false,
            ),
            (r#"{"tools":[],"request":{"tools":[]}}"#, false),
            (
                r#"{"request":{"toolConfig":null,"toolConfig":null}}"#,
                false,
            ),
            (r#"{"toolConfig":{},"tool_config":{}}"#, false),
            (
                r#"{"request":{"toolChoice":null,"tool_choice":null}}"#,
                false,
            ),
            (
                r#"{"additionalTools":null,"request":{"additional_tools":null}}"#,
                false,
            ),
            (
                r#"{"tools":[{"functionDeclarations":[],"function_declarations":[]}],"toolConfig":{"functionCallingConfig":{"mode":"NONE"}}}"#,
                false,
            ),
            (
                r#"{"toolConfig":{"functionCallingConfig":{"mode":"NONE"},"function_calling_config":{"mode":"NONE"}}}"#,
                false,
            ),
            (
                r#"{"toolConfig":{"functionCallingConfig":{"mode":"NONE","mode":"ANY"}}}"#,
                false,
            ),
            (
                r#"{"toolConfig":{"includeServerSideToolInvocations":false,"include_server_side_tool_invocations":false}}"#,
                false,
            ),
            (
                r#"{"toolConfig":{"functionCallingConfig":{"mode":"NONE","allowedFunctionNames":[],"allowed_function_names":[]}}}"#,
                false,
            ),
            (
                r#"{"toolConfig":{"functionCallingConfig":{"mode":3.00000000000000000000001}}}"#,
                false,
            ),
            (
                r#"{"toolConfig":{"functionCallingConfig":{"mode":30e-1}}}"#,
                true,
            ),
            (
                r#"{"toolConfig":{"functionCallingConfig":{"mode":"N\u004fNE"}}}"#,
                true,
            ),
        ] {
            assert_eq!(
                validate_tools(payload.as_bytes()).is_ok(),
                allowed,
                "{payload}"
            );
        }
    }

    #[test]
    fn public_summary_keeps_only_safe_declarations_and_visible_history() {
        let raw = Bytes::from(json!({
            "tools":[{"type":"function","name":"top"}],
            "additional_tools":[{"type":"function","name":"extra"}],
            "tool_choice":{"type":"allowed_tools","mode":"required","tools":[{"type":"function","name":"top"},{"type":"web_search_preview"}]},
            "metadata":{"private":"value"},"previous_response_id":"previous","parallel_tool_calls":true,
            "input":[{"type":"reasoning","encrypted_content":"secret"},{"type":"additional_tools","tools":[{"type":"function","name":"inline"}]},{"role":"user","content":"visible"},{"type":"compaction_trigger"},{"type":"configuration_update"}]
        }).to_string());
        let summary: Value = serde_json::from_slice(&summary(&raw).unwrap()).unwrap();
        assert_eq!(summary["tools"][0]["name"], "top");
        assert_eq!(
            summary["tool_choice"]["tools"],
            json!([{"type":"function","name":"top"}])
        );
        assert_eq!(summary["tool_choice"]["mode"], "required");
        assert_eq!(summary["input"][0]["type"], "additional_tools");
        assert_eq!(summary["input"][2]["tools"][0]["name"], "extra");
        assert!(summary.get("additional_tools").is_none());
        assert!(!summary.to_string().contains("secret"));
        assert!(summary.get("metadata").is_none());
        assert!(summary.get("previous_response_id").is_none());
        assert_eq!(summary["stream"], false);
    }

    #[test]
    fn compaction_validates_both_output_arrays_and_initial_continuation_aliases() {
        let state = State {
            stream: false,
            model: "gemini-2.5-flash".into(),
        };
        for path in ["/output", "/response/output"] {
            let mut value = json!({"status":"completed","output":[],"response":{}});
            let (parent, key) = path.rsplit_once('/').unwrap();
            value
                .pointer_mut(parent)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert(key.into(), json!([{"type":"function_call"}]));
            let error = response(&state, &Bytes::from(value.to_string())).unwrap_err();
            assert_eq!(error.status, StatusCode::BAD_GATEWAY);
            assert_eq!(
                &*error.message,
                "antigravity compaction returned a non-summary output item"
            );
        }
        for path in [
            "/continuationToken",
            "/continuation_token",
            "/request/continuationToken",
            "/request/continuation_token",
        ] {
            let mut value = json!({"request":{}});
            let (parent, key) = path.rsplit_once('/').unwrap();
            value
                .pointer_mut(parent)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert(key.into(), json!("unrelated-token"));
            assert!(validate_initial_continuation(&value).is_err());
        }
    }

    #[test]
    fn trigger_in_original_payload_selects_that_history_and_clears_summary_dispatch() {
        let payload = Bytes::from_static(br#"{"input":"normalized history"}"#);
        let mut request = ExecutionRequest {
            model: "gemini-2.5-flash(8192)".into(), payload,
            original_payload: Bytes::from_static(br#"{"input":[{"type":"message","role":"user","content":"original history"},{"type":"compaction_trigger"}]}"#),
            source_format: "openai-response".into(), response_format: "openai-response".into(), stream: true,
            operation: "generate".into(), method: Method::POST, path: "/v1/responses".into(),
            headers: HeaderMap::new(), query: Vec::new(), metadata: BTreeMap::new(), proxy_override: None,
        };
        let state = prepare(&mut request).unwrap().unwrap();
        assert!(state.stream);
        assert_eq!(&*state.model, "gemini-2.5-flash");
        assert!(!request.stream);
        assert_eq!(request.payload, request.original_payload);
        let raw = std::str::from_utf8(&request.payload).unwrap();
        assert!(raw.contains("original history"));
        assert!(!raw.contains("normalized history"));
        assert!(!raw.contains("compaction_trigger"));
        assert!(prepare(&mut request).unwrap().is_none());
    }
}
