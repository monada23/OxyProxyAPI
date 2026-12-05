use crate::{
    core::CredentialSnapshot,
    registry::ModelInfo,
    translate::common::signature::{self, BlockKind},
};
use serde_json::{Value, json};

pub(super) fn request(
    body: &mut Value,
    credential: &CredentialSnapshot,
    info: Option<&ModelInfo>,
    count: bool,
) {
    let vertex = credential.provider.as_ref() == "vertex"
        || credential
            .attributes
            .get("allow_vertex_signatures")
            .is_some_and(|s| s == "1" || s.eq_ignore_ascii_case("true"))
        || credential.metadata.get("allow_vertex_signatures") == Some(&Value::Bool(true));
    if let Some(contents) = body.get_mut("contents").and_then(Value::as_array_mut) {
        for content in contents.iter_mut() {
            let model_turn = content["role"] == "model";
            if let Some(parts) = content.get_mut("parts").and_then(Value::as_array_mut) {
                let mut previous_call = false;
                for part in parts {
                    let response = part.get("functionResponse").is_some()
                        || part.get("function_response").is_some();
                    if !response
                        && (!model_turn
                            || ["toolCall", "tool_call", "toolResponse", "tool_response"]
                                .iter()
                                .any(|key| part.get(*key).is_some()))
                    {
                        continue;
                    }
                    let call =
                        part.get("functionCall").is_some() || part.get("function_call").is_some();
                    let first_call = call && !previous_call;
                    if !response && (call || part["thought"] != true) {
                        previous_call = call;
                    }
                    let raw = [
                        "/thoughtSignature",
                        "/thought_signature",
                        "/functionCall/thoughtSignature",
                        "/functionCall/thought_signature",
                        "/function_call/thoughtSignature",
                        "/function_call/thought_signature",
                        "/functionResponse/thoughtSignature",
                        "/functionResponse/thought_signature",
                        "/function_response/thoughtSignature",
                        "/function_response/thought_signature",
                        "/extra_content/google/thought_signature",
                    ]
                    .iter()
                    .filter_map(|path| part.pointer(path).and_then(Value::as_str))
                    .find(|raw| !raw.trim().is_empty())
                    .unwrap_or("");
                    let kind = if call {
                        BlockKind::FunctionCall
                    } else {
                        BlockKind::ModelPart
                    };
                    let normalized = if response {
                        None
                    } else {
                        signature::normalize_gemini(raw, vertex, kind).filter(|value| {
                            first_call
                                || !matches!(
                                    value.as_str(),
                                    signature::GEMINI_BYPASS
                                        | "context_engineering_is_the_way_to_go"
                                )
                        })
                    };
                    if let Some(map) = part.as_object_mut() {
                        map.remove("thoughtSignature");
                        map.remove("thought_signature");
                        for key in [
                            "functionCall",
                            "function_call",
                            "functionResponse",
                            "function_response",
                        ] {
                            if let Some(nested) = map.get_mut(key).and_then(Value::as_object_mut) {
                                nested.remove("thoughtSignature");
                                nested.remove("thought_signature");
                            }
                        }
                        if let Some(extra) =
                            map.get_mut("extra_content").and_then(Value::as_object_mut)
                        {
                            if let Some(google) =
                                extra.get_mut("google").and_then(Value::as_object_mut)
                            {
                                google.remove("thought_signature");
                                if google.is_empty() {
                                    extra.remove("google");
                                }
                            }
                            if extra.is_empty() {
                                map.remove("extra_content");
                            }
                        }
                        if let Some(valid) = normalized {
                            map.insert("thoughtSignature".into(), json!(valid));
                        }
                    }
                }
            }
        }
        if contents
            .first()
            .is_some_and(|content| matches!(content["role"].as_str(), Some("model" | "assistant")))
        {
            contents.insert(0, json!({"role":"user","parts":[{"text":""}]}));
        }
        if credential.provider.as_ref() == "vertex" && !count {
            while contents.len() > 1
                && contents.last().is_some_and(|turn| {
                    turn["role"] == "model"
                        && turn
                            .get("parts")
                            .and_then(Value::as_array)
                            .is_some_and(|parts| {
                                !parts.is_empty()
                                    && parts.iter().all(|part| part["thought"] == true)
                            })
                })
            {
                contents.pop();
            }
        }
        if !count {
            if let Some(last) = contents
                .last()
                .filter(|turn| matches!(turn["role"].as_str(), Some("model" | "assistant")))
            {
                let responses = last
                    .get("parts")
                    .and_then(Value::as_array)
                    .is_some_and(|parts| {
                        parts.iter().any(|part| {
                            part.get("functionResponse").is_some()
                                || part.get("function_response").is_some()
                        })
                    });
                let media = last
                    .get("parts")
                    .and_then(Value::as_array)
                    .is_some_and(|parts| {
                        parts.iter().any(|part| {
                            part.get("functionResponse")
                                .or_else(|| part.get("function_response"))
                                .and_then(|r| r.get("parts"))
                                .and_then(Value::as_array)
                                .is_some_and(|nested| {
                                    nested.iter().any(|part| {
                                        ["inlineData", "inline_data", "fileData", "file_data"]
                                            .iter()
                                            .any(|field| part.get(*field).is_some())
                                    })
                                })
                        })
                    });
                if !responses || media {
                    contents.push(json!({"role":"user","parts":[{"text":""}]}));
                }
            }
        }
    }
    if let Some(info) = info {
        let limit = info
            .metadata
            .get("output_token_limit")
            .or_else(|| info.metadata.get("max_completion_tokens"))
            .and_then(Value::as_i64)
            .unwrap_or_default();
        if limit > 0 {
            if let Some(max) = body.pointer_mut("/generationConfig/maxOutputTokens") {
                if max.as_i64().is_some_and(|max| max > limit) {
                    *max = json!(limit);
                }
            }
        }
    }
    if credential.provider.as_ref() == "aistudio" {
        if let Some(level) = body.pointer_mut("/generationConfig/thinkingConfig/thinkingLevel") {
            if let Some(raw) = level.as_str() {
                let normalized = raw.to_ascii_uppercase();
                if matches!(normalized.as_str(), "MINIMAL" | "LOW" | "MEDIUM" | "HIGH") {
                    *level = json!(normalized);
                }
            }
        }
    }
    if let Some(map) = body.as_object_mut() {
        map.remove("session_id");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn user_boundaries_and_vertex_thought_tail_are_source_specific() {
        let mut credential = CredentialSnapshot::default();
        credential.provider = "gemini".into();
        let mut body = json!({"contents":[{"role":"model","parts":[{"text":"answer"}]}],"session_id":"private"});
        request(&mut body, &credential, None, false);
        assert_eq!(body["contents"].as_array().unwrap().len(), 3);
        assert!(body.get("session_id").is_none());
        let mut body = json!({"contents":[{"role":"user","parts":[{"text":"question"}]},{"role":"model","parts":[{"thought":true,"text":"hidden"}]}]});
        credential.provider = "vertex".into();
        request(&mut body, &credential, None, false);
        assert_eq!(body["contents"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn replay_signs_first_call_only_and_preserves_opaque_signatures() {
        let signature = "EhgKFgEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=";
        for provider in ["gemini", "aistudio", "vertex"] {
            let credential = CredentialSnapshot {
                provider: provider.into(),
                ..Default::default()
            };
            let mut body = json!({"contents":[{"role":"model","parts":[
                {"functionCall":{"name":"first","args":{}}},
                {"thought":true,"text":"interleaved"},
                {"functionCall":{"name":"sibling","args":{}},"thoughtSignature":signature::GEMINI_BYPASS},
                {"function_call":{"name":"signed","args":{},"thought_signature":signature},"extra_content":{"google":{"thought_signature":signature,"keep":true}}},
                {"text":"boundary"},
                {"functionCall":{"name":"new_group","args":{}}},
                {"functionResponse":{"name":"result","response":{},"thoughtSignature":signature},"thought_signature":signature}
            ]}]});
            request(&mut body, &credential, None, false);
            let parts = &body["contents"][1]["parts"];
            assert_eq!(parts[0]["thoughtSignature"], signature::GEMINI_BYPASS);
            assert!(parts[2].get("thoughtSignature").is_none());
            assert_eq!(parts[3]["thoughtSignature"], signature);
            assert!(parts[3]["function_call"].get("thought_signature").is_none());
            assert_eq!(parts[3]["extra_content"], json!({"google":{"keep":true}}));
            assert_eq!(parts[5]["thoughtSignature"], signature::GEMINI_BYPASS);
            assert!(parts[6].get("thought_signature").is_none());
            assert!(
                parts[6]["functionResponse"]
                    .get("thoughtSignature")
                    .is_none()
            );
        }
    }
}
