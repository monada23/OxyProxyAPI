// Copilot CLI request normalization and native headers (upstream MIT).
use super::{
    catalog::{Route, array, text},
    failure,
    state::Turn,
};
use crate::core::ExecutionError;
use http::{HeaderMap, HeaderValue, StatusCode};
use serde_json::{Value, json};

pub const EDITOR: &str = "copilot-cli/1.0.117";
pub fn user_agent() -> &'static str {
    if cfg!(target_os = "windows") {
        "copilot/1.0.117 (win32 v24.22.3) term/unknown"
    } else if cfg!(target_os = "macos") {
        "copilot/1.0.117 (darwin v24.22.3) term/unknown"
    } else {
        "copilot/1.0.117 (linux v24.22.3) term/unknown"
    }
}
pub fn trusted_api(raw: &str) -> bool {
    matches!(
        raw,
        "https://api.githubcopilot.com"
            | "https://api.githubcopilot.com/"
            | "https://api.individual.githubcopilot.com"
            | "https://api.individual.githubcopilot.com/"
            | "https://api.business.githubcopilot.com"
            | "https://api.business.githubcopilot.com/"
            | "https://api.enterprise.githubcopilot.com"
            | "https://api.enterprise.githubcopilot.com/"
    )
}
pub fn token_api(value: &Value) -> Result<String, ExecutionError> {
    let explicit = text(&value["endpoints"]["api"]);
    if !explicit.is_empty() {
        if !trusted_api(explicit) {
            return Err(failure(
                StatusCode::BAD_GATEWAY,
                "copilot: untrusted API endpoint",
            ));
        }
        return Ok(explicit.trim_end_matches('/').to_owned());
    }
    for item in text(&value["token"]).split(';') {
        if let Some(host) = item.strip_prefix("proxy-ep=proxy.") {
            let base = format!("https://api.{host}");
            if !trusted_api(&base) {
                return Err(failure(
                    StatusCode::BAD_GATEWAY,
                    "copilot: untrusted proxy endpoint",
                ));
            }
            return Ok(base);
        }
    }
    Ok("https://api.individual.githubcopilot.com".into())
}
pub fn set_header(
    headers: &mut HeaderMap,
    name: &'static str,
    value: &str,
) -> Result<(), ExecutionError> {
    headers.insert(
        name,
        HeaderValue::from_str(value)
            .map_err(|_| failure(StatusCode::BAD_REQUEST, "copilot: invalid header value"))?,
    );
    Ok(())
}
pub fn inference_headers(
    route: &Route,
    root: &Value,
    initiator: &str,
    turn: &Turn,
) -> Result<HeaderMap, ExecutionError> {
    let mut headers = HeaderMap::new();
    for (name, value) in [
        ("user-agent", format!("{} client/github/cli", user_agent())),
        ("editor-version", EDITOR.into()),
        ("copilot-integration-id", "copilot-developer-cli".into()),
        ("copilot-harness-id", "copilot-sdk".into()),
        ("x-github-api-version", "2026-08-01".into()),
        ("x-initiator", initiator.into()),
        ("x-interaction-type", format!("conversation-{initiator}")),
        ("x-interaction-id", turn.interaction.to_string()),
        ("x-agent-task-id", turn.task.to_string()),
        ("x-client-session-id", turn.session.to_string()),
        ("content-type", "application/json".into()),
    ] {
        set_header(&mut headers, name, &value)?;
    }
    if root["stream"] == true {
        headers.insert(
            "x-stainless-helper-method",
            HeaderValue::from_static("stream"),
        );
    }
    if route.format != "claude" {
        headers.insert("accept", HeaderValue::from_static("application/json"));
        headers.insert(
            "openai-intent",
            HeaderValue::from_static("conversation-agent"),
        );
    }
    let path = if matches!(
        route.format.as_str(),
        "openai-response" | "openai-decisions"
    ) {
        "input"
    } else {
        "messages"
    };
    if array(&root[path])
        .iter()
        .any(|item| has_image(&item["content"]) || has_image(&item["output"]))
    {
        headers.insert("copilot-vision-request", HeaderValue::from_static("true"));
    }
    if route.format == "claude" {
        headers.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
        if root["thinking"]["type"] == "adaptive"
            && root["thinking"]["block_binding"].is_object()
            && !route.defaults.anthropic_betas.is_empty()
        {
            set_header(
                &mut headers,
                "anthropic-beta",
                &route.defaults.anthropic_betas.join(","),
            )?;
        }
    }
    Ok(headers)
}
fn has_image(content: &Value) -> bool {
    array(content).iter().any(|part| {
        matches!(text(&part["type"]), "image" | "image_url" | "input_image")
            || part["type"] == "tool_result" && has_image(&part["content"])
    })
}
pub fn normalize(body: &mut Value, route: &Route, from: &str, source: &Value, stream: bool) {
    if stream || route.format == "claude" || source.get("stream").is_some() {
        body["stream"] = json!(stream);
    } else {
        body.as_object_mut().unwrap().remove("stream");
    }
    if route.format != "openai-response"
        && (!route.default_effort.is_empty() || route.default_budget > 0)
        && ["temperature", "top_p", "top_k"]
            .iter()
            .all(|k| body.get(*k).is_none())
    {
        body["temperature"] = json!(1);
    }
    match route.format.as_str() {
        "openai" => {
            if route.defaults.disable_snippy && body.get("snippy").is_none() {
                body["snippy"] = json!({"enabled":false});
            }
            if !route.defaults.default_tool_choice.is_empty()
                && !array(&body["tools"]).is_empty()
                && body.get("tool_choice").is_none()
            {
                body["tool_choice"] = json!(route.defaults.default_tool_choice);
            }
            if route.info.thinking.is_none() {
                body.as_object_mut().unwrap().remove("reasoning_effort");
            }
            if let Some(messages) = body["messages"].as_array_mut() {
                for message in messages {
                    if message["role"] == "developer" {
                        message["role"] = json!("system");
                    }
                    let role = text(&message["role"]);
                    if role == "assistant" || from != "openai" && matches!(role, "system" | "user")
                    {
                        if let Some(parts) = message["content"]
                            .as_array()
                            .filter(|p| !p.is_empty() && (role == "assistant" || p.len() == 1))
                        {
                            if parts.iter().all(|p| {
                                p["type"] == "text"
                                    && p["text"].is_string()
                                    && p.as_object().is_some_and(|p| p.len() == 2)
                            }) {
                                message["content"] = json!(
                                    parts.iter().map(|p| text(&p["text"])).collect::<String>()
                                );
                            }
                        }
                    }
                    if from == "claude" {
                        if message["role"] == "tool" {
                            message.as_object_mut().unwrap().remove("name");
                        }
                        if message["role"] == "assistant"
                            && !array(&message["tool_calls"]).is_empty()
                            && message["content"] == ""
                        {
                            message["content"] = Value::Null;
                        }
                    }
                }
            }
            if stream && body.pointer("/stream_options/include_usage").is_none() {
                if !body["stream_options"].is_object() {
                    body["stream_options"] = json!({});
                }
                body["stream_options"]["include_usage"] = json!(true);
            }
        }
        "claude" => {
            if !route.defaults.anthropic_betas.is_empty()
                && body["thinking"]["type"] == "adaptive"
                && body["thinking"].get("block_binding").is_none()
            {
                body["thinking"]["block_binding"] =
                    json!({"prefix_mismatch_behavior":"drop_block"});
            }
        }
        "openai-response" => {
            if from == "openai" {
                unique_response_ids(body);
            }
            if body.get("tools").is_none()
                && body.get("previous_response_id").is_none()
                && body.get("conversation").is_none()
            {
                body["tools"] = json!([]);
            }
            if !route.defaults.default_verbosity.is_empty()
                && body.pointer("/text/verbosity").is_none()
            {
                if !body["text"].is_object() {
                    body["text"] = json!({});
                }
                body["text"]["verbosity"] = json!(route.defaults.default_verbosity);
            }
            if let Some(tools) = body["tools"].as_array_mut() {
                for tool in tools {
                    if tool["type"] == "function" && tool.get("strict").is_none() {
                        tool["strict"] = json!(false);
                    }
                }
            }
            if !array(&body["tools"]).is_empty() && body.get("parallel_tool_calls").is_none() {
                body["parallel_tool_calls"] = json!(true);
            }
            if body.get("store").is_none() {
                body["store"] = json!(false);
            }
            if route.info.thinking.is_none() {
                body.as_object_mut().unwrap().remove("reasoning");
            } else if !matches!(text(&body["reasoning"]["effort"]), "" | "none") {
                if !body["include"].is_array() {
                    body["include"] = json!([]);
                }
                let include = body["include"].as_array_mut().unwrap();
                if !include.iter().any(|i| i == "reasoning.encrypted_content") {
                    include.push(json!("reasoning.encrypted_content"));
                }
            }
        }
        _ => {}
    }
}
fn unique_response_ids(body: &mut Value) {
    use std::collections::{HashMap, HashSet};
    let Some(items) = body["input"].as_array_mut() else {
        return;
    };
    let ids: HashSet<String> = items
        .iter()
        .filter_map(|i| i["id"].as_str().map(str::to_owned))
        .collect();
    let mut counts = HashMap::new();
    for item in items.iter().filter(|i| i["type"] == "function_call") {
        *counts.entry(text(&item["call_id"]).to_owned()).or_insert(0) += 1;
    }
    for item in items {
        let id = text(&item["call_id"]).to_owned();
        if item["type"] != "function_call" || id.is_empty() || counts.get(&id) != Some(&1) {
            continue;
        }
        if item.get("id").is_none() && !ids.contains(&format!("fc_{id}")) {
            item["id"] = json!(format!("fc_{id}"));
        }
        if item.get("status").is_none() {
            item["status"] = json!("completed");
        }
    }
}
pub fn system_prompt(body: &mut Value, route: &Route, from: &str, source: &Value) {
    if !matches!(from, "openai" | "claude") {
        return;
    }
    let explicit = source.get("instructions");
    if let Some(v) = explicit {
        body["instructions"] = v.clone();
    } else if body["instructions"] == "" {
        body.as_object_mut().unwrap().remove("instructions");
    }
    if route.defaults.system_prompt.is_empty() {
        return;
    }
    let count = if from == "claude" {
        usize::from(
            source["system"].as_str().is_some_and(|s| !s.is_empty())
                || array(&source["system"]).iter().any(|p| {
                    p["type"] == "text"
                        && !text(&p["text"]).is_empty()
                        && !text(&p["text"]).starts_with("x-anthropic-billing-header:")
                }),
        )
    } else {
        array(&source["messages"])
            .iter()
            .take_while(|m| m["role"] == "system")
            .count()
    };
    if count == 0 {
        return;
    }
    let Some(input) = body["input"].as_array_mut().filter(|i| i.len() >= count) else {
        return;
    };
    if !input[..count].iter().all(|i| {
        i["role"] == "developer"
            && i["type"] == "message"
            && array(&i["content"])
                .iter()
                .all(|p| p["type"] == "input_text")
    }) {
        return;
    }
    if route.defaults.system_prompt == "instructions" && explicit.is_none() {
        let texts: Vec<&str> = input[..count]
            .iter()
            .flat_map(|i| array(&i["content"]))
            .map(|p| text(&p["text"]))
            .collect();
        let instructions = texts.join("\n\n");
        input.drain(..count);
        body["instructions"] = json!(instructions);
    } else {
        for item in &mut input[..count] {
            item["role"] = json!("system");
        }
    }
}
pub fn visible_chat(root: &mut Value, stream: bool) {
    if let Some(choices) = root["choices"].as_array_mut() {
        for choice in choices {
            let node = &mut choice[if stream { "delta" } else { "message" }];
            if let Some(text) = node["reasoning_text"].as_str().filter(|s| !s.is_empty()) {
                node["reasoning_content"] = json!(text);
            }
        }
    }
}
pub fn visible_responses(root: &mut Value) -> bool {
    if matches!(
        text(&root["type"]),
        "response.reasoning_text.delta" | "response.reasoning_text.done"
    ) {
        return false;
    }
    let strip = |item: &mut Value| {
        if item["type"] == "reasoning" {
            if let Some(m) = item.as_object_mut() {
                m.remove("encrypted_content");
                m.remove("content");
            }
        }
    };
    if let Some(item) = root.get_mut("item") {
        strip(item);
    }
    if let Some(items) = root.get_mut("output").and_then(Value::as_array_mut) {
        for item in items {
            strip(item);
        }
    }
    if let Some(items) = root
        .pointer_mut("/response/output")
        .and_then(Value::as_array_mut)
    {
        for item in items {
            strip(item);
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn credential_origin_and_private_reasoning_fences() {
        for base in [
            "http://api.githubcopilot.com",
            "https://api.githubcopilot.com:443",
            "https://evil.invalid",
            "https://api.githubcopilot.com@evil.invalid",
            "https://api.githubcopilot.com/path",
            "https://api.githubcopilot.com?",
            "https://api.githubcopilot.com#x",
        ] {
            assert!(!trusted_api(base), "{base}");
        }
        assert!(trusted_api("https://api.individual.githubcopilot.com/"));
        let mut event = json!({"type":"response.completed","response":{"output":[{"type":"reasoning","encrypted_content":"secret","content":[{"text":"private"}],"summary":[{"type":"summary_text","text":"public"}]}]}});
        assert!(visible_responses(&mut event));
        assert_eq!(
            event,
            json!({"type":"response.completed","response":{"output":[{"type":"reasoning","summary":[{"type":"summary_text","text":"public"}]}]}})
        );
    }
}
