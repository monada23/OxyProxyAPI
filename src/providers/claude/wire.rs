use super::failure;
use crate::{
    core::{CredentialSnapshot, ExecutionError, RequestContext},
    translate::common::signature,
};
use http::{HeaderMap, HeaderValue, header};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};

pub fn token(auth: &CredentialSnapshot) -> &str {
    auth.attributes
        .get("api_key")
        .filter(|s| !s.is_empty())
        .map(String::as_str)
        .or_else(|| auth.metadata.get("access_token").and_then(Value::as_str))
        .unwrap_or("")
}
pub fn attr<'a>(auth: &'a CredentialSnapshot, key: &str) -> &'a str {
    auth.attributes
        .get(key)
        .map(String::as_str)
        .or_else(|| auth.metadata.get(key).and_then(Value::as_str))
        .unwrap_or("")
}
pub fn oauth(auth: &CredentialSnapshot) -> bool {
    token(auth).contains("sk-ant-oat")
}
pub fn cli(auth: &CredentialSnapshot) -> bool {
    oauth(auth)
        || attr(auth, "fingerprint_profile") == "claude-code-cli"
        || attr(auth, "fingerprint-profile") == "claude-code-cli"
}
pub fn first_party(url: &url::Url) -> bool {
    url.scheme() == "https"
        && url
            .host_str()
            .is_some_and(|h| h.eq_ignore_ascii_case("api.anthropic.com"))
        && url.port_or_known_default() == Some(443)
}
fn array(v: &Value) -> &[Value] {
    v.as_array().map_or(&[], Vec::as_slice)
}
fn text(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}
fn kind(v: &Value) -> &str {
    text(&v["type"])
}
pub fn legacy(model: &str) -> bool {
    let model = model.to_lowercase();
    [
        "claude-3",
        "claude-sonnet-4-",
        "claude-opus-4-",
        "claude-haiku-4-5",
    ]
    .iter()
    .any(|p| model.starts_with(p))
        && !model.contains("4-6")
        && !model.contains("4-7")
        && !model.contains("4-8")
}
pub fn preserved(model: &str) -> bool {
    [
        "opus-5-5",
        "sonnet-5-5",
        "haiku-5-5",
        "fable-5-1",
        "fable-5-2",
    ]
    .iter()
    .any(|s| model.contains(s))
}
pub struct Policy {
    pub cli: bool,
    pub cloak: bool,
    pub uncloak: bool,
    pub native: bool,
    pub strict: bool,
    pub entrypoint: String,
}
pub fn policy(
    auth: &CredentialSnapshot,
    config: &Value,
    headers: &HeaderMap,
    body: &Value,
    count: bool,
) -> Policy {
    let cli = cli(auth);
    let native = super::detection::confirmed(headers, body, count, config);
    let mode = attr(auth, "cloak_mode");
    let mode = if mode.is_empty() {
        if config["disable-claude-cloak-mode"] == true {
            "never"
        } else {
            "auto"
        }
    } else {
        mode
    };
    let uncloak = !cli && matches!(mode, "never" | "uncloak");
    let configured = !attr(auth, "cloak_mode").is_empty()
        || !attr(auth, "cloak_sensitive_words").is_empty()
        || attr(auth, "cloak_strict_mode") == "true";
    let cloak =
        !native && !uncloak && (mode == "always" || (mode != "never" && (cli || configured)));
    let entrypoint = if attr(auth, "cloak_entrypoint") == "sdk-cli"
        || config
            .pointer("/claude/cloak/entrypoint")
            .and_then(Value::as_str)
            == Some("sdk-cli")
    {
        "sdk-cli"
    } else {
        "cli"
    };
    Policy {
        cli,
        cloak,
        uncloak,
        native,
        strict: attr(auth, "cloak_strict_mode") == "true",
        entrypoint: entrypoint.into(),
    }
}
pub fn sanitize(body: &mut Value, model: &str) {
    let sanitize_signatures = signature::provider_for_model(model) == signature::Provider::Claude;
    if let Some(messages) = body["messages"].as_array_mut() {
        for message in messages.iter_mut() {
            if let Some(parts) = message["content"].as_array_mut() {
                parts.retain_mut(|part| {
                    if sanitize_signatures && kind(part) == "tool_use" {
                        if let Some(map) = part.as_object_mut() {
                            for key in [
                                "signature",
                                "thoughtSignature",
                                "thought_signature",
                                "model",
                            ] {
                                map.remove(key);
                            }
                            if let Some(google) = map
                                .get_mut("extra_content")
                                .and_then(|v| v.get_mut("google"))
                                .and_then(Value::as_object_mut)
                            {
                                google.remove("thought_signature");
                            }
                        }
                        return true;
                    }
                    if kind(part) != "thinking" {
                        return true;
                    }
                    let sig = text(&part["signature"]);
                    if sig == "cpa_codex_commentary" {
                        let thinking = part["thinking"].clone();
                        *part = json!({"type":"text","text":thinking});
                        return !text(&part["text"]).is_empty();
                    }
                    if !sanitize_signatures {
                        return true;
                    }
                    match signature::normalize_claude_native(sig) {
                        Ok(sig) => {
                            part["signature"] = json!(sig);
                            true
                        }
                        Err(_) => false,
                    }
                });
            }
        }
        if sanitize_signatures {
            messages.retain(|m| !m["content"].is_array() || !array(&m["content"]).is_empty());
        }
    }
    if let Some(tools) = body.get_mut("tools").and_then(Value::as_array_mut) {
        for tool in tools {
            if kind(tool).starts_with("web_search") {
                for key in ["allowed_domains", "blocked_domains"] {
                    if tool[key].as_array().is_some_and(Vec::is_empty) {
                        tool.as_object_mut().unwrap().remove(key);
                    }
                }
            }
            if kind(tool).starts_with("advisor_") {
                if let Some(model) = tool["model"].as_str() {
                    let base = crate::translate::common::thinking::parse_suffix(model)
                        .model
                        .to_owned();
                    tool["model"] = json!(base);
                }
            }
        }
    }
    if preserved(model)
        && array(&body["messages"]).iter().any(|m| {
            array(&m["content"]).iter().any(|p| {
                kind(p) == "redacted_thinking"
                    || (kind(p) == "thinking" && !text(&p["signature"]).is_empty())
            })
        })
    {
        if body.get("thinking").is_none() {
            body["thinking"] = json!({"type":"adaptive"});
        }
        if matches!(text(&body["thinking"]["type"]), "adaptive" | "enabled")
            && body
                .pointer("/thinking/block_binding/prefix_mismatch_behavior")
                .is_none()
        {
            body["thinking"]["block_binding"]["prefix_mismatch_behavior"] = json!("drop_block");
        }
    }
}
fn text_blocks(system: &Value) -> Result<Vec<Value>, ExecutionError> {
    if let Some(s) = system.as_str() {
        return Ok(if s.trim().is_empty() {
            vec![]
        } else {
            vec![json!({"type":"text","text":s})]
        });
    }
    if system.is_null() {
        return Ok(vec![]);
    }
    if !system.is_array() {
        return Err(failure(
            http::StatusCode::BAD_REQUEST,
            "Claude system must be a string or text block array",
        ));
    }
    for (i, part) in array(system).iter().enumerate() {
        if kind(part) != "text" {
            return Err(failure(
                http::StatusCode::BAD_REQUEST,
                format!(
                    "invalid_request_error: system.{i}.type: Input should be 'text'. System instructions support text only, but this block has type {:?}. Move non-text content into a user message.",
                    kind(part)
                ),
            ));
        }
    }
    Ok(array(system).to_vec())
}
pub fn cloak(
    body: &mut Value,
    auth: &CredentialSnapshot,
    policy: &Policy,
    context: &RequestContext,
    count: bool,
    date: &str,
) -> Result<(), ExecutionError> {
    if policy.uncloak {
        if let Some(system) = body.get_mut("system").and_then(Value::as_array_mut) {
            system.retain(|p| {
                !text(&p["text"]).starts_with("x-anthropic-billing-header:")
                    && !text(&p["text"]).starts_with("You are Claude Code,")
            });
        }
        return Ok(());
    }
    if !policy.cloak {
        return Ok(());
    }
    let system = if policy.strict {
        vec![]
    } else {
        text_blocks(&body["system"])?
    };
    let helper = super::detection::probe(body) || super::detection::helper(body);
    let model = text(&body["model"]).to_owned();
    if count {
        body.as_object_mut().unwrap().remove("system");
    } else {
        let original_text = array(&body["messages"])
            .iter()
            .find(|m| m["role"] == "user")
            .map(|m| message_text(&m["content"]))
            .unwrap_or_default();
        let units: Vec<u16> = original_text.encode_utf16().collect();
        let sampled: [u16; 3] = [4, 7, 20].map(|i| units.get(i).copied().unwrap_or(b'0' as u16));
        let sampled = String::from_utf16_lossy(&sampled);
        let fingerprint = format!(
            "{:x}",
            Sha256::digest(format!("59cf53e54c78{sampled}2.1.321").as_bytes())
        );
        let billing = format!(
            "x-anthropic-billing-header: cc_version=2.1.321.{}; cc_entrypoint={};{}",
            &fingerprint[..3],
            policy.entrypoint,
            if policy.cli {
                " cch=00000; cc_turn_origin=human;"
            } else {
                ""
            }
        );
        let identity = if policy.entrypoint == "sdk-cli" {
            "You are Claude Code, Anthropic's official CLI for Claude, running within the Claude Agent SDK."
        } else {
            "You are Claude Code, Anthropic's official CLI for Claude."
        };
        body["system"] = json!([{"type":"text","text":billing},{"type":"text","text":identity,"cache_control":{"type":"ephemeral"}}]);
        let prefix = attr(auth, "cloak_system_prompt_prefix");
        if !prefix.trim().is_empty() {
            body["system"]
                .as_array_mut()
                .unwrap()
                .push(json!({"type":"text","text":prefix,"cache_control":{"type":"ephemeral"}}));
        }
    }
    let messages = body["messages"].as_array_mut().ok_or_else(|| {
        failure(
            http::StatusCode::BAD_REQUEST,
            "Claude messages must be an array",
        )
    })?;
    if let Some(first) = messages.iter().position(|m| m["role"] == "user") {
        if legacy(&model) {
            let mut reminders: Vec<Value> = system
                .iter()
                .map(|p| {
                    let mut p = p.clone();
                    p["text"] = json!(format!(
                        "<system-reminder>\n{}\n</system-reminder>",
                        text(&p["text"])
                    ));
                    p
                })
                .collect();
            let content = &mut messages[first]["content"];
            if let Some(s) = content.as_str() {
                reminders.push(json!({"type":"text","text":s}));
            } else {
                reminders.extend(array(content).iter().cloned());
            }
            *content = json!(reminders);
        } else {
            let end = (first..messages.len())
                .find(|i| messages[*i]["role"] != "user")
                .unwrap_or(messages.len());
            let inserted = system
                .iter()
                .cloned()
                .map(|part| json!({"role":"system","content":[part]}));
            messages.splice(end..end, inserted);
        }
        if !count && !helper {
            let content = &mut messages[first]["content"];
            if let Some(s) = content.as_str() {
                *content = json!([{"type":"text","text":s,"cache_control":{"type":"ephemeral"}}]);
            }
            if let Some(parts) = content.as_array_mut() {
                let position = parts
                    .iter()
                    .take_while(|p| kind(p) == "tool_result")
                    .count();
                parts.insert(position,json!({"type":"text","text":format!("<system-reminder>\nAs you answer the user's questions, you can use the following context:\n# currentDate\nToday's date is {date}.\n\n      IMPORTANT: this context may or may not be relevant to your tasks. You should not respond to this context unless it is highly relevant to your task.\n</system-reminder>\n\n")}));
            }
        }
    }
    if policy.cli && !count {
        identity(body, auth, context)?;
    }
    let words = attr(auth, "cloak_sensitive_words");
    if !words.is_empty() {
        let words: Vec<&str> = words
            .split(',')
            .map(str::trim)
            .filter(|w| !w.is_empty())
            .collect();
        obfuscate(body, &words);
    }
    Ok(())
}
fn obfuscate(value: &mut Value, words: &[&str]) {
    match value {
        Value::Object(map) => {
            for (key, value) in map {
                if matches!(key.as_str(), "text" | "description") {
                    if let Some(text) = value.as_str() {
                        let mut text = text.to_owned();
                        for word in words {
                            let replacement = word
                                .chars()
                                .enumerate()
                                .flat_map(
                                    |(i, c)| if i == 0 { vec![c] } else { vec!['\u{200b}', c] },
                                )
                                .collect::<String>();
                            text = text.replace(word, &replacement);
                        }
                        *value = json!(text);
                    }
                } else if !matches!(key.as_str(), "signature" | "thinking") {
                    obfuscate(value, words);
                }
            }
        }
        Value::Array(values) => {
            for v in values {
                obfuscate(v, words);
            }
        }
        _ => {}
    }
}
fn message_text(content: &Value) -> String {
    if let Some(s) = content.as_str() {
        s.to_owned()
    } else {
        array(content)
            .iter()
            .filter_map(|p| p["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n\n")
    }
}
pub fn identity(
    body: &mut Value,
    auth: &CredentialSnapshot,
    context: &RequestContext,
) -> Result<(), ExecutionError> {
    if body
        .get("metadata")
        .is_some_and(|v| !v.is_object() && !v.is_null())
    {
        return Err(failure(
            http::StatusCode::BAD_REQUEST,
            "Claude metadata must be an object",
        ));
    }
    let seed = token(auth);
    let device = auth
        .metadata
        .get("claude_device_ids")
        .and_then(Value::as_array)
        .and_then(|v| v.first())
        .and_then(Value::as_str)
        .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(str::to_owned)
        .or_else(|| {
            if !oauth(auth) {
                Some(format!(
                    "{:x}",
                    Sha256::digest(format!("cpa-claude-code-cli-device|{seed}").as_bytes())
                ))
            } else {
                None
            }
        })
        .ok_or_else(|| {
            failure(
                http::StatusCode::UNAUTHORIZED,
                "Claude OAuth credential device pool is missing",
            )
        })?;
    let account = auth
        .metadata
        .get("account_uuid")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            if !oauth(auth) {
                Some(stable_account(seed))
            } else {
                None
            }
        })
        .ok_or_else(|| {
            failure(
                http::StatusCode::UNAUTHORIZED,
                "Claude OAuth credential account UUID is missing",
            )
        })?;
    let session = context
        .session_id
        .as_deref()
        .and_then(|s| uuid::Uuid::parse_str(s).ok())
        .unwrap_or_else(|| {
            uuid::Uuid::new_v5(
                &uuid::Uuid::NAMESPACE_URL,
                context
                    .session_id
                    .as_deref()
                    .unwrap_or(&context.request_id.to_string())
                    .as_bytes(),
            )
        })
        .to_string();
    let existing = body
        .pointer("/metadata/user_id")
        .and_then(Value::as_str)
        .and_then(|s| serde_json::from_str::<Value>(s).ok());
    let mut value = json!({"device_id":device,"account_uuid":account,"session_id":session});
    if let Some(existing) = existing.and_then(|v| v.as_object().cloned()) {
        for (key, v) in existing {
            if !matches!(key.as_str(), "device_id" | "account_uuid" | "session_id") {
                value[&key] = v;
            }
        }
    }
    body["metadata"]["user_id"] = json!(value.to_string());
    Ok(())
}
pub fn stable_account(seed: &str) -> String {
    uuid::Uuid::new_v5(
        &uuid::Uuid::NAMESPACE_OID,
        format!("cpa-claude-code-cli-account|{seed}").as_bytes(),
    )
    .to_string()
}
fn cache_paths(value: &Value, path: &str, output: &mut Vec<String>) {
    if let Some(map) = value.as_object() {
        if map.get("cache_control").is_some_and(Value::is_object) {
            output.push(format!("{path}/cache_control"));
        }
        for (key, child) in map {
            if key != "cache_control" {
                cache_paths(
                    child,
                    &format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
                    output,
                );
            }
        }
    } else if let Some(values) = value.as_array() {
        for (i, child) in values.iter().enumerate() {
            cache_paths(child, &format!("{path}/{i}"), output);
        }
    }
}
pub fn cache(body: &mut Value, owned: bool, upgrade: bool, explicit: bool) {
    let helper = super::detection::probe(body) || super::detection::helper(body);
    if owned {
        let mut paths = Vec::new();
        cache_paths(&body["system"], "/system", &mut paths);
        if paths.is_empty() {
            if let Some(last) = body
                .get_mut("system")
                .and_then(Value::as_array_mut)
                .and_then(|v| v.last_mut())
            {
                last["cache_control"] = json!({"type":"ephemeral"});
            }
        }
        if body.get("system").is_none() {
            if let Some(last) = body
                .get_mut("tools")
                .and_then(Value::as_array_mut)
                .and_then(|v| v.last_mut())
            {
                last["cache_control"] = json!({"type":"ephemeral"});
            }
        }
        if let Some(messages) = body["messages"].as_array_mut() {
            if let Some(last) = messages.iter_mut().rev().find(|m| m["role"] == "user") {
                if let Some(s) = last["content"].as_str() {
                    last["content"] = json!([{"type":"text","text":s}]);
                }
                if let Some(part) = last["content"].as_array_mut().and_then(|v| v.last_mut()) {
                    if part.get("cache_control").is_none() {
                        part["cache_control"] = json!({"type":"ephemeral"});
                    }
                }
            }
        }
    }
    let mut paths = Vec::new();
    for key in ["tools", "system", "messages"] {
        cache_paths(&body[key], &format!("/{key}"), &mut paths);
    }
    if body.get("cache_control").is_some() {
        paths.push("/cache_control".into());
    }
    let limit = if body.get("thread").is_some_and(|v| !v.is_null()) {
        3
    } else {
        4
    };
    if paths.len() > limit {
        let mut system: Vec<String> = paths
            .iter()
            .filter(|p| p.starts_with("/system/"))
            .cloned()
            .collect();
        let mut tools: Vec<String> = paths
            .iter()
            .filter(|p| p.starts_with("/tools/"))
            .cloned()
            .collect();
        let last_system = system.pop();
        let last_tool = tools.pop();
        let mut removal = system;
        removal.extend(tools);
        removal.extend(
            paths
                .iter()
                .filter(|p| !p.starts_with("/system/") && !p.starts_with("/tools/"))
                .cloned(),
        );
        removal.extend(last_system);
        removal.extend(last_tool);
        let excess = paths.len() - limit;
        for path in removal.into_iter().take(excess) {
            let (parent, key) = path.rsplit_once('/').unwrap();
            if let Some(map) = body.pointer_mut(parent).and_then(Value::as_object_mut) {
                map.remove(key);
            }
        }
    }
    let mut short_seen = false;
    for path in paths {
        if let Some(value) = body.pointer_mut(&path) {
            if !value.is_object() {
                continue;
            }
            if helper && !explicit {
                value.as_object_mut().unwrap().remove("ttl");
            } else if owned && upgrade && value.get("ttl").is_none() {
                value["ttl"] = json!("1h");
            }
            if !explicit {
                if value["ttl"] == "1h" {
                    if short_seen {
                        value.as_object_mut().unwrap().remove("ttl");
                    }
                } else {
                    short_seen = true;
                }
            }
        }
    }
}
pub fn normalize(
    body: &mut Value,
    native: bool,
    count: bool,
    direct: bool,
    profile: bool,
) -> Result<(), ExecutionError> {
    if matches!(text(&body["tool_choice"]["type"]), "any" | "tool") {
        body.as_object_mut().unwrap().remove("thinking");
        if let Some(config) = body["output_config"].as_object_mut() {
            config.remove("effort");
        }
    }
    let thinking = matches!(text(&body["thinking"]["type"]), "enabled" | "adaptive");
    if !native {
        body.as_object_mut().unwrap().remove("temperature");
        body.as_object_mut().unwrap().remove("top_p");
    } else if thinking {
        if body["temperature"].as_f64().is_some_and(|v| v != 1.0) {
            body.as_object_mut().unwrap().remove("temperature");
        }
        if body["top_p"].as_f64().is_some_and(|v| v < 0.95) {
            body.as_object_mut().unwrap().remove("top_p");
        }
        body.as_object_mut().unwrap().remove("top_k");
    } else if body.get("temperature").is_some() && body.get("top_p").is_some() {
        body.as_object_mut().unwrap().remove("top_p");
    }
    body.as_object_mut().unwrap().remove("prompt_cache_options");
    if count && (direct || profile) {
        for field in ["metadata", "context_management", "diagnostics"] {
            body.as_object_mut().unwrap().remove(field);
        }
    }
    Ok(())
}
pub fn validate(body: &Value, count: bool, direct: bool) -> Result<(), ExecutionError> {
    let Some(messages) = body["messages"].as_array().filter(|m| !m.is_empty()) else {
        return Err(failure(
            http::StatusCode::BAD_REQUEST,
            "Claude request messages must be a non-empty array",
        ));
    };
    for message in messages {
        let role = text(&message["role"]);
        if !matches!(role, "user" | "assistant" | "system") {
            return Err(failure(
                http::StatusCode::BAD_REQUEST,
                "Claude message role must be user or assistant",
            ));
        }
        if role == "system" && direct && legacy(text(&body["model"])) {
            return Err(failure(
                http::StatusCode::BAD_REQUEST,
                "Claude model does not support mid-conversation system messages",
            ));
        }
        if count
            && message
                .get("content")
                .is_none_or(|v| !v.is_string() && !v.is_array())
        {
            return Err(failure(
                http::StatusCode::BAD_REQUEST,
                "Claude token count message content must be a string or array",
            ));
        }
    }
    Ok(())
}
pub fn authenticate(
    headers: &mut HeaderMap,
    url: &url::Url,
    auth: &CredentialSnapshot,
) -> Result<(), ExecutionError> {
    headers.remove(header::AUTHORIZATION);
    headers.remove("x-api-key");
    let token = token(auth);
    if !token.trim().is_empty() {
        let (key, value) = if first_party(url)
            && !auth
                .attributes
                .get("api_key")
                .is_none_or(|v| v.trim().is_empty())
        {
            ("x-api-key", token.to_owned())
        } else {
            ("authorization", format!("Bearer {token}"))
        };
        insert(headers, key, &value)?;
    }
    Ok(())
}
fn insert(headers: &mut HeaderMap, name: &str, value: &str) -> Result<(), ExecutionError> {
    let name = http::header::HeaderName::try_from(name)
        .map_err(|e| failure(http::StatusCode::BAD_REQUEST, e.to_string()))?;
    let value = HeaderValue::from_str(value)
        .map_err(|e| failure(http::StatusCode::BAD_REQUEST, e.to_string()))?;
    headers.insert(name, value);
    Ok(())
}
pub fn custom_headers(
    headers: &mut HeaderMap,
    auth: &CredentialSnapshot,
) -> Result<(), ExecutionError> {
    for (key, value) in &auth.attributes {
        if let Some(name) = key.strip_prefix("header:") {
            insert(headers, name.trim(), value)?;
        }
    }
    Ok(())
}
pub fn headers(
    incoming: &HeaderMap,
    auth: &CredentialSnapshot,
    url: &url::Url,
    body: &Value,
    policy: &Policy,
    config: &Value,
    stream: bool,
    count: bool,
    extra: &[String],
    context: &RequestContext,
) -> Result<HeaderMap, ExecutionError> {
    let mut headers = HeaderMap::new();
    authenticate(&mut headers, url, auth)?;
    insert(&mut headers, "content-type", "application/json")?;
    for name in [
        "anthropic-version",
        "anthropic-beta",
        "user-agent",
        "x-app",
        "x-stainless-retry-count",
        "x-stainless-runtime",
        "x-stainless-lang",
        "x-stainless-runtime-version",
        "x-stainless-package-version",
        "x-stainless-os",
        "x-stainless-arch",
        "x-stainless-timeout",
        "x-stainless-async",
        "x-client-request-id",
        "x-claude-code-session-id",
        "x-claude-code-agent-id",
        "x-claude-code-parent-agent-id",
        "x-client-app",
        "x-anthropic-additional-protection",
    ] {
        if let Some(value) = incoming.get(name) {
            headers.insert(
                http::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                value.clone(),
            );
        }
    }
    let caller = !(policy.cli || policy.cloak || policy.native);
    let mut betas: Vec<String> = incoming
        .get_all("anthropic-beta")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    for beta in extra {
        if !betas.contains(beta) {
            betas.push(beta.clone());
        }
    }
    if !caller && !policy.native {
        betas = beta_profile(body, policy.cli, count, &betas, &policy.entrypoint);
    } else if policy.cli {
        for beta in if count {
            &["oauth-2025-04-20"][..]
        } else {
            &["oauth-2025-04-20", "extended-cache-ttl-2025-04-11"][..]
        } {
            if !betas.iter().any(|v| v == beta) {
                betas.push((*beta).into());
            }
        }
    }
    if (super::detection::probe(body) || super::detection::helper(body))
        && body.get("prompt_cache_options").is_none()
    {
        betas.retain(|v| v != "extended-cache-ttl-2025-04-11");
    }
    if body["speed"] == "fast" && !betas.iter().any(|v| v == "fast-mode-2026-02-01") {
        betas.push("fast-mode-2026-02-01".into());
    }
    if body.pointer("/thinking/block_binding").is_some()
        && !betas
            .iter()
            .any(|v| v == "thinking-binding-controls-2026-08-01")
    {
        betas.push("thinking-binding-controls-2026-08-01".into());
    }
    let defaults = &config["claude-header-defaults"];
    let strip: HashSet<&str> = array(&defaults["anthropic-beta-strip"])
        .iter()
        .filter_map(Value::as_str)
        .collect();
    betas.retain(|v| !strip.contains(v.as_str()));
    for beta in array(&defaults["anthropic-beta-append"])
        .iter()
        .filter_map(Value::as_str)
    {
        if !betas.iter().any(|v| v == beta) {
            betas.push(beta.to_owned());
        }
    }
    if !betas.is_empty() {
        insert(&mut headers, "anthropic-beta", &betas.join(","))?;
    } else {
        headers.remove("anthropic-beta");
    }
    if !headers.contains_key("anthropic-version") {
        insert(&mut headers, "anthropic-version", "2023-06-01")?;
    }
    if !caller {
        for (name, value) in [
            ("anthropic-dangerous-direct-browser-access", "true"),
            ("x-app", "cli"),
            ("x-stainless-retry-count", "0"),
            ("x-stainless-runtime", "node"),
            ("x-stainless-lang", "js"),
            ("x-stainless-package-version", "0.128.0"),
            ("x-stainless-runtime-version", "v26.12.1"),
            ("x-stainless-os", "MacOS"),
            ("x-stainless-arch", "arm64"),
            ("user-agent", "claude-cli/2.1.321 (external, cli)"),
        ] {
            if !policy.native || !headers.contains_key(name) {
                insert(&mut headers, name, value)?;
            }
        }
        if !count && (!policy.native || !headers.contains_key("x-stainless-timeout")) {
            insert(
                &mut headers,
                "x-stainless-timeout",
                text(&defaults["timeout"]).if_empty("600"),
            )?;
        }
        insert(&mut headers, "connection", "keep-alive")?;
        if !policy.native
            && let Some(session) = &context.session_id
        {
            insert(&mut headers, "x-claude-code-session-id", session)?;
        }
        if first_party(url) && !headers.contains_key("x-client-request-id") {
            insert(
                &mut headers,
                "x-client-request-id",
                &uuid::Uuid::new_v4().to_string(),
            )?;
        }
    } else if !headers.contains_key(header::USER_AGENT) {
        insert(&mut headers, "user-agent", "CLIProxyAPI/dev")?;
    }
    let accept = if stream && !first_party(url) {
        "text/event-stream"
    } else {
        "application/json"
    };
    let encoding = if stream && !first_party(url) {
        "identity"
    } else {
        "gzip, deflate, br, zstd"
    };
    insert(
        &mut headers,
        "accept",
        incoming
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .filter(|_| caller)
            .unwrap_or(accept),
    )?;
    insert(
        &mut headers,
        "accept-encoding",
        incoming
            .get(header::ACCEPT_ENCODING)
            .and_then(|v| v.to_str().ok())
            .filter(|_| caller)
            .unwrap_or(encoding),
    )?;
    let protected = [
        ("anthropic-beta", headers.get("anthropic-beta").cloned()),
        ("accept", headers.get("accept").cloned()),
        ("accept-encoding", headers.get("accept-encoding").cloned()),
    ];
    custom_headers(&mut headers, auth)?;
    for (name, value) in protected {
        if first_party(url) || (stream && name != "anthropic-beta") {
            if let Some(value) = value {
                headers.insert(http::header::HeaderName::from_static(name), value);
            } else {
                headers.remove(name);
            }
        }
    }
    Ok(headers)
}
trait EmptyDefault {
    fn if_empty<'a>(&'a self, default: &'a str) -> &'a str;
}
impl EmptyDefault for str {
    fn if_empty<'a>(&'a self, default: &'a str) -> &'a str {
        if self.is_empty() { default } else { self }
    }
}
pub fn beta_profile(
    body: &Value,
    oauth: bool,
    count: bool,
    requested: &[String],
    entrypoint: &str,
) -> Vec<String> {
    if count {
        let mut result = vec!["claude-code-20250219".into()];
        if oauth {
            result.push("oauth-2025-04-20".into());
        }
        result.extend([
            "interleaved-thinking-2025-05-14".into(),
            "context-management-2025-06-27".into(),
            "token-counting-2024-11-01".into(),
        ]);
        return result;
    }
    let has = |beta: &str| requested.iter().any(|v| v == beta);
    let model = text(&body["model"]);
    let modern = !legacy(model);
    let haiku55 = model.contains("haiku-5-5");
    let mut out = Vec::new();
    if !haiku55 {
        out.push("claude-code-20250219".into());
    }
    if oauth {
        out.push("oauth-2025-04-20".into());
    }
    if has("context-1m-2025-08-07") {
        out.push("context-1m-2025-08-07".into());
    }
    out.push("interleaved-thinking-2025-05-14".into());
    if body.pointer("/thinking/display").is_none() && entrypoint != "sdk-cli" {
        out.push("redact-thinking-2026-02-12".into());
    }
    out.extend([
        "context-management-2025-06-27".into(),
        "prompt-caching-scope-2026-01-05".into(),
    ]);
    if haiku55 {
        out.push("claude-code-20250219".into());
    }
    for (beta, enabled) in [
        (
            "mid-conversation-system-2026-04-07",
            modern && has("mid-conversation-system-2026-04-07"),
        ),
        (
            "per-turn-control-2026-07-01",
            has("per-turn-control-2026-07-01")
                || ["opus-5-5", "sonnet-5-5", "haiku-5-5", "fable-5-2"]
                    .iter()
                    .any(|s| model.contains(s)),
        ),
        (
            "timing-2026-09-09",
            body.get("timing").is_some() || has("timing-2026-09-09"),
        ),
        (
            "mid-conversation-tool-changes-2026-07-01",
            modern && !model.contains("sonnet-5"),
        ),
        ("inline-tools-2026-09-15", has("inline-tools-2026-09-15")),
        (
            "advisor-tool-2026-03-01",
            has("advisor-tool-2026-03-01")
                || array(&body["tools"])
                    .iter()
                    .any(|t| kind(t).starts_with("advisor_")),
        ),
        ("thinking-token-count-2026-05-13", true),
        (
            "advanced-tool-use-2025-11-20",
            has("advanced-tool-use-2025-11-20")
                || array(&body["tools"]).iter().any(|t| {
                    kind(t).starts_with("tool_search_tool_")
                        || t.get("defer_loading").is_some()
                        || t.get("input_examples").is_some()
                        || t.get("allowed_callers").is_some()
                }),
        ),
        (
            "mid-conversation-system-clear-at-2026-08-21",
            modern && has("mid-conversation-system-clear-at-2026-08-21"),
        ),
        (
            "effort-2025-11-24",
            body.pointer("/output_config/effort").is_some()
                && matches!(text(&body["thinking"]["type"]), "adaptive" | "enabled"),
        ),
        (
            "dangerous-tool-use-2026-09-03",
            body.get("safeguards").is_some() || has("dangerous-tool-use-2026-09-03"),
        ),
        (
            "server-side-fallback-2026-06-01",
            body.get("fallbacks").is_some() || has("server-side-fallback-2026-06-01"),
        ),
        (
            "fallback-credit-2026-06-01",
            body.get("fallback_credit_token").is_some()
                || (oauth && body.get("fallbacks").is_some())
                || has("fallback-credit-2026-06-01"),
        ),
        (
            "structured-outputs-2025-12-15",
            has("structured-outputs-2025-12-15"),
        ),
        (
            "thinking-binding-controls-2026-08-01",
            body.pointer("/thinking/block_binding").is_some()
                || has("thinking-binding-controls-2026-08-01"),
        ),
        (
            "thinking-display-updates-2026-08-18",
            body.pointer("/thinking/display").and_then(Value::as_str) == Some("updates")
                || has("thinking-display-updates-2026-08-18"),
        ),
        (
            "thinking-resumption-2026-07-17",
            has("thinking-resumption-2026-07-17"),
        ),
        (
            "fast-mode-2026-02-01",
            body["speed"] == "fast" || has("fast-mode-2026-02-01"),
        ),
        ("afk-mode-2026-01-31", has("afk-mode-2026-01-31")),
        (
            "extended-cache-ttl-2025-04-11",
            oauth || has("extended-cache-ttl-2025-04-11"),
        ),
        (
            "prompt-caching-evict-2026-05-12",
            has("prompt-caching-evict-2026-05-12")
                || body.to_string().contains("evict_on_complete"),
        ),
        (
            "cache-diagnosis-2026-04-07",
            body["diagnostics"].is_object(),
        ),
        (
            "message-threads-2026-08-12",
            body["thread"].is_object() || has("message-threads-2026-08-12"),
        ),
    ] {
        if enabled {
            out.push(beta.to_owned());
        }
    }
    let managed: HashSet<String> = out.iter().cloned().collect();
    for beta in requested {
        if !managed.contains(beta)
            && !beta.starts_with("claude-code-")
            && !beta.starts_with("oauth-")
        {
            out.push(beta.clone());
        }
    }
    out
}
pub fn ordered_headers(headers: &HeaderMap) -> Vec<String> {
    let casing: BTreeMap<&str, &str> = BTreeMap::from([
        ("anthropic-beta", "anthropic-beta"),
        ("anthropic-version", "anthropic-version"),
        (
            "anthropic-dangerous-direct-browser-access",
            "anthropic-dangerous-direct-browser-access",
        ),
        ("x-app", "x-app"),
        ("x-api-key", "x-api-key"),
        ("x-client-request-id", "x-client-request-id"),
    ]);
    let mut names: Vec<String> = headers
        .keys()
        .map(|name| {
            casing
                .get(name.as_str())
                .map(|v| (*v).to_owned())
                .unwrap_or_else(|| {
                    name.as_str()
                        .split('-')
                        .map(|part| {
                            let mut b = part.to_owned();
                            if let Some(first) = b.get_mut(..1) {
                                first.make_ascii_uppercase();
                            }
                            b
                        })
                        .collect::<Vec<_>>()
                        .join("-")
                })
        })
        .collect();
    names.extend(["Host".into(), "Content-Length".into()]);
    names.sort();
    names.dedup();
    names
}
