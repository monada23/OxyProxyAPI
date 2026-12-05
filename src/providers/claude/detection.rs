// Native-client recognition follows the pinned Claude Code wire contracts, not UA branding.
use http::HeaderMap;
use serde_json::Value;
use std::collections::HashSet;

fn header<'a>(headers: &'a HeaderMap, key: &str) -> &'a str {
    headers.get(key).and_then(|v| v.to_str().ok()).unwrap_or("")
}
fn text(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}
fn array(v: &Value) -> &[Value] {
    v.as_array().map_or(&[], Vec::as_slice)
}
fn keys(v: &Value, expected: &[&str]) -> bool {
    v.as_object()
        .is_some_and(|v| v.keys().map(String::as_str).eq(expected.iter().copied()))
}
fn semver(raw: &str) -> Option<[u64; 3]> {
    let parts: Vec<_> = raw.split('.').collect();
    if parts.len() != 3
        || parts
            .iter()
            .any(|s| s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    Some([
        parts[0].parse().ok()?,
        parts[1].parse().ok()?,
        parts[2].parse().ok()?,
    ])
}
fn user_agent(raw: &str) -> Option<([u64; 3], String)> {
    if raw.chars().any(|c| (c < ' ' && c != '\t') || c == '\x7f') {
        return None;
    }
    let (prefix, comment) = raw.trim().split_once('(')?;
    if prefix == prefix.trim() {
        return None;
    }
    let version = semver(prefix.trim().strip_prefix("claude-cli/")?)?;
    let comment = comment.strip_suffix(')')?;
    if comment.contains(['(', ')']) {
        return None;
    }
    let mut fields = comment.split(',');
    if !fields.next()?.eq_ignore_ascii_case("external") {
        return None;
    }
    let entrypoint = fields.next()?.trim().to_lowercase();
    if entrypoint.is_empty() {
        return None;
    }
    let mut seen = HashSet::new();
    for field in fields {
        let (name, value) = field.trim().split_once('/')?;
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
            || value.trim().is_empty()
            || !seen.insert(name.to_lowercase())
        {
            return None;
        }
        if name.eq_ignore_ascii_case("agent-sdk") && semver(value).is_none() {
            return None;
        }
    }
    Some((version, entrypoint))
}
fn configured<'a>(config: &'a Value, key: &str, default: &'a str) -> &'a str {
    config["claude-header-defaults"][key]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(default)
}
fn identity(body: &Value) -> Option<Value> {
    let id: Value = serde_json::from_str(body.pointer("/metadata/user_id")?.as_str()?).ok()?;
    let device = id["device_id"].as_str()?;
    if device.len() != 64
        || !device
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || uuid::Uuid::parse_str(id["session_id"].as_str()?).is_err()
    {
        return None;
    }
    if let Some(account) = id.get("account_uuid").filter(|v| !v.is_null()) {
        let account = account.as_str()?;
        if !account.is_empty() && uuid::Uuid::parse_str(account).is_err() {
            return None;
        }
    }
    Some(id)
}
fn billing_cch(s: &str) -> bool {
    s.split_once(" cch=").is_some_and(|(_, tail)| {
        tail.as_bytes().get(5) == Some(&b';')
            && tail.as_bytes()[..5]
                .iter()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b))
    })
}
fn billing_identity(body: &Value, entrypoint: &str) -> bool {
    let system = array(&body["system"]);
    if system.len() < 2 {
        return false;
    }
    let billing = text(&system[0]["text"]);
    billing.starts_with("x-anthropic-billing-header:")
        && billing.contains("cc_version=")
        && billing.contains(&format!("cc_entrypoint={entrypoint}"))
        && (!billing.contains(" cch=") || billing_cch(billing))
        && matches!(
            text(&system[1]["text"]).trim(),
            "You are Claude Code, Anthropic's official CLI for Claude."
                | "You are Claude Code, Anthropic's official CLI for Claude, running within the Claude Agent SDK."
                | "You are a Claude agent, built on Anthropic's Claude Agent SDK."
        )
}
fn session(headers: &HeaderMap, body: &Value, id: &Value, ordered: bool) -> bool {
    keys(&body["metadata"], &["user_id"])
        && if ordered {
            (keys(id, &["device_id", "account_uuid", "session_id"])
                || keys(
                    id,
                    &[
                        "device_id",
                        "account_uuid",
                        "session_id",
                        "parent_session_id",
                    ],
                ))
                && header(headers, "x-claude-code-session-id") == text(&id["session_id"])
        } else {
            id.as_object().is_some_and(|m| {
                m.len() >= 3
                    && m.keys().all(|k| {
                        matches!(
                            k.as_str(),
                            "device_id" | "account_uuid" | "session_id" | "parent_session_id"
                        )
                    })
            }) && header(headers, "x-claude-code-session-id") == text(&id["session_id"])
        }
}
fn helper_headers(headers: &HeaderMap, config: &Value, legacy: bool) -> bool {
    for (key, want) in [
        ("accept", "application/json"),
        ("content-type", "application/json"),
        ("x-stainless-lang", "js"),
        ("x-stainless-runtime", "node"),
        ("x-stainless-retry-count", "0"),
        ("x-stainless-timeout", "600"),
        ("anthropic-version", "2023-06-01"),
        ("anthropic-dangerous-direct-browser-access", "true"),
        ("accept-encoding", "gzip, deflate, br, zstd"),
    ] {
        if header(headers, key) != want {
            return false;
        }
    }
    if [
        "x-stainless-package-version",
        "x-stainless-runtime-version",
        "x-stainless-os",
        "x-stainless-arch",
    ]
    .iter()
    .any(|k| header(headers, k).is_empty())
        || !header(headers, "x-stainless-async").is_empty()
    {
        return false;
    }
    let request_id = header(headers, "x-client-request-id");
    if !request_id.is_empty() && uuid::Uuid::parse_str(request_id).is_err() {
        return false;
    }
    let package = header(headers, "x-stainless-package-version");
    let runtime = header(headers, "x-stainless-runtime-version");
    let baseline_package = configured(config, "package-version", "0.128.0");
    let baseline_runtime = configured(config, "runtime-version", "v26.12.1");
    if legacy {
        return package == baseline_package
            && runtime == baseline_runtime
            && user_agent(header(headers, "user-agent"))
                .zip(user_agent(configured(
                    config,
                    "user-agent",
                    "claude-cli/2.1.321 (external, cli)",
                )))
                .is_some_and(|(a, b)| a.0 == b.0);
    }
    semver(package)
        .zip(semver(baseline_package))
        .is_some_and(|(a, b)| a >= b)
        && runtime
            .strip_prefix('v')
            .and_then(semver)
            .zip(baseline_runtime.strip_prefix('v').and_then(semver))
            .is_some_and(|(a, b)| a >= b)
}
fn title_schema(body: &Value, strict: bool) -> bool {
    let config = &body["output_config"];
    let format = &config["format"];
    let schema = &format["schema"];
    format["type"] == "json_schema"
        && schema["type"] == "object"
        && schema["properties"]["title"]["type"] == "string"
        && schema["required"] == serde_json::json!(["title"])
        && schema["additionalProperties"] == false
        && (!strict
            || (keys(config, &["format"])
                && keys(format, &["type", "schema"])
                && keys(
                    schema,
                    &["type", "properties", "required", "additionalProperties"],
                )
                && keys(&schema["properties"], &["title"])
                && keys(&schema["properties"]["title"], &["type"])))
}
fn helper_shape(body: &Value) -> u8 {
    if body["model"] != "claude-haiku-4-5-20251001"
        || !body["max_tokens"].is_number()
        || array(&body["messages"]).len() != 1
    {
        return 0;
    }
    let message = &body["messages"][0];
    if !keys(message, &["role", "content"]) || message["role"] != "user" {
        return 0;
    }
    if keys(body, &["model", "max_tokens", "messages", "metadata"])
        && body["max_tokens"].to_string() == "1"
        && message["content"].is_string()
    {
        return 1;
    }
    if keys(
        body,
        &[
            "model",
            "max_tokens",
            "messages",
            "metadata",
            "output_config",
        ],
    ) && body["max_tokens"].to_string() == "80"
        && message["content"].is_string()
        && keys(&body["output_config"], &["format"])
        && keys(&body["output_config"]["format"], &["type", "schema"])
        && body["output_config"]["format"]["type"] == "json_schema"
        && keys(&body["output_config"]["format"]["schema"], &["type"])
        && body["output_config"]["format"]["schema"]["type"] == "object"
    {
        return 3;
    }
    let system = array(&body["system"]);
    if keys(
        body,
        &[
            "model",
            "messages",
            "system",
            "tools",
            "metadata",
            "max_tokens",
            "thinking",
            "temperature",
            "output_config",
            "stream",
        ],
    ) && array(&message["content"]).len() == 1
        && keys(&message["content"][0], &["type", "text"])
        && message["content"][0]["type"] == "text"
        && system.len() == 3
        && system
            .iter()
            .all(|p| keys(p, &["type", "text"]) && p["type"] == "text")
        && text(&system[0]["text"]).starts_with("x-anthropic-billing-header:")
        && billing_cch(text(&system[0]["text"]))
        && text(&system[1]["text"]).starts_with("You are Claude Code")
        && body["tools"] == serde_json::json!([])
        && keys(&body["thinking"], &["type"])
        && body["thinking"]["type"] == "disabled"
        && title_schema(body, true)
        && body["max_tokens"].to_string() == "32000"
        && body["temperature"].to_string() == "1"
        && body["stream"] == true
    {
        return 2;
    }
    0
}
pub fn confirmed(headers: &HeaderMap, body: &Value, count: bool, config: &Value) -> bool {
    let Some((version, entrypoint)) = user_agent(header(headers, "user-agent")) else {
        return false;
    };
    let Some((baseline, _)) = user_agent(configured(
        config,
        "user-agent",
        "claude-cli/2.1.321 (external, cli)",
    )) else {
        return false;
    };
    if version[..2] != baseline[..2]
        || version[2] < baseline[2]
        || !matches!(header(headers, "x-app"), "cli" | "cli-bg")
    {
        return false;
    }
    if !matches!(
        entrypoint.as_str(),
        "cli" | "sdk-cli" | "sdk-ts" | "claude-vscode"
    ) && !array(&config["claude-header-defaults"]["native-entrypoints"])
        .iter()
        .any(|v| text(v).trim().eq_ignore_ascii_case(&entrypoint))
    {
        return false;
    }
    let betas = headers
        .get_all("anthropic-beta")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>();
    let id = identity(body);
    if betas.contains(&"claude-code-20250219") {
        return count || id.is_some();
    }
    if count {
        return false;
    }
    let Some(id) = id else {
        return false;
    };
    if body["model"] == "claude-haiku-5-5"
        && helper_headers(headers, config, false)
        && session(headers, body, &id, false)
        && body["max_tokens"].is_number()
        && array(&body["messages"]).len() == 1
        && body["messages"][0]["role"] == "user"
        && billing_identity(body, &entrypoint)
        && [
            "interleaved-thinking-2025-05-14",
            "thinking-token-count-2026-05-13",
            "context-management-2025-06-27",
        ]
        .iter()
        .all(|b| betas.contains(b))
    {
        let tools = &body["tools"];
        return tools.is_array()
            && ((array(tools).is_empty() && title_schema(body, false))
                || (array(tools).len() == 1
                    && tools[0]["name"] == "web_search"
                    && text(&tools[0]["type"]).starts_with("web_search_")));
    }
    if entrypoint != "cli"
        || !helper_headers(headers, config, true)
        || !session(headers, body, &id, true)
    {
        return false;
    }
    let shape = helper_shape(body);
    for (redact, tail, expected) in [
        (true, "", 1),
        (false, "", 1),
        (
            true,
            "advisor-tool-2026-03-01,structured-outputs-2025-12-15,cache-diagnosis-2026-04-07",
            2,
        ),
        (
            true,
            "structured-outputs-2025-12-15,fallback-credit-2026-06-01",
            2,
        ),
        (true, "structured-outputs-2025-12-15", 2),
        (false, "structured-outputs-2025-12-15", 2),
        (
            true,
            "structured-outputs-2025-12-15,server-side-fallback-2026-06-01,fallback-credit-2026-06-01,cache-diagnosis-2026-04-07",
            3,
        ),
    ] {
        let mut profile = vec!["oauth-2025-04-20", "interleaved-thinking-2025-05-14"];
        if redact {
            profile.push("redact-thinking-2026-02-12");
        }
        profile.extend([
            "thinking-token-count-2026-05-13",
            "context-management-2025-06-27",
            "prompt-caching-scope-2026-01-05",
        ]);
        if !tail.is_empty() {
            profile.extend(tail.split(','));
        }
        if shape == expected && betas == profile {
            return true;
        }
    }
    false
}
pub fn probe(body: &Value) -> bool {
    if body["max_tokens"].as_i64() != Some(1) || !array(&body["tools"]).is_empty() {
        return false;
    }
    let messages = array(&body["messages"]);
    if messages.is_empty() {
        return true;
    }
    if messages.len() != 1 || messages[0]["role"] != "user" {
        return false;
    }
    let content = &messages[0]["content"];
    if let Some(s) = content.as_str() {
        return matches!(s.trim(), "quota" | "test" | "." | "probe");
    }
    let parts: Vec<_> = array(content)
        .iter()
        .filter(|p| !text(&p["text"]).trim().contains("<system-reminder>"))
        .collect();
    parts.len() == 1
        && (matches!(
            text(&parts[0]["text"]).trim(),
            "quota" | "test" | "." | "probe"
        ) || (text(&parts[0]["text"]).trim() == "Hi"
            && parts[0].get("cache_control").is_some()))
}
pub fn helper(body: &Value) -> bool {
    let matches = |s: &str, session: bool| {
        [
            "Return a short title",
            "naming a coding session",
            "Write the title in the predominant language",
        ]
        .iter()
        .any(|p| s.contains(p))
            || (session && s.contains("<session>"))
    };
    let title_schema = body.pointer("/output_config/format/schema/properties");
    if title_schema.is_some_and(|v| {
        !v.as_object()
            .is_some_and(|v| v.len() == 1 && v.contains_key("title"))
    }) {
        return false;
    }
    let any = title_schema.is_some();
    let content_matches = |v: &Value| {
        matches(text(v), any) || array(v).iter().any(|p| matches(text(&p["text"]), any))
    };
    content_matches(&body["system"])
        || array(&body["messages"])
            .iter()
            .filter(|m| any || m["role"] == "system")
            .any(|m| content_matches(&m["content"]))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn native_detection_and_probes_match_go() {
        let fixtures: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/claude/detection.json"
        ))
        .unwrap();
        for fixture in fixtures.as_array().unwrap() {
            let mut headers = HeaderMap::new();
            for (name, values) in fixture["headers"].as_object().into_iter().flatten() {
                for value in values.as_array().unwrap() {
                    headers.append(
                        http::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                        http::HeaderValue::from_str(value.as_str().unwrap()).unwrap(),
                    );
                }
            }
            assert_eq!(
                confirmed(
                    &headers,
                    &fixture["body"],
                    fixture["count"].as_bool().unwrap(),
                    &Value::Null
                ),
                fixture["confirmed"],
                "{}",
                fixture["name"]
            );
            assert_eq!(
                probe(&fixture["body"]),
                fixture["probe"],
                "{}",
                fixture["name"]
            );
            assert_eq!(
                probe(&fixture["body"]) || helper(&fixture["body"]),
                fixture["helper"],
                "{}",
                fixture["name"]
            );
        }
    }
}
