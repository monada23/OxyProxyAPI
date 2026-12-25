use http::HeaderMap;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

pub(super) async fn prepare(
    value: &mut Value,
    headers: &HeaderMap,
    optimized: bool,
    orphan_enabled: bool,
    state: &crate::http::public::state::PublicState,
    public: &crate::http::public::request::PublicRequest,
    templates: &[Value],
    cancel: &CancellationToken,
) -> bool {
    let mut changed = false;
    if optimized && is_codex_client(headers) {
        let spawn_tools = tool_paths(value, &["spawn_agent"]);
        for path in tool_paths(value, &["spawn_agent", "send_message", "followup_task"]) {
            if let Some(tool) = value.pointer_mut(&json_pointer(&path))
                && let Some(message) = tool.pointer_mut("/parameters/properties/message")
                && let Some(properties) = message.as_object_mut()
            {
                changed |= properties.remove("encrypted").is_some();
            }
        }
        let conflict = tool_paths(value, &[]).iter().any(|path| {
            value
                .pointer(&json_pointer(path))
                .and_then(|tool| tool["name"].as_str())
                .map(str::trim)
                .is_some_and(|name| {
                    name == "collaboration-optimize"
                        || name.starts_with("collaboration-optimize__")
                        || name.starts_with("collaboration-optimize.")
                })
        });
        if !spawn_tools.is_empty() && !conflict {
            let models = super::spawn_models::markdown(state, public, templates, cancel).await;
            if !models.is_empty() {
                for path in spawn_tools {
                    if let Some(tool) = value.pointer_mut(&json_pointer(&path))
                        && let Some(description) = tool.get("description").and_then(Value::as_str)
                    {
                        let rewritten = super::spawn_models::replace(description, &models);
                        if rewritten != description {
                            tool["description"] = json!(rewritten);
                            changed = true;
                        }
                    }
                }
            }
        }
    }
    if orphan_enabled
        && headers
            .get("x-openai-subagent")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.eq_ignore_ascii_case("collab_spawn"))
    {
        changed |= rewrite_orphans(value);
    }
    changed
}

pub(super) fn is_codex_client(headers: &HeaderMap) -> bool {
    let Some(ua) = headers
        .get(http::header::USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
    else {
        return false;
    };
    [
        "Codex Desktop/",
        "codex-tui/",
        "codex_cli_rs/",
        "codex_exec/",
    ]
    .iter()
    .any(|prefix| ua.starts_with(prefix))
        || ua == "codex_cli_rs"
}

fn tool_paths(value: &Value, names: &[&str]) -> Vec<String> {
    let mut paths = Vec::new();
    collect_tools(value.get("tools"), "tools", names, &mut paths);
    if let Some(input) = value.get("input").and_then(Value::as_array) {
        for (index, item) in input.iter().enumerate() {
            if item.get("type").and_then(Value::as_str).map(str::trim) == Some("additional_tools") {
                collect_tools(
                    item.get("tools"),
                    &format!("input.{index}.tools"),
                    names,
                    &mut paths,
                );
            }
        }
    }
    paths
}

fn collect_tools(tools: Option<&Value>, path: &str, names: &[&str], paths: &mut Vec<String>) {
    if let Some(tools) = tools.and_then(Value::as_array) {
        for (index, tool) in tools.iter().enumerate() {
            let item_path = format!("{path}.{index}");
            if names.is_empty() {
                paths.push(item_path.clone());
            }
            match tool.get("type").and_then(Value::as_str).map(str::trim) {
                Some("function")
                    if !names.is_empty()
                        && tool
                            .get("name")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .is_some_and(|name| names.contains(&name)) =>
                {
                    paths.push(item_path)
                }
                Some("namespace") => {
                    collect_tools(
                        tool.get("tools"),
                        &format!("{item_path}.tools"),
                        names,
                        paths,
                    );
                }
                _ => {}
            }
        }
    }
}

fn json_pointer(path: &str) -> String {
    format!(
        "/{}",
        path.split('.')
            .map(|part| part.replace('~', "~0").replace('/', "~1"))
            .collect::<Vec<_>>()
            .join("/")
    )
}

fn rewrite_orphans(value: &mut Value) -> bool {
    let Some(items) = value.get_mut("input").and_then(Value::as_array_mut) else {
        return false;
    };
    let mut calls = std::collections::HashMap::<String, usize>::new();
    for item in items.iter() {
        if item["type"] == "function_call"
            && let Some(id) = item["call_id"].as_str().filter(|id| !id.trim().is_empty())
        {
            *calls.entry(id.to_owned()).or_default() += 1;
        }
    }
    let mut changed = false;
    for item in items {
        if item["type"] != "function_call_output" {
            continue;
        }
        if let Some(id) = item["call_id"].as_str().filter(|id| !id.trim().is_empty())
            && let Some(count) = calls.get_mut(id)
            && *count > 0
        {
            *count -= 1;
            continue;
        }
        let label = match (item["namespace"].as_str(), item["name"].as_str()) {
            (Some("codex_app"), Some("create_thread")) => "codex_app__create_thread",
            (Some("codex_app"), Some("send_message_to_thread")) => {
                "codex_app__send_message_to_thread"
            }
            _ => continue,
        };
        let output = match &item["output"] {
            Value::String(text) => text.clone(),
            Value::Null if item.get("output").is_none() => String::new(),
            other => other.to_string(),
        };
        *item = json!({"type":"message","role":"user","content":[{"type":"input_text","text":format!("Tool output from {label}:\n{output}")}]});
        changed = true;
    }
    changed
}
