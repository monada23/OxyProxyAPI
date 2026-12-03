use super::path;
use serde_json::Value;

pub fn normalize(body: &mut Value) -> bool {
    let mut changed = false;
    if let Some(tools) = body.get_mut("tools").and_then(Value::as_array_mut) {
        for tool in tools {
            changed |= normalize_tool(tool, "");
        }
    }
    if let Some(items) = body.get_mut("input").and_then(Value::as_array_mut) {
        for item in items {
            if item.get("type").and_then(Value::as_str) == Some("additional_tools") {
                if let Some(tools) = item.get_mut("tools").and_then(Value::as_array_mut) {
                    for tool in tools {
                        changed |= normalize_tool(tool, "");
                    }
                }
            }
        }
    }
    changed
}

fn normalize_tool(tool: &mut Value, namespace: &str) -> bool {
    if tool.get("type").and_then(Value::as_str) == Some("namespace") {
        if !namespace.is_empty() {
            return false;
        }
        let Some(name) = tool
            .get("name")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
        else {
            return false;
        };
        return tool
            .get_mut("tools")
            .and_then(Value::as_array_mut)
            .is_some_and(|tools| {
                let mut changed = false;
                for tool in tools {
                    changed |= normalize_tool(tool, &name);
                }
                changed
            });
    }
    for key in ["function_declarations", "functionDeclarations"] {
        if let Some(tools) = tool.get_mut(key).and_then(Value::as_array_mut) {
            let mut changed = false;
            for tool in tools {
                changed |= normalize_tool(tool, namespace);
            }
            return changed;
        }
    }
    let mut name = tool.get("name").and_then(Value::as_str).unwrap_or("");
    let schema = [
        "parameters",
        "function.parameters",
        "input_schema",
        "parametersJsonSchema",
    ]
    .into_iter()
    .find(|p| path::get(tool, p).is_some_and(|v| v.is_object()));
    let Some(schema) = schema else {
        return false;
    };
    if schema == "function.parameters" && name.is_empty() {
        name = tool
            .pointer("/function/name")
            .and_then(Value::as_str)
            .unwrap_or("");
    }
    let qualified;
    if !namespace.is_empty() {
        qualified = format!("{namespace}__{name}");
        name = &qualified;
    }
    let name = name
        .trim()
        .strip_prefix("functions__")
        .or_else(|| name.trim().strip_prefix("collab__"))
        .unwrap_or(name.trim());
    let name = match name {
        "multi_agent_v1__wait_agent" | "collaboration__wait_agent" => "wait_agent",
        "collaboration__get_channels"
        | "collaboration__list_threads"
        | "collaboration__search_posts"
        | "collaboration__read_thread"
        | "collaboration__read_post" => name.strip_prefix("collaboration__").unwrap(),
        _ => name,
    };
    let fields: &[&str] = match name {
        "exec_command" => &["yield_time_ms", "max_output_tokens", "timeout_ms"],
        "write_stdin" => &["session_id", "yield_time_ms", "max_output_tokens"],
        "sleep" => &["duration_ms"],
        "wait_agent" => &["timeout_ms"],
        "wait" => &["yield_time_ms", "max_tokens"],
        "tool_search" | "get_channels" | "list_threads" | "search_posts" | "read_thread" => {
            if name == "tool_search" || name == "get_channels" {
                &["limit"]
            } else {
                &["limit", "max_chars_per_post"]
            }
        }
        "test_sync_tool" => &[
            "sleep_before_ms",
            "sleep_after_ms",
            "participants",
            "timeout_ms",
            "barrier.properties.participants",
            "barrier.properties.timeout_ms",
        ],
        "create_goal" => &["token_budget"],
        "read_post" | "history__read_item" => &["offset_chars", "limit_chars"],
        "memories__list" => &["max_results"],
        "memories__read" => &["line_offset", "max_lines"],
        "memories__search" => &["context_lines", "max_results"],
        "history__list_windows" | "history__search_contents" => &["limit"],
        "history__list_items" => &["limit", "max_chars_per_item"],
        "notes__list_files_by_prefix" => &["max_results"],
        "notes__read_file" => &[
            "start_line",
            "stop_line",
            "start_line.anyOf.0",
            "stop_line.anyOf.0",
        ],
        "notes__search_contents" => &["max_matches_per_file", "max_files"],
        "image_gen__imagegen" => &["num_last_images_to_include"],
        "web__run" => &[
            "search_query.items.properties.recency",
            "image_query.items.properties.recency",
            "open.items.properties.lineno",
            "click.items.properties.id",
            "screenshot.items.properties.pageno",
            "weather.items.properties.duration",
            "sports.items.properties.num_games",
        ],
        _ => return false,
    };
    let mut changed = false;
    for field in fields {
        let field = format!("{schema}.properties.{field}.type");
        let replacement = match path::get(tool, &field).as_deref() {
            Some(Value::String(value)) if value == "number" => Some(Value::from("integer")),
            Some(Value::Array(types)) if types.iter().any(|v| v == "number") => {
                let mut result = Vec::with_capacity(types.len());
                for value in types {
                    let value = if value == "number" {
                        "integer".to_owned()
                    } else {
                        value.as_str().map(str::to_owned).unwrap_or_else(|| {
                            if value.is_null() {
                                String::new()
                            } else {
                                value.to_string()
                            }
                        })
                    };
                    if !result.contains(&Value::from(value.clone())) {
                        result.push(Value::from(value));
                    }
                }
                Some(Value::Array(result))
            }
            _ => None,
        };
        if let Some(replacement) = replacement {
            changed |= path::write(tool, &field, Some(replacement)).unwrap_or(false);
        }
    }
    changed
}
