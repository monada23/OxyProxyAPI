use super::*;
use std::collections::HashSet;

const MUSE: &str = r#"{"type":"namespace","name":"muse","description":"Muse Code tool set.","tools":[{"type":"function","name":"submit_reminder_decision","description":"Submit this reminder child's explicit decision.","parameters":{"additionalProperties":false,"properties":{"advisory_text":{"description":"Short text to deliver to the main agent when reminding.","type":["null","string"]},"confidence":{"description":"Confidence in the decision.","enum":["low","medium","high"],"type":["null","string"]},"decision":{"enum":["remind","none"],"type":"string"},"priority":{"description":"Requested reminder priority.","enum":["low","normal","high"],"type":["null","string"]},"reason":{"description":"Brief reason for reminding or staying silent.","type":"string"},"skill_id":{"description":"The listed skill id to remind when needs_reminder is true.","type":["null","string"]},"visible_for_steps":{"description":"Requested ephemeral visibility length in main model steps.","maximum":8,"minimum":1,"type":["null","integer"]}},"required":["advisory_text","confidence","decision","priority","reason","skill_id","visible_for_steps"],"type":"object"},"strict":true}]}"#;

pub(super) fn retention(body: &mut Value, source: &Value) {
    if let Some(value) = source
        .get("prompt_cache_retention")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        body["prompt_cache_retention"] = json!(value);
    } else {
        body.as_object_mut()
            .unwrap()
            .remove("prompt_cache_retention");
    }
}
pub(super) fn strip_include(body: &mut Value) {
    if let Some(include) = body.get_mut("include").and_then(Value::as_array_mut) {
        include.retain(|v| {
            !matches!(
                v.as_str(),
                Some("output.encrypted_content" | "web_search_call.results")
            )
        });
    }
}
fn meta_signature(signature: &str, native: bool, router: bool) -> Option<String> {
    if signature.trim() != signature {
        return None;
    }
    let normalized = crate::translate::common::signature::normalize_meta(signature)?;
    if let Some((raw, _)) = normalized.split_once('.') {
        if native {
            return None;
        }
        if !router {
            return Some(raw.into());
        }
    }
    Some(normalized)
}
pub(super) fn sanitize_reasoning(body: &mut Value, base: &str) {
    let host = url::Url::parse(base)
        .ok()
        .and_then(|u| u.host_str().map(str::to_owned))
        .unwrap_or_default()
        .to_lowercase();
    let native = host.is_empty() || host == "api.meta.ai" || host.ends_with(".meta.ai");
    let router = host == "openrouter.ai" || host.ends_with(".openrouter.ai");
    let strip = body.get("store") != Some(&Value::Bool(true));
    for item in body
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if item.get("type").and_then(Value::as_str).map(str::trim) != Some("reasoning") {
            continue;
        }
        if let Some(parts) = item
            .get("content")
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
        {
            if item
                .get("summary")
                .and_then(Value::as_array)
                .is_none_or(|a| {
                    a.is_empty()
                        || a.iter().all(|p| {
                            p.get("text")
                                .and_then(Value::as_str)
                                .is_none_or(|s| s.trim().is_empty())
                        })
                })
            {
                let summary = parts
                    .iter()
                    .filter(|p| p.get("type").and_then(Value::as_str) == Some("reasoning_text"))
                    .filter_map(|p| p.get("text").and_then(Value::as_str))
                    .filter(|s| !s.is_empty())
                    .map(|s| json!({"type":"summary_text","text":s}))
                    .collect::<Vec<_>>();
                if !summary.is_empty() {
                    item["summary"] = json!(summary);
                }
            }
            item["content"] = json!([]);
        }
        let signature = item
            .get("encrypted_content")
            .and_then(Value::as_str)
            .and_then(|s| meta_signature(s, native, router));
        if let Some(signature) = signature {
            item["encrypted_content"] = json!(signature);
        } else {
            item.as_object_mut().unwrap().remove("encrypted_content");
            if strip {
                item.as_object_mut().unwrap().remove("id");
            }
        }
    }
}

pub(super) fn normalize_tools(body: &mut Value, headers: &HeaderMap) {
    let codex = headers
        .get(http::header::USER_AGENT)
        .and_then(|h| h.to_str().ok())
        .is_some_and(|s| s.to_lowercase().contains("codex"));
    if let Some(tools) = body.get_mut("tools").and_then(Value::as_array_mut) {
        normalize_array(tools, "", codex);
    }
    for item in body
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if item["type"] == "additional_tools" {
            if let Some(tools) = item.get_mut("tools").and_then(Value::as_array_mut) {
                normalize_array(tools, "", codex);
            }
        }
    }
    if let Some(tools) = body
        .get_mut("tools")
        .and_then(Value::as_array_mut)
        .filter(|a| !a.is_empty())
    {
        if !tools
            .iter()
            .any(|t| t["type"] == "namespace" && t["name"] == "muse")
        {
            tools.push(serde_json::from_str(MUSE).expect("static Muse namespace"));
        }
    }
}
fn normalize_array(tools: &mut Vec<Value>, namespace: &str, codex: bool) {
    for tool in tools {
        if tool["type"] == "namespace" {
            let ns = tool["name"].as_str().unwrap_or("").to_owned();
            let key = if tool.get("tools").is_some() {
                "tools"
            } else {
                "children"
            };
            if let Some(children) = tool.get_mut(key).and_then(Value::as_array_mut) {
                normalize_array(children, &ns, codex);
            }
            continue;
        }
        if tool["type"] == "web_search" {
            tool.as_object_mut().unwrap().remove("search_content_types");
        }
        let name = tool["name"]
            .as_str()
            .or_else(|| tool.pointer("/function/name").and_then(Value::as_str))
            .unwrap_or("")
            .to_owned();
        if codex {
            let full = if namespace.is_empty() {
                name
            } else {
                format!("{namespace}__{name}")
            };
            let targets = integer_fields(&full);
            for key in ["parameters", "input_schema"] {
                if let Some(schema) = tool.get_mut(key) {
                    integer_types(schema, targets);
                }
            }
            if let Some(function) = tool
                .get_mut("function")
                .and_then(|f| f.get_mut("parameters"))
            {
                integer_types(function, targets);
            }
        }
    }
}
fn integer_fields(name: &str) -> &'static [&'static str] {
    let name = name
        .strip_prefix("functions__")
        .or_else(|| name.strip_prefix("collab__"))
        .unwrap_or(name);
    match name {
        "exec_command" => &["yield_time_ms", "max_output_tokens", "timeout_ms"],
        "write_stdin" => &["session_id", "yield_time_ms", "max_output_tokens"],
        "sleep" => &["duration_ms"],
        "wait_agent" | "multi_agent_v1__wait_agent" | "collaboration__wait_agent" => {
            &["timeout_ms"]
        }
        "wait" => &["yield_time_ms", "max_tokens"],
        "tool_search" => &["limit"],
        "test_sync_tool" => &[
            "sleep_before_ms",
            "sleep_after_ms",
            "participants",
            "timeout_ms",
            "barrier.properties.participants",
            "barrier.properties.timeout_ms",
        ],
        "create_goal" => &["token_budget"],
        "get_channels" | "collaboration__get_channels" => &["limit"],
        "list_threads"
        | "search_posts"
        | "read_thread"
        | "collaboration__list_threads"
        | "collaboration__search_posts"
        | "collaboration__read_thread" => &["limit", "max_chars_per_post"],
        "read_post" | "collaboration__read_post" => &["offset_chars", "limit_chars"],
        "memories__list" => &["max_results"],
        "memories__read" => &["line_offset", "max_lines"],
        "memories__search" => &["context_lines", "max_results"],
        "history__list_windows" | "history__search_contents" => &["limit"],
        "history__list_items" => &["limit", "max_chars_per_item"],
        "history__read_item" => &["offset_chars", "limit_chars"],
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
        _ => &[],
    }
}
fn integer_types(schema: &mut Value, fields: &[&str]) {
    for field in fields {
        let pointer = format!("/properties/{}/type", field.replace('.', "/"));
        if let Some(value) = schema.pointer_mut(&pointer) {
            if value == "number" {
                *value = json!("integer");
            } else if let Some(types) = value.as_array_mut() {
                let mut seen = HashSet::new();
                for ty in types.iter_mut() {
                    if ty == "number" {
                        *ty = json!("integer");
                    }
                }
                types.retain(|ty| seen.insert(ty.to_string()));
            }
        }
    }
}

pub(super) fn summary_payload(payload: &Bytes) -> Result<Bytes, ExecutionError> {
    let mut body: Value = serde_json::from_slice(payload)
        .map_err(|e| error(StatusCode::BAD_REQUEST, e.to_string()))?;
    let mut input = match &body["input"] {
        Value::Array(items) => items
            .iter()
            .filter(|i| {
                !matches!(
                    i["type"].as_str().map(str::trim),
                    Some("compaction_trigger" | "configuration_update" | "additional_tools")
                )
            })
            .cloned()
            .collect::<Vec<_>>(),
        Value::String(s) if !s.is_empty() => {
            vec![json!({"type":"message","role":"user","content":[{"type":"input_text","text":s}]})]
        }
        _ => vec![],
    };
    input.push(json!({"type":"message","role":"user","content":[{"type":"input_text","text":"Please provide a concise and comprehensive summary of the preceding conversation and task progress so far, including user goals, key findings, actions taken, and current status, so that work can continue smoothly."}]}));
    body["input"] = json!(input);
    for key in [
        "type",
        "event_id",
        "stream",
        "tool_choice",
        "previous_response_id",
        "parallel_tool_calls",
        "truncation",
        "metadata",
        "text",
        "tools",
        "additional_tools",
    ] {
        body.as_object_mut().unwrap().remove(key);
    }
    body["stream"] = json!(false);
    Ok(Bytes::from(body.to_string()))
}
pub(super) fn compaction_response(
    model: &str,
    response: &Value,
    stream: bool,
) -> Result<Bytes, ExecutionError> {
    if response["status"] != "completed"
        || ["incomplete_details", "error"]
            .iter()
            .any(|key| response.get(key).is_some_and(|v| !v.is_null()))
        || response["output"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|item| {
                item.get("status")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty() && s != "completed")
            })
    {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "compaction summary response did not complete",
        ));
    }
    let text = response["output"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|i| i["content"].as_array().into_iter().flatten())
        .filter(|p| matches!(p["type"].as_str(), Some("output_text" | "text")))
        .filter_map(|p| p["text"].as_str())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    if text.is_empty() {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "no summary text found in upstream response",
        ));
    }
    let capsule = crate::providers::claude::compaction::seal(&text, model)?;
    let id = format!("resp_ag_compact_{}", uuid::Uuid::new_v4());
    let now = chrono::Utc::now().timestamp();
    let item = json!({"type":"compaction","status":"completed","id":format!("cmp_ag_compact_{}",uuid::Uuid::new_v4()),"encrypted_content":capsule});
    let n = |pointer: &str| {
        response
            .pointer(pointer)
            .and_then(Value::as_i64)
            .unwrap_or(0)
    };
    let mut value = json!({"object":"response.compaction","status":"completed","id":id,"created_at":now,"model":model,"output":[item],"usage":{"input_tokens_details":{"cached_tokens":n("/usage/input_tokens_details/cached_tokens")},"output_tokens_details":{"reasoning_tokens":n("/usage/output_tokens_details/reasoning_tokens")},"input_tokens":n("/usage/input_tokens"),"output_tokens":n("/usage/output_tokens"),"total_tokens":n("/usage/total_tokens")}});
    if !stream {
        return Ok(Bytes::from(value.to_string()));
    }
    value["object"] = json!("response");
    value["background"] = json!(false);
    value["error"] = Value::Null;
    value["completed_at"] = json!(now);
    let created = json!({"object":"response","status":"in_progress","background":false,"error":null,"output":[],"id":id,"created_at":now,"model":model});
    let mut pending = item.clone();
    pending["status"] = json!("in_progress");
    let mut output = String::new();
    for (sequence, (name, mut event)) in [
        ("response.created", json!({"response":created})),
        ("response.in_progress", json!({"response":created})),
        (
            "response.output_item.added",
            json!({"output_index":0,"item":pending}),
        ),
        (
            "response.output_item.done",
            json!({"output_index":0,"item":item}),
        ),
        ("response.completed", json!({"response":value})),
    ]
    .into_iter()
    .enumerate()
    {
        event["type"] = json!(name);
        event["sequence_number"] = json!(sequence);
        output.push_str(&format!("event: {name}\ndata: {event}\n\n"));
    }
    Ok(output.into())
}
