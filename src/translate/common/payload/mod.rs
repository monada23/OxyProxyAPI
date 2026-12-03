mod path;
mod replace;
mod tools;

use super::thinking::parse_suffix;
use crate::{core::CredentialSnapshot, registry::catalog::Catalogs};
use http::HeaderMap;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

pub struct PayloadInput<'a> {
    pub config: &'a Value,
    pub model: &'a str,
    pub requested_model: &'a str,
    pub source_model_ids: &'a [&'a str],
    pub protocol: &'a str,
    pub source_protocol: &'a str,
    pub target_executor: &'a str,
    pub root: &'a str,
    pub original: Option<&'a Value>,
    pub request_path: &'a str,
    pub headers: &'a HeaderMap,
    pub credential: Option<&'a CredentialSnapshot>,
    pub catalogs: &'a Catalogs,
    pub tracked_paths: &'a [&'a str],
}

#[derive(Default)]
pub struct PayloadChanges {
    pub changed: bool,
    pub touched: HashSet<String>,
}

pub fn apply(body: &mut Value, input: PayloadInput<'_>) -> PayloadChanges {
    let mut changes = PayloadChanges::default();
    let codex = matches!(
        input.target_executor.trim().to_lowercase().as_str(),
        "codex" | "codex-websockets" | "codex_websockets"
    );
    if !codex
        && input
            .headers
            .get_all("user-agent")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .find(|v| !v.trim().is_empty())
            .is_some_and(|v| v.to_lowercase().contains("codex"))
    {
        changes.changed |= tools::normalize(body);
    }
    let mode = input.config.get("disable-image-generation");
    let strip = mode.is_some_and(|v| v == true || v == "all")
        || (mode == Some(&Value::from("chat"))
            && !["/images/generations", "/images/edits"]
                .iter()
                .any(|suffix| input.request_path.trim().ends_with(suffix)));
    let tools_path = full(input.root, "tools");
    let choice_path = full(input.root, "tool_choice");
    let mut stripped_choice = false;
    if strip {
        if let Some(tools) = path::get(body, &tools_path).and_then(|v| v.as_array().cloned()) {
            if tools
                .iter()
                .any(|tool| tool.get("type").and_then(Value::as_str) == Some("image_generation"))
            {
                let filtered = tools
                    .into_iter()
                    .filter(|tool| {
                        tool.get("type").and_then(Value::as_str) != Some("image_generation")
                    })
                    .collect();
                changes.changed |=
                    path::write(body, &tools_path, Some(Value::Array(filtered))).unwrap_or(false);
            }
        }
        if path::get(body, &choice_path).is_some_and(|v| choice_is_image(&v)) {
            stripped_choice = path::write(body, &choice_path, None).unwrap_or(false);
            changes.changed |= stripped_choice;
        }
    }
    let Some(rules) = input.config.get("payload") else {
        return changes;
    };
    let mut models = Vec::with_capacity(3 + input.source_model_ids.len());
    for candidate in [
        input.model.trim(),
        parse_suffix(input.requested_model.trim()).model,
        input.requested_model.trim(),
    ] {
        if !candidate.is_empty()
            && !models
                .iter()
                .any(|v: &&str| v.eq_ignore_ascii_case(candidate))
        {
            models.push(candidate);
        }
    }
    for candidate in input.source_model_ids {
        let candidate = candidate.trim();
        if !candidate.is_empty() && !models.contains(&candidate) {
            models.push(candidate);
        }
    }
    if models.is_empty() {
        return changes;
    }
    let original_tools = input
        .original
        .and_then(|original| path::get(original, &tools_path));
    let had_empty_tools = original_tools
        .as_deref()
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty);
    let mut auto_image = if codex
        && mode.is_none_or(|v| v == false || v == "off")
        && input.original.is_some()
        && !original_tools
            .as_deref()
            .and_then(Value::as_array)
            .is_some_and(|tools| {
                tools.iter().any(|tool| {
                    tool.get("type").and_then(Value::as_str) == Some("image_generation")
                })
            }) {
        path::get(body, &tools_path).and_then(|v| {
            v.as_array().and_then(|tools| {
                tools.iter().rposition(|tool| {
                    tool.get("type").and_then(Value::as_str) == Some("image_generation")
                })
            })
        })
    } else {
        None
    };
    let mut user_choice = false;
    let mut defaults = HashSet::new();
    let mut created = HashSet::new();
    let mut array_lengths = HashMap::new();
    for stage in [
        "default",
        "default-raw",
        "override",
        "override-raw",
        "replace",
        "filter",
    ] {
        let Some(stage_rules) = rules.get(stage).and_then(Value::as_array) else {
            continue;
        };
        for rule in stage_rules {
            if !matches_rule(body, rule, &input, &models) {
                continue;
            }
            if stage == "replace" {
                for changed_path in replace::apply(body, rule, input.protocol, input.root) {
                    changes.changed = true;
                    note_write(
                        &changed_path,
                        &input,
                        &mut changes,
                        &tools_path,
                        &choice_path,
                        &mut auto_image,
                        &mut user_choice,
                    );
                }
                continue;
            }
            if stage == "filter" {
                let Some(params) = rule.get("params").and_then(Value::as_array) else {
                    continue;
                };
                for name in params.iter().filter_map(Value::as_str) {
                    for resolved in path::resolve(body, &full(input.root, name), false)
                        .into_iter()
                        .rev()
                    {
                        let changed = path::write(body, &resolved, None).unwrap_or(false);
                        changes.changed |= changed;
                        for tracked in input.tracked_paths {
                            if targets(&resolved, tracked.trim()) {
                                changes.touched.insert((*tracked).into());
                            }
                        }
                        if changed && targets(&resolved, &tools_path) {
                            if resolved == tools_path {
                                auto_image = None;
                            } else if let Some(rest) =
                                resolved.strip_prefix(&format!("{tools_path}."))
                            {
                                if let Ok(index) = rest.parse::<usize>() {
                                    auto_image = auto_image.and_then(|old| {
                                        if old == index {
                                            None
                                        } else {
                                            Some(old - usize::from(index < old))
                                        }
                                    });
                                }
                            }
                        }
                    }
                }
                continue;
            }
            let Some(params) = rule.get("params").and_then(Value::as_object) else {
                continue;
            };
            for (name, configured) in params {
                let full_path = full(input.root, name);
                if full_path.is_empty() {
                    continue;
                }
                for resolved in path::resolve(body, &full_path, false) {
                    if stage.starts_with("default") {
                        let exists = if let Some(original) = input.original {
                            path::get(original, &resolved).is_some()
                        } else if stripped_choice && resolved == choice_path {
                            true
                        } else {
                            let prefixes = prefixes(&resolved);
                            !prefixes.iter().any(|prefix| created.contains(prefix))
                                && !prefixes.windows(2).any(|pair| {
                                    array_lengths.get(&pair[0]).is_some_and(|length: &usize| {
                                        pair[1][pair[0].len() + 1..]
                                            .parse::<usize>()
                                            .is_ok_and(|index| index >= *length)
                                    })
                                })
                                && path::get(body, &resolved).is_some()
                        };
                        if exists || defaults.contains(&resolved) {
                            continue;
                        }
                    }
                    let value = if stage.ends_with("-raw") {
                        if configured.is_null() {
                            continue;
                        }
                        if let Some(raw) = configured.as_str() {
                            let Ok(value) = serde_json::from_str(raw) else {
                                continue;
                            };
                            value
                        } else {
                            configured.clone()
                        }
                    } else {
                        configured.clone()
                    };
                    if stage.starts_with("default") && input.original.is_none() {
                        for prefix in prefixes(&resolved) {
                            if let Some(array) =
                                path::get(body, &prefix).and_then(|v| v.as_array().map(Vec::len))
                            {
                                array_lengths.entry(prefix).or_insert(array);
                            } else if path::get(body, &prefix).is_none() {
                                created.insert(prefix);
                            }
                        }
                    }
                    if let Some(changed) = path::write(body, &resolved, Some(value)) {
                        changes.changed |= changed;
                        if stage.starts_with("default") {
                            defaults.insert(resolved.clone());
                        }
                        note_write(
                            &resolved,
                            &input,
                            &mut changes,
                            &tools_path,
                            &choice_path,
                            &mut auto_image,
                            &mut user_choice,
                        );
                    }
                }
            }
        }
    }
    if let Some(index) = auto_image {
        if !(user_choice
            && path::get(body, &choice_path).is_some_and(|choice| choice_is_image(&choice)))
            && incompatible_image(body, &input)
        {
            if path::write(body, &format!("{tools_path}.{index}"), None).unwrap_or(false) {
                changes.changed = true;
                if !had_empty_tools
                    && path::get(body, &tools_path).and_then(|v| v.as_array().map(Vec::is_empty))
                        == Some(true)
                {
                    path::write(body, &tools_path, None);
                }
            }
        }
    }
    changes
}

fn prefixes(path: &str) -> Vec<String> {
    let parts = path::split(path, ".");
    (1..=parts.len())
        .map(|end| parts[..end].join("."))
        .collect()
}

fn note_write(
    path: &str,
    input: &PayloadInput<'_>,
    changes: &mut PayloadChanges,
    tools: &str,
    choice: &str,
    auto: &mut Option<usize>,
    user_choice: &mut bool,
) {
    for tracked in input.tracked_paths {
        if targets(path, tracked.trim()) {
            changes.touched.insert((*tracked).into());
        }
    }
    if targets(path, choice) {
        *user_choice = true;
    }
    if targets(path, tools)
        && (path == tools
            || path
                .strip_prefix(&format!("{tools}."))
                .and_then(|rest| rest.split('.').next())
                .and_then(|part| part.parse::<usize>().ok())
                == *auto)
    {
        *auto = None;
    }
}

fn targets(path: &str, tracked: &str) -> bool {
    !path.is_empty()
        && !tracked.is_empty()
        && (path == tracked
            || path
                .strip_prefix(tracked)
                .is_some_and(|s| s.starts_with('.'))
            || tracked
                .strip_prefix(path)
                .is_some_and(|s| s.starts_with('.')))
}

fn full(root: &str, name: &str) -> String {
    let (root, name) = (root.trim(), name.trim());
    if root.is_empty() {
        name.into()
    } else if name.is_empty() {
        root.into()
    } else {
        format!("{root}.{}", name.strip_prefix('.').unwrap_or(name))
    }
}

fn protocol(name: &str) -> &str {
    match name {
        "openai-response" | "openai-responses" | "response" => "responses",
        _ => name,
    }
}

fn matches_rule(body: &Value, rule: &Value, input: &PayloadInput<'_>, models: &[&str]) -> bool {
    rule.get("models")
        .and_then(Value::as_array)
        .is_some_and(|selectors| {
            selectors.iter().any(|selector| {
                let name = selector
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                let target = selector
                    .get("protocol")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                let source = selector
                    .get("from-protocol")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_lowercase();
                if name.is_empty()
                    || !models
                        .iter()
                        .any(|model| path::glob(name, model.trim(), false))
                    || (!target.is_empty()
                        && !input.protocol.is_empty()
                        && !target.eq_ignore_ascii_case(input.protocol))
                    || (!source.is_empty()
                        && protocol(&source)
                            != protocol(&input.source_protocol.trim().to_lowercase()))
                {
                    return false;
                }
                if selector
                    .get("headers")
                    .and_then(Value::as_object)
                    .is_some_and(|headers| {
                        headers.iter().any(|(key, pattern)| {
                            !key.trim().is_empty()
                                && !input
                                    .headers
                                    .get_all(key.trim())
                                    .iter()
                                    .filter_map(|v| v.to_str().ok())
                                    .any(|value| {
                                        path::glob(
                                            pattern.as_str().unwrap_or(""),
                                            value.trim(),
                                            false,
                                        )
                                    })
                        })
                    })
                {
                    return false;
                }
                for (field, negated) in [("match", false), ("not-match", true)] {
                    if let Some(conditions) = selector.get(field).and_then(Value::as_array) {
                        for condition in conditions.iter().filter_map(Value::as_object) {
                            for (path, expected) in condition {
                                if path.trim().is_empty() {
                                    continue;
                                }
                                let matched = path::resolve(body, &full(input.root, path), false)
                                    .iter()
                                    .any(|path| {
                                        path::get(body, path)
                                            .is_some_and(|actual| equivalent(&actual, expected))
                                    });
                                if matched == negated {
                                    return false;
                                }
                            }
                        }
                    }
                }
                for (field, negated) in [("exist", false), ("not-exist", true)] {
                    if let Some(conditions) = selector.get(field).and_then(Value::as_array) {
                        for name in conditions
                            .iter()
                            .filter_map(Value::as_str)
                            .filter(|s| !s.trim().is_empty())
                        {
                            let exists = path::resolve(body, &full(input.root, name), false)
                                .iter()
                                .any(|path| {
                                    path::get(body, path).is_some_and(|value| !value.is_null())
                                });
                            if exists == negated {
                                return false;
                            }
                        }
                    }
                }
                true
            })
        })
}

fn equivalent(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => a.as_f64() == b.as_f64(),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| equivalent(a, b))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .all(|(key, a)| b.get(key).is_some_and(|b| equivalent(a, b)))
        }
        _ => a == b,
    }
}

fn choice_is_image(value: &Value) -> bool {
    if let Some(value) = value.as_str() {
        return value.trim().eq_ignore_ascii_case("image_generation");
    }
    match value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase()
        .as_str()
    {
        "image_generation" => true,
        "tool" => value
            .get("name")
            .and_then(Value::as_str)
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("image_generation")),
        "allowed_tools" => value
            .get("tools")
            .and_then(Value::as_array)
            .is_some_and(|tools| {
                tools.iter().any(|v| {
                    v.get("type")
                        .and_then(Value::as_str)
                        .is_some_and(|v| v.trim().eq_ignore_ascii_case("image_generation"))
                })
            }),
        _ => false,
    }
}

fn incompatible_image(body: &Value, input: &PayloadInput<'_>) -> bool {
    let root = path::get(body, input.root);
    let body = root.as_deref().unwrap_or(body);
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .filter(|v| !v.trim().is_empty())
        .unwrap_or(input.model);
    let slug = parse_suffix(model)
        .model
        .trim()
        .rsplit('/')
        .next()
        .unwrap_or("")
        .to_lowercase();
    if slug.ends_with("spark") {
        return true;
    }
    let mut hint = input
        .headers
        .get("x-openai-internal-codex-responses-lite")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if let Some(auth) = input.credential {
        if let Some(value) = auth
            .attributes
            .iter()
            .find(|(key, _)| {
                key.trim()
                    .eq_ignore_ascii_case("header:X-OpenAI-Internal-Codex-Responses-Lite")
            })
            .map(|(_, value)| value)
            .filter(|value| !value.trim().is_empty())
        {
            hint = value;
        }
    }
    let model_info = input.catalogs.lookup(model);
    if let Some(value) = model_info
        .as_ref()
        .and_then(|info| info.metadata.get("override_header"))
        .and_then(Value::as_object)
        .and_then(|headers| {
            headers.iter().find(|(key, _)| {
                key.trim()
                    .eq_ignore_ascii_case("X-OpenAI-Internal-Codex-Responses-Lite")
            })
        })
        .and_then(|(_, value)| value.as_str())
    {
        hint = value;
    }
    let metadata_hint =
        body.pointer("/client_metadata/ws_request_header_x_openai_internal_codex_responses_lite");
    if hint.trim().eq_ignore_ascii_case("true")
        || metadata_hint.is_some_and(|value| {
            value == true
                || value
                    .as_str()
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("true"))
        })
    {
        return true;
    }
    let reasoning = parse_suffix(model).value.is_some()
        || body.get("reasoning").is_some_and(|value| {
            !value.is_null()
                && (value.as_object().is_none()
                    || value.get("effort").is_some_and(|v| {
                        !v.is_null() && v.as_str().is_none_or(|s| !s.trim().is_empty())
                    }))
        })
        || body
            .get("input")
            .and_then(Value::as_array)
            .is_some_and(|items| {
                items.iter().any(|item| {
                    item.get("type")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.trim() == "configuration_update")
                        && item.pointer("/reasoning/effort").is_some_and(|v| {
                            !v.is_null() && v.as_str().is_none_or(|s| !s.trim().is_empty())
                        })
                })
            });
    (slug.starts_with("gpt-6") || input.catalogs.uses_responses_lite(&slug)) && reasoning
}
