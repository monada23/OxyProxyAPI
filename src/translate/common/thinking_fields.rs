use super::thinking::{Mode, ThinkingConfig, level_to_budget};
use serde_json::{Value, json};

pub fn has_config(config: &ThinkingConfig) -> bool {
    config.mode != Mode::Budget || config.budget != 0 || !config.level.is_empty()
}

fn level_config(raw: &str, lower_custom: bool) -> ThinkingConfig {
    let raw = raw.trim();
    if raw.is_empty() {
        return ThinkingConfig::default();
    }
    if raw.eq_ignore_ascii_case("none") {
        return ThinkingConfig {
            mode: Mode::None,
            ..Default::default()
        };
    }
    if raw.eq_ignore_ascii_case("auto") {
        return ThinkingConfig {
            mode: Mode::Auto,
            budget: -1,
            level: String::new(),
        };
    }
    ThinkingConfig {
        mode: Mode::Level,
        budget: 0,
        level: if lower_custom || level_to_budget(raw).is_some() {
            raw.to_lowercase()
        } else {
            raw.into()
        },
    }
}

fn budget_config(budget: i64) -> ThinkingConfig {
    ThinkingConfig {
        mode: match budget {
            -1 => Mode::Auto,
            0 => Mode::None,
            _ => Mode::Budget,
        },
        budget,
        level: String::new(),
    }
}

fn number(value: &Value) -> Option<i64> {
    value.as_i64().or_else(|| {
        value
            .as_f64()
            .filter(|_| value.is_number())
            .map(|v| v as i64)
    })
}

fn fields(node: &Value) -> (Option<&str>, Option<i64>) {
    let level = ["thinking_level", "thinkingLevel"]
        .into_iter()
        .filter_map(|key| node.get(key).and_then(Value::as_str))
        .find(|s| !s.trim().is_empty());
    let budget = ["thinking_budget", "thinkingBudget"]
        .into_iter()
        .find_map(|key| node.get(key).and_then(number));
    (level, budget)
}

pub fn google_fallback(body: &Value) -> ThinkingConfig {
    for (container, keys) in [
        (
            body.get("generationConfig"),
            ["thinkingConfig", "thinking_config"],
        ),
        (
            body.get("generation_config"),
            ["thinking_config", "thinkingConfig"],
        ),
    ] {
        if let Some(container) = container {
            for key in keys {
                if let Some(node) = container.get(key) {
                    let (level, budget) = fields(node);
                    if let Some(level) = level {
                        return level_config(level, true);
                    }
                    if let Some(budget) = budget {
                        return budget_config(budget);
                    }
                }
            }
        }
    }
    for path in [
        "/extra_body/google",
        "/extra_body/extra_body/google",
        "/google",
    ] {
        if let Some(google) = body.pointer(path) {
            for key in ["thinking_config", "thinkingConfig"] {
                if let Some(node) = google.get(key) {
                    let (level, budget) = fields(node);
                    if let Some(level) = level {
                        return level_config(level, true);
                    }
                    if let Some(budget) = budget {
                        return budget_config(budget);
                    }
                }
            }
        }
    }
    ThinkingConfig::default()
}

pub fn extract(body: &Value, format: &str) -> ThinkingConfig {
    match format {
        "claude" => {
            let thinking = body.get("thinking");
            let kind = body
                .pointer("/thinking/type")
                .and_then(Value::as_str)
                .unwrap_or("");
            if kind == "disabled" {
                return budget_config(0);
            }
            if thinking.is_none_or(Value::is_null) || matches!(kind, "adaptive" | "auto") {
                return body
                    .pointer("/output_config/effort")
                    .and_then(Value::as_str)
                    .map_or_else(ThinkingConfig::default, |s| level_config(s, true));
            }
            if let Some(budget) = body.pointer("/thinking/budget_tokens").and_then(number) {
                return budget_config(budget);
            }
            if kind == "enabled" {
                if let Some(effort) = body
                    .pointer("/output_config/effort")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                {
                    return level_config(effort, true);
                }
                return budget_config(-1);
            }
            ThinkingConfig::default()
        }
        "gemini" | "antigravity" => {
            let body = if format == "antigravity" {
                body.get("request").unwrap_or(&Value::Null)
            } else {
                body
            };
            let mut level = None;
            let mut budget = None;
            for path in [
                "/generationConfig/thinkingConfig",
                "/generationConfig/thinking_config",
                "/generation_config/thinking_config",
                "/generation_config/thinkingConfig",
            ] {
                if let Some(node) = body.pointer(path) {
                    if level.is_none() {
                        level = ["thinkingLevel", "thinking_level"]
                            .into_iter()
                            .filter_map(|k| node.get(k).and_then(Value::as_str))
                            .find(|s| !s.trim().is_empty());
                    }
                    if budget.is_none() {
                        budget = ["thinkingBudget", "thinking_budget"]
                            .into_iter()
                            .find_map(|k| node.get(k).and_then(number));
                    }
                }
            }
            level
                .map(|s| level_config(s, false))
                .or_else(|| budget.map(budget_config))
                .unwrap_or_default()
        }
        "interactions" => {
            for container in ["generation_config", "generationConfig"] {
                if let Some(node) = body.get(container) {
                    for node in [
                        Some(node),
                        node.get("thinking_config"),
                        node.get("thinkingConfig"),
                    ]
                    .into_iter()
                    .flatten()
                    {
                        for key in ["thinking_level", "thinkingLevel"] {
                            if let Some(level) = node
                                .get(key)
                                .and_then(Value::as_str)
                                .filter(|s| !s.trim().is_empty())
                            {
                                return level_config(level, true);
                            }
                        }
                    }
                }
            }
            for container in ["generation_config", "generationConfig"] {
                if let Some(node) = body.get(container) {
                    for node in [
                        Some(node),
                        node.get("thinking_config"),
                        node.get("thinkingConfig"),
                    ]
                    .into_iter()
                    .flatten()
                    {
                        for key in ["thinking_budget", "thinkingBudget"] {
                            if let Some(budget) = node.get(key).and_then(|v| {
                                number(v).or_else(|| v.as_str().and_then(|s| s.trim().parse().ok()))
                            }) {
                                return budget_config(budget);
                            }
                        }
                    }
                }
            }
            ThinkingConfig::default()
        }
        "openai" => {
            if let Some(level) = body
                .get("reasoning_effort")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            {
                return level_config(level, false);
            }
            google_fallback(body)
        }
        "codex" | "openai-response" | "xai" => body
            .pointer("/reasoning/effort")
            .and_then(Value::as_str)
            .map_or_else(ThinkingConfig::default, |s| level_config(s, false)),
        "kimi" | "kimi-ai" | "kimi.ai" | "kimi.com" => {
            let kind = body.pointer("/thinking/type");
            if let Some(kind) = kind.and_then(Value::as_str) {
                if kind.trim().eq_ignore_ascii_case("disabled") {
                    return budget_config(0);
                }
            }
            if let Some(effort) = body.pointer("/thinking/effort") {
                return match effort {
                    Value::String(s) => level_config(s, true),
                    Value::Null => ThinkingConfig::default(),
                    other => level_config(&other.to_string(), true),
                };
            }
            if kind.is_some() {
                ThinkingConfig::default()
            } else {
                extract(body, "openai")
            }
        }
        other => {
            let normalized = other.trim();
            if normalized != other {
                return extract(body, normalized);
            }
            if other.bytes().any(|b| b.is_ascii_uppercase()) {
                extract(body, &other.to_lowercase())
            } else {
                ThinkingConfig::default()
            }
        }
    }
}

pub fn configuration_update(body: &Value) -> ThinkingConfig {
    body.get("input")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .rev()
        .filter(|item| item.get("type").and_then(Value::as_str) == Some("configuration_update"))
        .find_map(|item| {
            item.pointer("/reasoning/effort")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
        })
        .map_or_else(ThinkingConfig::default, |s| level_config(s, true))
}

pub fn collapse_updates(body: &mut Value, keep_effort: bool) -> bool {
    let config = if keep_effort {
        ThinkingConfig::default()
    } else {
        configuration_update(body)
    };
    let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) else {
        return false;
    };
    let before = input.len();
    input.retain(|item| item.get("type").and_then(Value::as_str) != Some("configuration_update"));
    let changed = before != input.len();
    if has_config(&config) {
        let effort = match config.mode {
            Mode::None => "none",
            Mode::Auto => "auto",
            _ => &config.level,
        };
        let reasoning = body
            .as_object_mut()
            .unwrap()
            .entry("reasoning")
            .or_insert_with(|| json!({}));
        if !reasoning.is_object() {
            *reasoning = json!({});
        }
        reasoning
            .as_object_mut()
            .unwrap()
            .insert("effort".into(), Value::from(effort));
        return true;
    }
    changed
}

pub fn extract_for_usage(body: &Value, format: &str) -> ThinkingConfig {
    match format {
        "codex" | "openai-response" | "xai" => {
            let update = configuration_update(body);
            if has_config(&update) {
                update
            } else {
                extract(body, format)
            }
        }
        "claude" => {
            if body.pointer("/thinking/type").and_then(Value::as_str) == Some("between_tools") {
                return budget_config(0);
            }
            let config = extract(body, format);
            if config.mode == Mode::None {
                return config;
            }
            if let Some(effort) = body
                .get("messages")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .rev()
                .filter(|message| {
                    message
                        .get("role")
                        .and_then(Value::as_str)
                        .is_some_and(|s| s.trim().eq_ignore_ascii_case("system"))
                })
                .find_map(|message| {
                    message
                        .pointer("/output_config/effort")
                        .and_then(Value::as_str)
                        .filter(|s| !s.trim().is_empty())
                })
            {
                return level_config(effort, true);
            }
            config
        }
        other => extract(body, other),
    }
}
