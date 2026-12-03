use super::{
    json::{remove, remove_empty, set},
    summary,
    thinking::{Mode, ThinkingConfig, budget_to_level, level_to_budget, parse_suffix},
};
use crate::registry::ModelInfo;
use serde_json::{Value, json};

pub fn apply(body: &mut Value, provider: &str, config: &ThinkingConfig, model: &ModelInfo) {
    if !model.user_defined && model.thinking.is_none() && provider != "interactions" {
        return;
    }
    match provider {
        "openai" | "codex" | "openai-response" | "xai" => {
            let effort = if model.user_defined {
                match config.mode {
                    Mode::Level if !config.level.is_empty() => Some(config.level.as_str()),
                    Mode::None => Some(if config.level.is_empty() {
                        "none"
                    } else {
                        &config.level
                    }),
                    Mode::Auto => Some("auto"),
                    Mode::Budget => budget_to_level(config.budget),
                    _ => None,
                }
            } else {
                match config.mode {
                    Mode::Level => Some(config.level.as_str()),
                    Mode::None => {
                        let support = model.thinking.as_ref().unwrap();
                        if config.budget == 0
                            && (support.zero_allowed
                                || support
                                    .levels
                                    .iter()
                                    .any(|level| level.trim().eq_ignore_ascii_case("none")))
                        {
                            Some("none")
                        } else if !config.level.is_empty() {
                            Some(config.level.as_str())
                        } else {
                            support.levels.first().map(String::as_str)
                        }
                    }
                    _ => None,
                }
            };
            if let Some(effort) = effort {
                if provider == "openai" {
                    set(body, &["reasoning_effort"], Value::from(effort));
                } else {
                    set(body, &["reasoning", "effort"], Value::from(effort));
                }
            }
        }
        "claude" => apply_claude(body, config, model),
        "gemini" | "antigravity" => apply_google(body, config, model, provider == "antigravity"),
        "interactions" => {
            let mut visibility = summary::SummaryConfig::default();
            for path in [
                "/generation_config/thinking_summaries",
                "/generation_config/thinkingSummaries",
                "/generationConfig/thinking_summaries",
                "/generationConfig/thinkingSummaries",
            ] {
                if let Some(selector) = body
                    .pointer(path)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| s.eq_ignore_ascii_case("auto") || s.eq_ignore_ascii_case("none"))
                {
                    visibility.mode = if selector.eq_ignore_ascii_case("auto") {
                        summary::SummaryMode::Enabled
                    } else {
                        summary::SummaryMode::Disabled
                    };
                    break;
                }
            }
            if visibility.mode == summary::SummaryMode::Unspecified {
                for container in ["generation_config", "generationConfig"] {
                    for spelling in ["thinking_config", "thinkingConfig"] {
                        for key in ["include_thoughts", "includeThoughts"] {
                            if let Some(enabled) = body
                                .pointer(&format!("/{container}/{spelling}/{key}"))
                                .and_then(Value::as_bool)
                            {
                                if visibility.mode == summary::SummaryMode::Unspecified {
                                    visibility.mode = if enabled {
                                        summary::SummaryMode::Enabled
                                    } else {
                                        summary::SummaryMode::Disabled
                                    };
                                }
                            }
                        }
                    }
                }
            }
            strip(body, "interactions", false);
            let level = match config.mode {
                Mode::Level => Some(config.level.as_str()),
                Mode::Budget => budget_to_level(config.budget)
                    .filter(|level| !matches!(*level, "none" | "auto")),
                Mode::None if !config.level.is_empty() => Some(config.level.as_str()),
                Mode::None if config.budget > 0 => budget_to_level(config.budget),
                _ => None,
            };
            if let Some(level) = level {
                let level = level.trim().to_lowercase();
                if !matches!(level.as_str(), "" | "none" | "auto") {
                    let level = if let Some(support) =
                        model.thinking.as_ref().filter(|s| !s.levels.is_empty())
                    {
                        support
                            .levels
                            .iter()
                            .find(|candidate| candidate.eq_ignore_ascii_case(&level))
                            .unwrap_or_else(|| support.levels.last().unwrap())
                            .to_lowercase()
                    } else if matches!(level.as_str(), "xhigh" | "max") {
                        "high".into()
                    } else {
                        level
                    };
                    set(
                        body,
                        &["generation_config", "thinking_level"],
                        Value::from(level),
                    );
                }
            }
            if config.mode != Mode::None || !config.level.is_empty() || config.budget > 0 {
                summary::apply(body, "interactions", "", Some(model), &visibility);
            }
        }
        "kimi" | "kimi-ai" | "kimi.ai" | "kimi.com" => {
            let effort = match config.mode {
                Mode::Level if !config.level.is_empty() => Some(config.level.as_str()),
                Mode::None => Some(if config.level.is_empty() {
                    "none"
                } else {
                    &config.level
                }),
                Mode::Auto => Some("auto"),
                Mode::Budget => budget_to_level(config.budget),
                _ => None,
            };
            if let Some(effort) = effort {
                remove(body, "/reasoning_effort");
                if config.mode == Mode::None && effort == "none" {
                    set(body, &["thinking"], json!({"type":"disabled"}));
                } else {
                    set(body, &["thinking", "type"], Value::from("enabled"));
                    set(body, &["thinking", "effort"], Value::from(effort));
                }
            }
        }
        _ => {}
    }
}

fn disable_claude(body: &mut Value, model: &ModelInfo) {
    let kind = model
        .thinking
        .as_ref()
        .map(|s| s.disable_type.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("disabled");
    set(body, &["thinking"], json!({"type":kind}));
    remove(body, "/output_config/effort");
    remove_empty(body, "/output_config");
}

fn apply_claude(body: &mut Value, config: &ThinkingConfig, model: &ModelInfo) {
    let mut mode = config.mode;
    let mut budget = config.budget;
    let adaptive = model
        .thinking
        .as_ref()
        .is_some_and(|s| !s.levels.is_empty());
    if mode == Mode::None || (mode == Mode::Budget && budget == 0) {
        disable_claude(body, model);
        return;
    }
    if mode == Mode::Level {
        if (model.user_defined || adaptive) && !config.level.is_empty() {
            set(body, &["thinking", "type"], Value::from("adaptive"));
            remove(body, "/thinking/budget_tokens");
            set(
                body,
                &["output_config", "effort"],
                Value::from(config.level.as_str()),
            );
            return;
        }
        let Some(converted) = level_to_budget(&config.level) else {
            return;
        };
        budget = converted;
        mode = Mode::Budget;
    }
    remove(body, "/output_config/effort");
    remove_empty(body, "/output_config");
    if mode == Mode::Auto {
        set(
            body,
            &["thinking", "type"],
            Value::from(if !model.user_defined && adaptive {
                "adaptive"
            } else {
                "enabled"
            }),
        );
        remove(body, "/thinking/budget_tokens");
    } else if mode == Mode::Budget {
        if budget == 0 {
            disable_claude(body, model);
            return;
        }
        set(body, &["thinking", "type"], Value::from("enabled"));
        set(body, &["thinking", "budget_tokens"], Value::from(budget));
        if model.user_defined || budget <= 0 {
            return;
        }
        let explicit_max = body
            .get("max_tokens")
            .and_then(integer)
            .filter(|max| *max > 0);
        let maximum = explicit_max.or_else(|| {
            model
                .metadata
                .get("max_completion_tokens")
                .and_then(integer)
                .filter(|max| *max > 0)
        });
        if let Some(maximum) = maximum {
            if explicit_max.is_none() {
                set(body, &["max_tokens"], Value::from(maximum));
            }
            let adjusted = if budget >= maximum {
                maximum - 1
            } else {
                budget
            };
            if model
                .thinking
                .as_ref()
                .is_some_and(|s| s.min > 0 && adjusted >= 0 && adjusted < s.min)
            {
                disable_claude(body, model);
            } else if adjusted != budget {
                set(body, &["thinking", "budget_tokens"], Value::from(adjusted));
            }
        }
    }
}

fn integer(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_f64().map(|v| v as i64))
        .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
}

fn apply_google(body: &mut Value, config: &ThinkingConfig, model: &ModelInfo, antigravity: bool) {
    let root = if antigravity { "/request" } else { "" };
    let mut flags = Vec::with_capacity(if antigravity { 3 } else { 1 });
    for (camel, snake) in [
        ("includeThoughts", "include_thoughts"),
        ("includeRawThoughts", "include_raw_thoughts"),
        ("enableThinking", "enable_thinking"),
    ]
    .into_iter()
    .take(if antigravity { 3 } else { 1 })
    {
        let value = [
            "generationConfig/thinkingConfig",
            "generationConfig/thinking_config",
            "generation_config/thinkingConfig",
            "generation_config/thinking_config",
        ]
        .into_iter()
        .find_map(|container| {
            [camel, snake].into_iter().find_map(|key| {
                body.pointer(&format!("{root}/{container}/{key}"))
                    .and_then(Value::as_bool)
            })
        });
        flags.push((camel, snake, value));
    }
    if antigravity {
        canonicalize_antigravity(body);
    } else {
        remove(body, "/generationConfig/thinking_config");
        let touched = remove(body, "/generation_config/thinkingConfig")
            | remove(body, "/generation_config/thinking_config");
        if touched {
            remove_empty(body, "/generation_config");
        }
    }
    let level_format = if model.user_defined {
        config.mode == Mode::Level || (config.mode == Mode::None && !config.level.is_empty())
    } else if antigravity {
        !matches!(config.mode, Mode::Budget | Mode::Auto)
            && model
                .thinking
                .as_ref()
                .is_some_and(|s| !s.levels.is_empty())
    } else {
        config.mode == Mode::Level
            || (config.mode == Mode::None
                && model
                    .thinking
                    .as_ref()
                    .is_some_and(|s| !s.levels.is_empty()))
    };
    let prefix = format!("{root}/generationConfig/thinkingConfig");
    for key in [
        "thinking_level",
        "thinking_budget",
        if level_format {
            "thinkingBudget"
        } else {
            "thinkingLevel"
        },
        "includeThoughts",
        "include_thoughts",
    ]
    .into_iter()
    .chain(
        if antigravity {
            &["include_raw_thoughts", "enable_thinking"][..]
        } else {
            &[]
        }
        .iter()
        .copied(),
    ) {
        remove(body, &format!("{prefix}/{key}"));
    }
    let path: &[&str] = if antigravity {
        &["request", "generationConfig", "thinkingConfig"]
    } else {
        &["generationConfig", "thinkingConfig"]
    };
    if level_format {
        if config.mode == Mode::None && config.budget == 0 && config.level.trim().is_empty() {
            remove(body, &prefix);
            return;
        }
        if !config.level.is_empty() {
            let mut key = path.to_vec();
            key.push("thinkingLevel");
            set(
                body,
                &key,
                Value::from(if antigravity {
                    config.level.trim().to_uppercase()
                } else {
                    config.level.clone()
                }),
            );
        }
    } else {
        let mut budget = config.budget;
        if antigravity {
            let base = parse_suffix(model.id.trim()).model.to_lowercase();
            let name = base.rsplit('/').next().unwrap_or("");
            let claude = base.contains("claude")
                || base.starts_with("anthropic/")
                || base.contains("/anthropic/")
                || ["fable-", "opus-", "sonnet-", "haiku-"]
                    .iter()
                    .any(|prefix| name.starts_with(prefix));
            if claude {
                let caller_max = [
                    "/request/generationConfig/maxOutputTokens",
                    "/request/generationConfig/max_output_tokens",
                    "/request/generation_config/maxOutputTokens",
                    "/request/generation_config/max_output_tokens",
                ]
                .into_iter()
                .filter_map(|path| {
                    body.pointer(path)
                        .filter(|v| v.is_number())
                        .and_then(integer)
                        .filter(|v| *v > 0)
                })
                .min();
                let model_max = model
                    .metadata
                    .get("max_completion_tokens")
                    .and_then(integer)
                    .filter(|v| *v > 0);
                let maximum = match (caller_max, model_max) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
                if let Some(maximum) = maximum {
                    if budget >= maximum {
                        budget = maximum - 1;
                    }
                    if model
                        .thinking
                        .as_ref()
                        .is_some_and(|s| s.min > 0 && budget >= 0 && budget < s.min)
                    {
                        remove(body, &prefix);
                        return;
                    }
                    if caller_max.is_none() {
                        set(
                            body,
                            &["request", "generationConfig", "maxOutputTokens"],
                            Value::from(maximum),
                        );
                    }
                } else if model
                    .thinking
                    .as_ref()
                    .is_some_and(|s| s.min > 0 && budget >= 0 && budget < s.min)
                {
                    remove(body, &prefix);
                    return;
                }
            }
        }
        let mut key = path.to_vec();
        key.push("thinkingBudget");
        set(body, &key, Value::from(budget));
    }
    for (camel, _, value) in flags {
        if let Some(value) = value {
            let mut key = path.to_vec();
            key.push(camel);
            set(body, &key, Value::from(value));
        }
    }
}

fn canonicalize_antigravity(body: &mut Value) {
    remove(body, "/request/generationConfig/thinking_config");
    if let (Some(current), Some(alternate)) = (
        body.pointer("/request/generationConfig/maxOutputTokens"),
        body.pointer("/request/generationConfig/max_output_tokens"),
    ) {
        if alternate.is_number()
            && integer(alternate).is_some_and(|n| {
                n > 0 && (!current.is_number() || integer(current).is_none_or(|c| c <= 0 || n < c))
            })
        {
            let alternate = alternate.clone();
            set(
                body,
                &["request", "generationConfig", "maxOutputTokens"],
                alternate,
            );
        }
        remove(body, "/request/generationConfig/max_output_tokens");
    }
    let Some(alias) = body
        .pointer_mut("/request")
        .and_then(Value::as_object_mut)
        .and_then(|object| object.remove("generation_config"))
    else {
        return;
    };
    if let Value::Object(alias) = alias {
        for (key, value) in alias {
            let normalized = key.replace('_', "").to_lowercase();
            if normalized == "thinkingconfig" {
                continue;
            }
            let existing = body
                .pointer("/request/generationConfig")
                .and_then(Value::as_object)
                .and_then(|o| {
                    o.keys()
                        .find(|key| key.replace('_', "").to_lowercase() == normalized)
                })
                .cloned();
            if let Some(existing) = existing {
                if normalized == "maxoutputtokens" {
                    let current = &body["request"]["generationConfig"][&existing];
                    if value.is_number()
                        && integer(&value).is_some_and(|n| {
                            n > 0
                                && (!current.is_number()
                                    || integer(current).is_none_or(|c| c <= 0 || n < c))
                        })
                    {
                        set(body, &["request", "generationConfig", &existing], value);
                    }
                }
            } else {
                set(body, &["request", "generationConfig", &key], value);
            }
        }
    }
}

pub fn strip(body: &mut Value, provider: &str, keep_effort: bool) -> bool {
    let mut changed = false;
    let provider = if provider == "openai-response" {
        "codex"
    } else {
        provider
    };
    match provider {
        "claude" => {
            changed |= remove(body, "/thinking");
            if !keep_effort {
                changed |= remove(body, "/output_config/effort");
                remove_empty(body, "/output_config");
            }
        }
        "gemini" | "antigravity" => {
            let root = if provider == "antigravity" {
                "/request"
            } else {
                ""
            };
            let mut alias_touched = false;
            for container in ["generationConfig", "generation_config"] {
                for key in ["thinkingConfig", "thinking_config"] {
                    let removed = remove(body, &format!("{root}/{container}/{key}"));
                    changed |= removed;
                    alias_touched |= removed && container == "generation_config";
                }
            }
            if alias_touched {
                remove_empty(body, &format!("{root}/generation_config"));
            }
        }
        "interactions" => {
            let mut alias_touched = false;
            for container in ["generation_config", "generationConfig"] {
                for key in [
                    "thinking_level",
                    "thinkingLevel",
                    "thinking_budget",
                    "thinkingBudget",
                    "thinking_summaries",
                    "thinkingSummaries",
                    "thinking_config",
                    "thinkingConfig",
                ] {
                    let removed = remove(body, &format!("/{container}/{key}"));
                    changed |= removed;
                    alias_touched |= removed && container == "generationConfig";
                }
            }
            if alias_touched {
                remove_empty(body, "/generationConfig");
            }
        }
        "openai" => {
            changed |= remove(body, "/reasoning");
            if !keep_effort {
                changed |= remove(body, "/reasoning_effort");
            }
        }
        "kimi" | "kimi-ai" | "kimi.ai" | "kimi.com" => {
            changed |= remove(body, "/thinking");
            if !keep_effort {
                changed |= remove(body, "/reasoning_effort");
            }
        }
        "codex" | "xai" if !keep_effort => changed |= remove(body, "/reasoning"),
        _ => {}
    }
    changed
}
