use super::json::{remove, remove_empty, set};
use crate::registry::ModelInfo;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SummaryMode {
    #[default]
    Unspecified,
    Disabled,
    Enabled,
}
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct SummaryConfig {
    pub mode: SummaryMode,
    pub detail: String,
}

const OPENAI_BOOLS: &[&str] = &[
    "/extra_body/google/thinking_config/include_thoughts",
    "/extra_body/google/thinking_config/includeThoughts",
    "/extra_body/google/thinkingConfig/include_thoughts",
    "/extra_body/google/thinkingConfig/includeThoughts",
    "/extra_body/extra_body/google/thinking_config/include_thoughts",
    "/extra_body/extra_body/google/thinking_config/includeThoughts",
    "/google/thinking_config/include_thoughts",
    "/google/thinking_config/includeThoughts",
    "/thinking/includeThoughts",
    "/thinking/include_thoughts",
    "/reasoning/includeThoughts",
    "/reasoning/include_thoughts",
    "/generationConfig/thinkingConfig/includeThoughts",
    "/generationConfig/thinkingConfig/include_thoughts",
    "/generation_config/thinking_config/include_thoughts",
    "/generation_config/thinking_config/includeThoughts",
];
const GEMINI_BOOLS: &[&str] = &[
    "/generationConfig/thinkingConfig/includeThoughts",
    "/generationConfig/thinkingConfig/include_thoughts",
    "/generationConfig/thinking_config/include_thoughts",
    "/generationConfig/thinking_config/includeThoughts",
    "/generation_config/thinking_config/include_thoughts",
    "/generation_config/thinking_config/includeThoughts",
    "/generation_config/thinkingConfig/include_thoughts",
    "/generation_config/thinkingConfig/includeThoughts",
];
const ANTIGRAVITY_BOOLS: &[&str] = &[
    "/request/generationConfig/thinkingConfig/includeThoughts",
    "/request/generationConfig/thinkingConfig/include_thoughts",
    "/request/generationConfig/thinking_config/includeThoughts",
    "/request/generationConfig/thinking_config/include_thoughts",
    "/request/generation_config/thinkingConfig/includeThoughts",
    "/request/generation_config/thinkingConfig/include_thoughts",
    "/request/generation_config/thinking_config/includeThoughts",
    "/request/generation_config/thinking_config/include_thoughts",
];
const INTERACTIONS_SELECTORS: &[&str] = &[
    "/generation_config/thinking_summaries",
    "/generation_config/thinkingSummaries",
    "/generationConfig/thinking_summaries",
    "/generationConfig/thinkingSummaries",
];
const INTERACTIONS_BOOLS: &[&str] = &[
    "/generation_config/thinking_config/include_thoughts",
    "/generation_config/thinking_config/includeThoughts",
    "/generation_config/thinkingConfig/include_thoughts",
    "/generation_config/thinkingConfig/includeThoughts",
    "/generationConfig/thinking_config/include_thoughts",
    "/generationConfig/thinking_config/includeThoughts",
    "/generationConfig/thinkingConfig/include_thoughts",
    "/generationConfig/thinkingConfig/includeThoughts",
];

fn boolean(enabled: bool) -> SummaryConfig {
    SummaryConfig {
        mode: if enabled {
            SummaryMode::Enabled
        } else {
            SummaryMode::Disabled
        },
        detail: if enabled {
            "auto".into()
        } else {
            String::new()
        },
    }
}

fn selector(value: Option<&Value>, format: &str) -> Option<SummaryConfig> {
    if value.is_some_and(Value::is_null) && format == "responses" {
        return Some(boolean(false));
    }
    let value = value.and_then(Value::as_str)?.trim().to_lowercase();
    match (format, value.as_str()) {
        ("responses", "auto" | "concise" | "detailed") => Some(SummaryConfig {
            mode: SummaryMode::Enabled,
            detail: value,
        }),
        ("responses" | "interactions", "none") | ("claude", "omitted") => Some(boolean(false)),
        ("interactions", "auto") | ("claude", "summarized" | "updates") => Some(boolean(true)),
        _ => None,
    }
}

fn first_boolean(body: &Value, paths: &[&str]) -> Option<SummaryConfig> {
    paths
        .iter()
        .find_map(|path| body.pointer(path).and_then(Value::as_bool).map(boolean))
}

pub fn claude_accepts_display(body: &Value) -> bool {
    match body
        .pointer("/thinking/type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase()
        .as_str()
    {
        "adaptive" => true,
        "enabled" => body
            .pointer("/thinking/budget_tokens")
            .filter(|v| v.is_number())
            .is_none_or(|v| {
                v.as_i64()
                    .or_else(|| v.as_f64().map(|v| v as i64))
                    .is_some_and(|v| v == -1 || v > 0)
            }),
        _ => false,
    }
}

pub fn extract(body: &Value, format: &str, explicit_only: bool) -> SummaryConfig {
    match format.trim().to_lowercase().as_str() {
        "openai" => {
            if let Some(config) = first_boolean(body, OPENAI_BOOLS) {
                return config;
            }
            for path in ["/reasoning/summary", "/reasoning/generate_summary"] {
                if let Some(config) = selector(body.pointer(path), "responses") {
                    return config;
                }
            }
            if let Some(exclude) = body.pointer("/reasoning/exclude").and_then(Value::as_bool) {
                return boolean(!exclude);
            }
            if let Some(config) = first_boolean(body, &["/include_reasoning", "/reasoning/enabled"])
            {
                return config;
            }
            if !explicit_only {
                if let Some(effort) = body
                    .get("reasoning_effort")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                {
                    return boolean(!effort.trim().eq_ignore_ascii_case("none"));
                }
            }
        }
        "codex" | "openai-response" => {
            for path in ["/reasoning/summary", "/reasoning/generate_summary"] {
                if let Some(config) = selector(body.pointer(path), "responses") {
                    return config;
                }
            }
        }
        "claude" if claude_accepts_display(body) => {
            if let Some(config) = selector(body.pointer("/thinking/display"), "claude") {
                return config;
            }
        }
        "gemini" => {
            if let Some(config) = first_boolean(body, GEMINI_BOOLS) {
                return config;
            }
        }
        "antigravity" => {
            if let Some(config) = first_boolean(body, ANTIGRAVITY_BOOLS) {
                return config;
            }
        }
        "interactions" => {
            for path in INTERACTIONS_SELECTORS
                .iter()
                .copied()
                .chain(std::iter::once("/reasoning/summary"))
            {
                if let Some(config) = selector(body.pointer(path), "interactions") {
                    return config;
                }
            }
            if let Some(config) = first_boolean(body, INTERACTIONS_BOOLS) {
                return config;
            }
        }
        _ => {}
    }
    SummaryConfig::default()
}

pub fn can_represent(
    body: &Value,
    format: &str,
    model: Option<&ModelInfo>,
    config: &SummaryConfig,
) -> bool {
    if config.mode == SummaryMode::Unspecified {
        return false;
    }
    match format.trim().to_lowercase().as_str() {
        "gemini" | "antigravity" | "interactions" => true,
        "openai-response" | "codex" => config.mode == SummaryMode::Enabled,
        "openai" => {
            extract(body, "openai", true).mode != SummaryMode::Unspecified
                || body
                    .pointer("/reasoning/exclude")
                    .is_some_and(Value::is_boolean)
                || body.get("include_reasoning").is_some_and(Value::is_boolean)
        }
        "claude" => {
            if claude_accepts_display(body) {
                return true;
            }
            if config.mode != SummaryMode::Enabled || body.pointer("/thinking/type").is_some() {
                return false;
            }
            let Some(support) = model.and_then(|model| model.thinking.as_ref()) else {
                return false;
            };
            if !support.levels.is_empty() {
                return true;
            }
            support.min > 0
                && body.get("max_tokens").is_none_or(|value| {
                    value
                        .as_i64()
                        .or_else(|| value.as_f64().map(|value| value as i64))
                        .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
                        .unwrap_or_default()
                        > support.min
                })
        }
        _ => false,
    }
}
pub fn translated(body: &Value, from: &str, to: &str) -> SummaryConfig {
    extract(
        body,
        from,
        from.trim().eq_ignore_ascii_case("openai") && to.trim().eq_ignore_ascii_case("claude"),
    )
}

pub fn apply(
    body: &mut Value,
    format: &str,
    provider: &str,
    model: Option<&ModelInfo>,
    config: &SummaryConfig,
) {
    if config.mode == SummaryMode::Unspecified {
        return;
    }
    let enabled = config.mode == SummaryMode::Enabled;
    match format.trim().to_lowercase().as_str() {
        "openai" => {
            if provider
                .trim()
                .split(['-', '_', '/', '.', ':'])
                .any(|part| part.eq_ignore_ascii_case("openrouter"))
                || body
                    .pointer("/reasoning/exclude")
                    .is_some_and(Value::is_boolean)
            {
                set(body, &["reasoning", "exclude"], Value::from(!enabled));
            }
            if body.get("include_reasoning").is_some_and(Value::is_boolean) {
                set(body, &["include_reasoning"], Value::from(enabled));
            }
        }
        "claude" => {
            if enabled && body.pointer("/thinking/type").is_none() {
                if let Some(support) = model.and_then(|model| model.thinking.as_ref()) {
                    if !support.levels.is_empty() {
                        set(body, &["thinking", "type"], Value::from("adaptive"));
                        remove(body, "/thinking/budget_tokens");
                    } else if support.min > 0
                        && body.get("max_tokens").is_none_or(|v| {
                            v.as_i64()
                                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
                                .unwrap_or(0)
                                > support.min
                        })
                    {
                        set(body, &["thinking", "type"], Value::from("enabled"));
                        set(
                            body,
                            &["thinking", "budget_tokens"],
                            Value::from(support.min),
                        );
                    }
                }
            }
            if claude_accepts_display(body) {
                let value = if !enabled {
                    "omitted"
                } else if body
                    .pointer("/thinking/display")
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("updates"))
                {
                    "updates"
                } else {
                    "summarized"
                };
                set(body, &["thinking", "display"], Value::from(value));
            }
        }
        "gemini" | "antigravity" => {
            let antigravity = format.trim().eq_ignore_ascii_case("antigravity");
            let (canonical, paths, containers): (&[&str], &[&str], &[&str]) = if antigravity {
                (
                    &[
                        "request",
                        "generationConfig",
                        "thinkingConfig",
                        "includeThoughts",
                    ],
                    ANTIGRAVITY_BOOLS,
                    &[
                        "/request/generationConfig/thinking_config",
                        "/request/generation_config/thinkingConfig",
                        "/request/generation_config/thinking_config",
                        "/request/generation_config",
                    ],
                )
            } else {
                (
                    &["generationConfig", "thinkingConfig", "includeThoughts"],
                    GEMINI_BOOLS,
                    &[
                        "/generationConfig/thinking_config",
                        "/generation_config/thinking_config",
                        "/generation_config/thinkingConfig",
                        "/generation_config",
                    ],
                )
            };
            set(body, canonical, Value::from(enabled));
            cleanup(body, &paths[1..], containers);
        }
        "interactions" => {
            set(
                body,
                &["generation_config", "thinking_summaries"],
                Value::from(if enabled { "auto" } else { "none" }),
            );
            let mut removed = Vec::new();
            for path in INTERACTIONS_SELECTORS[1..].iter().chain(INTERACTIONS_BOOLS) {
                if remove(body, path) {
                    removed.push(*path);
                }
            }
            for path in [
                "/generation_config/thinking_config",
                "/generation_config/thinkingConfig",
                "/generationConfig/thinking_config",
                "/generationConfig/thinkingConfig",
                "/generationConfig",
            ] {
                if removed.iter().any(|removed| {
                    removed
                        .strip_prefix(path)
                        .is_some_and(|suffix| suffix.starts_with('/'))
                }) {
                    remove_empty(body, path);
                }
            }
        }
        "codex" | "openai-response" => {
            if enabled {
                let detail = match config.detail.trim().to_lowercase().as_str() {
                    "concise" => "concise",
                    "detailed" => "detailed",
                    _ => "auto",
                };
                set(body, &["reasoning", "summary"], Value::from(detail));
                remove(body, "/reasoning/generate_summary");
            } else {
                remove(body, "/reasoning/summary");
                remove(body, "/reasoning/generate_summary");
                remove_empty(body, "/reasoning");
            }
        }
        _ => {}
    }
}

fn cleanup(body: &mut Value, fields: &[&str], containers: &[&str]) {
    let removed: Vec<_> = fields
        .iter()
        .copied()
        .filter(|path| remove(body, path))
        .collect();
    for path in containers {
        if removed.iter().any(|removed| {
            removed
                .strip_prefix(path)
                .is_some_and(|suffix| suffix.starts_with('/'))
        }) {
            remove_empty(body, path);
        }
    }
}
