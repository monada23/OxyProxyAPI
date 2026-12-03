use crate::registry::{ModelInfo, ThinkingSupport};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    #[default]
    Budget,
    Level,
    None,
    Auto,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct ThinkingConfig {
    pub mode: Mode,
    #[serde(default)]
    pub budget: i64,
    #[serde(default)]
    pub level: String,
}

#[derive(Debug, thiserror::Error, Serialize)]
#[error("{message}")]
pub struct ThinkingError {
    pub code: &'static str,
    pub message: String,
    pub model: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Suffix<'a> {
    pub model: &'a str,
    pub value: Option<&'a str>,
}

pub const LEVELS: &[&str] = &["minimal", "low", "medium", "high", "xhigh", "max"];

pub fn parse_suffix(model: &str) -> Suffix<'_> {
    if model.ends_with(')') {
        if let Some(open) = model.rfind('(') {
            return Suffix {
                model: &model[..open],
                value: Some(&model[open + 1..model.len() - 1]),
            };
        }
    }
    Suffix { model, value: None }
}

pub fn suffix_config(suffix: &str) -> ThinkingConfig {
    if suffix.eq_ignore_ascii_case("none") {
        return ThinkingConfig {
            mode: Mode::None,
            ..Default::default()
        };
    }
    if suffix.eq_ignore_ascii_case("auto") || suffix == "-1" {
        return ThinkingConfig {
            mode: Mode::Auto,
            budget: -1,
            level: String::new(),
        };
    }
    if let Some(level) = LEVELS
        .iter()
        .find(|level| level.eq_ignore_ascii_case(suffix))
    {
        return ThinkingConfig {
            mode: Mode::Level,
            level: (*level).into(),
            budget: 0,
        };
    }
    if let Ok(budget) = suffix.parse::<i64>() {
        if budget >= 0 {
            return ThinkingConfig {
                mode: if budget == 0 {
                    Mode::None
                } else {
                    Mode::Budget
                },
                budget,
                level: String::new(),
            };
        }
    }
    ThinkingConfig::default()
}

pub fn level_to_budget(level: &str) -> Option<i64> {
    [
        ("none", 0),
        ("auto", -1),
        ("minimal", 512),
        ("low", 1024),
        ("medium", 8192),
        ("high", 24576),
        ("xhigh", 32768),
        ("max", 128000),
    ]
    .into_iter()
    .find_map(|(name, budget)| name.eq_ignore_ascii_case(level).then_some(budget))
}

pub fn budget_to_level(budget: i64) -> Option<&'static str> {
    match budget {
        i64::MIN..=-2 => None,
        -1 => Some("auto"),
        0 => Some("none"),
        1..=512 => Some("minimal"),
        513..=1024 => Some("low"),
        1025..=8192 => Some("medium"),
        8193..=24576 => Some("high"),
        24577..=32768 => Some("xhigh"),
        _ => Some("max"),
    }
}

pub fn claude_effort(level: &str, supports_max: bool) -> Option<&'static str> {
    let level = level.trim();
    if level.eq_ignore_ascii_case("minimal") || level.eq_ignore_ascii_case("low") {
        Some("low")
    } else if level.eq_ignore_ascii_case("medium") {
        Some("medium")
    } else if level.eq_ignore_ascii_case("high") || level.eq_ignore_ascii_case("auto") {
        Some("high")
    } else if level.eq_ignore_ascii_case("xhigh") || level.eq_ignore_ascii_case("max") {
        Some(if supports_max { "max" } else { "high" })
    } else {
        None
    }
}

fn supported(level: &str, levels: &[String]) -> bool {
    levels
        .iter()
        .any(|entry| entry.trim().eq_ignore_ascii_case(level))
}

pub fn clamp_level<'a>(level: &'a str, levels: &[String]) -> &'a str {
    if supported(level, levels) {
        return level;
    }
    let Some(index) = LEVELS
        .iter()
        .position(|candidate| candidate.eq_ignore_ascii_case(level))
    else {
        return level;
    };
    levels
        .iter()
        .filter_map(|entry| {
            LEVELS
                .iter()
                .position(|candidate| candidate.eq_ignore_ascii_case(entry.trim()))
        })
        .min_by_key(|candidate| (candidate.abs_diff(index), *candidate))
        .map_or(level, |index| LEVELS[index])
}

fn lowest_level(levels: &[String]) -> Option<&'static str> {
    LEVELS
        .iter()
        .find(|level| supported(level, levels))
        .copied()
}

fn same_family(from: &str, to: &str) -> bool {
    from == to
        || (matches!(from, "gemini" | "antigravity") && matches!(to, "gemini" | "antigravity"))
        || (matches!(from, "openai" | "openai-response" | "codex")
            && matches!(to, "openai" | "openai-response" | "codex"))
}

pub fn validate(
    mut config: ThinkingConfig,
    model: Option<&ModelInfo>,
    from: &str,
    to: &str,
    from_suffix: bool,
) -> Result<ThinkingConfig, ThinkingError> {
    let from = from.trim().to_lowercase();
    let to = to.trim().to_lowercase();
    let error = |code, message| ThinkingError {
        code,
        message,
        model: String::new(),
    };
    let Some(support) = model.and_then(|model| model.thinking.as_ref()) else {
        if config.mode != Mode::None {
            return Err(ThinkingError {
                code: "THINKING_NOT_SUPPORTED",
                message: "thinking not supported for this model".into(),
                model: model
                    .map(|m| m.id.as_ref())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("unknown")
                    .into(),
            });
        }
        return Ok(config);
    };
    let model = model.unwrap();
    let has_budget = support.min > 0 || support.max > 0;
    let has_levels = !support.levels.is_empty();
    let model_type = model.kind.trim().to_lowercase();
    let model_known = matches!(
        model_type.as_str(),
        "gemini"
            | "antigravity"
            | "claude"
            | "openai"
            | "openai-response"
            | "codex"
            | "kimi"
            | "kimi-ai"
            | "kimi.ai"
            | "kimi.com"
            | "xai"
            | "interactions"
            | "devin"
    );
    let mismatch = model_known
        && ((!from.is_empty() && !same_family(&from, &model_type))
            || (!to.is_empty() && !same_family(&to, &model_type)));
    let same = same_family(&from, &to);
    let allow_clamp = !same || (mismatch && !model.user_defined);
    let strict_budget =
        !model.user_defined && !from_suffix && !from.is_empty() && same && !mismatch;
    let original_mode = config.mode;
    if config.mode == Mode::Level {
        let normalized = config.level.trim().to_lowercase();
        if !model.user_defined || matches!(normalized.as_str(), "none" | "auto") {
            config.level = normalized;
        }
    }
    if has_budget && !has_levels && config.mode == Mode::Level && config.level != "auto" {
        config.budget = level_to_budget(&config.level)
            .ok_or_else(|| error("UNKNOWN_LEVEL", format!("unknown level: {}", config.level)))?;
        config.mode = Mode::Budget;
        config.level.clear();
    } else if has_levels
        && config.mode == Mode::Budget
        && (!has_budget || to == "interactions" || (to == "claude" && from != "claude"))
    {
        config.level = budget_to_level(config.budget)
            .ok_or_else(|| {
                error(
                    "UNKNOWN_LEVEL",
                    format!(
                        "budget {} cannot be converted to a valid level",
                        config.budget
                    ),
                )
            })?
            .into();
        config.mode = Mode::Level;
        config.budget = 0;
    }
    if config.mode == Mode::Level && has_levels && (original_mode == Mode::Budget || allow_clamp) {
        let clamped = clamp_level(&config.level, &support.levels);
        if clamped != config.level {
            config.level = clamped.into();
        }
    }
    let derived = config.mode == Mode::Budget && original_mode == Mode::Level;
    if model.user_defined {
        let translated_budget = config.mode == Mode::Budget
            && has_budget
            && !has_levels
            && !from_suffix
            && matches!(from.as_str(), "openai" | "openai-response" | "codex");
        if !derived && !translated_budget {
            return Ok(config);
        }
    }
    if config.mode == Mode::Level && config.level == "none" {
        config.mode = Mode::None;
        config.budget = 0;
        config.level.clear();
    }
    if config.mode == Mode::Level && config.level == "auto" {
        config.mode = Mode::Auto;
        config.budget = -1;
        config.level.clear();
    }
    if config.mode == Mode::Budget && config.budget == 0 {
        config.mode = Mode::None;
        config.level.clear();
    }
    if has_levels && config.mode == Mode::Level && !supported(&config.level, &support.levels) {
        return Err(error(
            "LEVEL_NOT_SUPPORTED",
            format!(
                "level {:?} not supported, valid levels: {}",
                config.level.to_lowercase(),
                support
                    .levels
                    .iter()
                    .map(|s| s.trim().to_lowercase())
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        ));
    }
    if strict_budget
        && config.mode == Mode::Budget
        && !derived
        && (support.min != 0 || support.max != 0)
        && (config.budget < support.min
            || config.budget > support.max
            || (config.budget == 0 && !support.zero_allowed))
    {
        return Err(error(
            "BUDGET_OUT_OF_RANGE",
            format!(
                "budget {} out of range [{},{}]",
                config.budget, support.min, support.max
            ),
        ));
    }
    if config.mode == Mode::Auto && !support.dynamic_allowed {
        if has_levels && support.min == 0 && support.max == 0 {
            config.mode = Mode::Level;
            config.level = clamp_level("medium", &support.levels).into();
            config.budget = 0;
        } else {
            let mid = ((i128::from(support.min) + i128::from(support.max)) / 2) as i64;
            if mid <= 0 && support.zero_allowed {
                config.mode = Mode::None;
                config.budget = 0;
            } else {
                config.mode = Mode::Budget;
                config.budget = if mid <= 0 { support.min } else { mid };
            }
        }
    }
    if config.mode == Mode::None && to == "claude" {
        if !support.zero_allowed {
            if let Some(level) = lowest_level(&support.levels) {
                config.mode = Mode::Level;
                config.budget = 0;
                config.level = level.into();
            } else {
                config.budget = 0;
                config.level.clear();
            }
        } else {
            config.budget = 0;
            config.level.clear();
        }
    } else {
        if matches!(config.mode, Mode::Budget | Mode::Auto | Mode::None) {
            config.budget = clamp_budget(config.budget, support);
        }
        if config.mode == Mode::None
            && has_levels
            && (config.budget > 0 || (!support.zero_allowed && !supported("none", &support.levels)))
        {
            if let Some(level) = lowest_level(&support.levels) {
                config.level = level.into();
            }
        }
    }
    Ok(config)
}

fn clamp_budget(value: i64, support: &ThinkingSupport) -> i64 {
    if value == -1 {
        return value;
    }
    if value == 0 && !support.zero_allowed {
        return support.min;
    }
    if support.min == 0 && support.max == 0 {
        return value;
    }
    if value < support.min {
        if value == 0 && support.zero_allowed {
            0
        } else {
            support.min
        }
    } else if value > support.max {
        support.max
    } else {
        value
    }
}
