use super::{
    json::{remove, remove_empty},
    summary::{self, SummaryConfig, SummaryMode},
    thinking::{self, Mode, ThinkingConfig, ThinkingError},
    thinking_apply,
    thinking_fields::{self, has_config},
};
use crate::registry::ModelInfo;
use serde_json::Value;

pub struct ThinkingInput<'a> {
    pub model: &'a str,
    pub source_format: &'a str,
    pub target_format: &'a str,
    pub provider: &'a str,
    pub model_info: Option<&'a ModelInfo>,
    pub source: Option<&'a Value>,
    pub summary: SummaryConfig,
    pub configuration_updates_changed: bool,
}

pub fn apply(body: &mut Value, input: ThinkingInput<'_>) -> Result<(), ThinkingError> {
    let target = input.target_format.trim().to_lowercase();
    let target = if target == "openai-response" {
        "codex"
    } else {
        &target
    };
    let from = input.source_format.trim().to_lowercase();
    let from = if from.is_empty() { target } else { &from };
    let response_target = matches!(target, "codex" | "xai");
    let response_source = matches!(from, "codex" | "openai-response");
    let suffix = thinking::parse_suffix(input.model);
    let unknown = ModelInfo {
        id: suffix.model.into(),
        user_defined: true,
        ..Default::default()
    };
    let original_model = input.model_info.unwrap_or(&unknown);
    let level_only;
    let model = if matches!(target, "openai" | "codex" | "xai")
        && original_model.thinking.as_ref().is_some_and(|support| {
            !support.levels.is_empty() && (support.min > 0 || support.max > 0)
        }) {
        let mut support = original_model.thinking.clone().unwrap();
        support.min = 0;
        support.max = 0;
        level_only = ModelInfo {
            id: original_model.id.clone(),
            kind: original_model.kind.clone(),
            user_defined: original_model.user_defined,
            thinking: Some(support),
            ..Default::default()
        };
        &level_only
    } else {
        original_model
    };
    let mut source_config = ThinkingConfig::default();
    if response_source && (!input.configuration_updates_changed || response_target) {
        source_config = thinking_fields::extract_for_usage(
            if !input.configuration_updates_changed {
                input.source.unwrap_or(body)
            } else {
                body
            },
            "codex",
        );
    }
    let supports_updates = input
        .model_info
        .is_some_and(|model| model.support_configuration_update);
    if response_target && !supports_updates {
        thinking_fields::collapse_updates(body, true);
    }
    if !matches!(
        target,
        "openai"
            | "codex"
            | "xai"
            | "claude"
            | "gemini"
            | "antigravity"
            | "interactions"
            | "kimi"
            | "kimi-ai"
            | "kimi.ai"
            | "kimi.com"
    ) {
        return Ok(());
    }
    let native_responses = response_target && response_source && supports_updates;
    if native_responses
        && !model.user_defined
        && model
            .thinking
            .as_ref()
            .is_some_and(|support| !support.levels.is_empty())
    {
        let mut paths = Vec::new();
        if !suffix
            .value
            .is_some_and(|suffix| has_config(&thinking::suffix_config(suffix)))
        {
            paths.push("/reasoning/effort".to_owned());
        }
        if let Some(items) = body.get("input").and_then(Value::as_array) {
            for (index, item) in items.iter().enumerate() {
                if item.get("type").and_then(Value::as_str) == Some("configuration_update") {
                    paths.push(format!("/input/{index}/reasoning/effort"));
                }
            }
        }
        for path in paths {
            if let Some(effort) = body
                .pointer(&path)
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
            {
                if model
                    .thinking
                    .as_ref()
                    .unwrap()
                    .levels
                    .iter()
                    .any(|level| level.trim().eq_ignore_ascii_case(effort))
                {
                    continue;
                }
                let config = thinking::validate(
                    ThinkingConfig {
                        mode: Mode::Level,
                        level: effort.trim().to_lowercase(),
                        budget: 0,
                    },
                    Some(model),
                    from,
                    target,
                    false,
                )?;
                let mut normalized = serde_json::json!({});
                thinking_apply::apply(&mut normalized, target, &config, model);
                if let Some(effort) = normalized.pointer("/reasoning/effort").cloned() {
                    *body.pointer_mut(&path).unwrap() = effort;
                }
            }
        }
    }
    if native_responses && suffix.value.is_none() {
        return Ok(());
    }
    if from == "claude"
        && target == "claude"
        && suffix.value.is_none()
        && body.get("thinking").is_none_or(Value::is_null)
    {
        summary::apply(
            body,
            target,
            input.provider,
            input.model_info,
            &input.summary,
        );
        return Ok(());
    }
    if model.user_defined {
        let mut config = if let Some(suffix) = suffix.value {
            thinking::suffix_config(suffix)
        } else {
            source_config
        };
        if suffix.value.is_none() && !has_config(&config) {
            config = thinking_fields::extract(body, from);
        }
        if suffix.value.is_none() && !has_config(&config) && from != target {
            config = thinking_fields::extract(body, target);
        }
        if !has_config(&config) {
            summary::apply(
                body,
                target,
                input.provider,
                input.model_info,
                &input.summary,
            );
            return Ok(());
        }
        if model.thinking.is_some() {
            if let Ok(normalized) = thinking::validate(
                config.clone(),
                Some(model),
                from,
                target,
                suffix.value.is_some(),
            ) {
                config = normalized;
            }
        }
        if config.mode == Mode::Level
            && matches!(target, "gemini" | "antigravity")
            && (matches!(config.level.to_lowercase().as_str(), "none" | "auto")
                || (!matches!(from, "gemini" | "antigravity" | "interactions")
                    && model
                        .thinking
                        .as_ref()
                        .is_none_or(|support| support.levels.is_empty())))
        {
            if let Some(budget) = thinking::level_to_budget(&config.level) {
                config.mode = Mode::Budget;
                config.budget = budget;
                config.level.clear();
            }
        }
        thinking_apply::apply(body, target, &config, model);
        if config.mode == Mode::None && config.budget == 0 && config.level.is_empty() {
            return Ok(());
        }
        if native_responses
            || (target == "antigravity"
                && body
                    .pointer("/request/generationConfig/thinkingConfig")
                    .is_none())
        {
            return Ok(());
        }
        summary::apply(
            body,
            target,
            input.provider,
            input.model_info,
            &input.summary,
        );
        return Ok(());
    }
    if model.thinking.is_none() {
        if response_target {
            remove(body, "/reasoning/effort");
            remove_empty(body, "/reasoning");
        } else {
            thinking_apply::strip(body, target, false);
        }
        return Ok(());
    }
    let mut config = if let Some(raw) = suffix.value {
        let config = thinking::suffix_config(raw);
        if !has_config(&config)
            && !native_responses
            && !raw.trim().is_empty()
            && !model.id.trim().eq_ignore_ascii_case(input.model.trim())
        {
            ThinkingConfig {
                mode: Mode::Level,
                level: raw.trim().into(),
                budget: 0,
            }
        } else {
            config
        }
    } else {
        let mut config = source_config;
        if !has_config(&config)
            && !input.configuration_updates_changed
            && input.model_info.is_some()
        {
            if let Some(source) = input.source {
                config = thinking_fields::extract(source, from);
            }
        }
        if !has_config(&config) {
            config = thinking_fields::extract(body, target);
        }
        if !has_config(&config) && from != target {
            config = thinking_fields::extract(body, from);
        }
        config
    };
    if !has_config(&config) {
        if input.model_info.is_some()
            && target == "claude"
            && from != target
            && input.source.is_some_and(|source| {
                summary::extract(source, from, false).mode == SummaryMode::Enabled
            })
            && model
                .thinking
                .as_ref()
                .is_some_and(|support| support.levels.is_empty() && support.min > 0)
            && body
                .pointer("/thinking/type")
                .and_then(Value::as_str)
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("adaptive"))
        {
            for path in [
                "/thinking/type",
                "/thinking/budget_tokens",
                "/thinking/display",
                "/output_config/effort",
            ] {
                remove(body, path);
            }
            remove_empty(body, "/thinking");
            remove_empty(body, "/output_config");
        }
        summary::apply(
            body,
            target,
            input.provider,
            input.model_info,
            &input.summary,
        );
        return Ok(());
    }
    if input.model_info.is_some()
        && config.mode == Mode::Level
        && (from != target
            || (!model.kind.is_empty() && !same_family(target, &model.kind.trim().to_lowercase())))
    {
        let candidates: &[&str] = match config.level.trim().to_lowercase().as_str() {
            "xhigh" => &["xhigh", "max", "high"],
            "max" => &["max", "xhigh", "high"],
            _ => &[],
        };
        if let Some(level) = candidates.iter().find(|candidate| {
            model
                .thinking
                .as_ref()
                .unwrap()
                .levels
                .iter()
                .any(|level| level.trim().eq_ignore_ascii_case(candidate))
        }) {
            config.level = (*level).into();
        }
    }
    let validated = thinking::validate(
        config.clone(),
        Some(model),
        from,
        target,
        suffix.value.is_some(),
    )?;
    thinking_apply::apply(body, target, &validated, model);
    if validated.mode == Mode::None && validated.budget == 0 && validated.level.is_empty() {
        return Ok(());
    }
    if native_responses
        || (target == "antigravity"
            && body
                .pointer("/request/generationConfig/thinkingConfig")
                .is_none())
    {
        return Ok(());
    }
    let mut visibility = input.summary;
    if target == "claude"
        && (config.mode == Mode::None || (config.mode == Mode::Budget && config.budget == 0))
    {
        remove(body, "/thinking/block_binding");
        visibility = SummaryConfig {
            mode: SummaryMode::Disabled,
            detail: String::new(),
        };
    }
    summary::apply(body, target, input.provider, input.model_info, &visibility);
    Ok(())
}

fn same_family(a: &str, b: &str) -> bool {
    a == b
        || (matches!(a, "gemini" | "antigravity") && matches!(b, "gemini" | "antigravity"))
        || (matches!(a, "openai" | "openai-response" | "codex")
            && matches!(b, "openai" | "openai-response" | "codex"))
}
