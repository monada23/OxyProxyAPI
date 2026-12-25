use super::{
    json::{remove, remove_empty},
    summary::{self, SummaryConfig, SummaryMode},
    thinking::{self, Mode, ThinkingConfig, ThinkingError},
    thinking_apply,
    thinking_fields::{self, has_config},
};
use crate::plugin::TranslationHooks;
use crate::registry::ModelInfo;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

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
    apply_inner(body, input, false).map(|_| ())
}

pub async fn apply_with_plugins(
    body: &mut Value,
    input: ThinkingInput<'_>,
    hooks: Option<&TranslationHooks>,
    cancel: CancellationToken,
) -> Result<(), ThinkingError> {
    let Some(adapter) =
        hooks.and_then(|hooks| hooks.thinking_applier(input.provider, input.target_format))
    else {
        return apply(body, input);
    };
    let model_info = input.model_info;
    let provider = input.provider;
    let empty_model;
    let model = match model_info {
        Some(model) => model,
        None => {
            // CPA sends an empty plugin ModelInfo for a missing catalog entry.
            empty_model = ModelInfo::default();
            &empty_model
        }
    };
    let target = input.target_format.trim().to_lowercase();
    let target = if target == "openai-response" {
        "codex"
    } else {
        &target
    };
    let from = input.source_format.trim().to_lowercase();
    if matches!(target, "codex" | "xai")
        && matches!(from.as_str(), "codex" | "openai-response")
        && model.support_configuration_update
    {
        for (path, config) in response_efforts(
            body,
            model,
            thinking::parse_suffix(input.model).value,
            &from,
            target,
        )? {
            let mut normalized = serde_json::json!({});
            adapter
                .apply_thinking(&mut normalized, &config, model, cancel.clone())
                .await;
            if let Some(effort) = normalized.pointer("/reasoning/effort").cloned() {
                *body.pointer_mut(&path).unwrap() = effort;
            }
        }
    }
    if let Some(pending) = apply_inner(body, input, true)? {
        adapter
            .apply_thinking(body, &pending.config, model, cancel)
            .await;
        if pending.config.mode == Mode::None
            && pending.config.budget == 0
            && pending.config.level.is_empty()
        {
            return Ok(());
        }
        if pending.native_responses {
            return Ok(());
        }
        let mut visibility = pending.summary;
        if pending.target == "claude" && pending.requested_off {
            remove(body, "/thinking/block_binding");
            visibility = SummaryConfig {
                mode: SummaryMode::Disabled,
                detail: String::new(),
            };
        }
        summary::apply(body, &pending.target, provider, model_info, &visibility);
    }
    Ok(())
}

struct PendingThinking {
    config: ThinkingConfig,
    target: String,
    summary: SummaryConfig,
    native_responses: bool,
    requested_off: bool,
}

fn apply_inner(
    body: &mut Value,
    input: ThinkingInput<'_>,
    plugin: bool,
) -> Result<Option<PendingThinking>, ThinkingError> {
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
    let model = if !plugin
        && matches!(target, "openai" | "codex" | "xai")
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
    if !plugin
        && !matches!(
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
        )
    {
        return Ok(None);
    }
    let native_responses = response_target && response_source && supports_updates;
    if native_responses && !plugin {
        for (path, config) in response_efforts(body, model, suffix.value, from, target)? {
            let mut normalized = serde_json::json!({});
            thinking_apply::apply(&mut normalized, target, &config, model);
            if let Some(effort) = normalized.pointer("/reasoning/effort").cloned() {
                *body.pointer_mut(&path).unwrap() = effort;
            }
        }
    }
    if native_responses && suffix.value.is_none() {
        return Ok(None);
    }
    if !plugin
        && from == "claude"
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
        return Ok(None);
    }
    if model.user_defined || (plugin && model.thinking.is_none()) {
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
            return Ok(None);
        }
        if !plugin && model.thinking.is_some() {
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
        if !plugin
            && config.mode == Mode::Level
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
        if plugin {
            return Ok(Some(PendingThinking {
                config,
                target: target.into(),
                summary: input.summary,
                native_responses,
                requested_off: false,
            }));
        }
        thinking_apply::apply(body, target, &config, model);
        if config.mode == Mode::None && config.budget == 0 && config.level.is_empty() {
            return Ok(None);
        }
        if native_responses
            || (target == "antigravity"
                && body
                    .pointer("/request/generationConfig/thinkingConfig")
                    .is_none())
        {
            return Ok(None);
        }
        summary::apply(
            body,
            target,
            input.provider,
            input.model_info,
            &input.summary,
        );
        return Ok(None);
    }
    if model.thinking.is_none() {
        if response_target {
            remove(body, "/reasoning/effort");
            remove_empty(body, "/reasoning");
        } else {
            thinking_apply::strip(body, target, false);
        }
        return Ok(None);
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
        return Ok(None);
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
    if plugin {
        return Ok(Some(PendingThinking {
            config: validated,
            target: target.into(),
            summary: input.summary,
            native_responses,
            requested_off: config.mode == Mode::None
                || (config.mode == Mode::Budget && config.budget == 0),
        }));
    }
    thinking_apply::apply(body, target, &validated, model);
    if validated.mode == Mode::None && validated.budget == 0 && validated.level.is_empty() {
        return Ok(None);
    }
    if native_responses
        || (target == "antigravity"
            && body
                .pointer("/request/generationConfig/thinkingConfig")
                .is_none())
    {
        return Ok(None);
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
    Ok(None)
}

fn response_efforts(
    body: &Value,
    model: &ModelInfo,
    suffix: Option<&str>,
    from: &str,
    target: &str,
) -> Result<Vec<(String, ThinkingConfig)>, ThinkingError> {
    if model.user_defined
        || model
            .thinking
            .as_ref()
            .is_none_or(|support| support.levels.is_empty())
    {
        return Ok(Vec::new());
    }
    let mut paths = Vec::new();
    if !suffix.is_some_and(|suffix| has_config(&thinking::suffix_config(suffix))) {
        paths.push("/reasoning/effort".to_owned());
    }
    if let Some(items) = body.get("input").and_then(Value::as_array) {
        for (index, item) in items.iter().enumerate() {
            if item.get("type").and_then(Value::as_str) == Some("configuration_update") {
                paths.push(format!("/input/{index}/reasoning/effort"));
            }
        }
    }
    let mut configs = Vec::new();
    for path in paths {
        let Some(effort) = body
            .pointer(&path)
            .and_then(Value::as_str)
            .filter(|effort| !effort.trim().is_empty())
        else {
            continue;
        };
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
        configs.push((path, config));
    }
    Ok(configs)
}

fn same_family(a: &str, b: &str) -> bool {
    a == b
        || (matches!(a, "gemini" | "antigravity") && matches!(b, "gemini" | "antigravity"))
        || (matches!(a, "openai" | "openai-response" | "codex")
            && matches!(b, "openai" | "openai-response" | "codex"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plugin::{NativePlugin, adapters::PluginAdapter};
    use serde_json::json;
    use std::{
        process::Command,
        sync::{Arc, Mutex},
    };

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unknown_catalog_model_uses_empty_plugin_model_info() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(if cfg!(target_os = "macos") {
            "thinking.dylib"
        } else if cfg!(windows) {
            "thinking.dll"
        } else {
            "thinking.so"
        });
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg("tests/fixtures/plugin/native.c")
            .arg("-o")
            .arg(&path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let observed = Arc::new(Mutex::new(Vec::<Value>::new()));
        let captured = observed.clone();
        let native = NativePlugin::load(
            "thinking",
            &path,
            Arc::new(move |_, method, body| {
                assert_eq!(method, "host.log");
                captured
                    .lock()
                    .unwrap()
                    .push(serde_json::from_slice(body).unwrap());
                Ok(b"{\"ok\":true,\"result\":null}".to_vec())
            }),
        )
        .unwrap();
        native
            .rpc::<Value>(
                CancellationToken::new(),
                "fixture.configure_stream",
                &json!({"capture":12}),
            )
            .await
            .unwrap();
        let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
            .await
            .unwrap();
        let hooks = TranslationHooks::new(Arc::from([adapter]));
        let known = ModelInfo {
            id: "known-model".into(),
            user_defined: true,
            ..Default::default()
        };
        for (model_info, model, effort) in [
            (None, "unknown-model(high)", "high"),
            (None, "unknown-model", "low"),
            (Some(&known), "known-model(high)", "high"),
        ] {
            let mut body = json!({"reasoning_effort":"low"});
            apply_with_plugins(
                &mut body,
                ThinkingInput {
                    model,
                    source_format: "openai",
                    target_format: "gemini",
                    provider: "fixture-thinking",
                    model_info,
                    source: None,
                    summary: SummaryConfig::default(),
                    configuration_updates_changed: false,
                },
                Some(&hooks),
                CancellationToken::new(),
            )
            .await
            .unwrap();
            assert_eq!(body, json!({"plugin_applied":true}));
            let calls = observed.lock().unwrap();
            let call = calls.last().unwrap();
            assert_eq!(
                call["Config"],
                json!({"Mode":"level","Budget":0,"Level":effort})
            );
            assert_eq!(
                call["Model"],
                json!({
                    "ID": model_info.map_or("", |model| model.id.as_ref()),
                    "Object": "",
                    "Created": 0,
                    "OwnedBy": "",
                    "Type": "",
                    "DisplayName": "",
                    "Name": "",
                    "Version": "",
                    "Description": "",
                    "InputTokenLimit": 0,
                    "OutputTokenLimit": 0,
                    "SupportedGenerationMethods": null,
                    "ContextLength": 0,
                    "MaxCompletionTokens": 0,
                    "SupportedParameters": null,
                    "SupportedInputModalities": null,
                    "SupportedOutputModalities": null,
                    "Thinking": null,
                    "UserDefined": model_info.is_some(),
                })
            );
        }
        assert_eq!(observed.lock().unwrap().len(), 3);
        native.shutdown();
    }
}
