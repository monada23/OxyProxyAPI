use super::{
    NativePlugin, PluginRegistration, TranslationHooks, adapters::PluginAdapter,
    translation::decode_body,
};
use crate::{registry::ModelInfo, translate::common::thinking::ThinkingConfig};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub(super) async fn identifier(
    native: &NativePlugin,
    registration: &PluginRegistration,
    cancel: CancellationToken,
) -> Option<Arc<str>> {
    if registration
        .capabilities
        .get("thinking_applier")
        .and_then(Value::as_bool)
        != Some(true)
    {
        return None;
    }
    match native
        .rpc::<Value>(cancel, "thinking.identifier", &json!({}))
        .await
    {
        Ok(value) => value
            .as_object()
            .and_then(|fields| {
                fields
                    .iter()
                    .rev()
                    .find(|(key, _)| key.eq_ignore_ascii_case("identifier"))
            })
            .and_then(|(_, value)| value.as_str())
            .map(|name| name.trim().to_lowercase())
            .filter(|name| !name.is_empty())
            .map(Arc::from),
        Err(error) => {
            tracing::warn!(plugin = native.id(), %error, "plugin thinking identifier failed");
            None
        }
    }
}

impl TranslationHooks {
    pub(crate) fn has_thinking_applier(&self, provider: &str, target: &str) -> bool {
        self.thinking_applier(provider, target).is_some()
    }

    pub(crate) fn thinking_applier(&self, provider: &str, target: &str) -> Option<&PluginAdapter> {
        let provider = provider.trim().to_lowercase();
        let target = target.trim().to_lowercase();
        let target = if target == "openai-response" {
            "codex"
        } else {
            &target
        };
        for name in [provider.as_str(), target] {
            if name.is_empty()
                || matches!(
                    name,
                    "gemini"
                        | "claude"
                        | "openai"
                        | "codex"
                        | "antigravity"
                        | "kimi"
                        | "kimi-ai"
                        | "kimi.ai"
                        | "kimi.com"
                        | "xai"
                        | "interactions"
                )
            {
                continue;
            }
            if let Some(adapter) = self
                .active
                .iter()
                .filter(|adapter| {
                    adapter.is_available() && adapter.thinking_identifier.as_deref() == Some(name)
                })
                .min_by(|left, right| {
                    right
                        .priority
                        .cmp(&left.priority)
                        .then_with(|| left.native.id().cmp(right.native.id()))
                })
            {
                return Some(adapter);
            }
        }
        None
    }
}

impl PluginAdapter {
    pub(crate) async fn apply_thinking(
        &self,
        body: &mut Value,
        config: &ThinkingConfig,
        model: &ModelInfo,
        cancel: CancellationToken,
    ) {
        if !self.is_available() {
            return;
        }
        let Ok(raw) = serde_json::to_vec(body) else {
            return;
        };
        let metadata = |key, alias| {
            model
                .metadata
                .get(key)
                .or_else(|| model.metadata.get(alias))
        };
        let nonempty_strings = |value: &&Value| {
            value
                .as_array()
                .is_some_and(|values| !values.is_empty() && values.iter().all(Value::is_string))
        };
        let request = json!({
            "Provider": self.thinking_identifier.as_deref().unwrap_or_default(),
            "Model": {
                "ID": model.id,
                "Object": model.object,
                "Created": model.created,
                "OwnedBy": model.owned_by,
                "Type": model.kind,
                "DisplayName": model.metadata.get("display_name").and_then(Value::as_str).unwrap_or_default(),
                "Name": model.metadata.get("name").and_then(Value::as_str).unwrap_or_default(),
                "Version": model.metadata.get("version").and_then(Value::as_str).unwrap_or_default(),
                "Description": model.metadata.get("description").and_then(Value::as_str).unwrap_or_default(),
                "InputTokenLimit": metadata("input_token_limit", "inputTokenLimit").and_then(Value::as_i64).unwrap_or_default(),
                "OutputTokenLimit": metadata("output_token_limit", "outputTokenLimit").and_then(Value::as_i64).unwrap_or_default(),
                "SupportedGenerationMethods": metadata("supported_generation_methods", "supportedGenerationMethods").filter(nonempty_strings),
                "ContextLength": model.metadata.get("context_length").and_then(Value::as_i64).unwrap_or_default(),
                "MaxCompletionTokens": model.metadata.get("max_completion_tokens").and_then(Value::as_i64).unwrap_or_default(),
                "SupportedParameters": model.metadata.get("supported_parameters").filter(nonempty_strings),
                "SupportedInputModalities": metadata("supported_input_modalities", "supportedInputModalities").filter(nonempty_strings),
                "SupportedOutputModalities": metadata("supported_output_modalities", "supportedOutputModalities").filter(nonempty_strings),
                "Thinking": model.thinking.as_ref().map(|support| json!({
                    "Min": support.min,
                    "Max": support.max,
                    "ZeroAllowed": support.zero_allowed,
                    "DynamicAllowed": support.dynamic_allowed,
                    "DisableType": support.disable_type,
                    "Levels": (!support.levels.is_empty()).then_some(&support.levels),
                })),
                "UserDefined": model.user_defined,
            },
            "Config": { "Mode": config.mode, "Budget": config.budget, "Level": config.level },
            "Body": STANDARD.encode(raw),
        });
        match self.invoke(cancel, "thinking.apply", request).await {
            Ok(value) => match decode_body(value) {
                Ok(Some(raw)) => match serde_json::from_slice(&raw) {
                    Ok(next) => *body = next,
                    Err(error) => {
                        tracing::warn!(plugin = self.native.id(), %error, "invalid plugin thinking JSON")
                    }
                },
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(plugin = self.native.id(), %error, "invalid plugin thinking body")
                }
            },
            Err(error) => self.report_failure(&error),
        }
    }
}
