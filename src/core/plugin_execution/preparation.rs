use std::sync::Arc;

use bytes::Bytes;
use http::StatusCode;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::{Executor, PluginFormats, failure, response};
use crate::{
    core::{CredentialSnapshot, ExecutionError, ExecutionRequest, RequestContext},
    registry::ModelInfo,
    translate::{
        self,
        common::{
            payload::{self, PayloadInput},
            summary::{self, SummaryConfig, SummaryMode},
            thinking,
            thinking_pipeline::{self, ThinkingInput},
        },
    },
};

pub(super) fn input_format(request: &ExecutionRequest) -> String {
    if request.source_format.is_empty() {
        return "openai".to_owned();
    }
    translate::normalize_executor_format(&request.source_format).unwrap_or_default()
}

pub(super) fn select_input(formats: &[Arc<str>], requested: &str) -> Option<Arc<str>> {
    formats
        .iter()
        .find(|format| format.as_ref() == requested)
        .or_else(|| {
            formats.iter().find(|format| {
                requested.is_empty() || translate::has_native_request_transformer(requested, format)
            })
        })
        .cloned()
}

pub(super) fn select_output(
    formats: &[Arc<str>],
    requested: &str,
    input: &str,
    context: &RequestContext,
) -> Option<Arc<str>> {
    let available = |format: &str| {
        requested.is_empty()
            || format == requested
            || response::has_native_transform(format, requested)
            || context
                .translation_hooks
                .as_ref()
                .is_some_and(|hooks| hooks.has_response_translator())
    };
    formats
        .iter()
        .find(|format| format.as_ref() == requested)
        .or_else(|| {
            formats
                .iter()
                .find(|format| format.as_ref() == input && available(format))
        })
        .or_else(|| formats.iter().find(|format| available(format)))
        .cloned()
}

pub(super) async fn prepare(
    executor: &Executor,
    mut request: ExecutionRequest,
    source_format: &str,
    input: &str,
    credential: &CredentialSnapshot,
    context: &RequestContext,
    cancel: &CancellationToken,
) -> Result<(ExecutionRequest, PluginFormats), ExecutionError> {
    let Executor::Plugin {
        output_formats,
        provider,
        config,
        catalogs,
        registry,
        models,
        local,
        adapter,
        ..
    } = executor
    else {
        unreachable!("plugin preparation")
    };
    let requested = if request.response_format.is_empty() {
        source_format.to_owned()
    } else {
        translate::normalize_executor_format(&request.response_format).unwrap_or_default()
    };
    let output = select_output(output_formats, &requested, input, context).ok_or_else(|| {
        failure(
            StatusCode::BAD_REQUEST,
            "unsupported_executor_format",
            "Plugin executor has no supported output format",
        )
    })?;
    let requested_model = request.model.clone();
    let mut base_model = local
        .as_ref()
        .map(|local| local.prepare(&request))
        .transpose()?
        .unwrap_or(request.model.trim())
        .to_owned();
    let lookup_plugin = |id: &str| {
        registry.lookup_model_info(id, provider).or_else(|| {
            models
                .iter()
                .find(|model| model.id.trim().eq_ignore_ascii_case(id.trim()))
                .cloned()
        })
    };
    let mut plugin_info = lookup_plugin(&base_model);
    if local.is_none() && plugin_info.is_none() {
        let parsed = thinking::parse_suffix(&request.model);
        if parsed.value.is_some() {
            base_model = parsed.model.trim().to_owned();
            plugin_info = lookup_plugin(&base_model);
        }
    }
    if base_model.is_empty() {
        base_model = request.model.to_string();
    }
    let resolved_info = request
        .metadata
        .get("resolved_model_info")
        .or_else(|| request.metadata.get("home_model_info"))
        .or_else(|| credential.metadata.get("home_model_info"))
        .and_then(|value| serde_json::from_value::<ModelInfo>(value.clone()).ok())
        .map(Arc::new);
    let registry_info = registry
        .lookup_model_info(&base_model, provider)
        .or_else(|| catalogs.lookup_in(&base_model, provider))
        .or_else(|| catalogs.lookup(&base_model));
    let info = resolved_info
        .as_ref()
        .or(registry_info.as_ref())
        .or(plugin_info.as_ref());
    let plugin_applier = context
        .translation_hooks
        .as_ref()
        .is_some_and(|hooks| hooks.has_thinking_applier(provider, input));
    let native_applier = matches!(
        provider.as_ref(),
        "openai"
            | "codex"
            | "claude"
            | "gemini"
            | "antigravity"
            | "interactions"
            | "kimi"
            | "kimi-ai"
            | "kimi.ai"
            | "kimi.com"
            | "xai"
    );
    let has_thinking_target = resolved_info.is_some()
        || plugin_info.is_some()
        || registry_info.is_some()
        || plugin_applier
        || native_applier;

    if local.is_some() && !source_format.is_empty() && source_format != input {
        if let Ok(mut body) = serde_json::from_slice::<Value>(&request.payload) {
            if source_format == "gemini"
                && body.get("contents").is_none()
                && body.get("request").is_some_and(Value::is_object)
            {
                body = body["request"].take();
            }
            set_body_model(&mut body, &base_model);
            request.payload = Bytes::from(body.to_string());
        }
    }
    let source_payload = request.payload.clone();
    let translated = translate::translate_request_envelope(
        source_format,
        input,
        &base_model,
        source_payload.clone(),
        request.stream && request.operation.as_ref() != "count_tokens",
        context,
        info.map(Arc::as_ref),
        cancel.clone(),
    )
    .await?;
    let mut body = serde_json::from_slice::<Value>(&translated.body).ok();
    if local.is_some() || has_thinking_target {
        request.model = Arc::from(base_model.as_str());
    }
    if let Some(body) = body.as_mut() {
        let baseline = body.clone();
        if local.is_some() {
            set_body_model(body, &base_model);
        } else if (has_thinking_target
            || adapter
                .registration
                .capabilities
                .get("home_auth_provider")
                .and_then(Value::as_str)
                .is_some_and(|value| !value.is_empty()))
            && !request.model.is_empty()
            && body.get("model").is_some()
        {
            body["model"] = json!(request.model);
        }
        let wrapped_gemini = input == "gemini"
            && body.get("contents").is_none()
            && body.get("request").is_some_and(Value::is_object);
        let source = serde_json::from_slice::<Value>(&source_payload).ok();
        let original = serde_json::from_slice::<Value>(&request.original_payload).ok();
        let thinking_body = if local.is_some() && wrapped_gemini {
            &mut body["request"]
        } else {
            &mut *body
        };
        let summary = request_summary(
            thinking_body,
            source.as_ref(),
            original.as_ref(),
            source_format,
            input,
            info.map(Arc::as_ref),
        );
        thinking_pipeline::apply_with_plugins(
            thinking_body,
            ThinkingInput {
                model: &requested_model,
                source_format,
                target_format: input,
                provider,
                model_info: info.map(Arc::as_ref),
                source: source.as_ref(),
                summary,
                configuration_updates_changed: translated.configuration_updates_changed,
            },
            context.translation_hooks.as_deref(),
            cancel.clone(),
        )
        .await
        .map_err(|error| {
            failure(
                StatusCode::BAD_REQUEST,
                "invalid_thinking_config",
                &error.to_string(),
            )
        })?;
        let config = config
            .read()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        payload::apply(
            body,
            PayloadInput {
                config: &config.value,
                model: &base_model,
                requested_model: &context.requested_model,
                source_model_ids: &[],
                protocol: input,
                source_protocol: source_format,
                target_executor: provider,
                root: if input == "antigravity" || wrapped_gemini {
                    "request"
                } else {
                    ""
                },
                original: Some(&baseline),
                request_path: &request.path,
                headers: &request.headers,
                credential: None,
                catalogs,
                tracked_paths: &[],
            },
        );
        request.payload = if *body == baseline {
            translated.body
        } else {
            Bytes::from(body.to_string())
        };
    } else {
        request.payload = translated.body;
    }
    if request.original_payload.is_empty() {
        request.original_payload = request.payload.clone();
    }
    request.source_format = Arc::from(input);
    request.response_format = output.clone();
    Ok((
        request,
        PluginFormats {
            output,
            requested: Arc::from(requested),
        },
    ))
}

fn set_body_model(body: &mut Value, model: &str) {
    if body.get("model").is_some() {
        body["model"] = json!(model);
    }
    if let Some(inner) = body.get_mut("request").filter(|inner| inner.is_object()) {
        if inner.get("model").is_some() {
            inner["model"] = json!(model);
        }
    }
}

fn request_summary(
    body: &Value,
    source: Option<&Value>,
    original: Option<&Value>,
    from: &str,
    to: &str,
    model: Option<&ModelInfo>,
) -> SummaryConfig {
    let target = summary::extract(body, to, from != to);
    if target.mode != SummaryMode::Unspecified {
        return target;
    }
    let current = source
        .map(|source| summary::translated(source, from, to))
        .unwrap_or_default();
    if current.mode == SummaryMode::Unspecified {
        return original
            .map(|original| summary::translated(original, from, to))
            .unwrap_or_default();
    }
    if from == to || !translate::has_native_request_transformer(from, to) {
        return SummaryConfig::default();
    }
    if summary::can_represent(body, to, model, &current) {
        SummaryConfig::default()
    } else {
        current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalized_summary_controls_remain_authoritative() {
        let source = json!({"generationConfig":{"thinkingConfig":{"includeThoughts":true}}});
        let normalized = json!({"messages":[], "reasoning":{"enabled":true}});
        assert_eq!(
            request_summary(&normalized, Some(&source), None, "gemini", "openai", None).mode,
            SummaryMode::Enabled
        );
        assert_eq!(
            request_summary(
                &json!({"messages":[]}),
                Some(&source),
                None,
                "gemini",
                "claude",
                None
            )
            .mode,
            SummaryMode::Enabled
        );
        assert_eq!(
            request_summary(
                &json!({"thinking":{"type":"adaptive"}}),
                Some(&source),
                None,
                "gemini",
                "claude",
                None
            )
            .mode,
            SummaryMode::Unspecified
        );
        assert_eq!(
            request_summary(
                &json!({"contents":[]}),
                Some(&json!({"reasoning":{"summary":"auto"}})),
                None,
                "openai",
                "gemini",
                None
            )
            .mode,
            SummaryMode::Unspecified
        );
    }
}
