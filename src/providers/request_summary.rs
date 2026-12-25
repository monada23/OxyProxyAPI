use crate::{
    registry::ModelInfo,
    translate::common::summary::{self, SummaryConfig, SummaryMode},
};
use serde_json::Value;

pub(super) fn request_summary(
    body: &Value,
    source: &Value,
    original: &[u8],
    from: &str,
    to: &str,
    model: Option<&ModelInfo>,
) -> SummaryConfig {
    let target = summary::extract(body, to, from != to);
    if target.mode != SummaryMode::Unspecified {
        return target;
    }
    let intent = summary::translated(source, from, to);
    if intent.mode == SummaryMode::Unspecified {
        if original.is_empty() {
            return SummaryConfig::default();
        }
        return serde_json::from_slice::<Value>(original)
            .map(|original| summary::translated(&original, from, to))
            .unwrap_or_default();
    }
    if from == to
        || !crate::translate::has_native_request_transformer(from, to)
        || summary::can_represent(body, to, model, &intent)
    {
        SummaryConfig::default()
    } else {
        intent
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn target_visibility_overrides_source_for_native_routes() {
        for (from, to, source, body) in [
            (
                "openai",
                "gemini",
                json!({"include_reasoning":true}),
                json!({"generationConfig":{"thinkingConfig":{"includeThoughts":false}}}),
            ),
            (
                "gemini",
                "openai",
                json!({"generationConfig":{"thinkingConfig":{"includeThoughts":true}}}),
                json!({"reasoning":{"exclude":true}}),
            ),
            (
                "gemini",
                "interactions",
                json!({"generationConfig":{"thinkingConfig":{"includeThoughts":true}}}),
                json!({"generation_config":{"thinking_summaries":"none"}}),
            ),
            (
                "gemini",
                "codex",
                json!({"generationConfig":{"thinkingConfig":{"includeThoughts":true}}}),
                json!({"reasoning":{"summary":null}}),
            ),
            (
                "openai",
                "claude",
                json!({"include_reasoning":true}),
                json!({"thinking":{"type":"adaptive","display":"omitted"}}),
            ),
        ] {
            assert_eq!(
                request_summary(&body, &source, b"{}", from, to, None).mode,
                SummaryMode::Disabled,
                "{from} -> {to}"
            );
        }
    }

    #[test]
    fn removed_representable_visibility_stays_removed() {
        let source = json!({"include_reasoning":true});
        assert_eq!(
            request_summary(&json!({}), &source, b"{}", "openai", "gemini", None).mode,
            SummaryMode::Unspecified
        );
        assert_eq!(
            request_summary(
                &json!({"thinking":{"type":"adaptive"}}),
                &source,
                b"{}",
                "openai",
                "claude",
                None
            )
            .mode,
            SummaryMode::Unspecified
        );
    }

    #[test]
    fn unrepresentable_visibility_and_intercepted_original_are_preserved() {
        let source = json!({"include_reasoning":true});
        assert_eq!(
            request_summary(&json!({}), &source, b"{}", "openai", "claude", None).mode,
            SummaryMode::Enabled
        );
        assert_eq!(
            request_summary(
                &json!({}),
                &json!({}),
                br#"{"include_reasoning":false}"#,
                "openai",
                "gemini",
                None
            )
            .mode,
            SummaryMode::Disabled
        );
        assert_eq!(
            request_summary(
                &json!({}),
                &json!({"include_reasoning":false}),
                b"{}",
                "openai",
                "codex",
                None
            )
            .mode,
            SummaryMode::Disabled
        );
    }

    #[test]
    fn native_effort_is_summary_intent_but_cross_format_claude_effort_is_not() {
        let body = json!({"reasoning_effort":"high"});
        assert_eq!(
            request_summary(&body, &body, b"{}", "openai", "openai", None).mode,
            SummaryMode::Enabled
        );
        assert_eq!(
            request_summary(&json!({}), &body, b"{}", "openai", "claude", None).mode,
            SummaryMode::Unspecified
        );
    }
}
