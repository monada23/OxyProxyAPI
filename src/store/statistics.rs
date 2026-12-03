use super::{IterationTotals, StoreError, UsageTotals};
use serde_json::Value;
use std::collections::BTreeMap;

const SUBMODAL_FIELDS: &[&str] = &[
    "text_input_tokens",
    "image_input_tokens",
    "audio_input_tokens",
    "video_input_tokens",
    "file_input_tokens",
    "cached_text_tokens",
    "cached_image_tokens",
    "cached_audio_tokens",
    "text_output_tokens",
    "image_output_tokens",
    "audio_output_tokens",
    "accepted_prediction_tokens",
    "rejected_prediction_tokens",
];
const ITERATION_FIELDS: &[&str] = &[
    "input_tokens",
    "output_tokens",
    "thinking_tokens",
    "reasoning_tokens",
    "cache_read_input_tokens",
    "cache_creation_input_tokens",
    "cache_creation_5m_tokens",
    "cache_creation_1h_tokens",
];

fn add(target: &mut BTreeMap<String, i64>, name: &str, value: &Value) -> Result<(), StoreError> {
    if let Some(value) = value.as_i64().filter(|n| *n >= 0) {
        let entry = target.entry(name.into()).or_default();
        *entry = entry.checked_add(value).ok_or(StoreError::Accounting)?;
    }
    Ok(())
}
fn cache_ttls(
    target: &mut BTreeMap<String, i64>,
    detail: &Value,
    iteration: bool,
) -> Result<(), StoreError> {
    let cache = detail.get(if iteration {
        "cache_creation"
    } else {
        "cache_details"
    });
    if let Some(ttls) = cache
        .and_then(|v| v.get("by_ttl"))
        .and_then(Value::as_object)
    {
        for (name, value) in ttls {
            add(target, name, value)?;
        }
    }
    for ttl in ["5m", "30m", "1h", "12h"] {
        if cache
            .and_then(|v| v.get("by_ttl"))
            .and_then(|v| v.get(ttl))
            .is_some()
        {
            continue;
        }
        if let Some(value) = cache
            .and_then(|v| v.get(format!("ephemeral_{ttl}_input_tokens")))
            .or_else(|| detail.get(format!("cache_creation_{ttl}_tokens")))
        {
            add(target, ttl, value)?;
        }
    }
    Ok(())
}

/// Submodal and iteration counters are observations, never extra billing buckets.
pub(super) fn aggregate_detail(total: &mut UsageTotals, detail: &Value) -> Result<(), StoreError> {
    for name in SUBMODAL_FIELDS {
        if let Some(value) = detail.get(*name) {
            add(&mut total.submodal_tokens, name, value)?;
        }
    }
    cache_ttls(&mut total.cache_creation_tokens_by_ttl, detail, false)?;
    if let Some(iterations) = detail.get("iterations").and_then(Value::as_array) {
        for iteration in iterations {
            let kind = iteration.get("type").and_then(Value::as_str).unwrap_or("");
            let model = iteration.get("model").and_then(Value::as_str).unwrap_or("");
            let index = if let Some(index) = total
                .iterations
                .iter()
                .position(|v| v.kind == kind && v.model == model)
            {
                index
            } else {
                total.iterations.push(IterationTotals {
                    kind: kind.into(),
                    model: model.into(),
                    ..Default::default()
                });
                total.iterations.len() - 1
            };
            let entry = &mut total.iterations[index];
            entry.count = entry.count.checked_add(1).ok_or(StoreError::Accounting)?;
            for name in ITERATION_FIELDS {
                if let Some(value) = iteration.get(*name) {
                    add(&mut entry.tokens, name, value)?;
                }
            }
            cache_ttls(&mut entry.cache_creation_tokens_by_ttl, iteration, true)?;
        }
    }
    total
        .iterations
        .sort_by(|a, b| (&a.kind, &a.model).cmp(&(&b.kind, &b.model)));
    if let Some(extra) = detail
        .pointer("/tool_usage_details/extra")
        .and_then(Value::as_object)
    {
        for (name, value) in extra {
            add(&mut total.tool, &format!("extra.{name}"), value)?;
        }
    }
    Ok(())
}
