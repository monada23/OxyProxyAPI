use super::*;
use std::collections::HashSet;

pub const TOOL_METRICS: &[&str] = &[
    "web_search_calls",
    "web_search_queries",
    "web_fetch_calls",
    "num_search_results",
    "num_sources_used",
    "num_server_side_tools_used",
    "tool_calls_requested",
    "tool_calls_executed",
    "x_search_calls",
    "x_posts_fetched",
    "x_users_fetched",
    "code_execution_calls",
    "file_search_calls",
    "mcp_calls",
    "document_search_calls",
    "image_generation_calls",
];
pub const MEDIA_METRICS: &[&str] = &[
    "image_count",
    "media_counts.prompt_media",
    "media_counts.completion_media",
    "media_counts.prompt_audio",
    "media_counts.audio_seconds",
];
const TOKEN_FIELDS: &[&str] = &[
    "input_tokens",
    "output_tokens",
    "reasoning_tokens",
    "cached_tokens",
    "cache_read_tokens",
    "cache_creation_tokens",
    "total_tokens",
    "cache_creation_5m_tokens",
    "cache_creation_30m_tokens",
    "cache_creation_1h_tokens",
    "cache_creation_12h_tokens",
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
    "web_search_requests",
    "image_count",
];

pub fn validate_spec(spec: &PriceSpec) -> Result<(), UsageError> {
    match spec.mode {
        PricingMode::Reported => {
            if !matches!(
                spec.reported_field.as_deref(),
                Some("cost" | "cost_in_usd_ticks")
            ) || spec.token_rates.is_some()
                || !spec.metric_rates.is_empty()
            {
                return Err(UsageError::InvalidNumber(
                    "reported price requires only reported_field".into(),
                ));
            }
        }
        PricingMode::Local => {
            if spec.reported_field.is_some() {
                return Err(UsageError::InvalidNumber(
                    "local price cannot include reported_field".into(),
                ));
            }
            let rates = spec
                .token_rates
                .as_ref()
                .ok_or_else(|| UsageError::MissingMetric("token_rates".into()))?;
            for value in [
                &rates.input_uncached,
                &rates.input_cache_read,
                &rates.input_cache_write,
                &rates.output_non_reasoning,
                &rates.output_reasoning,
                &rates.unclassified,
            ] {
                decimal_ticks(value)?;
            }
            let mut metrics = HashSet::new();
            for rate in &spec.metric_rates {
                if rate.per <= 0
                    || !(TOOL_METRICS.contains(&rate.metric.as_str())
                        || MEDIA_METRICS.contains(&rate.metric.as_str()))
                    || !metrics.insert(rate.metric.as_str())
                {
                    return Err(UsageError::InvalidNumber(
                        "metric must be supported, unique and have positive per".into(),
                    ));
                }
                decimal_ticks(&rate.usd)?;
            }
            if metrics.contains("image_count") && metrics.contains("media_counts.completion_media")
            {
                return Err(UsageError::InvalidNumber("image metrics overlap".into()));
            }
            let summaries = usize::from(metrics.contains("num_server_side_tools_used"))
                + usize::from(metrics.contains("tool_calls_executed"));
            if summaries > 1
                || (summaries > 0
                    && metrics.iter().filter(|m| TOOL_METRICS.contains(m)).count() > 1)
            {
                return Err(UsageError::InvalidNumber(
                    "tool summary metrics overlap".into(),
                ));
            }
        }
    }
    Ok(())
}

fn select_fields(value: &Value, names: &[&str]) -> Value {
    let mut out = Map::new();
    for name in names {
        if let Some(v) = value
            .get(*name)
            .filter(|v| v.is_number() || v.is_string() || v.is_boolean())
        {
            out.insert((*name).into(), v.clone());
        }
    }
    Value::Object(out)
}

/// Persist only the usage schema; provider payloads and arbitrary metadata never enter SQLite.
pub fn sanitize_detail(detail: &Value) -> Value {
    let mut out = Map::new();
    for key in TOKEN_FIELDS {
        if let Some(v) = detail.get(*key).filter(|v| v.is_number()) {
            out.insert((*key).into(), v.clone());
        }
    }
    for key in [
        "response_service_tier",
        "upstream_service_tier",
        "speed",
        "inference_geo",
    ] {
        if let Some(v) = detail.get(key).filter(|v| v.is_string()) {
            out.insert(key.into(), v.clone());
        }
    }
    for (key, fields) in [
        (
            "media_counts",
            &[
                "prompt_media",
                "completion_media",
                "prompt_audio",
                "audio_seconds",
            ][..],
        ),
        ("tool_usage_details", TOOL_METRICS),
        (
            "cost_details",
            &[
                "cost",
                "cost_in_usd_ticks",
                "is_byok",
                "upstream_inference_cost",
                "upstream_inference_prompt_cost",
                "upstream_inference_completions_cost",
            ][..],
        ),
        (
            "image_details",
            &[
                "size",
                "resolution",
                "image_size",
                "aspect_ratio",
                "quality",
                "background",
                "output_format",
                "response_format",
                "mime_type",
                "input_fidelity",
            ][..],
        ),
        (
            "requested_image_details",
            &[
                "size",
                "resolution",
                "image_size",
                "aspect_ratio",
                "quality",
                "background",
                "output_format",
                "response_format",
                "mime_type",
                "input_fidelity",
            ][..],
        ),
        (
            "cache_details",
            &[
                "mode",
                "ttl",
                "retention",
                "ephemeral_5m_input_tokens",
                "ephemeral_30m_input_tokens",
                "ephemeral_1h_input_tokens",
                "ephemeral_12h_input_tokens",
            ][..],
        ),
    ] {
        if let Some(value) = detail.get(key).filter(|v| v.is_object()) {
            let mut selected = select_fields(value, fields);
            if let Some(extra) = value
                .get(if key == "cache_details" {
                    "by_ttl"
                } else {
                    "extra"
                })
                .and_then(Value::as_object)
                .filter(|_| matches!(key, "cache_details" | "tool_usage_details"))
            {
                selected.as_object_mut().unwrap().insert(
                    if key == "cache_details" {
                        "by_ttl"
                    } else {
                        "extra"
                    }
                    .into(),
                    Value::Object(
                        extra
                            .iter()
                            .filter(|(_, v)| v.is_i64())
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect(),
                    ),
                );
            }
            out.insert(key.into(), selected);
        }
    }
    for key in ["cost", "cost_in_usd_ticks"] {
        if let Some(v) = detail.get(key).filter(|v| v.is_number()) {
            out.insert(key.into(), v.clone());
        }
    }
    if let Some(b) = detail
        .get("token_breakdown")
        .or_else(|| detail.get("accounting_v2"))
    {
        let mut selected = select_fields(
            b,
            &[
                "schema_version",
                "quality",
                "total_tokens",
                "unclassified_tokens",
            ],
        );
        if let Some(m) = selected.as_object_mut() {
            m.insert(
                "input".into(),
                select_fields(
                    &b["input"],
                    &[
                        "total_tokens",
                        "uncached_tokens",
                        "cache_read_tokens",
                        "cache_write_tokens",
                    ],
                ),
            );
            m.insert(
                "output".into(),
                select_fields(
                    &b["output"],
                    &["total_tokens", "non_reasoning_tokens", "reasoning_tokens"],
                ),
            );
        }
        out.insert("token_breakdown".into(), selected);
    }
    if let Some(iterations) = detail.get("iterations").and_then(Value::as_array) {
        out.insert(
            "iterations".into(),
            Value::Array(
                iterations
                    .iter()
                    .map(|v| {
                        let mut item = select_fields(
                            v,
                            &[
                                "type",
                                "model",
                                "input_tokens",
                                "output_tokens",
                                "thinking_tokens",
                                "reasoning_tokens",
                                "cache_read_input_tokens",
                                "cache_creation_input_tokens",
                                "cache_creation_5m_tokens",
                                "cache_creation_1h_tokens",
                            ],
                        );
                        if let Some(cache) = v.get("cache_creation") {
                            item.as_object_mut()
                                .unwrap()
                                .insert("cache_creation".into(), artifacts::cache_creation(cache));
                        }
                        item
                    })
                    .collect(),
            ),
        );
    }
    Value::Object(out)
}

pub(super) fn copy_structured_usage(out: &mut Map<String, Value>, usage: &Value) {
    if let Value::Object(fields) = sanitize_detail(usage) {
        out.extend(fields);
    }
    let mut costs = usage
        .get("cost_details")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for key in ["cost", "cost_in_usd_ticks", "is_byok"] {
        if let Some(v) = usage.get(key) {
            costs.insert(key.into(), v.clone());
        }
    }
    if !costs.is_empty() {
        out.insert(
            "cost_details".into(),
            select_fields(
                &Value::Object(costs),
                &[
                    "cost",
                    "cost_in_usd_ticks",
                    "is_byok",
                    "upstream_inference_cost",
                    "upstream_inference_prompt_cost",
                    "upstream_inference_completions_cost",
                ],
            ),
        );
    }
    let mut tools = out
        .get("tool_usage_details")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    for name in [
        "server_side_tool_usage_details",
        "server_side_tool_usage",
        "server_tool_use_details",
        "server_tool_use",
    ] {
        if let Some(object) = usage.get(name).and_then(Value::as_object) {
            for (key, value) in object {
                let canonical = match key.as_str() {
                    "web_search_requests" | "SERVER_SIDE_TOOL_WEB_SEARCH" => "web_search_calls",
                    "web_fetch_requests" => "web_fetch_calls",
                    "x_search_requests" | "SERVER_SIDE_TOOL_X_SEARCH" => "x_search_calls",
                    "code_interpreter_calls"
                    | "code_execution_requests"
                    | "SERVER_SIDE_TOOL_CODE_EXECUTION" => "code_execution_calls",
                    "file_search_requests" | "SERVER_SIDE_TOOL_COLLECTIONS_SEARCH" => {
                        "file_search_calls"
                    }
                    "mcp_requests" | "SERVER_SIDE_TOOL_MCP" => "mcp_calls",
                    "document_search_requests"
                    | "attachment_search_calls"
                    | "attachment_search_requests"
                    | "SERVER_SIDE_TOOL_ATTACHMENT_SEARCH"
                    | "SERVER_SIDE_TOOL_DOCUMENT_SEARCH" => "document_search_calls",
                    "image_generation_requests" => "image_generation_calls",
                    other => other,
                };
                if TOOL_METRICS.contains(&canonical) {
                    tools.insert(canonical.into(), value.clone());
                } else if value.is_i64() {
                    tools
                        .entry("extra")
                        .or_insert_with(|| serde_json::json!({}))
                        .as_object_mut()
                        .unwrap()
                        .insert(key.clone(), value.clone());
                }
            }
        }
    }
    for key in ["num_sources_used", "num_server_side_tools_used"] {
        if let Some(v) = usage.get(key) {
            tools.insert(key.into(), v.clone());
        }
    }
    if let Some(v) = tools.get("web_search_calls") {
        out.insert("web_search_requests".into(), v.clone());
    }
    if !tools.is_empty() {
        out.insert("tool_usage_details".into(), Value::Object(tools));
    }
    for (source, target) in [("speed", "speed"), ("inference_geo", "inference_geo")] {
        if let Some(v) = usage.get(source) {
            out.insert(target.into(), v.clone());
        }
    }
    if let Some(fields) = usage.as_object() {
        for (key, value) in fields {
            if out
                .get("upstream_service_tier")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty())
            {
                break;
            }
            let tier = match key.as_str() {
                "service_tier" => value.as_str(),
                "attribution" => value.get("tier").and_then(Value::as_str),
                _ => None,
            };
            if let Some(tier) = tier {
                out.insert(
                    "upstream_service_tier".into(),
                    Value::String(tier.trim().into()),
                );
            }
        }
    }
}

pub(super) fn apply_cache_metadata(out: &mut Map<String, Value>, root: &Value, usage: &Value) {
    let mut cache = out
        .get("cache_details")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(retention) = root
        .get("prompt_cache_retention")
        .or_else(|| usage.get("prompt_cache_retention"))
        .or_else(|| usage.pointer("/prompt_cache_options/retention"))
    {
        cache.insert("retention".into(), retention.clone());
    }
    let options = root
        .get("prompt_cache_options")
        .or_else(|| usage.get("prompt_cache_options"));
    for key in ["mode", "ttl"] {
        if let Some(v) = options.and_then(|v| v.get(key)) {
            cache.insert(key.into(), v.clone());
        }
    }
    for (key, field) in [("ttl_30m_tokens", "30m"), ("ttl_12h_tokens", "12h")] {
        if let Some(v) = usage
            .pointer("/input_tokens_details/cache_write_tokens_details")
            .or_else(|| usage.pointer("/prompt_tokens_details/cache_write_tokens_details"))
            .and_then(|v| v.get(key))
        {
            cache.insert(format!("ephemeral_{field}_input_tokens"), v.clone());
            out.insert(format!("cache_creation_{field}_tokens"), v.clone());
        }
    }
    if !cache.is_empty() {
        out.insert("cache_details".into(), Value::Object(cache));
    }
}

fn inconsistent(total: i64, fallback: i64) -> TokenBreakdown {
    let resolved = if total > 0 { total } else { fallback.max(0) };
    TokenBreakdown {
        schema_version: 2,
        quality: AccountingQuality::Inconsistent,
        total_tokens: resolved,
        unclassified_tokens: resolved,
        ..TokenBreakdown::default()
    }
}
pub(super) fn subset_breakdown(
    input: i64,
    read: i64,
    write: i64,
    output: i64,
    reasoning: i64,
    total: i64,
    partial: bool,
) -> TokenBreakdown {
    let expected = input.checked_add(output).unwrap_or(0);
    if [input, read, write, output, reasoning, total]
        .iter()
        .any(|n| *n < 0)
        || read.checked_add(write).is_none_or(|n| n > input)
        || reasoning > output
        || input.checked_add(output).is_none()
    {
        return inconsistent(total, expected);
    }
    let resolved = if total == 0 { expected } else { total };
    if resolved < expected || (!partial && resolved != expected) {
        return inconsistent(total, expected);
    }
    let extra = resolved - expected;
    TokenBreakdown {
        schema_version: 2,
        quality: if extra > 0 {
            AccountingQuality::Unclassified
        } else {
            AccountingQuality::Complete
        },
        total_tokens: resolved,
        input: TokenInput {
            total_tokens: input,
            uncached_tokens: input - read - write,
            cache_read_tokens: read,
            cache_write_tokens: write,
        },
        output: TokenOutput {
            total_tokens: output,
            non_reasoning_tokens: output - reasoning,
            reasoning_tokens: reasoning,
        },
        unclassified_tokens: extra,
    }
}

pub fn parse_openai(response: &Value) -> Option<Value> {
    let mut detail = response
        .get("usage")
        .and_then(parse_openai_style_detail)
        .unwrap_or_default();
    apply_cache_metadata(
        &mut detail,
        response,
        response.get("usage").unwrap_or(&Value::Null),
    );
    if let Some(tier) = response.get("service_tier") {
        detail.insert("response_service_tier".into(), tier.clone());
        detail
            .entry("upstream_service_tier")
            .or_insert_with(|| tier.clone());
    }
    parse_output_usage(&mut detail, output_items(response));
    if let Some(choices) = response.get("choices").and_then(Value::as_array) {
        let count = choices
            .iter()
            .filter_map(|c| {
                c.pointer("/message/tool_calls")
                    .or_else(|| c.pointer("/delta/tool_calls"))
                    .and_then(Value::as_array)
            })
            .map(|v| v.len() as i64)
            .sum::<i64>();
        if count > 0 {
            detail
                .entry("tool_usage_details")
                .or_insert_with(|| serde_json::json!({}))
                .as_object_mut()?
                .entry("tool_calls_requested")
                .or_insert(Value::from(count));
        }
    }
    (!detail.is_empty()).then_some(Value::Object(detail))
}

pub fn parse_claude(response: &Value) -> Option<Value> {
    let usage = response
        .get("usage")
        .or_else(|| response.pointer("/message/usage"))?;
    let mut out = Map::new();
    copy_structured_usage(&mut out, usage);
    if ![
        "input_tokens",
        "output_tokens",
        "cache_read_input_tokens",
        "cache_creation_input_tokens",
        "thinking_tokens",
    ]
    .iter()
    .any(|key| usage.get(*key).is_some())
    {
        artifacts::claude_artifacts(&mut out, response);
        return (!out.is_empty()).then_some(Value::Object(out));
    }
    let input = int_at(usage, &["input_tokens"]).unwrap_or(0);
    let read = int_at(usage, &["cache_read_input_tokens"]).unwrap_or(0);
    let write = int_at(usage, &["cache_creation_input_tokens"]).unwrap_or(0);
    let output = int_at(usage, &["output_tokens"]).unwrap_or(0);
    let reasoning = int_at(usage, &["output_tokens_details", "thinking_tokens"])
        .or_else(|| int_at(usage, &["output_tokens_details", "reasoning_tokens"]))
        .or_else(|| int_at(usage, &["thinking_tokens"]))
        .unwrap_or(0)
        .max(0);
    let total = input
        .checked_add(read)
        .and_then(|n| n.checked_add(write))
        .and_then(|n| n.checked_add(output));
    let b = total
        .map(|total| {
            subset_breakdown(
                input
                    .checked_add(read)
                    .and_then(|n| n.checked_add(write))
                    .unwrap_or(-1),
                read,
                write,
                output,
                reasoning,
                total,
                false,
            )
        })
        .unwrap_or_else(|| inconsistent(0, 0));
    for (key, value) in [
        ("input_tokens", input),
        ("output_tokens", output),
        ("reasoning_tokens", reasoning),
        ("cache_read_tokens", read),
        ("cache_creation_tokens", write),
        ("cached_tokens", if read == 0 { write } else { read }),
        ("total_tokens", total.unwrap_or(0)),
    ] {
        out.insert(key.into(), Value::from(value));
    }
    out.insert("token_breakdown".into(), serde_json::to_value(b).ok()?);
    if let Some(speed) = usage.get("speed") {
        out.insert("response_service_tier".into(), speed.clone());
    }
    artifacts::claude_artifacts(&mut out, response);
    Some(Value::Object(out))
}

fn first<'a>(node: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().find_map(|key| node.get(*key))
}
fn count(node: &Value, keys: &[&str]) -> i64 {
    first(node, keys).and_then(Value::as_i64).unwrap_or(0)
}
fn modalities(out: &mut Map<String, Value>, list: Option<&Value>, kind: &str) {
    if let Some(list) = list.and_then(Value::as_array) {
        for entry in list {
            let modality = entry
                .get("modality")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            let modality = if modality == "document" {
                "file"
            } else {
                &modality
            };
            if !matches!(modality, "text" | "image" | "audio" | "video" | "file") {
                continue;
            }
            if let Some(v) = first(entry, &["tokens", "tokenCount", "token_count"]) {
                let key = if kind == "cached" {
                    format!("cached_{modality}_tokens")
                } else {
                    format!("{modality}_{kind}_tokens")
                };
                let sum = out
                    .get(&key)
                    .and_then(Value::as_i64)
                    .unwrap_or(0)
                    .checked_add(v.as_i64().unwrap_or(0));
                if let Some(sum) = sum {
                    out.insert(key, Value::from(sum));
                }
            }
        }
    }
}
fn gemini_detail(node: &Value, interactions: bool) -> Option<Value> {
    node.as_object()?;
    let mut out = Map::new();
    copy_structured_usage(&mut out, node);
    if ![
        "promptTokenCount",
        "prompt_token_count",
        "candidatesTokenCount",
        "candidates_token_count",
        "thoughtsTokenCount",
        "thoughts_token_count",
        "totalTokenCount",
        "total_token_count",
        "input_tokens",
        "prompt_tokens",
        "total_input_tokens",
        "output_tokens",
        "completion_tokens",
        "total_output_tokens",
        "total_tokens",
    ]
    .iter()
    .any(|key| node.get(*key).is_some())
    {
        return (!out.is_empty()).then_some(Value::Object(out));
    }
    let (prompt, tool, output, reasoning, read, write, total) = if interactions {
        (
            count(
                node,
                &["input_tokens", "prompt_tokens", "total_input_tokens"],
            ),
            count(
                node,
                &[
                    "tool_use_tokens",
                    "total_tool_use_tokens",
                    "toolUseTokens",
                    "totalToolUseTokens",
                ],
            ),
            count(
                node,
                &["output_tokens", "completion_tokens", "total_output_tokens"],
            ),
            count(
                node,
                &[
                    "reasoning_tokens",
                    "thoughtsTokenCount",
                    "total_thought_tokens",
                ],
            ),
            count(
                node,
                &[
                    "cache_read_tokens",
                    "cacheReadTokens",
                    "cached_tokens",
                    "cachedContentTokenCount",
                    "total_cached_tokens",
                ],
            ),
            count(
                node,
                &[
                    "cache_creation_tokens",
                    "cacheCreationTokens",
                    "cache_write_tokens",
                    "cacheWriteTokens",
                ],
            ),
            count(node, &["total_tokens", "totalTokenCount"]),
        )
    } else {
        (
            count(node, &["promptTokenCount", "prompt_token_count"]),
            count(
                node,
                &["toolUsePromptTokenCount", "tool_use_prompt_token_count"],
            ),
            count(node, &["candidatesTokenCount", "candidates_token_count"]),
            count(node, &["thoughtsTokenCount", "thoughts_token_count"]),
            count(
                node,
                &["cachedContentTokenCount", "cached_content_token_count"],
            ),
            0,
            count(node, &["totalTokenCount", "total_token_count"]),
        )
    };
    let input = prompt.checked_add(tool).unwrap_or(-1);
    let output_total = output.checked_add(reasoning).unwrap_or(-1);
    let total = if total == 0 {
        input.checked_add(output_total).unwrap_or(-1)
    } else {
        total
    };
    let b = subset_breakdown(input, read, write, output_total, reasoning, total, false);
    for (key, value) in [
        ("input_tokens", input),
        ("output_tokens", output),
        ("reasoning_tokens", reasoning),
        ("cache_read_tokens", read),
        ("cached_tokens", read),
        ("cache_creation_tokens", write),
        ("total_tokens", total),
    ] {
        out.insert(key.into(), Value::from(value));
    }
    out.insert("token_breakdown".into(), serde_json::to_value(b).ok()?);
    if !interactions && tool > 0 {
        out.entry("tool_usage_details")
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()?
            .entry("extra")
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()?
            .insert("tool_use_prompt_tokens".into(), Value::from(tool));
    }
    for (keys, kind) in [
        (
            &[
                "promptTokensDetails",
                "prompt_tokens_details",
                "input_tokens_by_modality",
                "inputTokensByModality",
            ][..],
            "input",
        ),
        (
            &[
                "toolUsePromptTokensDetails",
                "tool_use_prompt_tokens_details",
            ][..],
            "input",
        ),
        (
            &[
                "candidatesTokensDetails",
                "candidates_tokens_details",
                "output_tokens_by_modality",
                "outputTokensByModality",
            ][..],
            "output",
        ),
        (
            &[
                "cacheTokensDetails",
                "cache_tokens_details",
                "cached_tokens_by_modality",
                "cachedTokensByModality",
            ][..],
            "cached",
        ),
    ] {
        modalities(&mut out, first(node, keys), kind);
    }
    if let Some(tier) = first(node, &["serviceTier", "service_tier"]) {
        out.insert("response_service_tier".into(), tier.clone());
        out.insert("upstream_service_tier".into(), tier.clone());
    }
    if let Some(traffic) = first(node, &["trafficType", "traffic_type"]) {
        out.insert("upstream_service_tier".into(), traffic.clone());
        out.entry("response_service_tier")
            .or_insert_with(|| traffic.clone());
    }
    Some(Value::Object(out))
}
pub fn parse_gemini(response: &Value) -> Option<Value> {
    let root = response.get("response").unwrap_or(response);
    let mut out = first(root, &["usageMetadata", "usage_metadata"])
        .and_then(|node| gemini_detail(node, false))
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    artifacts::gemini_artifacts(&mut out, root);
    (!out.is_empty()).then_some(Value::Object(out))
}
pub fn parse_antigravity(response: &Value) -> Option<Value> {
    parse_gemini(response)
}
pub fn parse_interactions(response: &Value) -> Option<Value> {
    let node = response
        .get("usage")
        .or_else(|| response.get("total_usage"))
        .or_else(|| response.pointer("/metadata/total_usage"))
        .or_else(|| response.pointer("/metadata/usage"))
        .or_else(|| response.get("usageMetadata"))
        .or_else(|| response.get("usage_metadata"))
        .or_else(|| response.pointer("/interaction/usage"))
        .or_else(|| response.pointer("/interaction/total_usage"))
        .or_else(|| response.pointer("/interaction/metadata/total_usage"))?;
    let mut detail = gemini_detail(
        node,
        node.get("promptTokenCount").is_none() && node.get("candidatesTokenCount").is_none(),
    )?;
    if let Some(tier) = response
        .get("service_tier")
        .or_else(|| response.pointer("/response/service_tier"))
    {
        detail
            .as_object_mut()?
            .insert("response_service_tier".into(), tier.clone());
    }
    Some(detail)
}

/// Add decimal observations without a binary floating point round trip.
pub fn add_decimal(left: &str, right: &Value) -> Result<String, UsageError> {
    let value = parse_decimal_text(left)?.add(parse_decimal(right)?)?;
    let mut denominator = value.d;
    let (mut twos, mut fives) = (0, 0);
    while denominator % 2 == 0 {
        denominator /= 2;
        twos += 1
    }
    while denominator % 5 == 0 {
        denominator /= 5;
        fives += 1
    }
    if denominator != 1 {
        return Err(UsageError::InvalidNumber("non-decimal metric".into()));
    }
    let places = twos.max(fives);
    let scale = 10_i128.checked_pow(places).ok_or(UsageError::Overflow)?;
    let n = value
        .n
        .checked_mul(scale / value.d)
        .ok_or(UsageError::Overflow)?;
    if places == 0 {
        Ok(n.to_string())
    } else {
        Ok(format!(
            "{}.{:0width$}",
            n / scale,
            n % scale,
            width = places as usize
        ))
    }
}
