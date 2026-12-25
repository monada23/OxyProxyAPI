use super::*;
use std::collections::HashSet;

pub(super) fn cache_creation(node: &Value) -> Value {
    let mut out = Map::new();
    let mut ttl = Map::new();
    if let Some(existing) = node.get("by_ttl").and_then(Value::as_object) {
        for (name, value) in existing {
            if value.as_i64().is_some_and(|n| n >= 0) {
                ttl.insert(name.clone(), value.clone());
            }
        }
    }
    for key in ["mode", "ttl", "retention"] {
        if let Some(v) = node.get(key).filter(|v| v.is_string()) {
            out.insert(key.into(), v.clone());
        }
    }
    if let Some(object) = node.as_object() {
        for (key, value) in object {
            if !value.as_i64().is_some_and(|n| n >= 0) {
                continue;
            }
            let name = key
                .strip_prefix("ephemeral_")
                .and_then(|s| s.strip_suffix("_input_tokens"))
                .or_else(|| {
                    matches!(key.as_str(), "5m" | "30m" | "1h" | "12h").then_some(key.as_str())
                });
            if let Some(name) = name {
                ttl.insert(name.into(), value.clone());
                if matches!(name, "5m" | "30m" | "1h" | "12h") {
                    out.insert(format!("ephemeral_{name}_input_tokens"), value.clone());
                }
            }
        }
    }
    if !ttl.is_empty() {
        out.insert("by_ttl".into(), Value::Object(ttl));
    }
    Value::Object(out)
}
pub(super) fn claude_artifacts(out: &mut Map<String, Value>, response: &Value) {
    let usage = response
        .get("usage")
        .or_else(|| response.pointer("/message/usage"))
        .unwrap_or(&Value::Null);
    if let Some(iterations) = usage.get("iterations").and_then(Value::as_array) {
        let mut normalized = Vec::with_capacity(iterations.len());
        let mut by_ttl = Map::new();
        let mut can_derive = true;
        for iteration in iterations {
            if !iteration.is_object() {
                continue;
            }
            let mut v = Map::new();
            for key in [
                "type",
                "model",
                "input_tokens",
                "output_tokens",
                "cache_read_input_tokens",
                "cache_creation_input_tokens",
            ] {
                if let Some(value) = iteration.get(key) {
                    if value.is_number() || value.is_string() {
                        v.insert(key.into(), value.clone());
                    }
                }
            }
            if let Some(thinking) = iteration
                .pointer("/output_tokens_details/thinking_tokens")
                .or_else(|| iteration.get("thinking_tokens"))
                .and_then(Value::as_i64)
            {
                let thinking = Value::from(thinking.max(0));
                v.insert("thinking_tokens".into(), thinking.clone());
                v.insert("reasoning_tokens".into(), thinking);
            } else if let Some(reasoning) = iteration
                .pointer("/output_tokens_details/reasoning_tokens")
                .and_then(Value::as_i64)
            {
                v.insert("reasoning_tokens".into(), Value::from(reasoning.max(0)));
            }
            if let Some(cache) = iteration.get("cache_creation") {
                let cache = cache_creation(cache);
                for ttl in ["5m", "1h"] {
                    if let Some(value) = cache.get(format!("ephemeral_{ttl}_input_tokens")) {
                        v.insert(format!("cache_creation_{ttl}_tokens"), value.clone());
                    }
                }
                if iteration
                    .get("type")
                    .and_then(Value::as_str)
                    .is_none_or(|s| s.is_empty() || s == "message")
                {
                    if let Some(ttls) = cache.get("by_ttl").and_then(Value::as_object) {
                        for (name, value) in ttls {
                            let old = by_ttl.get(name).and_then(Value::as_i64).unwrap_or(0i64);
                            if let Some(next) = value.as_i64().and_then(|n| n.checked_add(old)) {
                                by_ttl.insert(name.clone(), Value::from(next));
                            } else {
                                can_derive = false
                            }
                        }
                    }
                }
                v.insert("cache_creation".into(), cache);
            } else if iteration
                .get("type")
                .and_then(Value::as_str)
                .is_none_or(|s| s.is_empty() || s == "message")
                && iteration
                    .get("cache_creation_input_tokens")
                    .and_then(Value::as_i64)
                    .is_some_and(|n| n > 0)
            {
                can_derive = false
            }
            normalized.push(Value::Object(v));
        }
        out.insert("iterations".into(), Value::Array(normalized));
        if can_derive && usage.get("cache_creation").is_none() && !by_ttl.is_empty() {
            let sum = by_ttl
                .values()
                .try_fold(0i64, |sum, v| sum.checked_add(v.as_i64()?));
            let expected = usage
                .get("cache_creation_input_tokens")
                .and_then(Value::as_i64);
            if sum == expected {
                let mut cache = Map::new();
                for (name, value) in &by_ttl {
                    if matches!(name.as_str(), "5m" | "30m" | "1h" | "12h") {
                        cache.insert(format!("ephemeral_{name}_input_tokens"), value.clone());
                    }
                }
                cache.insert("by_ttl".into(), Value::Object(by_ttl));
                out.insert("cache_details".into(), Value::Object(cache));
            }
        }
    }
    if let Some(cache) = usage.get("cache_creation") {
        out.insert("cache_details".into(), cache_creation(cache));
    }
    if let Some(cache) = out.get("cache_details").and_then(Value::as_object).cloned() {
        for ttl in ["5m", "30m", "1h", "12h"] {
            if let Some(value) = cache.get(&format!("ephemeral_{ttl}_input_tokens")) {
                out.insert(format!("cache_creation_{ttl}_tokens"), value.clone());
            }
        }
    }
    let mut tools = out
        .get("tool_usage_details")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut uses = HashSet::new();
    let mut results = HashSet::new();
    let (mut queries, mut completed, mut count) = (0, 0, 0);
    if let Some(blocks) = response.get("content").and_then(Value::as_array) {
        for block in blocks {
            match block.get("type").and_then(Value::as_str) {
                Some("server_tool_use")
                    if block.get("name").and_then(Value::as_str) == Some("web_search") =>
                {
                    if block
                        .get("id")
                        .and_then(Value::as_str)
                        .is_none_or(|id| uses.insert(id))
                    {
                        queries += 1;
                    }
                }
                Some("web_search_tool_result") => {
                    if let Some(content) = block.get("content").and_then(Value::as_array) {
                        if block
                            .get("tool_use_id")
                            .and_then(Value::as_str)
                            .is_none_or(|id| results.insert(id))
                        {
                            completed += 1;
                            count += content
                                .iter()
                                .filter(|v| {
                                    v.get("type").and_then(Value::as_str)
                                        == Some("web_search_result")
                                })
                                .count() as i64;
                        }
                    }
                }
                _ => {}
            }
        }
    }
    if queries > 0 {
        tools.insert("web_search_queries".into(), Value::from(queries));
    }
    if completed > 0 {
        tools.insert("num_search_results".into(), Value::from(count));
        if tools
            .get("web_search_calls")
            .and_then(Value::as_i64)
            .unwrap_or(0)
            == 0
        {
            tools.insert("web_search_calls".into(), Value::from(completed));
            out.insert("web_search_requests".into(), Value::from(completed));
        }
    }
    if !tools.is_empty() {
        out.insert("tool_usage_details".into(), Value::Object(tools));
    }
}
fn first<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().find_map(|key| value.get(*key))
}
pub(super) fn gemini_artifacts(out: &mut Map<String, Value>, root: &Value) {
    let mut tools = out
        .get("tool_usage_details")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let (
        mut queries,
        mut sources,
        mut files,
        mut maps,
        mut fetches,
        mut code,
        mut calls,
        mut images,
    ) = (0i64, 0i64, 0i64, 0i64, 0i64, 0i64, 0i64, 0i64);
    let mut grounded = false;
    let mut mime = None;
    let mut seen_calls = HashSet::new();
    let mut active_calls = std::collections::HashMap::<
        i64,
        (
            String,
            String,
            crate::translate::common::vertex_partial_args::VertexPartialArgs,
        ),
    >::new();
    if let Some(candidates) = root
        .get("candidates")
        .or_else(|| root.pointer("/response/candidates"))
        .and_then(Value::as_array)
    {
        for (index, candidate) in candidates.iter().enumerate() {
            let index = candidate
                .get("index")
                .and_then(Value::as_i64)
                .unwrap_or(index as i64);
            if let Some(grounding) = first(candidate, &["groundingMetadata", "grounding_metadata"])
            {
                if let Some(list) = first(grounding, &["webSearchQueries", "web_search_queries"])
                    .and_then(Value::as_array)
                {
                    queries += list
                        .iter()
                        .filter(|v| v.as_str().is_some_and(|s| !s.trim().is_empty()))
                        .count() as i64;
                }
                grounded |= queries > 0
                    || first(grounding, &["searchEntryPoint", "search_entry_point"]).is_some();
                if let Some(chunks) = first(grounding, &["groundingChunks", "grounding_chunks"])
                    .and_then(Value::as_array)
                {
                    for chunk in chunks {
                        if chunk.get("web").is_some() {
                            sources += 1;
                            grounded = true
                        } else if first(chunk, &["retrievedContext", "retrieved_context"]).is_some()
                        {
                            files += 1
                        } else if chunk.get("maps").is_some() {
                            maps += 1
                        }
                    }
                }
            }
            if let Some(urls) = first(candidate, &["urlContextMetadata", "url_context_metadata"])
                .and_then(|v| first(v, &["urlMetadata", "url_metadata"]))
                .and_then(Value::as_array)
            {
                fetches += urls.len() as i64;
            }
            if let Some(parts) = candidate
                .pointer("/content/parts")
                .and_then(Value::as_array)
            {
                for part in parts {
                    if first(part, &["executableCode", "executable_code"]).is_some() {
                        code += 1;
                    }
                    if let Some(call) = first(part, &["functionCall", "function_call"])
                        .filter(|call| call.is_object())
                    {
                        use crate::translate::common::vertex_partial_args::{
                            VertexPartialArgs, is_streaming,
                        };
                        let name = call["name"].as_str().unwrap_or("").trim();
                        let id = call["id"].as_str().unwrap_or("").trim();
                        let continued = active_calls.get_mut(&index).and_then(
                            |(active_name, active_id, assembler)| {
                                if call.get("args").is_some() && !is_streaming(call)
                                    || !id.is_empty()
                                        && !active_id.is_empty()
                                        && id != active_id.as_str()
                                    || !name.is_empty()
                                        && (name != active_name.as_str()
                                            || (id.is_empty() || id != active_id.as_str())
                                                && !assembler.can_continue(call))
                                {
                                    return None;
                                }
                                Some(!matches!(assembler.push(call), Ok((_, false))))
                            },
                        );
                        if let Some(done) = continued {
                            if done {
                                active_calls.remove(&index);
                            }
                        } else {
                            active_calls.remove(&index);
                            let valid = if is_streaming(call) {
                                let mut assembler = VertexPartialArgs::default();
                                if name.is_empty() {
                                    false
                                } else {
                                    match assembler.push(call) {
                                        Ok((_, false)) => {
                                            active_calls.insert(
                                                index,
                                                (name.to_owned(), id.to_owned(), assembler),
                                            );
                                            true
                                        }
                                        Ok((_, true)) => true,
                                        Err(_) => false,
                                    }
                                }
                            } else {
                                !name.is_empty() || !id.is_empty() || call.get("args").is_some()
                            };
                            if valid && (id.is_empty() || seen_calls.insert((index, id.to_owned())))
                            {
                                calls += 1;
                            }
                        }
                    }
                    if let Some(data) = first(part, &["inlineData", "inline_data"]) {
                        if let Some(value) = first(data, &["mimeType", "mime_type"])
                            .and_then(Value::as_str)
                            .filter(|s| s.to_ascii_lowercase().starts_with("image/"))
                        {
                            images += 1;
                            mime.get_or_insert_with(|| value.to_string());
                        }
                    }
                }
            }
        }
    }
    if let Some(predictions) = root.get("predictions").and_then(Value::as_array) {
        let mut count = 0;
        let mut first_mime = None;
        for prediction in predictions {
            if first(prediction, &["bytesBase64Encoded", "gcsUri"])
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty())
            {
                count += 1;
                if let Some(m) = prediction.get("mimeType").and_then(Value::as_str) {
                    first_mime.get_or_insert_with(|| m.to_string());
                }
            }
        }
        if count > 0 {
            images = count;
            mime = first_mime;
        }
    }
    if grounded {
        tools.insert("web_search_calls".into(), Value::from(queries.max(1)));
        out.insert("web_search_requests".into(), Value::from(queries.max(1)));
    }
    for (key, count) in [
        ("web_search_queries", queries),
        ("num_search_results", sources),
        ("num_sources_used", sources),
        ("file_search_calls", files),
        ("web_fetch_calls", fetches),
        ("code_execution_calls", code),
        ("tool_calls_requested", calls),
    ] {
        if count > 0 {
            tools.insert(key.into(), Value::from(count));
        }
    }
    if maps > 0 {
        tools
            .entry("extra")
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .unwrap()
            .insert("google_maps_chunks".into(), Value::from(maps));
    }
    if !tools.is_empty() {
        out.insert("tool_usage_details".into(), Value::Object(tools));
    }
    if images > 0 {
        out.insert("image_count".into(), Value::from(images));
        if let Some(mime) = mime {
            out.insert(
                "image_details".into(),
                serde_json::json!({"mime_type":mime}),
            );
        }
    }
}

pub fn parse_request_image_details(request: &Value) -> Option<Value> {
    let mut details = image_details(request);
    if let Some(map) = details.as_object_mut() {
        for (path, key) in [
            ("/generationConfig/imageConfig/imageSize", "image_size"),
            ("/generationConfig/imageConfig/aspectRatio", "aspect_ratio"),
            ("/generation_config/image_config/image_size", "image_size"),
            (
                "/generation_config/image_config/aspect_ratio",
                "aspect_ratio",
            ),
        ] {
            if let Some(v) = request.pointer(path) {
                map.insert(key.into(), v.clone());
            }
        }
        if let Some(tool) = request
            .get("tools")
            .and_then(Value::as_array)
            .and_then(|tools| {
                tools
                    .iter()
                    .find(|v| v.get("type").and_then(Value::as_str) == Some("image_generation"))
            })
        {
            if let Value::Object(fields) = image_details(tool) {
                for (k, v) in fields {
                    map.entry(k).or_insert(v);
                }
            }
        }
    }
    (!details.as_object()?.is_empty()).then_some(details)
}
pub fn parse_openai_image(response: &Value, request: &Value) -> Option<Value> {
    let mut out = parse_openai(response)
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    let mut details = image_details(response).as_object()?.clone();
    if let Some(array) = response.get("data").and_then(Value::as_array) {
        if !array.is_empty() {
            out.insert("image_count".into(), Value::from(array.len() as i64));
        }
        if let Some(first) = array.first() {
            if let Value::Object(fields) = image_details(first) {
                for (k, v) in fields {
                    details.entry(k).or_insert(v);
                }
            }
        }
    }
    if !details.is_empty() {
        out.insert("image_details".into(), Value::Object(details));
    }
    if let Some(details) = parse_request_image_details(request) {
        out.insert("requested_image_details".into(), details);
    }
    (!out.is_empty()).then_some(Value::Object(out))
}
pub fn parse_xai_video(response: &Value, request: &Value) -> Option<Value> {
    let mut out = parse_openai(response)
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    let completed = ["usage", "video", "data", "url"]
        .iter()
        .any(|key| response.get(*key).is_some())
        || response
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("completed"));
    if completed {
        let mut details = Map::new();
        for key in ["resolution", "aspect_ratio"] {
            if let Some(value) = [
                Some(response),
                response.get("video"),
                response.pointer("/data/0"),
            ]
            .into_iter()
            .flatten()
            .filter_map(|source| source.get(key).and_then(Value::as_str))
            .map(str::trim)
            .find(|value| !value.is_empty())
            {
                details.insert(key.into(), Value::String(value.into()));
            }
        }
        if !details.is_empty() {
            out.insert("image_details".into(), Value::Object(details));
        }
        if let Some(details) = parse_request_image_details(request) {
            out.insert("requested_image_details".into(), details);
        }
        if let Some(seconds) = response
            .get("duration")
            .or_else(|| response.pointer("/video/duration"))
            .filter(|v| v.is_number() && parse_decimal(v).is_ok_and(|r| r.n > 0))
            .or_else(|| {
                request
                    .get("duration")
                    .filter(|v| v.is_number() && parse_decimal(v).is_ok_and(|r| r.n > 0))
            })
        {
            out.insert(
                "media_counts".into(),
                serde_json::json!({"completion_media":1,"audio_seconds":seconds}),
            );
        }
    }
    (!out.is_empty()).then_some(Value::Object(out))
}

pub fn normalize_detail(detail: &Value, provider: &str, executor: &str) -> Value {
    let mut out = sanitize_detail(detail);
    let existing = detail
        .get("token_breakdown")
        .or_else(|| detail.get("accounting_v2"))
        .and_then(|value| serde_json::from_value::<TokenBreakdown>(value.clone()).ok())
        .filter(TokenBreakdown::valid);
    let b = if let Some(breakdown) = existing {
        breakdown
    } else {
        let [input, output, reasoning, cached, mut read, write, total] = [
            "input_tokens",
            "output_tokens",
            "reasoning_tokens",
            "cached_tokens",
            "cache_read_tokens",
            "cache_creation_tokens",
            "total_tokens",
        ]
        .map(|key| out.get(key).and_then(Value::as_i64).unwrap_or(0));
        let provider = provider.trim().to_ascii_lowercase();
        let executor = executor.trim().to_ascii_lowercase();
        let combined = format!("{provider} {executor}");
        let compatibility = executor == "openaicompatexecutor"
            || provider == "openai-compatibility"
            || provider.starts_with("openai-compatible-");
        let independent =
            !compatibility && (combined.contains("claude") || combined.contains("anthropic"));
        let separate = !compatibility
            && !independent
            && ["gemini", "aistudio", "antigravity", "vertex", "interaction"]
                .iter()
                .any(|s| combined.contains(s));
        let subset = compatibility
            || !independent
                && !separate
                && [
                    "openai",
                    "codex",
                    "xai",
                    "grok",
                    "kimi",
                    "qwen",
                    "deepseek",
                    "openrouter",
                ]
                .iter()
                .any(|s| combined.contains(s));
        if read == 0
            && cached > 0
            && input == 0
            && output == 0
            && reasoning == 0
            && write == 0
            && total == 0
            && (subset || separate)
        {
            read = cached;
            out["cache_read_tokens"] = read.into();
        }
        let lower = if [input, output, reasoning, cached, read, write]
            .iter()
            .any(|n| *n < 0)
        {
            None
        } else {
            read.checked_add(write).and_then(|cache| {
                input
                    .max(cache)
                    .max(cached)
                    .checked_add(output.max(reasoning))
            })
        };
        let auxiliary_only = total == 0 && input == 0 && output == 0;
        if (!independent && !separate && !subset)
            || auxiliary_only
                && (lower.is_none()
                    || lower.is_some_and(|n| n > 0)
                        && (subset || separate && (read > 0 || write > 0 || cached > 0)))
        {
            let resolved = if total == 0 {
                lower.unwrap_or(0)
            } else {
                total
            };
            TokenBreakdown {
                schema_version: 2,
                quality: if total < 0 || total == 0 && lower.is_none() {
                    AccountingQuality::Inconsistent
                } else if resolved > 0 {
                    AccountingQuality::Unclassified
                } else {
                    AccountingQuality::Complete
                },
                total_tokens: resolved.max(0),
                unclassified_tokens: resolved.max(0),
                ..Default::default()
            }
        } else if independent {
            let input_total = [input, read, write]
                .into_iter()
                .try_fold(0i64, |sum, value| {
                    (value >= 0).then(|| sum.checked_add(value)).flatten()
                });
            let output_total = [output, reasoning]
                .into_iter()
                .try_fold(0i64, |sum, value| {
                    (value >= 0).then(|| sum.checked_add(value)).flatten()
                });
            if let (Some(input_total), Some(output_total)) = (input_total, output_total) {
                subset_breakdown(
                    input_total,
                    read,
                    write,
                    output_total,
                    reasoning,
                    total,
                    false,
                )
            } else {
                detail::inconsistent(
                    total,
                    input_total
                        .unwrap_or(0)
                        .checked_add(output_total.unwrap_or(0))
                        .unwrap_or(0),
                )
            }
        } else if separate {
            if input < 0
                || read < 0
                || write < 0
                || read.checked_add(write).is_none_or(|cache| cache > input)
            {
                detail::inconsistent(total, 0)
            } else {
                let output_total = if output < 0 || reasoning < 0 {
                    0
                } else {
                    output.checked_add(reasoning).unwrap_or(0)
                };
                if output < 0 || reasoning < 0 || output.checked_add(reasoning).is_none() {
                    detail::inconsistent(total, input.checked_add(output_total).unwrap_or(0))
                } else {
                    subset_breakdown(input, read, write, output_total, reasoning, total, false)
                }
            }
        } else {
            subset_breakdown(input, read, write, output, reasoning, total, false)
        }
    };
    if out.get("total_tokens").and_then(Value::as_i64).unwrap_or(0) == 0 {
        out["total_tokens"] = b.total_tokens.into();
    }
    out["token_breakdown"] = serde_json::to_value(b).unwrap();
    out
}

pub fn parse_provider(provider: &str, response: &Value) -> Option<Value> {
    match provider.to_ascii_lowercase().as_str() {
        "codex" => parse_codex(response),
        "claude" | "anthropic" => parse_claude(response),
        "gemini" | "aistudio" | "vertex" => parse_gemini(response),
        "gemini-interactions" | "interactions" => parse_interactions(response),
        "antigravity" => parse_antigravity(response),
        _ => parse_openai(response),
    }
}
