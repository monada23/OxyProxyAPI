//! CPA accounting-v2 normalization and provider usage parsing.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
mod artifacts;
mod detail;
pub use artifacts::{
    normalize_detail, parse_openai_image, parse_provider, parse_request_image_details,
    parse_xai_video,
};
pub use detail::{
    MEDIA_METRICS, TOOL_METRICS, add_decimal, parse_antigravity, parse_claude, parse_gemini,
    parse_interactions, parse_openai, sanitize_detail,
};
use detail::{apply_cache_metadata, copy_structured_usage, subset_breakdown};

#[derive(Debug, thiserror::Error)]
pub enum UsageError {
    #[error("usage detail must be an object")]
    NotObject,
    #[error("invalid accounting-v2 token breakdown: {0}")]
    InvalidBreakdown(String),
    #[error("invalid numeric usage value: {0}")]
    InvalidNumber(String),
    #[error("usage value is negative")]
    Negative,
    #[error("usage arithmetic overflow")]
    Overflow,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountingQuality {
    #[default]
    Complete,
    Inconsistent,
    Unclassified,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TokenInput {
    pub total_tokens: i64,
    pub uncached_tokens: i64,
    pub cache_read_tokens: i64,
    pub cache_write_tokens: i64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TokenOutput {
    pub total_tokens: i64,
    pub non_reasoning_tokens: i64,
    pub reasoning_tokens: i64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct TokenBreakdown {
    pub schema_version: i64,
    pub quality: AccountingQuality,
    pub total_tokens: i64,
    pub input: TokenInput,
    pub output: TokenOutput,
    pub unclassified_tokens: i64,
}

impl TokenBreakdown {
    pub fn valid(&self) -> bool {
        if self.schema_version != 2 || self.total_tokens < 0 || self.unclassified_tokens < 0 {
            return false;
        }
        if [
            self.input.total_tokens,
            self.input.uncached_tokens,
            self.input.cache_read_tokens,
            self.input.cache_write_tokens,
            self.output.total_tokens,
            self.output.non_reasoning_tokens,
            self.output.reasoning_tokens,
        ]
        .iter()
        .any(|n| *n < 0)
        {
            return false;
        }
        let i = self
            .input
            .uncached_tokens
            .checked_add(self.input.cache_read_tokens)
            .and_then(|x| x.checked_add(self.input.cache_write_tokens));
        let o = self
            .output
            .non_reasoning_tokens
            .checked_add(self.output.reasoning_tokens);
        match (i, o) {
            (Some(i), Some(o)) if self.input.total_tokens == i && self.output.total_tokens == o => {
                i.checked_add(o)
                    .and_then(|v| v.checked_add(self.unclassified_tokens))
                    == Some(self.total_tokens)
                    && (self.quality != AccountingQuality::Complete
                        || self.unclassified_tokens == 0)
            }
            _ => false,
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Rational {
    n: i128,
    d: i128,
}

impl Rational {
    fn new(n: i128, d: i128) -> Result<Self, UsageError> {
        if d <= 0 {
            return Err(UsageError::InvalidNumber("denominator".into()));
        }
        if n < 0 {
            return Err(UsageError::Negative);
        }
        let divisor = gcd(n, d);
        Ok(Self {
            n: n / divisor,
            d: d / divisor,
        })
    }
    fn add(self, rhs: Self) -> Result<Self, UsageError> {
        let common = gcd(self.d, rhs.d);
        let n = self
            .n
            .checked_mul(rhs.d / common)
            .and_then(|x| {
                rhs.n
                    .checked_mul(self.d / common)
                    .and_then(|y| x.checked_add(y))
            })
            .ok_or(UsageError::Overflow)?;
        Self::new(
            n,
            (self.d / common)
                .checked_mul(rhs.d)
                .ok_or(UsageError::Overflow)?,
        )
    }
}

fn gcd(mut a: i128, mut b: i128) -> i128 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a.max(1)
}
/// Parse a JSON number or decimal string without ever passing through f64.
pub fn parse_decimal(value: &Value) -> Result<Rational, UsageError> {
    let text = match value {
        Value::Number(n) => n.to_string(),
        Value::String(s) => s.clone(),
        _ => return Err(UsageError::InvalidNumber(value.to_string())),
    };
    parse_decimal_text(&text)
}

fn parse_decimal_text(text: &str) -> Result<Rational, UsageError> {
    let text = text.trim();
    if text.is_empty() {
        return Err(UsageError::InvalidNumber(text.into()));
    }
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(i) => (
            &text[..i],
            text[i + 1..]
                .parse::<i32>()
                .map_err(|_| UsageError::InvalidNumber(text.into()))?,
        ),
        None => (text, 0),
    };
    if mantissa.starts_with('-') {
        return Err(UsageError::Negative);
    }
    let mantissa = mantissa.strip_prefix('+').unwrap_or(mantissa);
    let mut parts = mantissa.split('.');
    let whole = parts.next().unwrap_or("");
    let fraction = parts.next().unwrap_or("");
    if parts.next().is_some()
        || (whole.is_empty() && fraction.is_empty())
        || !whole.bytes().all(|c| c.is_ascii_digit())
        || !fraction.bytes().all(|c| c.is_ascii_digit())
    {
        return Err(UsageError::InvalidNumber(text.into()));
    }
    let digits = format!("{}{}", if whole.is_empty() { "0" } else { whole }, fraction);
    let mut n = digits.parse::<i128>().map_err(|_| UsageError::Overflow)?;
    let mut d = 10_i128
        .checked_pow(fraction.len() as u32)
        .ok_or(UsageError::Overflow)?;
    if exponent > 0 {
        n = n
            .checked_mul(
                10_i128
                    .checked_pow(exponent as u32)
                    .ok_or(UsageError::Overflow)?,
            )
            .ok_or(UsageError::Overflow)?;
    }
    if exponent < 0 {
        d = d
            .checked_mul(
                10_i128
                    .checked_pow(exponent.unsigned_abs())
                    .ok_or(UsageError::Overflow)?,
            )
            .ok_or(UsageError::Overflow)?;
    }
    Rational::new(n, d)
}

fn i64_field(map: &Map<String, Value>, key: &str) -> Result<Option<i64>, UsageError> {
    let Some(v) = map.get(key) else {
        return Ok(None);
    };
    let r = parse_decimal(v)?;
    if r.d != 1 || r.n > i64::MAX as i128 {
        return Err(UsageError::InvalidNumber(key.into()));
    }
    Ok(Some(r.n as i64))
}

pub fn parse_token_breakdown(detail: &Value) -> Result<Option<TokenBreakdown>, UsageError> {
    let Value::Object(root) = detail else {
        return Err(UsageError::NotObject);
    };
    let source = root
        .get("token_breakdown")
        .or_else(|| root.get("accounting_v2"));
    let Some(source) = source else {
        // A few upstream records expose the canonical buckets directly.
        if !root.keys().any(|k| {
            matches!(
                k.as_str(),
                "input_tokens" | "output_tokens" | "total_tokens" | "cache_read_tokens"
            )
        }) {
            return Ok(None);
        }
        return parse_flat_breakdown(root).map(Some);
    };
    let b: TokenBreakdown = serde_json::from_value(source.clone())
        .map_err(|e| UsageError::InvalidBreakdown(e.to_string()))?;
    if !b.valid() {
        return Err(UsageError::InvalidBreakdown("invariants".into()));
    }
    Ok(Some(b))
}

fn parse_flat_breakdown(root: &Map<String, Value>) -> Result<TokenBreakdown, UsageError> {
    let input_total = i64_field(root, "input_tokens")?.unwrap_or(0);
    let output_total = i64_field(root, "output_tokens")?.unwrap_or(0);
    let cache_read = i64_field(root, "cache_read_tokens")?.unwrap_or(0);
    let cache_write = i64_field(root, "cache_creation_tokens")?
        .or(i64_field(root, "cache_write_tokens")?)
        .unwrap_or(0);
    let reasoning = i64_field(root, "reasoning_tokens")?.unwrap_or(0);
    let uncached = input_total
        .checked_sub(cache_read)
        .and_then(|x| x.checked_sub(cache_write))
        .ok_or_else(|| UsageError::InvalidBreakdown("cache exceeds input".into()))?;
    let non_reasoning = output_total
        .checked_sub(reasoning)
        .ok_or_else(|| UsageError::InvalidBreakdown("reasoning exceeds output".into()))?;
    let expected = input_total
        .checked_add(output_total)
        .ok_or(UsageError::Overflow)?;
    let b = TokenBreakdown {
        schema_version: 2,
        quality: AccountingQuality::Complete,
        total_tokens: i64_field(root, "total_tokens")?.unwrap_or(expected),
        input: TokenInput {
            total_tokens: input_total,
            uncached_tokens: uncached,
            cache_read_tokens: cache_read,
            cache_write_tokens: cache_write,
        },
        output: TokenOutput {
            total_tokens: output_total,
            non_reasoning_tokens: non_reasoning,
            reasoning_tokens: reasoning,
        },
        unclassified_tokens: 0,
    };
    if !b.valid() {
        return Err(UsageError::InvalidBreakdown("invariants".into()));
    }
    Ok(b)
}

fn int_at(value: &Value, path: &[&str]) -> Option<i64> {
    let mut node = value;
    for key in path {
        node = node.get(*key)?;
    }
    node.as_i64()
        .or_else(|| node.as_u64().and_then(|n| i64::try_from(n).ok()))
}
fn text_at<'a>(value: &'a Value, path: &[&str]) -> Option<&'a str> {
    let mut node = value;
    for key in path {
        node = node.get(*key)?;
    }
    node.as_str()
}
fn detail_breakdown(usage: &Value) -> Option<TokenBreakdown> {
    let input = int_at(usage, &["prompt_tokens"]).or_else(|| int_at(usage, &["input_tokens"]));
    let output =
        int_at(usage, &["completion_tokens"]).or_else(|| int_at(usage, &["output_tokens"]));
    let total = int_at(usage, &["total_tokens"]);
    let read = int_at(usage, &["prompt_tokens_details", "cached_tokens"])
        .or_else(|| int_at(usage, &["input_tokens_details", "cached_tokens"]))
        .unwrap_or(0);
    let write = int_at(usage, &["input_tokens_details", "cache_write_tokens"])
        .or_else(|| int_at(usage, &["input_tokens_details", "cache_creation_tokens"]))
        .or_else(|| int_at(usage, &["prompt_tokens_details", "cache_write_tokens"]))
        .or_else(|| int_at(usage, &["prompt_tokens_details", "cache_creation_tokens"]))
        .unwrap_or(0);
    let reasoning = int_at(usage, &["completion_tokens_details", "reasoning_tokens"])
        .or_else(|| int_at(usage, &["output_tokens_details", "reasoning_tokens"]))
        .or_else(|| int_at(usage, &["reasoning_tokens"]))
        .unwrap_or(0);
    if input.is_none()
        && output.is_none()
        && total.is_none()
        && read == 0
        && write == 0
        && reasoning == 0
    {
        return None;
    }
    let has_input = input.is_some();
    let has_output = output.is_some();
    let partial = !has_input || !has_output;
    let input = input.unwrap_or(0);
    let output = output.unwrap_or(0);
    let total = total.unwrap_or(0);
    Some(subset_breakdown(
        input,
        if has_input { read } else { 0 },
        if has_input { write } else { 0 },
        output,
        if has_output { reasoning } else { 0 },
        total,
        partial,
    ))
}
fn parse_openai_style_detail(usage: &Value) -> Option<Map<String, Value>> {
    let source = usage.as_object()?;
    let mut out = Map::new();
    copy_structured_usage(&mut out, usage);
    if let Some(b) = detail_breakdown(usage) {
        for (name, value) in [
            (
                "input_tokens",
                int_at(usage, &["prompt_tokens"])
                    .or_else(|| int_at(usage, &["input_tokens"]))
                    .unwrap_or(0),
            ),
            (
                "output_tokens",
                int_at(usage, &["completion_tokens"])
                    .or_else(|| int_at(usage, &["output_tokens"]))
                    .unwrap_or(0),
            ),
            (
                "total_tokens",
                int_at(usage, &["total_tokens"])
                    .filter(|n| *n != 0)
                    .unwrap_or(b.total_tokens),
            ),
            ("cache_read_tokens", b.input.cache_read_tokens),
            ("cache_creation_tokens", b.input.cache_write_tokens),
            ("reasoning_tokens", b.output.reasoning_tokens),
        ] {
            out.insert(name.into(), Value::from(value));
        }
        out.insert("cached_tokens".into(), out["cache_read_tokens"].clone());
        out.insert("token_breakdown".into(), serde_json::to_value(b).ok()?);
        for (name, paths) in [
            (
                "cache_read_tokens",
                &[
                    &["prompt_tokens_details", "cached_tokens"][..],
                    &["input_tokens_details", "cached_tokens"][..],
                ][..],
            ),
            (
                "cache_creation_tokens",
                &[
                    &["input_tokens_details", "cache_write_tokens"][..],
                    &["input_tokens_details", "cache_creation_tokens"][..],
                    &["prompt_tokens_details", "cache_write_tokens"][..],
                    &["prompt_tokens_details", "cache_creation_tokens"][..],
                ][..],
            ),
            (
                "reasoning_tokens",
                &[
                    &["completion_tokens_details", "reasoning_tokens"][..],
                    &["output_tokens_details", "reasoning_tokens"][..],
                    &["reasoning_tokens"][..],
                ][..],
            ),
        ] {
            if let Some(n) = paths.iter().find_map(|path| int_at(usage, path)) {
                out.insert(name.into(), Value::from(n));
            }
        }
        out.insert("cached_tokens".into(), out["cache_read_tokens"].clone());
    }
    for (sections, suffix) in [
        (["input_tokens_details", "prompt_tokens_details"], "input"),
        (
            ["output_tokens_details", "completion_tokens_details"],
            "output",
        ),
    ] {
        for section in sections {
            if let Some(fields) = source.get(section).and_then(Value::as_object) {
                for (key, value) in fields {
                    if suffix == "input" && key == "cached_tokens_details" {
                        for (modality, target) in [
                            ("text_tokens", "cached_text_tokens"),
                            ("image_tokens", "cached_image_tokens"),
                            ("audio_tokens", "cached_audio_tokens"),
                        ] {
                            if let Some(value) = value.get(modality).filter(|v| v.is_number()) {
                                out.entry(target).or_insert_with(|| value.clone());
                            }
                        }
                        continue;
                    }
                    if !value.is_number() {
                        continue;
                    }
                    let target = match (suffix, key.as_str()) {
                        ("input", "text_tokens") => "text_input_tokens",
                        ("input", "image_tokens" | "prompt_image_tokens") => "image_input_tokens",
                        ("input", "audio_tokens") => "audio_input_tokens",
                        ("input", "video_tokens") => "video_input_tokens",
                        ("input", "file_tokens") => "file_input_tokens",
                        ("input", "cached_prompt_text_tokens" | "cached_text_tokens") => {
                            "cached_text_tokens"
                        }
                        ("input", "cached_image_tokens") => "cached_image_tokens",
                        ("input", "cached_audio_tokens") => "cached_audio_tokens",
                        ("output", "text_tokens") => "text_output_tokens",
                        ("output", "image_tokens") => "image_output_tokens",
                        ("output", "audio_tokens") => "audio_output_tokens",
                        ("output", "accepted_prediction_tokens") => "accepted_prediction_tokens",
                        ("output", "rejected_prediction_tokens") => "rejected_prediction_tokens",
                        _ => continue,
                    };
                    out.entry(target).or_insert_with(|| value.clone());
                }
            }
        }
    }
    apply_cache_metadata(&mut out, &Value::Null, usage);
    (!out.is_empty()).then_some(out)
}

fn output_items(response: &Value) -> &[Value] {
    response
        .get("response")
        .and_then(|v| v.get("output"))
        .or_else(|| response.get("output"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
}
fn image_details(item: &Value) -> Value {
    let mut out = Map::new();
    for key in [
        "size",
        "resolution",
        "image_size",
        "aspect_ratio",
        "quality",
        "background",
        "output_format",
        "response_format",
        "input_fidelity",
        "mime_type",
    ] {
        let alias = match key {
            "image_size" => "imageSize",
            "aspect_ratio" => "aspectRatio",
            "mime_type" => "mimeType",
            _ => key,
        };
        if let Some(v) = item
            .get(key)
            .or_else(|| item.get(alias))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            out.insert(key.into(), Value::String(v.into()));
        }
    }
    Value::Object(out)
}
fn parse_output_usage(out: &mut Map<String, Value>, items: &[Value]) {
    let mut seen = std::collections::HashSet::new();
    let mut tools = out
        .get("tool_usage_details")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let mut image_count = 0i64;
    let mut image_meta = None;
    let (
        mut web_calls,
        mut web_queries,
        mut image_search,
        mut x_search,
        mut document_search,
        mut sources,
        mut file_search,
        mut code_exec,
        mut mcp,
        mut requested,
    ) = (0i64, 0i64, 0i64, 0i64, 0i64, 0i64, 0i64, 0i64, 0i64, 0i64);
    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        if obj
            .get("status")
            .and_then(Value::as_str)
            .is_some_and(|status| {
                let status = status.trim();
                status.eq_ignore_ascii_case("failed") || status.eq_ignore_ascii_case("in_progress")
            })
        {
            continue;
        }
        if let Some(id) = obj
            .get("id")
            .or_else(|| obj.get("call_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
        {
            if !seen.insert(id) {
                continue;
            }
        }
        match obj.get("type").and_then(Value::as_str).unwrap_or("").trim() {
            "web_search_call" => {
                web_calls += 1;
                if obj
                    .get("id")
                    .and_then(Value::as_str)
                    .is_some_and(|id| id.trim().starts_with("is_"))
                {
                    image_search += 1;
                }
                let action = obj.get("action").unwrap_or(&Value::Null);
                if let Some(queries) = action
                    .get("queries")
                    .and_then(Value::as_array)
                    .filter(|queries| !queries.is_empty())
                {
                    web_queries += queries.len() as i64
                } else if action
                    .get("query")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.trim().is_empty())
                    || text_at(&action, &["type"])
                        .is_some_and(|s| s.trim().eq_ignore_ascii_case("search"))
                {
                    web_queries += 1
                }
                if let Some(a) = action.get("sources").and_then(Value::as_array) {
                    sources += a.len() as i64
                }
            }
            "file_search_call" => file_search += 1,
            "code_interpreter_call" => code_exec += 1,
            "mcp_call" => mcp += 1,
            "image_generation_call" => {
                image_count += 1;
                if image_meta.is_none() {
                    let details = image_details(item);
                    if !details.as_object().is_some_and(Map::is_empty) {
                        image_meta = Some(details)
                    }
                }
            }
            "custom_tool_call" => {
                let call_id = obj
                    .get("call_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if call_id.starts_with("xs_") {
                    x_search += 1;
                } else if call_id.starts_with("as_") {
                    document_search += 1;
                } else {
                    requested += 1;
                }
            }
            "function_call" | "local_shell_call" | "shell_call" | "computer_call"
            | "apply_patch_call" => requested += 1,
            _ => {}
        }
    }
    if web_calls > 0
        && tools
            .get("web_search_calls")
            .is_none_or(|value| value.as_i64() == Some(0))
    {
        tools.insert("web_search_calls".into(), Value::from(web_calls));
        if out
            .get("web_search_requests")
            .is_none_or(|value| value.as_i64() == Some(0))
        {
            out.insert("web_search_requests".into(), Value::from(web_calls));
        }
    }
    if image_search > 0 {
        tools
            .entry("extra")
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .unwrap()
            .insert("image_search_calls".into(), Value::from(image_search));
    }
    for (key, count) in [
        ("web_search_queries", web_queries),
        ("num_sources_used", sources),
        ("x_search_calls", x_search),
        ("file_search_calls", file_search),
        ("document_search_calls", document_search),
        ("code_execution_calls", code_exec),
        ("mcp_calls", mcp),
        ("image_generation_calls", image_count),
        ("tool_calls_requested", requested),
    ] {
        if count > 0 {
            tools.entry(key).or_insert(Value::from(count));
        }
    }
    if image_count > 0 {
        out.entry("image_count").or_insert(Value::from(image_count));
    }
    if !tools.is_empty() {
        out.insert("tool_usage_details".into(), Value::Object(tools));
    }
    if let Some(meta) = image_meta {
        out.entry("image_details").or_insert(meta);
    }
}

/// Parse a Codex Responses terminal event into full accounting-v2 detail.
pub fn parse_codex(response: &Value) -> Option<Value> {
    parse_codex_with_output_items(response, &[])
}

pub fn parse_codex_with_output_items(response: &Value, items: &[Value]) -> Option<Value> {
    let root = response.get("response").unwrap_or(response);
    let mut detail = root
        .get("usage")
        .and_then(parse_openai_style_detail)
        .unwrap_or_default();
    let tier = root
        .get("service_tier")
        .or_else(|| response.get("service_tier"))
        .cloned();
    if let Some(tier) = tier {
        detail.insert("response_service_tier".into(), tier.clone());
        if !detail
            .get("upstream_service_tier")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty())
        {
            detail.insert("upstream_service_tier".into(), tier);
        }
    }
    if let Some(n) = int_at(root, &["tool_usage", "web_search", "num_requests"]) {
        detail.insert("web_search_requests".into(), Value::from(n));
        let tools = detail
            .entry("tool_usage_details")
            .or_insert_with(|| Value::Object(Map::new()));
        if let Some(map) = tools.as_object_mut() {
            map.entry("web_search_calls").or_insert(Value::from(n));
        }
    }
    apply_cache_metadata(&mut detail, root, root.get("usage").unwrap_or(&Value::Null));
    let terminal = output_items(response);
    parse_output_usage(
        &mut detail,
        if terminal.is_empty() { items } else { terminal },
    );
    if root
        .get("tool_usage")
        .and_then(|v| v.get("image_gen"))
        .and_then(Value::as_object)
        .is_some_and(|m| m.keys().any(|k| k.contains("tokens")))
    {
        detail.remove("image_count");
        detail.remove("image_details");
    }
    (!detail.is_empty()).then_some(Value::Object(detail))
}

/// Parse the hosted image-generation child execution using the pre-collected
/// terminal output items and the original request metadata.
pub fn parse_codex_image_with_context(
    response: &Value,
    items: &[Value],
    request: &Value,
) -> Option<Value> {
    let root = response.get("response").unwrap_or(response);
    let usage = root.get("tool_usage")?.get("image_gen")?;
    let mut detail = parse_openai_style_detail(usage)?;
    let mut count = 0i64;
    let mut metadata = None;
    let terminal = output_items(response);
    let items = if terminal.is_empty() { items } else { terminal };
    for item in items {
        if item.get("type").and_then(Value::as_str) != Some("image_generation_call") {
            continue;
        }
        if matches!(
            item.get("status").and_then(Value::as_str),
            Some("failed" | "in_progress")
        ) {
            continue;
        }
        count += 1;
        if metadata.is_none() {
            let value = image_details(item);
            if !value.as_object().is_some_and(Map::is_empty) {
                metadata = Some(value)
            }
        }
    }
    if count > 0 {
        detail.insert("image_count".into(), Value::from(count));
    }
    if let Some(meta) = metadata {
        detail.insert("image_details".into(), meta);
    }
    if let Some(tools) = request.get("tools").and_then(Value::as_array) {
        if let Some(tool) = tools
            .iter()
            .find(|t| t.get("type").and_then(Value::as_str) == Some("image_generation"))
        {
            let requested = image_details(tool);
            if !requested.as_object().is_some_and(Map::is_empty) {
                detail.insert("requested_image_details".into(), requested);
            }
        }
    }
    Some(Value::Object(detail))
}

pub fn parse_codex_image(response: &Value) -> Option<Value> {
    parse_codex_image_with_context(response, output_items(response), &Value::Null)
}
