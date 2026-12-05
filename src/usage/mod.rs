//! Durable usage parsing and exact pricing for the standalone client-key ledger.
//!
//! Values in this module are deliberately kept as decimal strings at the API
//! boundary.  Converting through `f64` would lose both raw cost lexemes and
//! the sub-cent accounting contract.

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
    parse_interactions, parse_openai, sanitize_detail, validate_spec,
};
use detail::{apply_cache_metadata, copy_structured_usage, subset_breakdown};

pub const USD_TICK_SCALE: i128 = 100_000_000;

#[derive(Debug, thiserror::Error)]
pub enum UsageError {
    #[error("usage detail must be an object")]
    NotObject,
    #[error("invalid accounting-v2 token breakdown: {0}")]
    InvalidBreakdown(String),
    #[error("missing usage metric: {0}")]
    MissingMetric(String),
    #[error("invalid numeric usage value: {0}")]
    InvalidNumber(String),
    #[error("usage value is negative")]
    Negative,
    #[error("usage arithmetic overflow")]
    Overflow,
    #[error("reported cost is missing")]
    MissingReportedCost,
    #[error("reported cost is invalid")]
    InvalidReportedCost,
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
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenRates {
    pub input_uncached: String,
    pub input_cache_read: String,
    pub input_cache_write: String,
    pub output_non_reasoning: String,
    pub output_reasoning: String,
    pub unclassified: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricRate {
    pub metric: String,
    pub per: i64,
    pub usd: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PricingMode {
    Reported,
    Local,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PriceSpec {
    pub mode: PricingMode,
    #[serde(default)]
    pub reported_field: Option<String>,
    #[serde(default)]
    pub token_rates: Option<TokenRates>,
    #[serde(default)]
    pub metric_rates: Vec<MetricRate>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BillingStatus {
    Charged,
    Zero,
    Unpriced,
    Pending,
}

#[derive(Clone, Debug)]
pub struct PriceResult {
    pub cost_ticks: Option<i64>,
    pub status: BillingStatus,
    pub quality: Option<AccountingQuality>,
    pub raw_cost: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Rational {
    n: i128,
    d: i128,
}

impl Rational {
    fn zero() -> Self {
        Self { n: 0, d: 1 }
    }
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
    fn mul(self, rhs: Self) -> Result<Self, UsageError> {
        let a = gcd(self.n, rhs.d);
        let b = gcd(rhs.n, self.d);
        Self::new(
            (self.n / a)
                .checked_mul(rhs.n / b)
                .ok_or(UsageError::Overflow)?,
            (self.d / b)
                .checked_mul(rhs.d / a)
                .ok_or(UsageError::Overflow)?,
        )
    }
    fn ceil(&self) -> Result<i128, UsageError> {
        (self.n / self.d)
            .checked_add(i128::from(self.n % self.d != 0))
            .ok_or(UsageError::Overflow)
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

pub fn metric_value<'a>(detail: &'a Map<String, Value>, metric: &str) -> Option<&'a Value> {
    if let Some(v) = detail.get(metric) {
        return Some(v);
    }
    if let Some((section, key)) = metric.split_once('.') {
        return detail.get(section)?.get(key);
    }
    detail.get("tool_usage_details")?.get(metric)
}

fn decimal_rate(text: &str) -> Result<i128, UsageError> {
    Ok(decimal_ticks(text)? as i128)
}

fn add_metric(
    total: Rational,
    detail: &Map<String, Value>,
    rate: &MetricRate,
) -> Result<Rational, UsageError> {
    if rate.per <= 0 {
        return Err(UsageError::InvalidNumber("metric per".into()));
    }
    if decimal_rate(&rate.usd)? == 0 {
        return Ok(total);
    }
    let value = metric_value(detail, &rate.metric)
        .ok_or_else(|| UsageError::MissingMetric(rate.metric.clone()))?;
    let quantity = parse_decimal(value)?;
    let unit = Rational::new(decimal_rate(&rate.usd)?, rate.per as i128)?;
    total.add(quantity.mul(unit)?)
}

/// Price one complete execution. `Pending` means a finite key must be held
/// until a reconciliation record supplies an authoritative amount.
pub fn price_execution(detail: &Value, spec: &PriceSpec) -> Result<PriceResult, UsageError> {
    let root = detail.as_object().ok_or(UsageError::NotObject)?;
    match spec.mode {
        PricingMode::Reported => {
            let key = spec
                .reported_field
                .as_deref()
                .ok_or(UsageError::MissingReportedCost)?;
            let value = root
                .get(key)
                .or_else(|| {
                    root.get("cost_details")
                        .and_then(Value::as_object)
                        .and_then(|m| m.get(key))
                })
                .ok_or(UsageError::MissingReportedCost)?;
            if key == "cost_in_usd_ticks" {
                let raw = parse_decimal(value)?;
                if raw.d != 1 {
                    return Err(UsageError::InvalidReportedCost);
                }
                let ticks = raw.mul(Rational::new(1, 100)?)?.ceil()?;
                let ticks = i64::try_from(ticks).map_err(|_| UsageError::Overflow)?;
                return Ok(PriceResult {
                    cost_ticks: Some(ticks),
                    status: if ticks == 0 {
                        BillingStatus::Zero
                    } else {
                        BillingStatus::Charged
                    },
                    quality: None,
                    raw_cost: Some(value.to_string()),
                });
            }
            let raw = parse_decimal(value)?;
            let ticks = raw.mul(Rational::new(USD_TICK_SCALE, 1)?)?.ceil()?;
            let ticks = i64::try_from(ticks).map_err(|_| UsageError::Overflow)?;
            Ok(PriceResult {
                cost_ticks: Some(ticks),
                status: if ticks == 0 {
                    BillingStatus::Zero
                } else {
                    BillingStatus::Charged
                },
                quality: None,
                raw_cost: Some(value.to_string()),
            })
        }
        PricingMode::Local => {
            let rates = spec
                .token_rates
                .as_ref()
                .ok_or_else(|| UsageError::InvalidNumber("token_rates".into()))?;
            let rate_texts = [
                &rates.input_uncached,
                &rates.input_cache_read,
                &rates.input_cache_write,
                &rates.output_non_reasoning,
                &rates.output_reasoning,
                &rates.unclassified,
            ];
            let mut rate_ticks = [0i128; 6];
            for (i, text) in rate_texts.into_iter().enumerate() {
                rate_ticks[i] = decimal_rate(text)?;
            }
            let any_token_rate = rate_ticks.iter().any(|x| *x != 0);
            let breakdown = if any_token_rate {
                parse_token_breakdown(detail)?
            } else {
                parse_token_breakdown(detail).ok().flatten()
            };
            if any_token_rate
                && breakdown
                    .as_ref()
                    .is_none_or(|b| b.quality == AccountingQuality::Inconsistent)
            {
                return Ok(PriceResult {
                    cost_ticks: None,
                    status: BillingStatus::Pending,
                    quality: breakdown.map(|b| b.quality),
                    raw_cost: None,
                });
            }
            let mut total = Rational::zero();
            if let Some(b) = breakdown.as_ref() {
                let counts = [
                    b.input.uncached_tokens,
                    b.input.cache_read_tokens,
                    b.input.cache_write_tokens,
                    b.output.non_reasoning_tokens,
                    b.output.reasoning_tokens,
                    b.unclassified_tokens,
                ];
                for (count, rate) in counts.into_iter().zip(rate_ticks) {
                    if count < 0 {
                        return Err(UsageError::Negative);
                    }
                    total = total.add(Rational::new(
                        (count as i128)
                            .checked_mul(rate)
                            .ok_or(UsageError::Overflow)?,
                        1_000_000,
                    )?)?;
                }
            }
            for metric in &spec.metric_rates {
                match add_metric(total.clone(), root, metric) {
                    Ok(next) => total = next,
                    Err(UsageError::MissingMetric(_)) => {
                        return Ok(PriceResult {
                            cost_ticks: None,
                            status: BillingStatus::Pending,
                            quality: breakdown.map(|b| b.quality),
                            raw_cost: None,
                        });
                    }
                    Err(e) => return Err(e),
                }
            }
            let ticks = total.ceil()?;
            let ticks = i64::try_from(ticks).map_err(|_| UsageError::Overflow)?;
            Ok(PriceResult {
                cost_ticks: Some(ticks),
                status: if ticks == 0 {
                    BillingStatus::Zero
                } else {
                    BillingStatus::Charged
                },
                quality: breakdown.map(|b| b.quality),
                raw_cost: None,
            })
        }
    }
}

pub fn decimal_ticks(text: &str) -> Result<i64, UsageError> {
    if text.is_empty()
        || text.bytes().any(|c| !c.is_ascii_digit() && c != b'.')
        || text.starts_with('.')
        || text.ends_with('.')
        || text.split('.').count() > 2
        || text.split('.').nth(1).is_some_and(|s| s.len() > 8)
    {
        return Err(UsageError::InvalidNumber(text.into()));
    }
    let n = parse_decimal_text(text)?
        .mul(Rational::new(USD_TICK_SCALE, 1)?)?
        .ceil()?;
    i64::try_from(n).map_err(|_| UsageError::Overflow)
}

pub fn ticks_decimal(ticks: i64) -> String {
    let sign = if ticks < 0 { "-" } else { "" };
    let absolute = ticks.unsigned_abs();
    format!(
        "{sign}{}.{:08}",
        absolute / USD_TICK_SCALE as u64,
        absolute % USD_TICK_SCALE as u64
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn canonical_accounting_does_not_double_count_cache() {
        let d: Value = serde_json::json!({"token_breakdown":{"schema_version":2,"quality":"complete","total_tokens":160,"input":{"total_tokens":120,"uncached_tokens":100,"cache_read_tokens":20,"cache_write_tokens":0},"output":{"total_tokens":40,"non_reasoning_tokens":40,"reasoning_tokens":0},"unclassified_tokens":0}});
        let p = PriceSpec {
            mode: PricingMode::Local,
            reported_field: None,
            token_rates: Some(TokenRates {
                input_uncached: "1".into(),
                input_cache_read: "0.1".into(),
                input_cache_write: "0".into(),
                output_non_reasoning: "2".into(),
                output_reasoning: "0".into(),
                unclassified: "0".into(),
            }),
            metric_rates: vec![],
        };
        let cost = price_execution(&d, &p).unwrap();
        assert_eq!(cost.cost_ticks, Some(18_200));
        assert_eq!(ticks_decimal(cost.cost_ticks.unwrap()), "0.00018200");
    }
    #[test]
    fn xai_ticks_round_up_to_internal_tick() {
        let d = serde_json::json!({"cost_in_usd_ticks":101});
        let p = PriceSpec {
            mode: PricingMode::Reported,
            reported_field: Some("cost_in_usd_ticks".into()),
            token_rates: None,
            metric_rates: vec![],
        };
        assert_eq!(price_execution(&d, &p).unwrap().cost_ticks, Some(2));
    }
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
    let (input, output, total, partial) = match (input, output, total) {
        (Some(input), Some(output), total) => (input, output, total.unwrap_or(0), false),
        (Some(input), None, Some(total)) if total >= input => (input, 0, total, true),
        (None, Some(output), Some(total)) if total >= output => (0, output, total, true),
        (Some(input), None, None) => (input, 0, -1, true),
        (None, Some(output), None) => (0, output, -1, true),
        (None, None, Some(total)) if total >= 0 => (0, 0, total, true),
        _ => return Some(subset_breakdown(0, 0, 0, 0, 0, -1, false)),
    };
    Some(subset_breakdown(
        input,
        if input > 0 { read } else { 0 },
        if input > 0 { write } else { 0 },
        output,
        if output > 0 { reasoning } else { 0 },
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
        mut sources,
        mut file_search,
        mut code_exec,
        mut mcp,
        mut requested,
    ) = (0i64, 0i64, 0i64, 0i64, 0i64, 0i64, 0i64);
    for item in items {
        let Some(obj) = item.as_object() else {
            continue;
        };
        if matches!(
            obj.get("status").and_then(Value::as_str),
            Some("failed" | "in_progress")
        ) {
            continue;
        }
        if let Some(id) = obj
            .get("id")
            .or_else(|| obj.get("call_id"))
            .and_then(Value::as_str)
        {
            if !seen.insert(id) {
                continue;
            }
        }
        match obj.get("type").and_then(Value::as_str).unwrap_or("") {
            "web_search_call" => {
                web_calls += 1;
                let action = &obj.get("action").cloned().unwrap_or(Value::Null);
                if let Some(queries) = action.get("queries").and_then(Value::as_array) {
                    web_queries += queries.len() as i64
                } else if action
                    .get("query")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
                    || text_at(&action, &["type"]).is_some_and(|s| s == "search")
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
            "function_call" | "local_shell_call" | "shell_call" | "computer_call"
            | "apply_patch_call" | "custom_tool_call" => requested += 1,
            _ => {}
        }
    }
    if web_calls > 0 {
        tools.insert("web_search_calls".into(), Value::from(web_calls));
    }
    if web_queries > 0 {
        tools.insert("web_search_queries".into(), Value::from(web_queries));
    }
    if sources > 0 {
        tools.insert("num_sources_used".into(), Value::from(sources));
    }
    if file_search > 0 {
        tools.insert("file_search_calls".into(), Value::from(file_search));
    }
    if code_exec > 0 {
        tools.insert("code_execution_calls".into(), Value::from(code_exec));
    }
    if mcp > 0 {
        tools.insert("mcp_calls".into(), Value::from(mcp));
    }
    if image_count > 0 {
        tools.insert("image_generation_calls".into(), Value::from(image_count));
        out.insert("image_count".into(), Value::from(image_count));
    }
    if requested > 0 {
        tools.insert("tool_calls_requested".into(), Value::from(requested));
    }
    if !tools.is_empty() {
        out.insert("tool_usage_details".into(), Value::Object(tools));
    }
    if let Some(meta) = image_meta {
        out.insert("image_details".into(), meta);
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
