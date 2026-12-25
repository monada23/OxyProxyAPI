//! Responses reasoning replay policy from CLIProxyAPI's openai_responses_signature.go (MIT).
use crate::translate::common::signature::{self, GeminiEnvelope, Provider};
use base64::{Engine, engine::general_purpose::STANDARD_NO_PAD};
use serde_json::Value;
use std::borrow::Cow;

fn cache_prefix(raw: &str) -> Option<(Provider, &str)> {
    let (prefix, payload) = raw.split_once('#')?;
    let provider = match prefix.trim().to_ascii_lowercase().as_str() {
        "claude" | "anthropic" | "cais" | "claude-cais" | "claude_cais" | "ccmax"
        | "claude-code-max" | "claude_code_max" => Provider::Claude,
        "gemini" | "google" => Provider::Gemini,
        "openai" | "gpt" | "codex" => Provider::Gpt,
        "swe" | "sealed" => Provider::Swe,
        _ => return None,
    };
    Some((provider, payload.trim()))
}

fn entropy_ok(bytes: &[u8]) -> bool {
    let mut counts = [0usize; 256];
    for byte in bytes {
        counts[usize::from(*byte)] += 1;
    }
    let n = bytes.len() as f64;
    let entropy: f64 = counts
        .into_iter()
        .filter(|&count| count != 0)
        .map(|count| {
            let p = count as f64 / n;
            -p * p.log2()
        })
        .sum();
    !bytes.is_empty() && entropy / (bytes.len().min(256) as f64).log2() >= 0.85
}

fn detect(raw: &str) -> Provider {
    let (prefix, raw) = cache_prefix(raw).map_or((None, raw), |(p, raw)| (Some(p), raw));
    if raw.contains('#') {
        return Provider::Unknown;
    }
    let detected = if crate::translate::openai::valid_gpt_signature(raw) {
        Provider::Gpt
    } else if prefix.is_none() && signature::normalize_meta(raw).is_some() {
        Provider::Meta
    } else if signature::inspect_claude(raw).is_ok() {
        Provider::Claude
    } else if signature::inspect_gemini(raw, true)
        .is_ok_and(|envelope| envelope != GeminiEnvelope::AsciiUuid)
    {
        Provider::Gemini
    } else if raw.starts_with("sealed.v1.") {
        Provider::Swe
    } else if prefix.is_none()
        && matches!(raw.len(), 12946 | 4340)
        && !raw.starts_with("gAAAA")
        && STANDARD_NO_PAD
            .decode(raw)
            .is_ok_and(|bytes| entropy_ok(&bytes))
    {
        Provider::Kimi
    } else {
        Provider::Unknown
    };
    if prefix.is_some_and(|prefix| prefix != detected) {
        Provider::Unknown
    } else {
        detected
    }
}

fn replay<'a>(
    raw: &'a str,
    target: Provider,
    native_meta: bool,
    router: bool,
    keep_foreign: bool,
) -> Option<Cow<'a, str>> {
    if raw.is_empty() || raw.trim() != raw {
        return None;
    }
    let without_suffix = |raw: &'a str| raw.split_once('.').map_or(raw, |(native, _)| native);
    if target == Provider::Meta {
        signature::normalize_meta(raw)?;
        if raw.contains('.') {
            if native_meta {
                return None;
            }
            if !router {
                return Some(Cow::Borrowed(without_suffix(raw)));
            }
        }
        return Some(Cow::Borrowed(raw));
    }
    if matches!(target, Provider::Unknown | Provider::Gpt) {
        let candidate = cache_prefix(raw)
            .filter(|(provider, _)| *provider == Provider::Gpt)
            .map_or(raw, |(_, payload)| payload);
        if crate::translate::openai::valid_gpt_signature(candidate) {
            return Some(Cow::Borrowed(if router {
                candidate
            } else {
                without_suffix(candidate)
            }));
        }
    } else if target == Provider::Grok {
        let native = without_suffix(raw);
        let suffix_valid = raw.split_once('.').is_none_or(|(_, suffix)| {
            !suffix.is_empty()
                && suffix.len() <= 128
                && suffix.bytes().all(|b| b.is_ascii_alphanumeric())
        });
        if raw.len() <= 8 * 1024 * 1024
            && suffix_valid
            && !native.starts_with("gAAAA")
            && detect(native) == Provider::Unknown
            && STANDARD_NO_PAD.decode(native).is_ok_and(|bytes| {
                bytes.len() >= 32
                    && !bytes.starts_with(b"cpa-codex-gemini-carrier-v1:")
                    && entropy_ok(&bytes)
            })
        {
            return Some(Cow::Borrowed(if router { raw } else { native }));
        }
    } else if detect(raw) == target {
        let payload = cache_prefix(raw).map_or(raw, |(_, payload)| payload);
        if target == Provider::Claude {
            // Native Claude endpoints reject Antigravity's CAQS transport wrapper.
            if payload.starts_with('Q') {
                return None;
            }
            let envelope = signature::inspect_claude(payload).ok()?;
            // CAIS is replayed verbatim; older double-layer envelopes use native encoding.
            if envelope.envelope_version == 0 {
                return signature::normalize_claude_native(payload)
                    .ok()
                    .map(Cow::Owned);
            }
        }
        return Some(Cow::Borrowed(payload));
    }
    (keep_foreign && detect(raw) == Provider::Unknown).then_some(Cow::Borrowed(raw))
}

pub(super) fn sanitize(body: &mut Value, model: &str, requested_model: &str, base: &str) {
    let mut target = signature::provider_for_model(model);
    if target == Provider::Unknown {
        let requested = signature::provider_for_model(requested_model);
        if matches!(requested, Provider::Meta | Provider::Grok | Provider::Gpt) {
            target = requested;
        }
    }
    let host = url::Url::parse(base.trim())
        .ok()
        .and_then(|url| url.host_str().map(str::to_ascii_lowercase))
        .unwrap_or_default();
    let native_meta = !base.trim().is_empty()
        && (host.is_empty() || host == "api.meta.ai" || host.ends_with(".meta.ai"));
    let router = host == "openrouter.ai" || host.ends_with(".openrouter.ai");
    for item in body
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if item.get("type").and_then(Value::as_str).map(str::trim) != Some("reasoning") {
            continue;
        }
        let Some(content) = item.get("encrypted_content") else {
            continue;
        };
        let normalized = content
            .as_str()
            .and_then(|raw| replay(raw, target, native_meta, router, true));
        match normalized {
            Some(Cow::Borrowed(normalized)) if content.as_str() == Some(normalized) => {}
            Some(normalized) => item["encrypted_content"] = Value::String(normalized.into_owned()),
            None => {
                item.as_object_mut().unwrap().remove("encrypted_content");
            }
        }
    }
}

pub(crate) fn sanitize_codex(
    body: &mut Value,
    model: &str,
    requested_model: &str,
    base: &str,
    is_compat: bool,
) {
    let mut target = signature::provider_for_model(model);
    if target == Provider::Unknown {
        let requested = signature::provider_for_model(requested_model);
        if matches!(requested, Provider::Meta | Provider::Grok | Provider::Gpt) {
            target = requested;
        }
    }
    let host = url::Url::parse(base.trim())
        .ok()
        .and_then(|url| url.host_str().map(str::to_ascii_lowercase))
        .unwrap_or_default();
    let native_meta = !base.trim().is_empty()
        && (host.is_empty() || host == "api.meta.ai" || host.ends_with(".meta.ai"));
    let router = host == "openrouter.ai" || host.ends_with(".openrouter.ai");
    for item in body
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if item.get("type").and_then(Value::as_str).map(str::trim) != Some("reasoning") {
            continue;
        }
        if !is_compat
            && item
                .get("content")
                .and_then(Value::as_array)
                .is_some_and(|parts| !parts.is_empty())
        {
            if item.get("summary").is_none_or(|summary| {
                summary.is_null()
                    || summary.as_str().is_some_and(|text| text.trim().is_empty())
                    || summary.as_array().is_some_and(|parts| {
                        parts.iter().all(|part| {
                            part.get("text")
                                .and_then(Value::as_str)
                                .is_none_or(|text| text.trim().is_empty())
                        })
                    })
            }) {
                let summary = item["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|part| {
                        matches!(
                            part["type"].as_str(),
                            Some("reasoning_text" | "text" | "summary_text")
                        )
                    })
                    .filter_map(|part| part["text"].as_str())
                    .filter(|text| !text.trim().is_empty())
                    .map(|text| serde_json::json!({"type":"summary_text","text":text}))
                    .collect::<Vec<_>>();
                if !summary.is_empty() {
                    item["summary"] = Value::Array(summary);
                }
            }
            item["content"] = Value::Array(Vec::new());
        }
        let Some(content) = item.get("encrypted_content") else {
            continue;
        };
        let normalized = content
            .as_str()
            .and_then(|raw| replay(raw, target, native_meta, router, is_compat));
        match normalized {
            Some(Cow::Borrowed(normalized)) if content.as_str() == Some(normalized) => {}
            Some(normalized) => item["encrypted_content"] = Value::String(normalized.into_owned()),
            None => {
                item.as_object_mut().unwrap().remove("encrypted_content");
            }
        }
    }
}
