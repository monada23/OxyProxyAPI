// Opaque signatures are transport envelopes, not locally verifiable cryptographic proofs.
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

pub const MAX_SIGNATURE_LEN: usize = 32 * 1024 * 1024;
pub const GEMINI_BYPASS: &str = "skip_thought_signature_validator";
pub const SIGNATURE_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);
pub fn normalize_meta(raw: &str) -> Option<String> {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let signature = raw.trim();
    if signature.len() > MAX_SIGNATURE_LEN || !signature.starts_with("Q-PaDg") {
        return None;
    }
    let native = if let Some((native, suffix)) = signature.split_once('.') {
        if suffix.is_empty()
            || suffix.len() > 128
            || !suffix.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return None;
        }
        native
    } else {
        signature
    };
    let remainder = native.len() % 4;
    if remainder == 1 {
        return None;
    }
    let decoded_len = native.len() / 4 * 3
        + match remainder {
            2 => 1,
            3 => 2,
            _ => 0,
        };
    let payload = decoded_len.checked_sub(45)?;
    if payload < 1024
        || !payload.is_power_of_two()
        || !native
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return None;
    }
    let mut header = [0; 6];
    URL_SAFE_NO_PAD
        .decode_slice(&native[..8], &mut header)
        .ok()?;
    if header[..5] != [0x43, 0xe3, 0xda, 0x0e, 0x01] {
        return None;
    }
    let last = *native.as_bytes().last()?;
    let last = match last {
        b'A'..=b'Z' => last - b'A',
        b'a'..=b'z' => last - b'a' + 26,
        b'0'..=b'9' => last - b'0' + 52,
        b'-' => 62,
        b'_' => 63,
        _ => return None,
    };
    if (remainder == 2 && last & 15 != 0) || (remainder == 3 && last & 3 != 0) {
        return None;
    }
    Some(signature.into())
}

#[cfg(test)]
mod meta_tests {
    use super::*;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    #[test]
    fn native_buckets_router_suffix_and_canonical_bits() {
        for payload in [1024, 2048, 4096] {
            let mut bytes = vec![0; 45 + payload];
            bytes[..5].copy_from_slice(&[0x43, 0xe3, 0xda, 0x0e, 1]);
            let signature = URL_SAFE_NO_PAD.encode(&bytes);
            assert_eq!(
                normalize_meta(&format!(" {signature}.Route1 ")).unwrap(),
                format!("{signature}.Route1")
            );
            for suffix in [".", ".a-b", ".a.b", "="] {
                assert!(normalize_meta(&format!("{signature}{suffix}")).is_none());
            }
            bytes[4] = 2;
            assert!(normalize_meta(&URL_SAFE_NO_PAD.encode(&bytes)).is_none());
        }
        let mut bytes = vec![0; 1069];
        bytes[..5].copy_from_slice(&[0x43, 0xe3, 0xda, 0x0e, 1]);
        let mut signature = URL_SAFE_NO_PAD.encode(&bytes);
        signature.pop();
        signature.push('B');
        assert!(normalize_meta(&signature).is_none());
        bytes.push(0);
        assert!(normalize_meta(&URL_SAFE_NO_PAD.encode(bytes)).is_none());
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Provider {
    Claude,
    Gemini,
    Gpt,
    Grok,
    Kimi,
    Meta,
    Swe,
    Unknown,
}

pub fn provider_for_model(model: &str) -> Provider {
    let model = super::thinking::parse_suffix(model).model.trim();
    let model = if model.chars().any(char::is_uppercase) {
        std::borrow::Cow::Owned(model.to_lowercase())
    } else {
        std::borrow::Cow::Borrowed(model)
    };
    let classify = |name: &str| {
        if name.contains("claude")
            || name.starts_with("anthropic/")
            || name.contains("/anthropic/")
            || ["fable-", "opus-", "sonnet-", "haiku-"]
                .iter()
                .any(|prefix| name.starts_with(prefix))
        {
            Provider::Claude
        } else if name.contains("gemini") {
            Provider::Gemini
        } else if ["gpt", "openai", "codex"]
            .iter()
            .any(|part| name.contains(part))
            || ["o1", "o3", "o4"]
                .iter()
                .any(|prefix| name.starts_with(prefix))
        {
            Provider::Gpt
        } else if name.contains("kimi")
            || name.contains("moonshot")
            || name.starts_with("k2")
            || name.starts_with("k3")
        {
            Provider::Kimi
        } else if name.contains("grok") {
            Provider::Grok
        } else if name == "muse"
            || name.starts_with("muse-")
            || name.starts_with("muse_")
            || name.ends_with("/muse")
            || name.contains("/muse-")
            || name.contains("/muse_")
            || ["meta-muse", "meta_muse"].iter().any(|prefix| {
                name.find(prefix).is_some_and(|index| {
                    let rest = &name[index + prefix.len()..];
                    rest.is_empty() || rest.starts_with(['-', '_', '.', ':'])
                })
            })
        {
            Provider::Meta
        } else if name.contains("swe-") {
            Provider::Swe
        } else {
            Provider::Unknown
        }
    };
    let tail = model
        .rsplit('/')
        .next()
        .filter(|tail| !tail.is_empty())
        .unwrap_or(&model);
    tail.rsplit(':')
        .map(classify)
        .find(|provider| *provider != Provider::Unknown)
        .unwrap_or_else(|| {
            if tail != model {
                classify(&model)
            } else {
                Provider::Unknown
            }
        })
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BlockKind {
    Thinking,
    FunctionCall,
    ModelPart,
}
#[derive(Clone, Debug, Default)]
pub struct ClaudeEnvelope {
    pub encoding_layers: u8,
    pub envelope_version: u64,
    pub channel_id: u64,
    pub infrastructure: Option<u64>,
    pub model: String,
    pub block_kind: String,
    pub context_id: String,
    pub signature_len: usize,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GeminiEnvelope {
    ProtobufField2,
    BareTink,
    AsciiUuid,
    Bypass,
}
#[derive(Debug, thiserror::Error)]
#[error("invalid thinking signature: {0}")]
pub struct SignatureError(pub &'static str);
fn stripped(raw: &str) -> Result<&str, SignatureError> {
    let raw = raw.trim();
    let raw = raw.split_once('#').map_or(raw, |(_, s)| s.trim());
    if raw.is_empty() {
        return Err(SignatureError("empty"));
    }
    if raw.len() > MAX_SIGNATURE_LEN {
        return Err(SignatureError("maximum length exceeded"));
    }
    Ok(raw)
}
fn decoded(raw: &str) -> Result<Vec<u8>, SignatureError> {
    STANDARD
        .decode(raw)
        .map_err(|_| SignatureError("base64 encoding"))
}
#[derive(Clone, Copy)]
enum Field<'a> {
    Varint(u64),
    Bytes(&'a [u8]),
    Fixed,
}
fn varint(bytes: &[u8], offset: &mut usize) -> Result<u64, SignatureError> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let byte = *bytes
            .get(*offset)
            .ok_or(SignatureError("truncated varint"))?;
        *offset += 1;
        if shift == 63 && byte > 1 {
            return Err(SignatureError("overflow varint"));
        }
        value |= u64::from(byte & 127) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    Err(SignatureError("overflow varint"))
}
fn fields(bytes: &[u8]) -> Result<Vec<(u32, Field<'_>)>, SignatureError> {
    let mut result = Vec::new();
    let mut offset = 0;
    while offset < bytes.len() {
        let tag = varint(bytes, &mut offset)?;
        let number = u32::try_from(tag >> 3).map_err(|_| SignatureError("field number"))?;
        if number == 0 || number > 0x1fffffff {
            return Err(SignatureError("field number"));
        }
        let field = match tag & 7 {
            0 => Field::Varint(varint(bytes, &mut offset)?),
            2 => {
                let len = usize::try_from(varint(bytes, &mut offset)?)
                    .map_err(|_| SignatureError("length"))?;
                let end = offset
                    .checked_add(len)
                    .filter(|end| *end <= bytes.len())
                    .ok_or(SignatureError("truncated bytes"))?;
                let value = &bytes[offset..end];
                offset = end;
                Field::Bytes(value)
            }
            1 | 5 => {
                offset = offset
                    .checked_add(if tag & 7 == 1 { 8 } else { 4 })
                    .filter(|n| *n <= bytes.len())
                    .ok_or(SignatureError("truncated fixed field"))?;
                Field::Fixed
            }
            _ => return Err(SignatureError("unsupported protobuf wire type")),
        };
        result.push((number, field));
    }
    Ok(result)
}
fn bytes_field<'a>(
    values: &[(u32, Field<'a>)],
    number: u32,
    unique: bool,
) -> Result<&'a [u8], SignatureError> {
    let mut result = None;
    for (n, value) in values {
        if *n == number {
            if unique && result.is_some() {
                return Err(SignatureError("duplicate submessage"));
            }
            let Field::Bytes(value) = value else {
                return Err(SignatureError("bytes field type"));
            };
            result = Some(*value);
        }
    }
    result.ok_or(SignatureError("missing bytes field"))
}
fn int_field(values: &[(u32, Field<'_>)], number: u32) -> Result<Option<u64>, SignatureError> {
    let mut result = None;
    for (n, value) in values {
        if *n == number {
            let Field::Varint(value) = value else {
                return Err(SignatureError("varint field type"));
            };
            result = Some(*value);
        }
    }
    Ok(result)
}
fn string_field(
    values: &[(u32, Field<'_>)],
    number: u32,
) -> Result<Option<String>, SignatureError> {
    if !values.iter().any(|(n, _)| *n == number) {
        return Ok(None);
    }
    let bytes = bytes_field(values, number, false)?;
    Ok(Some(
        std::str::from_utf8(bytes)
            .map_err(|_| SignatureError("UTF-8 field"))?
            .to_owned(),
    ))
}
fn canonical_uuid(value: &[u8]) -> bool {
    value.len() == 36
        && value.iter().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                *b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        })
}

pub fn inspect_claude(raw: &str) -> Result<ClaudeEnvelope, SignatureError> {
    let raw = stripped(raw)?;
    let double = raw.starts_with('R') || raw.starts_with('Q');
    let mut payload = decoded(raw)?;
    if double {
        payload =
            decoded(std::str::from_utf8(&payload).map_err(|_| SignatureError("inner base64"))?)?;
    }
    let marker = *payload.first().ok_or(SignatureError("empty payload"))?;
    if !matches!(marker, 0x12 | 0x08) {
        return Err(SignatureError("Claude envelope marker"));
    }
    let root = fields(&payload)?;
    let container = bytes_field(&root, 2, raw.starts_with('Q'))?;
    let container_fields = fields(container)?;
    let channel = bytes_field(&container_fields, 1, raw.starts_with('Q'))?;
    let channel_fields = fields(channel)?;
    let channel_id = int_field(&channel_fields, 1)?.ok_or(SignatureError("missing channel id"))?;
    let infrastructure = int_field(&channel_fields, 2)?;
    let model = string_field(&channel_fields, 6)?.unwrap_or_default();
    let block_kind = string_field(&channel_fields, 8)?.unwrap_or_default();
    let context_id = string_field(&channel_fields, 11)?.unwrap_or_default();
    int_field(&channel_fields, 3)?;
    int_field(&channel_fields, 7)?;
    let version = if marker == 0x08 {
        int_field(&root, 1)?.ok_or(SignatureError("missing envelope version"))?
    } else {
        0
    };
    let signature = bytes_field(&channel_fields, 5, false).ok().or_else(|| {
        if version >= 4 {
            bytes_field(&container_fields, 5, false).ok()
        } else {
            None
        }
    });
    if marker == 0x08 {
        if signature.is_none_or(|v| v.is_empty()) {
            return Err(SignatureError("missing signature bytes"));
        }
        if (version < 4 || !model.is_empty()) && !model.starts_with("claude-") {
            return Err(SignatureError("model text"));
        }
        if version >= 4 && !matches!(block_kind.as_str(), "thinking" | "narration") {
            return Err(SignatureError("CAQS block kind"));
        }
        if !context_id.is_empty() && !canonical_uuid(context_id.as_bytes()) {
            return Err(SignatureError("context UUID"));
        }
    }
    if raw.starts_with('Q')
        && (version < 4 || infrastructure != Some(2) || block_kind != "thinking")
    {
        return Err(SignatureError("Antigravity CAQS provenance"));
    }
    Ok(ClaudeEnvelope {
        encoding_layers: if double { 2 } else { 1 },
        envelope_version: version,
        channel_id,
        infrastructure,
        model,
        block_kind,
        context_id,
        signature_len: signature.map_or(0, <[u8]>::len),
    })
}
pub fn normalize_claude_native(raw: &str) -> Result<String, SignatureError> {
    let raw = stripped(raw)?;
    let info = inspect_claude(raw)?;
    if raw.starts_with('Q') || info.infrastructure == Some(2) {
        return Err(SignatureError(
            "Google signature cannot replay to Claude native",
        ));
    }
    if raw.starts_with('R') {
        String::from_utf8(decoded(raw)?).map_err(|_| SignatureError("inner base64"))
    } else {
        Ok(raw.to_owned())
    }
}
pub fn normalize_claude_antigravity(raw: &str) -> Result<String, SignatureError> {
    let raw = stripped(raw)?;
    let info = inspect_claude(raw)?;
    if raw.starts_with('Q') {
        return Ok(raw.to_owned());
    }
    if raw.starts_with('C') || info.infrastructure == Some(1) {
        return Err(SignatureError(
            "native signature cannot replay to Antigravity",
        ));
    }
    if raw.starts_with('R') {
        Ok(raw.to_owned())
    } else {
        Ok(STANDARD.encode(raw))
    }
}
pub fn inspect_gemini(raw: &str, allow_bypass: bool) -> Result<GeminiEnvelope, SignatureError> {
    let raw = stripped(raw)?;
    if matches!(raw, GEMINI_BYPASS | "context_engineering_is_the_way_to_go") {
        return if allow_bypass {
            Ok(GeminiEnvelope::Bypass)
        } else {
            Err(SignatureError("bypass not provider-issued"))
        };
    }
    let payload = decoded(raw)?;
    if canonical_uuid(&payload) {
        return Ok(GeminiEnvelope::AsciiUuid);
    }
    if payload.len() >= 21 && payload[0] == 1 && payload[1..5] == [0x8f, 0x3d, 0x6b, 0x5f] {
        return Ok(GeminiEnvelope::BareTink);
    }
    let root = fields(&payload)?;
    if root.len() != 1 || root[0].0 != 2 {
        return Err(SignatureError("Gemini envelope"));
    }
    let container = bytes_field(&root, 2, true)?;
    let inner = fields(container)?;
    if inner.len() != 1 || inner[0].0 != 1 {
        return Err(SignatureError("Gemini inner envelope"));
    }
    let value = bytes_field(&inner, 1, true)?;
    if value.first() == Some(&1)
        || canonical_uuid(value)
        || fields(value).is_ok_and(|fields| {
            fields
                .iter()
                .any(|(_, v)| matches!(v,Field::Bytes(b)if b.first()==Some(&1)))
        })
    {
        Ok(GeminiEnvelope::ProtobufField2)
    } else {
        Err(SignatureError("Gemini opaque payload"))
    }
}
pub fn normalize_gemini(raw: &str, vertex: bool, kind: BlockKind) -> Option<String> {
    let fallback = || {
        if kind == BlockKind::FunctionCall {
            Some(GEMINI_BYPASS.to_owned())
        } else {
            None
        }
    };
    match inspect_gemini(raw, kind == BlockKind::FunctionCall) {
        Ok(GeminiEnvelope::ProtobufField2) | Ok(GeminiEnvelope::Bypass) => {
            stripped(raw).ok().map(str::to_owned)
        }
        Ok(GeminiEnvelope::BareTink) if vertex => stripped(raw).ok().map(str::to_owned),
        _ => fallback(),
    }
}
pub fn detect(raw: &str) -> Provider {
    if inspect_claude(raw).is_ok() {
        Provider::Claude
    } else if inspect_gemini(raw, false).is_ok_and(|e| e != GeminiEnvelope::AsciiUuid) {
        Provider::Gemini
    } else {
        Provider::Unknown
    }
}
pub fn model_group(model: &str) -> &str {
    let model = model.rsplit('/').next().unwrap_or(model);
    if model.contains("claude")
        || ["opus-", "sonnet-", "haiku-", "fable-"]
            .iter()
            .any(|p| model.starts_with(p))
    {
        "claude"
    } else if model.contains("gemini") {
        "gemini"
    } else {
        model
    }
}
pub struct SignatureCache {
    entries: Mutex<HashMap<(Arc<str>, String, [u8; 8]), (Arc<str>, Instant)>>,
    ttl_seconds: AtomicU64,
}
impl Default for SignatureCache {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
            ttl_seconds: AtomicU64::new(SIGNATURE_TTL.as_secs()),
        }
    }
}
impl SignatureCache {
    pub fn set_ttl(&self, ttl: Duration) {
        self.ttl_seconds.store(
            if ttl.is_zero() {
                SIGNATURE_TTL.as_secs()
            } else {
                ttl.as_secs().max(1)
            },
            Ordering::Relaxed,
        );
    }

    pub fn ttl(&self) -> Duration {
        Duration::from_secs(self.ttl_seconds.load(Ordering::Relaxed))
    }

    pub fn put(
        &self,
        scope: Arc<str>,
        model: &str,
        text: &str,
        signature: Arc<str>,
        now: Instant,
    ) -> bool {
        if scope.trim().is_empty() || text.is_empty() || signature.len() < 50 {
            return false;
        }
        let key = (scope, model_group(model).to_owned(), text_hash(text));
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let ttl = self.ttl();
        entries.retain(|_, (_, time)| now.saturating_duration_since(*time) <= ttl);
        entries.insert(key, (signature, now));
        true
    }
    pub fn get(&self, scope: &str, model: &str, text: &str, now: Instant) -> Option<Arc<str>> {
        if scope.trim().is_empty() || text.is_empty() {
            return if model_group(model) == "gemini" {
                Some(Arc::from(GEMINI_BYPASS))
            } else {
                None
            };
        }
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let key = (
            Arc::from(scope),
            model_group(model).to_owned(),
            text_hash(text),
        );
        if let Some((signature, time)) = entries.get_mut(&key) {
            if now.saturating_duration_since(*time) <= self.ttl() {
                *time = now;
                return Some(signature.clone());
            }
        }
        entries.remove(&key);
        if model_group(model) == "gemini" {
            Some(Arc::from(GEMINI_BYPASS))
        } else {
            None
        }
    }
    pub fn remove(&self, scope: &str, model: &str, text: &str) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&(
                Arc::from(scope),
                model_group(model).to_owned(),
                text_hash(text),
            ));
    }
    pub fn clear(&self, model: &str) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|(_, group, _), _| !model.is_empty() && group != model_group(model));
    }
}
fn text_hash(text: &str) -> [u8; 8] {
    let hash = Sha256::digest(text.as_bytes());
    hash[..8].try_into().expect("fixed hash size")
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn configured_ttl_expires_existing_entries_and_renews_sliding_access() {
        let cache = SignatureCache::default();
        let now = Instant::now();
        let signature: Arc<str> = Arc::from("E".repeat(60));
        cache.put(
            Arc::from("scope"),
            "claude",
            "shortened",
            signature.clone(),
            now,
        );
        cache.put(Arc::from("scope"), "claude", "sliding", signature, now);
        cache.set_ttl(Duration::from_secs(2));
        assert!(
            cache
                .get("scope", "claude", "shortened", now + Duration::from_secs(3))
                .is_none()
        );
        assert!(
            cache
                .get("scope", "claude", "sliding", now + Duration::from_secs(1))
                .is_some()
        );
        assert!(
            cache
                .get("scope", "claude", "sliding", now + Duration::from_secs(3))
                .is_some()
        );
        assert!(
            cache
                .get("scope", "claude", "sliding", now + Duration::from_secs(6))
                .is_none()
        );
        cache.set_ttl(Duration::ZERO);
        assert_eq!(cache.ttl(), SIGNATURE_TTL);
    }

    #[test]
    fn opaque_envelopes_keep_layers_and_scope() {
        let channel = [8, 12, 42, 1, 1];
        let container = [10, channel.len() as u8]
            .into_iter()
            .chain(channel)
            .collect::<Vec<_>>();
        let payload = [18, container.len() as u8]
            .into_iter()
            .chain(container)
            .collect::<Vec<_>>();
        let e = STANDARD.encode(payload);
        let r = STANDARD.encode(&e);
        assert_eq!(normalize_claude_native(&r).unwrap(), e);
        assert_eq!(normalize_claude_antigravity(&e).unwrap(), r);
        assert!(inspect_claude("E!!!").is_err());
        let cache = SignatureCache::default();
        let now = Instant::now();
        let signature: Arc<str> = Arc::from("E".repeat(60));
        assert!(cache.put(
            Arc::from("credential-a"),
            "claude-a",
            "thinking",
            signature.clone(),
            now
        ));
        assert_eq!(
            cache
                .get("credential-a", "claude-b", "thinking", now)
                .unwrap(),
            signature
        );
        assert!(
            cache
                .get("credential-b", "claude-b", "thinking", now)
                .is_none()
        );
        assert!(
            cache
                .get(
                    "credential-a",
                    "claude-b",
                    "thinking",
                    now + SIGNATURE_TTL + Duration::from_secs(1)
                )
                .is_none()
        );
    }
    #[test]
    fn gemini_requires_opaque_transport_shape() {
        let signature = STANDARD.encode([18, 5, 10, 3, 1, 2, 3]);
        assert_eq!(
            inspect_gemini(&signature, false).unwrap(),
            GeminiEnvelope::ProtobufField2
        );
        assert_eq!(
            normalize_gemini("bad", false, BlockKind::FunctionCall).as_deref(),
            Some(GEMINI_BYPASS)
        );
        assert!(normalize_gemini("bad", false, BlockKind::Thinking).is_none());
    }
}
