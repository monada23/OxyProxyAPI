use super::session::{hex, hex_digest};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

pub const MAX_CANONICAL_TURNS: usize = 4096;
pub const MAX_CANONICAL_PARTS: usize = 256;
pub const DEFAULT_MATCHER_MAX_TURNS: usize = 1024;
pub const DEFAULT_MATCHER_MAX_GROUPS: usize = 4096;
pub const DEFAULT_MATCHER_MAX_PREFIXES: usize = 262144;
pub const MAX_COMPACTION_PROBE_WINDOW: usize = 32;
pub const MAX_TAILS_PER_KEY: usize = 16;
const LARGE_PART_THRESHOLD: usize = 16384;
const SPARSE_BYTES: usize = 12288;
#[derive(Clone, Debug)]
pub struct CanonicalPart {
    pub kind: String,
    pub mime: String,
    pub value: Vec<u8>,
    pub original_size: usize,
    pub digest: String,
    pub sampled: bool,
}
#[derive(Clone, Debug)]
pub struct CanonicalTurn {
    pub role: String,
    pub parts: Vec<CanonicalPart>,
}
fn part(kind: &str, value: &str) -> CanonicalPart {
    let sampled = value.len() > LARGE_PART_THRESHOLD;
    CanonicalPart {
        kind: kind.into(),
        mime: String::new(),
        value: if sampled {
            sparse(value.as_bytes())
        } else {
            value.as_bytes().to_vec()
        },
        original_size: value.len(),
        digest: if sampled {
            hex_digest(value.as_bytes())
        } else {
            String::new()
        },
        sampled,
    }
}
fn sparse(value: &[u8]) -> Vec<u8> {
    if value.len() <= SPARSE_BYTES {
        return value.to_vec();
    }
    let size = SPARSE_BYTES / 3;
    let middle = (value.len() - size) / 2;
    let mut result = Vec::with_capacity(SPARSE_BYTES);
    result.extend_from_slice(&value[..size]);
    result.extend_from_slice(&value[middle..middle + size]);
    result.extend_from_slice(&value[value.len() - size..]);
    result
}
fn field(hash: &mut Sha256, value: &[u8]) {
    hash.update(value.len().to_string().as_bytes());
    hash.update(b":");
    hash.update(value);
    hash.update(b"\0");
}
pub fn turn_fingerprint(turn: &CanonicalTurn) -> String {
    let mut hash = Sha256::new();
    field(&mut hash, b"cpa-session-turn-v1");
    field(&mut hash, turn.role.as_bytes());
    for part in &turn.parts {
        field(&mut hash, part.kind.as_bytes());
        field(&mut hash, part.mime.as_bytes());
        field(&mut hash, part.original_size.to_string().as_bytes());
        if turn.role != "system" || !part.sampled {
            field(&mut hash, part.digest.as_bytes());
        }
        field(&mut hash, &part.value);
    }
    hex(&hash.finalize())
}
fn role(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "system" | "developer" => "system".into(),
        "assistant" | "model" | "ai" => "assistant".into(),
        "tool" | "function" => "tool".into(),
        "" => "unknown".into(),
        other => other.into(),
    }
}
fn sorted_json(value: &Value) -> String {
    fn sort(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let mut pairs: Vec<_> = map.iter().collect();
                pairs.sort_by(|a, b| a.0.cmp(b.0));
                let mut map = serde_json::Map::new();
                for (key, value) in pairs {
                    map.insert(key.clone(), sort(value));
                }
                Value::Object(map)
            }
            Value::Array(values) => Value::Array(values.iter().map(sort).collect()),
            _ => value.clone(),
        }
    }
    serde_json::to_string(&sort(value))
        .unwrap_or_default()
        .replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}
fn strip_tool(value: &Value, strip_text: bool) -> Value {
    let mut value = value.clone();
    if let Some(map) = value.as_object_mut() {
        map.remove("thoughtSignature");
        map.remove("thought_signature");
        if strip_text {
            map.remove("text");
        }
        if let Some(extra) = map.get_mut("extra_content").and_then(Value::as_object_mut) {
            extra.remove("thoughtSignature");
            extra.remove("thought_signature");
            if let Some(google) = extra.get_mut("google").and_then(Value::as_object_mut) {
                google.remove("thoughtSignature");
                google.remove("thought_signature");
                if google.is_empty() {
                    extra.remove("google");
                }
            }
            if extra.is_empty() {
                map.remove("extra_content");
            }
        }
    }
    value
}
fn parts(value: &Value, system: bool) -> Vec<CanonicalPart> {
    match value {
        Value::String(text) => vec![part("text", &normalize_text(text, system))],
        Value::Array(values) => {
            let mut out = Vec::new();
            let mut dropped = 0;
            for value in values {
                if out.len() >= MAX_CANONICAL_PARTS {
                    dropped += 1;
                    continue;
                }
                let added = parts(value, system);
                let available = MAX_CANONICAL_PARTS - out.len();
                dropped += added.len().saturating_sub(available);
                out.extend(added.into_iter().take(available));
            }
            if dropped > 0 {
                let mut marker = part("value", &format!("<truncated:{dropped} parts>"));
                marker.original_size = dropped;
                out.push(marker);
            }
            out
        }
        Value::Object(map) => {
            let typ = map
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_ascii_lowercase();
            if matches!(typ.as_str(), "thinking" | "reasoning" | "thought")
                || typ.contains("reasoning")
                || map.get("thought").and_then(Value::as_bool) == Some(true)
            {
                return Vec::new();
            }
            let tool = if map.contains_key("functionCall") || map.contains_key("function_call") {
                Some("tool:function_call")
            } else if map.contains_key("functionResponse") || map.contains_key("function_response")
            {
                Some("tool:function_response")
            } else {
                None
            };
            if let Some(tool) = tool {
                let mut out = Vec::new();
                if let Some(text) = map.get("text").and_then(Value::as_str) {
                    let text = normalize_text(text, system);
                    if !text.is_empty() {
                        out.push(part("text", &text));
                    }
                }
                out.push(part(tool, &sorted_json(&strip_tool(value, true))));
                return out;
            }
            let is_tool =
                typ.contains("tool") || typ.contains("function_call") || typ == "function";
            let media = [
                "image_url",
                "inlineData",
                "inline_data",
                "fileData",
                "file_data",
                "source",
            ]
            .iter()
            .any(|k| map.contains_key(*k));
            if let Some(text) = map.get("text").and_then(Value::as_str) {
                let text = normalize_text(text, system);
                if !text.is_empty()
                    || (!map.contains_key("content")
                        && !map.contains_key("parts")
                        && !is_tool
                        && !media)
                {
                    return vec![part("text", &text)];
                }
            }
            if let Some(content) = map.get("content").or_else(|| map.get("parts")) {
                return parts(content, system);
            }
            if is_tool {
                return vec![part(
                    &format!("tool:{typ}"),
                    &sorted_json(&strip_tool(value, false)),
                )];
            }
            vec![part(
                if media { "media" } else { "json" },
                &sorted_json(value),
            )]
        }
        _ => vec![part("value", &sorted_json(value))],
    }
}
fn add_turn(turns: &mut Vec<CanonicalTurn>, raw_role: &str, value: &Value) {
    if turns.len() >= MAX_CANONICAL_TURNS {
        return;
    }
    let role = role(raw_role);
    let mut parts = parts(value, role == "system");
    parts.retain(|p| !p.value.is_empty());
    if parts.is_empty() {
        return;
    }
    let mut tools: Vec<_> = parts
        .iter()
        .filter(|p| p.kind.starts_with("tool:") || p.kind.contains("function_call"))
        .cloned()
        .collect();
    tools.sort_by(|a, b| a.value.cmp(&b.value).then(a.digest.cmp(&b.digest)));
    let mut tools = tools.into_iter();
    for part in &mut parts {
        if part.kind.starts_with("tool:") || part.kind.contains("function_call") {
            *part = tools.next().unwrap();
        }
    }
    turns.push(CanonicalTurn { role, parts });
}
fn interactions(turns: &mut Vec<CanonicalTurn>, value: &Value, inherited: &str) {
    if turns.len() >= MAX_CANONICAL_TURNS {
        return;
    }
    if let Some(values) = value.as_array() {
        for value in values {
            interactions(turns, value, inherited);
        }
        return;
    }
    let raw_role = value
        .get("role")
        .and_then(Value::as_str)
        .unwrap_or(inherited);
    if let Some(steps) = value.get("steps").and_then(Value::as_array) {
        for step in steps {
            interactions(turns, step, raw_role);
        }
        return;
    }
    let typ = value
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_ascii_lowercase();
    let raw_role = if !raw_role.is_empty() {
        raw_role
    } else if typ.contains("system") || typ.contains("developer") {
        "system"
    } else if typ.contains("model") || typ.contains("assistant") {
        "assistant"
    } else if typ.contains("tool") || typ.contains("function") {
        "tool"
    } else {
        "user"
    };
    add_turn(turns, raw_role, value.get("content").unwrap_or(value));
}
pub fn canonical_turns(format: &str, body: &Value) -> Vec<CanonicalTurn> {
    let mut turns = Vec::new();
    let nested = body
        .get("request")
        .filter(|_| body.get("contents").is_none())
        .unwrap_or(body);
    let format = if format.is_empty() {
        if nested.get("contents").is_some()
            || nested.get("systemInstruction").is_some()
            || nested.get("system_instruction").is_some()
        {
            "gemini"
        } else if body.get("instructions").is_some() {
            "openai-response"
        } else if body.get("input").is_some() {
            if body["input"].is_string() {
                "gemini-interactions"
            } else {
                "openai-response"
            }
        } else if body.get("system").is_some() {
            "claude"
        } else {
            "openai"
        }
    } else {
        format
    };
    match format {
        "gemini" | "antigravity" => {
            if let Some(cache) = nested
                .get("cachedContent")
                .or_else(|| nested.get("cached_content"))
            {
                let mut resource = part(
                    "resource",
                    &normalize_text(cache.as_str().unwrap_or(""), false),
                );
                resource.kind = "resource".into();
                turns.push(CanonicalTurn {
                    role: "system".into(),
                    parts: vec![resource],
                });
            }
            if let Some(system) = nested
                .get("systemInstruction")
                .or_else(|| nested.get("system_instruction"))
            {
                add_turn(&mut turns, "system", system);
            }
            if let Some(contents) = nested.get("contents").and_then(Value::as_array) {
                for content in contents {
                    add_turn(
                        &mut turns,
                        content["role"].as_str().unwrap_or("unknown"),
                        content.get("parts").unwrap_or(content),
                    );
                }
            }
        }
        "interactions" | "gemini-interactions" => {
            if let Some(system) = body
                .get("system_instruction")
                .or_else(|| body.get("systemInstruction"))
            {
                add_turn(&mut turns, "system", system);
            }
            if let Some(input) = body.get("input") {
                interactions(&mut turns, input, "");
            }
        }
        "openai-response" | "openai-responses" | "codex" => {
            if let Some(instructions) = body.get("instructions") {
                add_turn(&mut turns, "system", instructions);
            }
            if let Some(input) = body.get("input") {
                if input.is_string() {
                    add_turn(&mut turns, "user", input);
                } else if let Some(values) = input.as_array() {
                    for value in values {
                        let typ = value["type"].as_str().unwrap_or("");
                        if typ == "reasoning" || typ == "response.output_text" {
                            continue;
                        }
                        let role = value["role"].as_str().unwrap_or_else(|| {
                            if typ.contains("function_call_output") || typ.contains("tool_result") {
                                "tool"
                            } else if typ.contains("function_call") || typ.contains("tool_call") {
                                "assistant"
                            } else if typ.contains("compaction") {
                                "system"
                            } else {
                                "unknown"
                            }
                        });
                        add_turn(&mut turns, role, value.get("content").unwrap_or(value));
                    }
                }
            }
        }
        _ => {
            if format == "claude"
                && let Some(system) = body.get("system")
            {
                add_turn(&mut turns, "system", system);
            }
            if let Some(messages) = body.get("messages").and_then(Value::as_array) {
                for message in messages {
                    let raw_role = message["role"].as_str().unwrap_or("unknown");
                    let role = role(raw_role);
                    let mut content = message
                        .get("content")
                        .map(|v| parts(v, role == "system"))
                        .unwrap_or_default();
                    for field in ["tool_calls", "tool_call", "function_call", "tool_use"] {
                        if let Some(value) = message.get(field) {
                            content.extend(parts(value, role == "system"));
                        }
                    }
                    if content.is_empty() && message.get("content").is_none() {
                        content = parts(message, role == "system");
                    }
                    if turns.len() < MAX_CANONICAL_TURNS && !content.is_empty() {
                        turns.push(CanonicalTurn {
                            role,
                            parts: content,
                        });
                    }
                }
            }
        }
    }
    for turn in &mut turns {
        let tools = turn
            .parts
            .iter()
            .filter(|p| p.kind.starts_with("tool:") || p.kind.contains("function_call"))
            .count();
        if tools > 1 {
            let mut sorted: Vec<_> = turn
                .parts
                .iter()
                .filter(|p| p.kind.starts_with("tool:") || p.kind.contains("function_call"))
                .cloned()
                .collect();
            sorted.sort_by(|a, b| a.value.cmp(&b.value).then(a.digest.cmp(&b.digest)));
            let mut sorted = sorted.into_iter();
            for part in &mut turn.parts {
                if part.kind.starts_with("tool:") || part.kind.contains("function_call") {
                    *part = sorted.next().unwrap();
                }
            }
        }
    }
    turns
}
pub fn normalize_text(value: &str, mask_system: bool) -> String {
    let mut text = value.replace("\r\n", "\n").replace('\r', "\n");
    loop {
        let lower = text.to_ascii_lowercase();
        let start = lower
            .find("<think>")
            .map(|i| (i, "</think>"))
            .or_else(|| lower.find("<thinking>").map(|i| (i, "</thinking>")));
        let Some((start, close)) = start else {
            break;
        };
        let Some(end) = lower[start..].find(close).map(|i| start + i + close.len()) else {
            break;
        };
        let left = text[..start].trim_end().len();
        let right = end + text[end..].len() - text[end..].trim_start().len();
        text.replace_range(left..right, " ");
    }
    if mask_system {
        let mut result = String::with_capacity(text.len());
        let bytes = text.as_bytes();
        let mut index = 0;
        while index < bytes.len() {
            let boundary = index == 0
                || !((bytes[index - 1] as char).is_ascii_alphanumeric()
                    || bytes[index - 1] == b'_');
            let uuid = boundary
                && index + 36 <= bytes.len()
                && (0..36).all(|i| {
                    if [8, 13, 18, 23].contains(&i) {
                        bytes[index + i] == b'-'
                    } else {
                        bytes[index + i].is_ascii_hexdigit()
                    }
                })
                && matches!(bytes[index + 14], b'1'..=b'5')
                && matches!(bytes[index + 19], b'8' | b'9' | b'a' | b'b' | b'A' | b'B')
                && (index + 36 == bytes.len()
                    || !(bytes[index + 36] as char).is_ascii_alphanumeric());
            if uuid {
                result.push_str("<uuid>");
                index += 36;
                continue;
            }
            let timestamp = boundary
                && index + 19 <= bytes.len()
                && (0..19).all(|i| match i {
                    4 | 7 => bytes[index + i] == b'-',
                    10 => matches!(bytes[index + i], b'T' | b' '),
                    13 | 16 => bytes[index + i] == b':',
                    _ => bytes[index + i].is_ascii_digit(),
                });
            if timestamp {
                index += 19;
                if bytes.get(index) == Some(&b'.') {
                    index += 1;
                    while bytes.get(index).is_some_and(u8::is_ascii_digit) {
                        index += 1;
                    }
                }
                if bytes.get(index) == Some(&b'Z') {
                    index += 1;
                } else if bytes.get(index).is_some_and(|b| *b == b'+' || *b == b'-') {
                    let begin = index;
                    index += 1;
                    for _ in 0..2 {
                        if bytes.get(index).is_some_and(u8::is_ascii_digit) {
                            index += 1;
                        }
                    }
                    if bytes.get(index) == Some(&b':') {
                        index += 1;
                    }
                    for _ in 0..2 {
                        if bytes.get(index).is_some_and(u8::is_ascii_digit) {
                            index += 1;
                        }
                    }
                    if index - begin < 5 {
                        index = begin;
                    }
                }
                result.push_str("<timestamp>");
                continue;
            }
            let ch = text[index..].chars().next().unwrap();
            result.push(ch);
            index += ch.len_utf8();
        }
        text = result;
    }
    text.trim().to_owned()
}

#[derive(Clone, Debug)]
pub struct PrefixMatch {
    pub credential_id: Arc<str>,
    pub session_id: Arc<str>,
    pub bound_session_id: Arc<str>,
    pub parent_session_id: Option<Arc<str>>,
    pub prefix_length: usize,
    pub is_fork: bool,
    pub is_compaction: bool,
    pub cross_account: bool,
    pub generation: u64,
}
#[derive(Clone, Debug)]
pub(crate) struct LatestSessionBinding {
    pub(crate) auth_id: Arc<str>,
    pub(crate) cross_account: bool,
    pub(crate) ambiguous: bool,
    pub(crate) generation: u64,
}
struct Group {
    fingerprints: Vec<String>,
    tails: Vec<String>,
    prefixes: Vec<[u8; 32]>,
    environment: String,
    matched: PrefixMatch,
    last_auth_id: Option<Arc<str>>,
    expires: Instant,
    access: u64,
    unbound_access: u64,
}
#[derive(Default)]
struct Namespace {
    groups: HashMap<u64, Group>,
    sequences: HashMap<[u8; 32], u64>,
    prefixes: HashMap<[u8; 32], HashSet<u64>>,
    tails: HashMap<(String, String), HashSet<u64>>,
}
pub struct PrefixMatcher {
    namespaces: HashMap<Arc<str>, Namespace>,
    order: BTreeMap<u64, (Arc<str>, u64)>,
    pub generation: u64,
    groups: usize,
    prefixes: usize,
    ttl: Duration,
    released: HashMap<Arc<str>, u64>,
    released_order: BTreeMap<u64, Arc<str>>,
    release_floor: u64,
}
impl Default for PrefixMatcher {
    fn default() -> Self {
        Self::new(Duration::from_secs(3600))
    }
}
impl PrefixMatcher {
    pub fn new(ttl: Duration) -> Self {
        Self {
            namespaces: HashMap::new(),
            order: BTreeMap::new(),
            generation: 0,
            groups: 0,
            prefixes: 0,
            ttl: if ttl.is_zero() {
                Duration::from_secs(3600)
            } else {
                ttl
            },
            released: HashMap::new(),
            released_order: BTreeMap::new(),
            release_floor: 0,
        }
    }
    pub fn set_ttl(&mut self, ttl: Duration) {
        self.ttl = if ttl.is_zero() {
            Duration::from_secs(3600)
        } else {
            ttl
        };
    }
    pub(crate) fn clear(&mut self) {
        self.generation += 1;
        self.release_floor = self.generation;
        self.namespaces.clear();
        self.order.clear();
        self.groups = 0;
        self.prefixes = 0;
        self.released.clear();
        self.released_order.clear();
    }
    pub(super) fn session_bindings<'a>(
        &'a self,
        model: &'a str,
        caller_scope: &'a str,
        session: &'a str,
        now: Instant,
    ) -> impl Iterator<Item = &'a Arc<str>> {
        self.namespaces
            .iter()
            .filter(move |(namespace, _)| {
                namespace
                    .strip_prefix("lcp:v1::")
                    .and_then(|rest| rest.split_once("::"))
                    .and_then(|(_, rest)| rest.rsplit_once("::"))
                    .is_some_and(|(key, caller)| {
                        (key == "*" || key == model) && caller == caller_scope
                    })
            })
            .flat_map(|(_, namespace)| namespace.groups.values())
            .filter(move |group| {
                group.expires > now
                    && (group.matched.session_id.as_ref() == session
                        || group.matched.bound_session_id.as_ref() == session)
            })
            .map(|group| &group.matched.credential_id)
    }
    pub(crate) fn peek_latest_session_binding(
        &self,
        namespace: &str,
        session_id: &str,
        now: Instant,
    ) -> Option<LatestSessionBinding> {
        if namespace.is_empty() || session_id.is_empty() {
            return None;
        }
        let ns = self.namespaces.get(namespace)?;
        let mut by_auth: HashMap<&str, &Group> = HashMap::new();
        let mut latest_unbound_access = 0;
        let mut cross_account = false;
        for group in ns.groups.values().filter(|group| {
            group.expires > now
                && (group.matched.session_id.as_ref() == session_id
                    || group.matched.bound_session_id.as_ref() == session_id)
        }) {
            cross_account |= group.matched.cross_account;
            let auth_id = group.matched.credential_id.as_ref();
            if auth_id.is_empty() {
                latest_unbound_access = latest_unbound_access.max(group.unbound_access);
                continue;
            }
            if auth_id == "home-pending" {
                continue;
            }
            let replace = by_auth.get(auth_id).is_none_or(|previous| {
                (group.access, group.expires) > (previous.access, previous.expires)
            });
            if replace {
                by_auth.insert(auth_id, group);
            }
        }
        if by_auth.is_empty() {
            return None;
        }
        cross_account |= by_auth.len() > 1;
        let mut latest: Option<&Group> = None;
        let mut ambiguous = false;
        for group in by_auth.values().copied() {
            match latest {
                Some(previous)
                    if (group.access, group.expires) < (previous.access, previous.expires) => {}
                Some(previous)
                    if (group.access, group.expires) == (previous.access, previous.expires) =>
                {
                    ambiguous = true;
                }
                _ => {
                    latest = Some(group);
                    ambiguous = false;
                }
            }
        }
        let latest = latest?;
        if latest_unbound_access > latest.access {
            return None;
        }
        Some(LatestSessionBinding {
            auth_id: Arc::clone(&latest.matched.credential_id),
            cross_account,
            ambiguous,
            generation: latest.matched.generation,
        })
    }
    pub fn prepare(turns: &[CanonicalTurn]) -> (Vec<String>, usize, Vec<String>, String) {
        let minimum = turns
            .iter()
            .position(|t| t.role != "system")
            .map_or(0, |i| i + 1);
        let fingerprints = turns
            .iter()
            .take(DEFAULT_MATCHER_MAX_TURNS)
            .map(turn_fingerprint)
            .collect();
        let tails = turns
            .iter()
            .skip(turns.len().saturating_sub(MAX_COMPACTION_PROBE_WINDOW))
            .map(turn_fingerprint)
            .collect();
        let mut environment = Sha256::new();
        let mut has_system = false;
        for turn in turns {
            if turn.role == "system" {
                has_system = true;
                field(&mut environment, turn_fingerprint(turn).as_bytes());
            }
        }
        (
            fingerprints,
            minimum,
            tails,
            if has_system {
                hex(&environment.finalize())
            } else {
                String::new()
            },
        )
    }
    pub fn peek(
        &self,
        namespace: &str,
        fingerprints: &[String],
        minimum: usize,
        tails: &[String],
        environment: &str,
        now: Instant,
    ) -> Option<PrefixMatch> {
        self.find(namespace, fingerprints, minimum, tails, environment, now)
            .map(|(_, matched)| matched)
    }
    pub fn lookup(
        &mut self,
        namespace: &str,
        fingerprints: &[String],
        minimum: usize,
        tails: &[String],
        environment: &str,
        now: Instant,
    ) -> Option<PrefixMatch> {
        let (id, mut matched) =
            self.find(namespace, fingerprints, minimum, tails, environment, now)?;
        self.generation += 1;
        let ns = self.namespaces.get_mut(namespace)?;
        let group = ns.groups.get_mut(&id)?;
        self.order.remove(&group.access);
        group.access = self.generation;
        group.expires = now + self.ttl;
        self.order.insert(group.access, (Arc::from(namespace), id));
        matched.generation = self.generation;
        Some(matched)
    }
    pub(super) fn find(
        &self,
        namespace: &str,
        fingerprints: &[String],
        minimum: usize,
        tails: &[String],
        environment: &str,
        now: Instant,
    ) -> Option<(u64, PrefixMatch)> {
        if minimum == 0 || minimum > fingerprints.len() {
            return None;
        }
        let ns = self.namespaces.get(namespace)?;
        let prefixes = rolling_prefixes(fingerprints);
        let mut best = None;
        for length in (minimum..=fingerprints.len()).rev() {
            if let Some(ids) = ns.prefixes.get(&prefixes[length - 1]) {
                let candidate = ids
                    .iter()
                    .filter_map(|id| ns.groups.get(id).map(|g| (*id, g)))
                    .filter(|(_, g)| {
                        g.expires > now
                            && g.fingerprints.len() >= length
                            && g.fingerprints[..length] == fingerprints[..length]
                    })
                    .max_by_key(|(_, g)| (g.fingerprints.len(), g.access, g.expires));
                if let Some((id, group)) = candidate {
                    best = Some((id, group, length));
                    break;
                }
            }
        }
        let best_length = best.map_or(0, |(_, _, length)| length);
        let divergent = best.is_some_and(|(_, group, length)| {
            length < group.fingerprints.len() && length < fingerprints.len()
        });
        if best.is_none() || divergent {
            if let Some(compaction) = self.compaction(
                ns,
                namespace,
                fingerprints,
                minimum,
                tails,
                environment,
                &prefixes,
                best_length,
                now,
            ) {
                return Some(compaction);
            }
        }
        let (id, group, length) = best?;
        let mut matched = group.matched.clone();
        matched.prefix_length = length;
        matched.bound_session_id = Arc::clone(&group.matched.session_id);
        matched.is_fork = false;
        if divergent {
            matched.is_fork = true;
            matched.is_compaction = false;
            matched.parent_session_id = Some(session_id(
                namespace,
                &prefix_key(length, prefixes[length - 1]),
            ));
            matched.session_id = session_id(namespace, &prefix_key(length + 1, prefixes[length]));
        }
        Some((id, matched))
    }
    fn compaction(
        &self,
        ns: &Namespace,
        namespace: &str,
        fingerprints: &[String],
        minimum: usize,
        tails: &[String],
        environment: &str,
        prefixes: &[[u8; 32]],
        best_length: usize,
        now: Instant,
    ) -> Option<(u64, PrefixMatch)> {
        if tails.len() < 2 {
            return None;
        }
        let mut candidates = Vec::new();
        let mut best_overlap = 0;
        let mut overflow = false;
        for end in (1..tails.len()).rev() {
            let Some(ids) = ns.tails.get(&(tails[end - 1].clone(), tails[end].clone())) else {
                continue;
            };
            if ids
                .iter()
                .filter(|id| ns.groups.get(id).is_some_and(|g| g.expires > now))
                .count()
                > MAX_TAILS_PER_KEY
            {
                overflow = true;
                continue;
            }
            for id in ids {
                let Some(group) = ns
                    .groups
                    .get(id)
                    .filter(|g| g.expires > now && g.environment == environment)
                else {
                    continue;
                };
                let mut overlap = 0;
                while overlap < MAX_COMPACTION_PROBE_WINDOW
                    && overlap <= end
                    && overlap < group.tails.len()
                    && tails[end - overlap] == group.tails[group.tails.len() - 1 - overlap]
                {
                    overlap += 1;
                }
                if overlap < 2 {
                    continue;
                }
                let candidate_start = end + 1 - overlap;
                let parent_start = group.fingerprints.len().saturating_sub(overlap);
                let allowed = minimum.max(best_length + 1);
                let full_start = fingerprints.len().saturating_sub(tails.len()) + candidate_start;
                if candidate_start > 0 && full_start > allowed {
                    continue;
                }
                if candidate_start == 0 && parent_start == 0 {
                    continue;
                }
                if overlap > best_overlap {
                    best_overlap = overlap;
                    candidates.clear();
                }
                if overlap == best_overlap
                    && !candidates.iter().any(|(_, g): &(u64, &Group)| {
                        g.matched.session_id == group.matched.session_id
                    })
                {
                    candidates.push((*id, group));
                }
            }
        }
        if overflow || candidates.is_empty() {
            return None;
        }
        let leaves: Vec<_> = candidates
            .iter()
            .filter(|(_, a)| {
                !candidates.iter().any(|(_, b)| {
                    a.matched.session_id != b.matched.session_id
                        && is_ancestor(ns, &a.matched.session_id, &b.matched.session_id)
                })
            })
            .collect();
        if leaves.len() != 1 {
            return None;
        }
        let (id, group) = *leaves[0];
        let anchor = if best_length >= minimum && best_length < prefixes.len() {
            best_length
        } else {
            minimum - 1
        };
        let key = prefix_key(anchor + 1, prefixes[anchor]);
        let parent = Arc::clone(&group.matched.session_id);
        let mut hash = Sha256::new();
        hash.update(b"cli-proxy-api:lcp-compaction-session:v1\0");
        hash.update(namespace.as_bytes());
        hash.update(b"\0");
        hash.update(parent.as_bytes());
        hash.update(b"\0");
        hash.update(key.as_bytes());
        let mut matched = group.matched.clone();
        matched.session_id = Arc::from(format!("lcp:v1:{}", hex(&hash.finalize())));
        matched.bound_session_id = Arc::clone(&parent);
        matched.parent_session_id = Some(parent);
        matched.prefix_length = best_overlap;
        matched.is_fork = false;
        matched.is_compaction = true;
        Some((id, matched))
    }
    pub fn bind(
        &mut self,
        namespace: Arc<str>,
        fingerprints: Vec<String>,
        minimum: usize,
        tails: Vec<String>,
        environment: String,
        credential: Arc<str>,
        preferred: Option<Arc<str>>,
        observed_generation: u64,
        now: Instant,
    ) -> Option<PrefixMatch> {
        if minimum == 0 || minimum > fingerprints.len() {
            return None;
        }
        if self
            .released
            .get(credential.as_ref())
            .copied()
            .unwrap_or(self.release_floor)
            > observed_generation
            || preferred.as_ref().is_some_and(|id| {
                self.released
                    .get(id.as_ref())
                    .copied()
                    .unwrap_or(self.release_floor)
                    > observed_generation
            })
        {
            return None;
        }
        let prefixes = rolling_prefixes(&fingerprints);
        let sequence = *prefixes.last()?;
        let existing = self.namespaces.get(namespace.as_ref()).and_then(|ns| {
            ns.sequences
                .get(&sequence)
                .and_then(|id| ns.groups.get(id).map(|g| (*id, g)))
        });
        let mut matched = if let Some((_, group)) = existing.filter(|(_, g)| g.expires > now) {
            group.matched.clone()
        } else {
            self.peek(
                &namespace,
                &fingerprints,
                minimum,
                &tails,
                &environment,
                now,
            )
            .unwrap_or_else(|| {
                let session = session_id(&namespace, &prefix_key(minimum, prefixes[minimum - 1]));
                PrefixMatch {
                    credential_id: Arc::clone(&credential),
                    session_id: Arc::clone(&session),
                    bound_session_id: session,
                    parent_session_id: None,
                    prefix_length: minimum,
                    is_fork: false,
                    is_compaction: false,
                    cross_account: false,
                    generation: 0,
                }
            })
        };
        let last_auth_id = existing
            .filter(|(_, group)| group.expires > now)
            .and_then(|(_, group)| group.last_auth_id.clone())
            .or_else(|| {
                (!matched.credential_id.is_empty()
                    && matched.credential_id.as_ref() != "home-pending")
                    .then(|| Arc::clone(&matched.credential_id))
            });
        if let Some(preferred) = preferred {
            matched.session_id = preferred;
        }
        let real_auth = !credential.is_empty() && credential.as_ref() != "home-pending";
        matched.cross_account |= real_auth
            && last_auth_id
                .as_ref()
                .is_some_and(|previous| *previous != credential);
        let last_auth_id = if real_auth {
            Some(Arc::clone(&credential))
        } else {
            last_auth_id
        };
        matched.credential_id = credential;
        self.generation += 1;
        matched.generation = self.generation;
        if let Some(id) = self
            .namespaces
            .get(namespace.as_ref())
            .and_then(|ns| ns.sequences.get(&sequence))
            .copied()
        {
            self.remove_group(&namespace, id);
        }
        let id = self.generation;
        let ns = self.namespaces.entry(Arc::clone(&namespace)).or_default();
        ns.sequences.insert(sequence, id);
        for prefix in &prefixes {
            ns.prefixes.entry(*prefix).or_default().insert(id);
        }
        if tails.len() >= 2 {
            ns.tails
                .entry((
                    tails[tails.len() - 2].clone(),
                    tails[tails.len() - 1].clone(),
                ))
                .or_default()
                .insert(id);
        }
        self.prefixes += prefixes.len();
        self.groups += 1;
        ns.groups.insert(
            id,
            Group {
                fingerprints,
                tails,
                prefixes,
                environment,
                matched: matched.clone(),
                last_auth_id,
                expires: now + self.ttl,
                access: id,
                unbound_access: 0,
            },
        );
        self.order.insert(id, (namespace, id));
        while self.groups > DEFAULT_MATCHER_MAX_GROUPS
            || self.prefixes > DEFAULT_MATCHER_MAX_PREFIXES
        {
            let Some((_, (ns, id))) = self.order.first_key_value().map(|(a, b)| (*a, b.clone()))
            else {
                break;
            };
            self.remove_group(&ns, id);
        }
        Some(matched)
    }
    pub(crate) fn touch(
        &mut self,
        namespace: Arc<str>,
        fingerprints: &[String],
        minimum: usize,
        tails: &[String],
        environment: &str,
        auth_id: Arc<str>,
        preferred: Option<Arc<str>>,
        observed_generation: u64,
        now: Instant,
    ) -> bool {
        if minimum == 0
            || minimum > fingerprints.len()
            || auth_id.is_empty()
            || auth_id.as_ref() == "home-pending"
            || self
                .released
                .get(auth_id.as_ref())
                .copied()
                .unwrap_or(self.release_floor)
                > observed_generation
            || preferred.as_ref().is_some_and(|id| {
                self.released
                    .get(id.as_ref())
                    .copied()
                    .unwrap_or(self.release_floor)
                    > observed_generation
            })
        {
            return false;
        }
        let Some(sequence) = rolling_prefixes(fingerprints).last().copied() else {
            return false;
        };
        let existing = self.namespaces.get(namespace.as_ref()).and_then(|ns| {
            ns.sequences
                .get(&sequence)
                .and_then(|id| ns.groups.get(id).map(|group| (*id, group)))
                .filter(|(_, group)| group.expires > now && group.fingerprints == fingerprints)
        });
        let Some((id, group)) = existing else {
            return self
                .bind(
                    namespace,
                    fingerprints.to_vec(),
                    minimum,
                    tails.to_vec(),
                    environment.to_owned(),
                    auth_id,
                    preferred,
                    observed_generation,
                    now,
                )
                .is_some();
        };
        if group.access > observed_generation
            && !group.matched.credential_id.is_empty()
            && group.matched.credential_id.as_ref() != "home-pending"
            && group.matched.credential_id != auth_id
        {
            return false;
        }
        self.generation += 1;
        let group = self
            .namespaces
            .get_mut(namespace.as_ref())
            .unwrap()
            .groups
            .get_mut(&id)
            .unwrap();
        self.order.remove(&group.access);
        group.matched.cross_account |= group
            .last_auth_id
            .as_ref()
            .is_some_and(|previous| *previous != auth_id);
        group.last_auth_id = Some(Arc::clone(&auth_id));
        group.matched.credential_id = auth_id;
        if let Some(preferred) = preferred {
            group.matched.session_id = preferred;
        }
        group.matched.generation = self.generation;
        group.access = self.generation;
        group.unbound_access = 0;
        group.expires = now + self.ttl;
        self.order.insert(group.access, (namespace, id));
        true
    }
    pub(crate) fn mark_cross_account(
        &mut self,
        namespace: &str,
        fingerprints: &[String],
        session_id: &str,
    ) -> bool {
        let Some(ns) = self.namespaces.get_mut(namespace) else {
            return false;
        };
        let sequence_session = rolling_prefixes(fingerprints)
            .last()
            .and_then(|sequence| ns.sequences.get(sequence))
            .and_then(|id| ns.groups.get(id))
            .filter(|group| group.fingerprints == fingerprints)
            .map(|group| Arc::clone(&group.matched.session_id));
        let mut marked = false;
        for group in ns.groups.values_mut() {
            if (!session_id.is_empty()
                && (group.matched.session_id.as_ref() == session_id
                    || group.matched.bound_session_id.as_ref() == session_id))
                || sequence_session.as_ref().is_some_and(|session| {
                    group.matched.session_id == *session
                        || group.matched.bound_session_id == *session
                })
            {
                group.matched.cross_account = true;
                marked = true;
            }
        }
        marked
    }
    pub(crate) fn unbind_session_before(
        &mut self,
        namespace: &str,
        session_id: &str,
        auth_id: &str,
        max_generation: u64,
    ) -> bool {
        if namespace.is_empty()
            || session_id.is_empty()
            || auth_id.is_empty()
            || auth_id == "home-pending"
        {
            return false;
        }
        let Some(ns) = self.namespaces.get_mut(namespace) else {
            return false;
        };
        let mut cleared_auth = None;
        let mut unbound = false;
        for group in ns.groups.values_mut() {
            if group.access <= max_generation
                && group.matched.credential_id.as_ref() == auth_id
                && (group.matched.session_id.as_ref() == session_id
                    || group.matched.bound_session_id.as_ref() == session_id)
            {
                if !unbound {
                    self.generation += 1;
                }
                group.last_auth_id = Some(Arc::clone(&group.matched.credential_id));
                group.matched.credential_id =
                    Arc::clone(cleared_auth.get_or_insert_with(|| Arc::from("")));
                // Keep access ordering for stale failures; fence keepalives at the unbind time.
                group.unbound_access = self.generation;
                unbound = true;
            }
        }
        unbound
    }
    pub fn remove_attempt(
        &mut self,
        namespace: &str,
        fingerprints: &[String],
        credential: &str,
        generation: u64,
    ) -> bool {
        let Some(sequence) = rolling_prefixes(fingerprints).last().copied() else {
            return false;
        };
        let Some(id) = self
            .namespaces
            .get(namespace)
            .and_then(|ns| ns.sequences.get(&sequence))
            .copied()
        else {
            return false;
        };
        let matches = self
            .namespaces
            .get(namespace)
            .and_then(|ns| ns.groups.get(&id))
            .is_some_and(|group| {
                group.matched.credential_id.as_ref() == credential
                    && group.access <= generation
                    && group.fingerprints == fingerprints
            });
        if matches {
            self.remove_group(namespace, id);
        }
        matches
    }
    fn remove_group(&mut self, namespace: &str, id: u64) {
        let Some(ns) = self.namespaces.get_mut(namespace) else {
            return;
        };
        let Some(group) = ns.groups.remove(&id) else {
            return;
        };
        self.order.remove(&group.access);
        if let Some(sequence) = group.prefixes.last() {
            ns.sequences.remove(sequence);
        }
        for prefix in &group.prefixes {
            if let Some(ids) = ns.prefixes.get_mut(prefix) {
                ids.remove(&id);
                if ids.is_empty() {
                    ns.prefixes.remove(prefix);
                }
            }
        }
        if group.tails.len() >= 2 {
            let key = (
                group.tails[group.tails.len() - 2].clone(),
                group.tails[group.tails.len() - 1].clone(),
            );
            if let Some(ids) = ns.tails.get_mut(&key) {
                ids.remove(&id);
                if ids.is_empty() {
                    ns.tails.remove(&key);
                }
            }
        }
        self.groups -= 1;
        self.prefixes -= group.prefixes.len();
        if ns.groups.is_empty() {
            self.namespaces.remove(namespace);
        }
    }
    pub fn invalidate(&mut self, identity: &str) -> usize {
        self.generation += 1;
        if let Some(old) = self.released.insert(Arc::from(identity), self.generation) {
            self.released_order.remove(&old);
        }
        self.released_order
            .insert(self.generation, Arc::from(identity));
        while self.released.len() > DEFAULT_MATCHER_MAX_GROUPS {
            if let Some((generation, id)) = self.released_order.pop_first() {
                self.released.remove(id.as_ref());
                self.release_floor = self.release_floor.max(generation);
            }
        }
        let remove: Vec<_> = self
            .namespaces
            .iter()
            .flat_map(|(namespace, ns)| {
                ns.groups
                    .iter()
                    .filter(|(_, group)| {
                        group.matched.credential_id.as_ref() == identity
                            || group.matched.session_id.as_ref() == identity
                            || group.matched.bound_session_id.as_ref() == identity
                    })
                    .map(|(id, _)| (Arc::clone(namespace), *id))
            })
            .collect();
        let removed = remove.len();
        for (namespace, id) in remove {
            self.remove_group(&namespace, id);
        }
        removed
    }
    pub fn invalidate_sessions(&mut self, identities: &[String]) -> usize {
        let mut seen = HashSet::with_capacity(identities.len());
        identities
            .iter()
            .filter(|identity| seen.insert(identity.as_str()))
            .map(|identity| self.invalidate(identity))
            .sum()
    }
}
fn is_ancestor(ns: &Namespace, ancestor: &str, descendant: &str) -> bool {
    let mut current = descendant;
    for _ in 0..32 {
        let Some(parent) = ns
            .groups
            .values()
            .find(|g| g.matched.session_id.as_ref() == current)
            .and_then(|g| g.matched.parent_session_id.as_deref())
        else {
            return false;
        };
        if parent == ancestor {
            return true;
        }
        current = parent;
    }
    false
}
fn rolling_prefixes(fingerprints: &[String]) -> Vec<[u8; 32]> {
    let mut previous = [0; 32];
    let mut keys = Vec::with_capacity(fingerprints.len());
    for fingerprint in fingerprints {
        let mut hash = Sha256::new();
        hash.update(previous);
        hash.update(b"\0");
        hash.update(fingerprint.as_bytes());
        previous = hash.finalize().into();
        keys.push(previous);
    }
    keys
}
fn prefix_key(length: usize, key: [u8; 32]) -> String {
    format!("{length}:{}", hex(&key))
}
fn session_id(namespace: &str, prefix: &str) -> Arc<str> {
    let mut hash = Sha256::new();
    hash.update(b"cli-proxy-api:lcp-session:v1\0");
    hash.update(namespace.as_bytes());
    hash.update(b"\0");
    hash.update(prefix.as_bytes());
    Arc::from(format!("lcp:v1:{}", hex(&hash.finalize())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn latest_session_binding_tracks_owner_without_refreshing() {
        let now = Instant::now();
        let mut matcher = PrefixMatcher::new(Duration::from_secs(60));
        let namespace: Arc<str> = Arc::from("lcp:v1::home::model::caller");
        for (fingerprint, auth) in [("first", "account-a"), ("second", "account-b")] {
            let observed = matcher.generation;
            matcher
                .bind(
                    Arc::clone(&namespace),
                    vec![fingerprint.into()],
                    1,
                    vec![],
                    String::new(),
                    Arc::from(auth),
                    Some(Arc::from("session")),
                    observed,
                    now,
                )
                .unwrap();
        }
        let generation = matcher.generation;
        for _ in 0..2 {
            let latest = matcher
                .peek_latest_session_binding(&namespace, "session", now)
                .unwrap();
            assert_eq!(latest.auth_id.as_ref(), "account-b");
            assert_eq!((latest.cross_account, latest.ambiguous), (true, false));
            assert_eq!(latest.generation, generation);
            assert_eq!(matcher.generation, generation);
        }
        let latest = matcher
            .peek_latest_session_binding(&namespace, "session", now + Duration::from_secs(59))
            .unwrap();
        assert_eq!(latest.auth_id.as_ref(), "account-b");
        assert_eq!(
            matcher.namespaces[&namespace]
                .groups
                .values()
                .map(|group| group.expires)
                .max(),
            Some(now + Duration::from_secs(60))
        );
    }

    fn bind_sequence(
        matcher: &mut PrefixMatcher,
        namespace: &Arc<str>,
        fingerprints: &[String],
        auth: &str,
        now: Instant,
    ) -> PrefixMatch {
        matcher
            .bind(
                Arc::clone(namespace),
                fingerprints.to_vec(),
                1,
                vec![],
                String::new(),
                Arc::from(auth),
                Some(Arc::from("session")),
                matcher.generation,
                now,
            )
            .unwrap()
    }

    #[test]
    fn exact_hit_failure_preserves_sibling_session_binding() {
        let now = Instant::now();
        let mut matcher = PrefixMatcher::default();
        let namespace = Arc::from("home");
        let shorter = vec!["root".into()];
        let longer = vec!["root".into(), "reply".into()];
        bind_sequence(&mut matcher, &namespace, &shorter, "account-a", now);
        bind_sequence(&mut matcher, &namespace, &longer, "account-a", now);
        let attempt = matcher
            .lookup(&namespace, &longer, 1, &[], "", now)
            .unwrap();

        // Mirror the result consumer: only unbind the session if exact removal failed.
        if !matcher.remove_attempt(
            &namespace,
            &longer,
            &attempt.credential_id,
            attempt.generation,
        ) {
            matcher.unbind_session_before(
                &namespace,
                &attempt.bound_session_id,
                &attempt.credential_id,
                attempt.generation,
            );
        }

        let latest = matcher
            .peek_latest_session_binding(&namespace, "session", now)
            .unwrap();
        assert_eq!(latest.auth_id.as_ref(), "account-a");
        let sibling = matcher.peek(&namespace, &shorter, 1, &[], "", now).unwrap();
        assert_eq!(sibling.credential_id.as_ref(), "account-a");
        assert_eq!(sibling.session_id.as_ref(), "session");
        assert_eq!(matcher.groups, 1);
    }

    #[test]
    fn newer_access_preserves_binding_from_stale_failure() {
        let now = Instant::now();
        let mut matcher = PrefixMatcher::default();
        let namespace = Arc::from("home");
        let fingerprints = vec!["root".into()];
        bind_sequence(&mut matcher, &namespace, &fingerprints, "account-a", now);
        let stale = matcher
            .lookup(&namespace, &fingerprints, 1, &[], "", now)
            .unwrap();
        let current = matcher
            .lookup(&namespace, &fingerprints, 1, &[], "", now)
            .unwrap();
        assert!(!matcher.remove_attempt(&namespace, &fingerprints, "account-a", stale.generation,));
        assert!(!matcher.unbind_session_before(
            &namespace,
            "session",
            "account-a",
            stale.generation,
        ));
        assert!(!matcher.remove_attempt(
            &namespace,
            &fingerprints,
            "account-b",
            current.generation,
        ));
        assert_eq!(
            matcher
                .peek_latest_session_binding(&namespace, "session", now)
                .unwrap()
                .auth_id
                .as_ref(),
            "account-a"
        );
        assert!(
            matcher.remove_attempt(&namespace, &fingerprints, "account-a", current.generation,)
        );
    }

    #[test]
    fn fresh_unbind_fences_intervening_completion_until_new_success() {
        let now = Instant::now();
        let mut matcher = PrefixMatcher::default();
        let namespace = Arc::from("home");
        let shorter = vec!["root".into()];
        let longer = vec!["root".into(), "reply".into()];
        let extension = vec!["root".into(), "reply".into(), "extension".into()];
        bind_sequence(&mut matcher, &namespace, &shorter, "account-a", now);
        bind_sequence(&mut matcher, &namespace, &longer, "account-a", now);
        let shorter_attempt = matcher.generation;
        let attempt = matcher
            .lookup(&namespace, &extension, 1, &[], "", now)
            .unwrap();
        assert!(matcher.touch(
            Arc::clone(&namespace),
            &shorter,
            1,
            &[],
            "",
            Arc::from("account-b"),
            Some(Arc::from("session")),
            shorter_attempt,
            now,
        ));
        assert_eq!(
            matcher
                .peek_latest_session_binding(&namespace, "session", now)
                .unwrap()
                .auth_id
                .as_ref(),
            "account-b"
        );
        assert!(!matcher.remove_attempt(&namespace, &extension, "account-a", attempt.generation,));
        assert!(matcher.unbind_session_before(
            &namespace,
            &attempt.bound_session_id,
            "account-a",
            attempt.generation,
        ));
        assert!(
            matcher
                .peek_latest_session_binding(&namespace, "session", now)
                .is_none()
        );
        let lineage = matcher.peek(&namespace, &longer, 1, &[], "", now).unwrap();
        assert!(lineage.credential_id.is_empty());
        assert_eq!(lineage.session_id.as_ref(), "session");
        assert!(matcher.touch(
            Arc::clone(&namespace),
            &shorter,
            1,
            &[],
            "",
            Arc::from("account-b"),
            Some(Arc::from("session")),
            matcher.generation,
            now,
        ));
        assert_eq!(
            matcher
                .peek_latest_session_binding(&namespace, "session", now)
                .unwrap()
                .auth_id
                .as_ref(),
            "account-b"
        );
    }

    #[test]
    fn clear_fences_old_results_without_resetting_generation() {
        let now = Instant::now();
        let mut matcher = PrefixMatcher::default();
        let namespace = Arc::from("home");
        let fingerprints = vec!["root".into()];
        matcher.invalidate("account-a");
        let stale = bind_sequence(&mut matcher, &namespace, &fingerprints, "account-a", now);
        matcher.clear();
        assert!(matcher.generation > stale.generation);
        assert!(
            matcher
                .peek_latest_session_binding(&namespace, "session", now)
                .is_none()
        );
        assert!(!matcher.touch(
            Arc::clone(&namespace),
            &fingerprints,
            1,
            &[],
            "",
            Arc::from("account-a"),
            Some(Arc::from("session")),
            stale.generation,
            now,
        ));
        assert!(
            matcher
                .bind(
                    Arc::clone(&namespace),
                    fingerprints.clone(),
                    1,
                    vec![],
                    String::new(),
                    Arc::from("account-b"),
                    Some(Arc::from("session")),
                    stale.generation,
                    now,
                )
                .is_none()
        );
        bind_sequence(&mut matcher, &namespace, &fingerprints, "account-a", now);
        assert!(!matcher.remove_attempt(&namespace, &fingerprints, "account-a", stale.generation,));
        assert_eq!(
            matcher
                .peek_latest_session_binding(&namespace, "session", now)
                .unwrap()
                .auth_id
                .as_ref(),
            "account-a"
        );
    }

    #[test]
    fn cross_account_marking_reaches_sequence_and_session_without_refresh() {
        let now = Instant::now();
        let mut matcher = PrefixMatcher::default();
        let namespace = Arc::from("home");
        let first = vec!["first".into()];
        let sibling = vec!["sibling".into()];
        let unrelated = vec!["unrelated".into()];
        bind_sequence(&mut matcher, &namespace, &first, "account-b", now);
        bind_sequence(&mut matcher, &namespace, &sibling, "account-b", now);
        matcher
            .bind(
                Arc::clone(&namespace),
                unrelated.clone(),
                1,
                vec![],
                String::new(),
                Arc::from("account-c"),
                Some(Arc::from("other-session")),
                matcher.generation,
                now,
            )
            .unwrap();
        let generation = matcher.generation;
        assert!(matcher.mark_cross_account(&namespace, &first, "session"));
        for sequence in [&first, &sibling] {
            assert!(
                matcher
                    .peek(&namespace, sequence, 1, &[], "", now)
                    .unwrap()
                    .cross_account
            );
            assert!(
                matcher
                    .peek(
                        &namespace,
                        sequence,
                        1,
                        &[],
                        "",
                        now + Duration::from_secs(3600)
                    )
                    .is_none()
            );
        }
        assert!(
            !matcher
                .peek(&namespace, &unrelated, 1, &[], "", now)
                .unwrap()
                .cross_account
        );
        assert!(
            matcher
                .peek_latest_session_binding(&namespace, "session", now)
                .unwrap()
                .cross_account
        );
        assert_eq!(matcher.generation, generation);
    }
}
