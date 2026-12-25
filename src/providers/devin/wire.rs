use bytes::{BufMut, Bytes, BytesMut};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock, Mutex},
};
use uuid::Uuid;

pub const DEFAULT_BASE_URL: &str = "https://server.codeium.com";
pub const CHAT_PATH: &str = "/exa.api_server_pb.ApiServerService/GetChatMessage";
pub const STATUS_PATH: &str = "/exa.seat_management_pb.SeatManagementService/GetUserStatus";
pub const MAX_FRAME: usize = 16 * 1024 * 1024;
pub const MAX_DECOMPRESSED_FRAME: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug, Default)]
pub struct Tool {
    pub id: String,
    pub name: String,
    pub arguments: String,
    pub invalid_json: String,
    pub invalid_error: String,
    pub custom: bool,
}
#[derive(Clone, Debug, Default)]
pub struct Image {
    pub data: String,
    pub mime: String,
}
#[derive(Clone, Debug, Default)]
pub struct Prompt {
    pub id: String,
    pub source: u64,
    pub content: String,
    pub images: Vec<Image>,
    pub tools: Vec<Tool>,
    pub tool_call_id: String,
    pub thinking: String,
    pub signature: Vec<u8>,
    pub signature_type: String,
    pub dropped_part: String,
    pub original_tool_call_id: Option<String>,
}
#[derive(Clone, Debug, Default)]
pub struct Usage {
    pub prompt: i64,
    pub completion: i64,
    pub cached: i64,
    pub cache_write: i64,
    pub model: String,
    pub request_id: String,
    pub headers: BTreeMap<String, String>,
}
#[derive(Clone, Debug, Default)]
pub struct Delta {
    pub output_id: String,
    pub timestamp: u64,
    pub content: String,
    pub thinking: String,
    pub tools: Vec<Tool>,
    pub signature: Vec<u8>,
    pub signature_type: String,
    pub content_bytes: Vec<u8>,
    pub thinking_bytes: Vec<u8>,
    pub dimensions: Vec<Vec<u8>>,
    pub stop_reason: u64,
    pub usage: Option<Usage>,
}

fn varint(mut n: u64, out: &mut Vec<u8>) {
    while n >= 0x80 {
        out.push((n as u8) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}
fn tag(field: u64, wire: u64, out: &mut Vec<u8>) {
    varint((field << 3) | wire, out);
}
pub fn put_varint(field: u64, value: u64, out: &mut Vec<u8>) {
    tag(field, 0, out);
    varint(value, out);
}
pub fn put_bytes(field: u64, bytes: &[u8], out: &mut Vec<u8>) {
    tag(field, 2, out);
    varint(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}
pub fn put_string(field: u64, text: &str, out: &mut Vec<u8>) {
    put_bytes(field, text.as_bytes(), out);
}
pub(super) fn put_fixed64(field: u64, value: u64, out: &mut Vec<u8>) {
    tag(field, 1, out);
    out.extend_from_slice(&value.to_le_bytes());
}
pub(super) fn next_field<'a>(
    input: &'a [u8],
    pos: &mut usize,
) -> Result<(u64, u8, &'a [u8]), String> {
    fn read_varint(input: &[u8], pos: &mut usize) -> Result<u64, String> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let b = *input.get(*pos).ok_or("truncated protobuf varint")?;
            *pos += 1;
            if shift == 63 && b > 1 {
                return Err("overflowing protobuf varint".into());
            }
            value |= ((b & 0x7f) as u64) << shift;
            if b < 0x80 {
                return Ok(value);
            }
        }
        Err("overflowing protobuf varint".into())
    }
    let key = read_varint(input, pos)?;
    let field = key >> 3;
    let wire = (key & 7) as u8;
    if field == 0 {
        return Err("invalid protobuf field 0".into());
    }
    let value = match wire {
        0 => {
            let start = *pos;
            read_varint(input, pos)?;
            &input[start..*pos]
        }
        1 => {
            let start = *pos;
            *pos = pos.checked_add(8).ok_or("protobuf offset overflow")?;
            input.get(start..*pos).ok_or("truncated fixed64")?
        }
        2 => {
            let len = read_varint(input, pos)? as usize;
            let start = *pos;
            *pos = pos.checked_add(len).ok_or("protobuf offset overflow")?;
            input.get(start..*pos).ok_or("truncated bytes")?
        }
        5 => {
            let start = *pos;
            *pos = pos.checked_add(4).ok_or("protobuf offset overflow")?;
            input.get(start..*pos).ok_or("truncated fixed32")?
        }
        _ => return Err(format!("unsupported protobuf wire type {wire}")),
    };
    Ok((field, wire, value))
}
pub(super) fn as_varint(bytes: &[u8]) -> u64 {
    let mut v = 0u64;
    for (i, b) in bytes.iter().enumerate().take(10) {
        v |= ((b & 0x7f) as u64) << (i * 7);
        if b & 0x80 == 0 {
            break;
        }
    }
    v
}
fn as_text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

pub fn fingerprint(seed: &str) -> String {
    if seed.trim().is_empty() {
        let mut random = [0u8; 366];
        if getrandom::fill(&mut random).is_ok() {
            return hex(&random);
        }
    }
    let mut out = String::with_capacity(732);
    for counter in 0..12 {
        let hash = Sha256::digest(format!("{seed}-{counter}").as_bytes());
        out.push_str(&hex(&hash));
    }
    out.truncate(732);
    out
}
pub fn sentry_trace() -> String {
    let mut bytes = [0u8; 24];
    if getrandom::fill(&mut bytes).is_err() {
        bytes[..16].copy_from_slice(Uuid::new_v4().as_bytes());
        bytes[16..].copy_from_slice(&Uuid::new_v4().as_bytes()[..8]);
    }
    format!("{}-{}-1", hex(&bytes[..16]), hex(&bytes[16..]))
}
fn hex(bytes: &[u8]) -> String {
    const H: &[u8] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(H[(b >> 4) as usize] as char);
        s.push(H[(b & 15) as usize] as char);
    }
    s
}

fn client_metadata(token: &str, seed: &str) -> Vec<u8> {
    let mut metadata = Vec::new();
    put_string(1, "chisel", &mut metadata);
    put_string(2, "3000.10.21", &mut metadata);
    put_string(3, token, &mut metadata);
    put_string(4, "en", &mut metadata);
    put_string(
        5,
        match std::env::consts::OS {
            "macos" => "darwin",
            os => os,
        },
        &mut metadata,
    );
    put_string(7, "3000.10.21", &mut metadata);
    put_string(12, "chisel", &mut metadata);
    put_string(31, &fingerprint(seed), &mut metadata);
    metadata
}
pub fn build_status_request(token: &str, seed: &str) -> Vec<u8> {
    let mut body = Vec::new();
    put_bytes(1, &client_metadata(token, seed), &mut body);
    body
}
pub fn parse_status_response(data: &[u8]) -> Result<Value, String> {
    let mut p = 0;
    let mut status = Value::Object(Default::default());
    let mut seen = false;
    while p < data.len() {
        let (n, w, v) = next_field(data, &mut p)?;
        if n == 1 && w == 2 {
            seen = true;
            parse_user_status(v, &mut status)?;
        }
    }
    if !seen {
        return Err("GetUserStatus response has no status".into());
    }
    Ok(status)
}
fn parse_user_status(data: &[u8], out: &mut Value) -> Result<(), String> {
    let mut p = 0;
    while p < data.len() {
        let (n, w, v) = next_field(data, &mut p)?;
        if w == 2 {
            match n {
                3 => out["user_name"] = json!(as_text(v)),
                5 => out["team_id"] = json!(as_text(v)),
                7 => out["email"] = json!(as_text(v)),
                13 => parse_plan(v, out)?,
                36 => out["user_id"] = json!(as_text(v)),
                _ => {}
            }
        }
    }
    Ok(())
}
fn parse_plan(data: &[u8], out: &mut Value) -> Result<(), String> {
    let mut p = 0;
    while p < data.len() {
        let (n, w, v) = next_field(data, &mut p)?;
        match (n, w) {
            (1, 2) => parse_plan_info(v, out)?,
            (2 | 3, 2) => {
                let seconds = seconds(v)?;
                if seconds > 0 {
                    out[if n == 2 { "plan_start" } else { "plan_end" }] =
                        json!(chrono::DateTime::from_timestamp(seconds, 0).map(|t| t.to_rfc3339()));
                }
            }
            (14 | 15 | 17 | 18, 0) => {
                let key = match n {
                    14 => "daily_quota_remaining_percent",
                    15 => "weekly_quota_remaining_percent",
                    17 => "daily_quota_reset_at",
                    _ => "weekly_quota_reset_at",
                };
                if n == 17 || n == 18 {
                    if as_varint(v) > 0 {
                        out[key] = json!(
                            chrono::DateTime::from_timestamp(as_varint(v) as i64, 0)
                                .map(|t| t.to_rfc3339())
                        )
                    }
                } else {
                    out[key] = json!(as_varint(v))
                }
            }
            _ => {}
        }
    }
    Ok(())
}
fn parse_plan_info(data: &[u8], out: &mut Value) -> Result<(), String> {
    let mut p = 0;
    while p < data.len() {
        let (n, w, v) = next_field(data, &mut p)?;
        if w == 2 {
            if n == 2 {
                out["plan"] = json!(as_text(v))
            } else if n == 33 {
                let mut q = 0;
                while q < v.len() {
                    let (f, wt, b) = next_field(v, &mut q)?;
                    if wt == 2 && f == 4 {
                        out["org_id"] = json!(as_text(b))
                    } else if wt == 2 && f == 8 {
                        out["org_name"] = json!(as_text(b))
                    }
                }
            }
        }
    }
    Ok(())
}
fn seconds(data: &[u8]) -> Result<i64, String> {
    let mut p = 0;
    while p < data.len() {
        let (n, w, v) = next_field(data, &mut p)?;
        if n == 1 && w == 0 {
            return Ok(as_varint(v) as i64);
        }
    }
    Ok(0)
}

#[derive(Default)]
struct Turns {
    entries: BTreeMap<Arc<str>, (u64, u64)>,
    order: BTreeMap<u64, Arc<str>>,
    sequence: u64,
}
static TURNS: LazyLock<Mutex<Turns>> = LazyLock::new(|| Mutex::new(Turns::default()));
fn turn_index(session: &str) -> u64 {
    let session = session.trim();
    if session.is_empty() {
        return 0;
    }
    let mut turns = TURNS.lock().unwrap_or_else(|e| e.into_inner());
    let (index, key) = if let Some((key, &(index, stamp))) = turns.entries.get_key_value(session) {
        let key = key.clone();
        turns.order.remove(&stamp);
        (index, key)
    } else {
        (0, Arc::<str>::from(session))
    };
    turns.sequence += 1;
    let stamp = turns.sequence;
    turns.entries.insert(key.clone(), (index + 1, stamp));
    turns.order.insert(stamp, key);
    if turns.entries.len() > 5000 {
        if let Some((_, key)) = turns.order.pop_first() {
            turns.entries.remove(&key);
        }
    }
    index
}

#[derive(Default)]
struct SystemMatcher {
    patterns: Vec<(regex::Regex, String)>,
    literals: Option<regex::Regex>,
    replacements: BTreeMap<String, String>,
    lower_replacements: BTreeMap<String, String>,
}

impl SystemMatcher {
    fn new(settings: &Value) -> Self {
        let mut matcher = Self::default();
        if let Some(patterns) = settings["sensitive-patterns-replace"].as_array() {
            for rule in patterns {
                if let Some(pattern) = rule["pattern"].as_str().filter(|p| !p.trim().is_empty()) {
                    if let Ok(regex) = regex::Regex::new(pattern) {
                        matcher.patterns.push((
                            regex,
                            rule["replacement"].as_str().unwrap_or_default().to_owned(),
                        ));
                    }
                }
            }
        }
        let mut targets = BTreeMap::new();
        if let Some(replacements) = settings["sensitive-words-replace"].as_object() {
            for (key, value) in replacements {
                let target = key.trim();
                if target.is_empty() {
                    continue;
                }
                let replacement = value.as_str().unwrap_or_default().to_owned();
                if !matcher.replacements.contains_key(target) || key == target {
                    matcher
                        .replacements
                        .insert(target.to_owned(), replacement.clone());
                }
                matcher
                    .lower_replacements
                    .entry(target.to_lowercase())
                    .or_insert(replacement);
                targets
                    .entry(target.to_lowercase())
                    .or_insert_with(|| target.to_owned());
            }
        }
        if let Some(words) = settings["sensitive-words"].as_array() {
            for word in words.iter().filter_map(Value::as_str).map(str::trim) {
                if word.chars().count() >= 2
                    && !word.contains('\u{200b}')
                    && !word.starts_with('\u{fffd}')
                {
                    targets
                        .entry(word.to_lowercase())
                        .or_insert_with(|| word.to_owned());
                }
            }
        }
        let mut targets: Vec<_> = targets.into_values().collect();
        targets.sort_by(|a, b| {
            b.chars()
                .count()
                .cmp(&a.chars().count())
                .then_with(|| b.len().cmp(&a.len()))
                .then_with(|| a.to_lowercase().cmp(&b.to_lowercase()))
        });
        if !targets.is_empty() {
            matcher.literals = regex::RegexBuilder::new(
                &targets
                    .iter()
                    .map(|s| regex::escape(s))
                    .collect::<Vec<_>>()
                    .join("|"),
            )
            .case_insensitive(true)
            .build()
            .ok();
        }
        matcher
    }

    fn sanitize(&self, text: &str) -> String {
        // Replacements never become input to another rule or synthesize line boundaries.
        let mut spans: Vec<(usize, usize, Option<String>)> = Vec::new();
        for (pattern, replacement) in &self.patterns {
            let mut accepted = Vec::new();
            for captures in pattern.captures_iter(text) {
                let matched = captures.get(0).expect("complete regex match");
                let (start, end) = (matched.start(), matched.end());
                let mut expanded = String::new();
                captures.expand(replacement, &mut expanded);
                if start == end && expanded.is_empty() {
                    continue;
                }
                let overlaps = |s: usize, e: usize| {
                    if start == end {
                        s <= start && start <= e
                    } else if s == e {
                        start <= s && s <= end
                    } else {
                        start < e && s < end
                    }
                };
                if spans.iter().any(|(s, e, r)| {
                    overlaps(*s, *e)
                        && !(expanded.is_empty()
                            && r.as_deref() == Some("")
                            && start <= *s
                            && *e <= end)
                }) {
                    continue;
                }
                spans.retain(|(s, e, r)| {
                    !(overlaps(*s, *e)
                        && expanded.is_empty()
                        && r.as_deref() == Some("")
                        && start <= *s
                        && *e <= end)
                });
                accepted.push((start, end, Some(expanded)));
            }
            spans.extend(accepted);
            spans.sort_by_key(|(start, end, _)| (*start, *end));
        }
        if let Some(regex) = &self.literals {
            let mut literals = Vec::new();
            let mut last = 0;
            for &(start, end, _) in &spans {
                for matched in regex.find_iter(&text[last..start]) {
                    let replacement = self
                        .replacements
                        .get(matched.as_str())
                        .or_else(|| {
                            self.lower_replacements
                                .get(&matched.as_str().to_lowercase())
                        })
                        .cloned();
                    literals.push((last + matched.start(), last + matched.end(), replacement));
                }
                last = end;
            }
            for matched in regex.find_iter(&text[last..]) {
                let replacement = self
                    .replacements
                    .get(matched.as_str())
                    .or_else(|| {
                        self.lower_replacements
                            .get(&matched.as_str().to_lowercase())
                    })
                    .cloned();
                literals.push((last + matched.start(), last + matched.end(), replacement));
            }
            spans.extend(literals);
            spans.sort_by_key(|(start, end, _)| (*start, *end));
        }
        if spans.is_empty() {
            return text.trim().to_owned();
        }
        let mut line_starts = vec![0];
        line_starts.extend(text.match_indices('\n').map(|(i, _)| i + 1));
        let line_of = |pos| line_starts.partition_point(|start| *start <= pos) - 1;
        let mut dropped = vec![false; line_starts.len()];
        for (start, end, replacement) in &spans {
            if replacement.is_none() && start < end {
                dropped[line_of(*start)..=line_of(end - 1)].fill(true);
            }
        }
        let mut out = String::with_capacity(text.len());
        let mut last = 0;
        for (start, end, replacement) in &spans {
            append_system_gap(&mut out, text, last, *start, &line_starts, &dropped);
            if let Some(replacement) = replacement {
                if !dropped[line_of(*start)..=line_of(if end > start { end - 1 } else { *start })]
                    .iter()
                    .any(|dropped| *dropped)
                {
                    out.push_str(replacement);
                }
            }
            last = *end;
        }
        append_system_gap(&mut out, text, last, text.len(), &line_starts, &dropped);
        out.trim().to_owned()
    }
}

fn append_system_gap(
    out: &mut String,
    text: &str,
    mut start: usize,
    end: usize,
    lines: &[usize],
    dropped: &[bool],
) {
    while start < end {
        let line = lines.partition_point(|line| *line <= start) - 1;
        let next = lines.get(line + 1).copied().unwrap_or(text.len()).min(end);
        if !dropped[line] {
            out.push_str(&text[start..next]);
        }
        start = next;
    }
}

static SYSTEM_MATCHER: LazyLock<Mutex<Option<(Value, Arc<SystemMatcher>)>>> =
    LazyLock::new(|| Mutex::new(None));

pub(super) fn sanitize_system_prompt(system: &str, config: &Value) -> String {
    let normalized = system.replace("\r\n", "\n");
    let result = normalized
        .split('\n')
        .filter(|line| {
            let line = line.trim();
            !(line.starts_with("x-anthropic-billing-header:")
                || line.starts_with("You are Claude Code")
                || line.contains("authorized security testing")
                || line.contains("destructive techniques, DoS attacks")
                || line.contains("Claude Code is available as a CLI")
                || line.contains("Fast mode for Claude Code")
                || line.contains("Codex refers to the open-source agentic coding interface")
                || line.contains(
                    "- Don’t output ANSI escape codes directly — the CLI renderer applies them.",
                ))
        })
        .collect::<Vec<_>>()
        .join("\n");
    let settings = config
        .get("devin")
        .or_else(|| config.pointer("/oauth/providers/devin"))
        .unwrap_or(&Value::Null);
    let matcher = {
        let mut cache = SYSTEM_MATCHER.lock().unwrap_or_else(|p| p.into_inner());
        if cache.as_ref().is_none_or(|(key, _)| key != settings) {
            *cache = Some((settings.clone(), Arc::new(SystemMatcher::new(settings))));
        }
        cache.as_ref().expect("initialized matcher").1.clone()
    };
    matcher.sanitize(&result)
}

fn sanitize_tool_description(description: &str) -> String {
    static EXEC: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new("(?i)returning output or a session ID for ongoing interaction")
            .expect("constant regex")
    });
    static STDIN: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new("(?i)Writes characters to an existing unified exec session and returns recent output(\\.?)").expect("constant regex")
    });
    let description = description.replace(
        "Takes a task_id parameter identifying the task",
        "Takes a taskId parameter identifying the task",
    );
    let description = EXEC.replace_all(
        &description,
        "returning output or an session ID for ongoing interaction",
    );
    STDIN
        .replace_all(
            &description,
            "Writes characters to a existing unified exec session and returns recent output$1",
        )
        .into_owned()
}

pub fn build_chat_request(
    token: &str,
    seed: &str,
    model: &str,
    system: &str,
    prompts: &[Prompt],
    tools: &[Value],
    temp: Option<f64>,
    max_tokens: i64,
    session: &str,
    cascade: &str,
) -> Vec<u8> {
    let mut req = Vec::with_capacity(
        4096 + system.len() + prompts.iter().map(|p| p.content.len()).sum::<usize>(),
    );
    put_bytes(1, &client_metadata(token, seed), &mut req);
    if !system.trim().is_empty() {
        put_string(2, system.trim(), &mut req);
    }
    for prompt in prompts {
        let mut p = Vec::new();
        if prompt.id.is_empty() {
            put_string(1, &Uuid::new_v4().to_string(), &mut p);
        } else {
            put_string(1, &prompt.id, &mut p);
        }
        put_varint(
            2,
            if prompt.source == 0 { 1 } else { prompt.source },
            &mut p,
        );
        put_string(3, &prompt.content, &mut p);
        for tool in &prompt.tools {
            let mut t = Vec::new();
            if !tool.id.is_empty() {
                put_string(1, &tool.id, &mut t)
            }
            if !tool.name.is_empty() {
                put_string(2, &tool.name, &mut t)
            }
            if !tool.arguments.is_empty() {
                put_string(3, &tool.arguments, &mut t)
            }
            put_bytes(6, &t, &mut p);
        }
        if !prompt.tool_call_id.is_empty() {
            put_string(7, &prompt.tool_call_id, &mut p)
        }
        for image in &prompt.images {
            if image.data.trim().is_empty() {
                continue;
            }
            let mut img = Vec::new();
            put_string(1, image.data.trim(), &mut img);
            put_string(
                2,
                if image.mime.trim().is_empty() {
                    "image/png"
                } else {
                    image.mime.trim()
                },
                &mut img,
            );
            put_bytes(10, &img, &mut p);
        }
        if !prompt.thinking.is_empty() {
            put_string(11, &prompt.thinking, &mut p)
        }
        if !prompt.signature.is_empty() {
            put_bytes(12, &prompt.signature, &mut p)
        }
        if !prompt.signature_type.is_empty() {
            put_string(18, &prompt.signature_type, &mut p)
        }
        put_bytes(3, &p, &mut req);
    }
    put_varint(7, 5, &mut req);
    let mut generation = Vec::new();
    put_varint(1, 1, &mut generation);
    put_varint(
        2,
        if max_tokens <= 0 { 128000 } else { max_tokens } as u64,
        &mut generation,
    );
    put_varint(3, 400, &mut generation);
    put_fixed64(5, temp.unwrap_or(1.0).to_bits(), &mut generation);
    put_varint(7, 40, &mut generation);
    put_fixed64(8, (0.95f32 as f64).to_bits(), &mut generation);
    put_bytes(8, &generation, &mut req);
    for tool in tools {
        let name = tool["name"].as_str().unwrap_or_default();
        if name.is_empty()
            || name
                .trim()
                .eq_ignore_ascii_case("mcp__codex_app__automation_update")
        {
            continue;
        }
        let mut t = Vec::new();
        put_string(1, name, &mut t);
        let desc = sanitize_tool_description(tool["description"].as_str().unwrap_or_default());
        if !desc.is_empty() {
            put_string(2, &desc, &mut t)
        }
        if let Some(params) = tool
            .get("input_schema")
            .or_else(|| tool.get("parameters"))
            .or_else(|| tool.get("parametersJsonSchema"))
        {
            if let Ok(raw) = serde_json::to_vec(params) {
                put_bytes(3, &raw, &mut t)
            }
        }
        put_bytes(10, &t, &mut req);
    }
    let idx = turn_index(session);
    let mut metadata = Vec::new();
    put_string(1, session, &mut metadata);
    if idx > 0 {
        put_varint(2, idx, &mut metadata)
    }
    put_varint(3, 4, &mut metadata);
    if prompts.last().is_some_and(|p| p.source == 1)
        && (idx == 0 || prompts.len() < 2 || prompts[prompts.len() - 2].source != 1)
    {
        put_varint(4, 14, &mut metadata);
    }
    put_bytes(15, &metadata, &mut req);
    put_string(16, cascade, &mut req);
    put_varint(20, 1, &mut req);
    put_string(21, model, &mut req);
    req
}

#[derive(Clone, Debug)]
pub struct Frame {
    pub flag: u8,
    pub payload: Bytes,
}
pub fn envelope(flag: u8, payload: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(payload.len() + 5);
    b.put_u8(flag);
    b.put_u32(payload.len() as u32);
    b.extend_from_slice(payload);
    b.freeze()
}
pub fn parse_frames(bytes: &[u8]) -> Result<Vec<Frame>, String> {
    let mut pos = 0;
    let mut out = Vec::new();
    while pos < bytes.len() {
        if bytes.len() - pos < 5 {
            return Err("truncated Connect frame header".into());
        }
        let flag = bytes[pos];
        let len = u32::from_be_bytes(bytes[pos + 1..pos + 5].try_into().unwrap()) as usize;
        pos += 5;
        if !matches!(flag, 0 | 1 | 2 | 3) {
            return Err(format!("invalid Connect frame flag: 0x{flag:02x}"));
        }
        if len > MAX_FRAME {
            return Err(format!(
                "Connect frame length {len} exceeds maximum limit ({MAX_FRAME})"
            ));
        }
        let end = pos.checked_add(len).ok_or("Connect frame size overflow")?;
        let raw = bytes
            .get(pos..end)
            .ok_or("truncated Connect frame payload")?;
        pos = end;
        let payload = if flag & 1 != 0 {
            decompress_gzip(raw)?
        } else {
            Bytes::copy_from_slice(raw)
        };
        out.push(Frame { flag, payload });
    }
    Ok(out)
}
fn decompress_gzip(raw: &[u8]) -> Result<Bytes, String> {
    use std::io::Read;
    let d = flate2::read::GzDecoder::new(raw);
    let mut out = Vec::new();
    d.take((MAX_DECOMPRESSED_FRAME + 1) as u64)
        .read_to_end(&mut out)
        .map_err(|e| format!("decompress gzip Connect frame: {e}"))?;
    if out.len() > MAX_DECOMPRESSED_FRAME {
        return Err("decompressed frame size exceeds maximum limit".into());
    }
    Ok(out.into())
}
pub fn parse_delta(data: &[u8]) -> Result<Delta, String> {
    let mut result = Delta::default();
    let mut pos = 0;
    let mut text = Vec::new();
    let mut thought = Vec::new();
    while pos < data.len() {
        let (n, w, v) = next_field(data, &mut pos)?;
        match (n, w) {
            (1, 2) => result.output_id = as_text(v),
            (2, 0) => result.timestamp = as_varint(v),
            (2, 2) => {
                let (mut t, mut p) = (0u64, 0usize);
                while p < v.len() {
                    let (f, wt, b) = next_field(v, &mut p)?;
                    if f == 1 && wt == 0 {
                        t = as_varint(b)
                    }
                }
                result.timestamp = t
            }
            (3, 2) => text.extend_from_slice(v),
            (4, 0) => {}
            (5, 0) => result.stop_reason = as_varint(v),
            (6, 2) => {
                if let Ok(tool) = parse_tool(v) {
                    result.tools.push(tool);
                }
            }
            (7, 2) => result.usage = Some(parse_usage(v)?),
            (9, 2) => thought.extend_from_slice(v),
            (10, 2) => result.signature.extend_from_slice(v),
            (17, 2) => {}
            (21, 2) => result.signature_type = as_text(v),
            (28, 2) => result.dimensions.push(v.to_vec()),
            _ => {}
        }
    }
    result.content = String::from_utf8_lossy(&text).into_owned();
    result.thinking = String::from_utf8_lossy(&thought).into_owned();
    result.content_bytes = text;
    result.thinking_bytes = thought;
    Ok(result)
}
fn parse_tool(data: &[u8]) -> Result<Tool, String> {
    let mut t = Tool::default();
    let mut p = 0;
    while p < data.len() {
        let (n, w, v) = next_field(data, &mut p)?;
        if n == 6 && w == 0 {
            t.custom = as_varint(v) != 0;
        }
        if w == 2 {
            match n {
                1 => t.id = as_text(v),
                2 => t.name = as_text(v),
                3 => t.arguments = as_text(v),
                4 => t.invalid_json = as_text(v),
                5 => t.invalid_error = as_text(v),
                _ => {}
            }
        }
    }
    Ok(t)
}
fn parse_usage(data: &[u8]) -> Result<Usage, String> {
    let mut u = Usage::default();
    let mut p = 0;
    while p < data.len() {
        let (n, w, v) = next_field(data, &mut p)?;
        match (n, w) {
            (2, 0) => u.prompt = u.prompt.saturating_add(as_varint(v) as i64),
            (3, 0) => u.completion = as_varint(v) as i64,
            (4, 0) => u.cache_write = u.cache_write.saturating_add(as_varint(v) as i64),
            (5, 0) => u.cached = as_varint(v) as i64,
            (8, 2) => {
                let mut q = 0;
                let mut k = String::new();
                let mut val = String::new();
                while q < v.len() {
                    let (f, wt, b) = next_field(v, &mut q)?;
                    if wt == 2 {
                        if f == 1 {
                            k = as_text(b)
                        } else if f == 2 {
                            val = as_text(b)
                        }
                    }
                }
                if !k.is_empty() {
                    if k.eq_ignore_ascii_case("request-id")
                        || k.eq_ignore_ascii_case("x-request-id")
                    {
                        u.request_id = val.clone()
                    }
                    u.headers.insert(k, val);
                }
            }
            (9, 2) => u.model = as_text(v),
            _ => {}
        }
    }
    Ok(u)
}
pub fn trailer_error(data: &[u8]) -> Option<(u16, String)> {
    let value: Value = serde_json::from_slice(data).ok()?;
    let error = value.get("error").filter(|error| !error.is_null())?;
    let code = error["code"].as_str().unwrap_or("");
    let message = error["message"].as_str().unwrap_or("");
    let lower = message.to_ascii_lowercase();
    let status = match code.to_ascii_lowercase().as_str() {
        "invalid_argument" => {
            if lower.contains("internal error") {
                502
            } else {
                400
            }
        }
        "internal" => 502,
        "unauthenticated" => 401,
        "permission_denied" => {
            if lower.contains("high demand") {
                429
            } else {
                403
            }
        }
        "resource_exhausted" => 429,
        "unavailable" => 503,
        "canceled" => 499,
        "deadline_exceeded" => 504,
        "failed_precondition" => {
            if ["quota", "credit", "acu", "exhausted", "limit"]
                .iter()
                .any(|s| lower.contains(s))
            {
                429
            } else {
                400
            }
        }
        _ => 502,
    };
    Some((status, format!("devin upstream error ({code}): {message}")))
}
pub fn count_tokens(payload: &[u8]) -> i64 {
    (payload.len() / 4) as i64
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deterministic_fingerprint_and_envelope() {
        assert_eq!(fingerprint("seed").len(), 732);
        assert_eq!(fingerprint("seed"), fingerprint("seed"));
        assert_eq!(&envelope(0, b"x")[..], &[0, 0, 0, 0, 1, b'x']);
    }
    #[test]
    fn frame_and_usage_decode() {
        let mut usage = Vec::new();
        put_varint(2, 12, &mut usage);
        put_varint(3, 4, &mut usage);
        let mut frame = Vec::new();
        put_string(3, "ok", &mut frame);
        put_bytes(7, &usage, &mut frame);
        let wire = envelope(0, &frame);
        let parsed = parse_frames(&wire).unwrap();
        let delta = parse_delta(&parsed[0].payload).unwrap();
        assert_eq!(delta.content, "ok");
        assert_eq!(delta.usage.unwrap().prompt, 12);
    }
    #[test]
    fn nested_timestamp_keeps_u64_seconds_and_skips_unknown_fields() {
        let mut timestamp = Vec::new();
        put_varint(1, u64::from(u32::MAX) + 1, &mut timestamp);
        put_varint(2, 123, &mut timestamp);
        let mut frame = Vec::new();
        put_bytes(2, &timestamp, &mut frame);
        put_string(3, "after timestamp", &mut frame);
        let delta = parse_delta(&frame).unwrap();
        assert_eq!(delta.timestamp, u64::from(u32::MAX) + 1);
        assert_eq!(delta.content, "after timestamp");
        timestamp.pop();
        frame.clear();
        put_bytes(2, &timestamp, &mut frame);
        assert!(parse_delta(&frame).is_err());
    }

    #[test]
    fn empty_prompt_id_generates_uuid_without_replacing_existing_id() {
        for id in ["", "existing-id"] {
            let request = build_chat_request(
                "token",
                "seed",
                "model",
                "",
                &[Prompt {
                    id: id.into(),
                    ..Default::default()
                }],
                &[],
                None,
                1,
                "session",
                "cascade",
            );
            let mut pos = 0;
            let mut prompt_id = None;
            while pos < request.len() {
                let (field, wire, value) = next_field(&request, &mut pos).unwrap();
                if field == 3 && wire == 2 {
                    let (field, wire, value) = next_field(value, &mut 0).unwrap();
                    assert_eq!((field, wire), (1, 2));
                    prompt_id = Some(as_text(value));
                    break;
                }
            }
            let prompt_id = prompt_id.unwrap();
            if id.is_empty() {
                assert!(Uuid::parse_str(&prompt_id).is_ok());
            } else {
                assert_eq!(prompt_id, id);
            }
        }
    }
}

pub(super) fn dimension_usage(groups: &[Vec<u8>]) -> Option<(i64, i64, i64)> {
    for group in groups {
        let group = if let Ok((28, 2, bytes)) = next_field(group, &mut 0) {
            bytes
        } else {
            group.as_slice()
        };
        let mut pos = 0;
        let mut title = String::new();
        let mut metrics = Vec::new();
        while pos < group.len() {
            let Ok((number, kind, bytes)) = next_field(group, &mut pos) else {
                break;
            };
            if kind != 2 {
                continue;
            }
            if number == 1 {
                title = as_text(bytes);
            } else if number == 2 {
                let mut p = 0;
                let mut key = String::new();
                let mut value = 0.0f32;
                while p < bytes.len() {
                    let Ok((number, kind, bytes)) = next_field(bytes, &mut p) else {
                        break;
                    };
                    if kind != 2 {
                        continue;
                    }
                    if number == 5 {
                        key = as_text(bytes);
                    } else if number == 4 {
                        let mut p = 0;
                        while p < bytes.len() {
                            let Ok((number, kind, bytes)) = next_field(bytes, &mut p) else {
                                break;
                            };
                            if number == 2 && kind == 5 {
                                value =
                                    f32::from_le_bytes(bytes.try_into().expect("fixed32 field"));
                            }
                        }
                    }
                }
                if !key.is_empty() {
                    metrics.push((key, value));
                }
            }
        }
        if title.eq_ignore_ascii_case("Token Usage") {
            let mut found = false;
            let (mut input, mut output, mut cached) = (0, 0, 0);
            for (key, value) in metrics {
                match key.as_str() {
                    "input_tokens" => {
                        input = value as i64;
                        found = true;
                    }
                    "output_tokens" => {
                        output = value as i64;
                        found = true;
                    }
                    "cached_input_tokens" => {
                        cached = value as i64;
                        found = true;
                    }
                    _ => {}
                }
            }
            if found {
                return Some((input, output, cached));
            }
        }
    }
    None
}
