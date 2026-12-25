//! Claude-source Codex reasoning replay, ported from CPA 1c0d1cd5 (MIT).
use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::time::Instant;

const TTL: Duration = Duration::from_secs(3600);
const MAX_ENTRIES: usize = 10_240;
const MAX_TURNS: usize = 256;
const MAX_BYTES: usize = 16 << 20;
const TURN: &str = "cpa_codex_replay_turn";
const GENERATION: &str = "cpa_codex_replay_generation";

#[derive(Debug)]
struct Entry {
    generation: String,
    items: Vec<Value>,
    expires: Instant,
}
pub(crate) struct Store {
    home: Option<Arc<crate::home::HomeClient>>,
    local: Mutex<HashMap<String, Entry>>,
}
impl std::fmt::Debug for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CodexReasoningReplay")
    }
}
#[derive(Clone, Debug)]
pub(crate) struct Scope {
    store: Arc<Store>,
    key: String,
    generation: String,
    fingerprint: String,
    model: String,
}
impl Store {
    pub(crate) fn new(home: Option<Arc<crate::home::HomeClient>>) -> Self {
        Self {
            home,
            local: Mutex::new(HashMap::new()),
        }
    }
    /// Readonly/count/compact paths neither read, refresh, reserve nor publish replay state.
    pub(crate) async fn restore(
        self: &Arc<Self>,
        body: &mut Value,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        context: &RequestContext,
        readonly: bool,
        cancel: &CancellationToken,
    ) -> Result<Option<Scope>, ExecutionError> {
        if readonly || !request.source_format.eq_ignore_ascii_case("claude") {
            return Ok(None);
        }
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        let Some(key) = scope_key(body, request, credential, context) else {
            return Ok(None);
        };
        let (generation, items) = if let Some(home) = &self.home {
            let mut found = None;
            for _ in 0..32 {
                let raw = home.kv_get(&key, cancel).await.map_err(storage)?;
                if let Some(raw) = raw {
                    let (generation, items) =
                        decode(&raw, body["model"].as_str().unwrap_or(&request.model))?;
                    home.kv_expire(&key, TTL, cancel).await.map_err(storage)?;
                    found = Some((generation, items));
                    break;
                }
                let generation = uuid::Uuid::new_v4().to_string();
                let raw = encode(&generation, &[])?;
                if home
                    .kv_cas(&key, None, &raw, TTL, cancel)
                    .await
                    .map_err(storage)?
                {
                    found = Some((generation, Vec::new()));
                    break;
                }
            }
            found.ok_or_else(|| storage("replay reservation contention"))?
        } else {
            let now = Instant::now();
            let mut entries = self.local.lock().unwrap_or_else(|e| e.into_inner());
            if entries.get(&key).is_some_and(|entry| now >= entry.expires) {
                entries.remove(&key);
            }
            if !entries.contains_key(&key) && entries.len() >= MAX_ENTRIES {
                entries.retain(|_, entry| now < entry.expires);
                let oldest = entries
                    .iter()
                    .min_by_key(|(_, entry)| entry.expires)
                    .map(|(key, _)| key.clone());
                if let Some(oldest) = oldest {
                    entries.remove(&oldest);
                }
            }
            let entry = entries.entry(key.clone()).or_insert_with(|| Entry {
                generation: uuid::Uuid::new_v4().to_string(),
                items: Vec::new(),
                expires: now + TTL,
            });
            entry.expires = now + TTL;
            (entry.generation.clone(), entry.items.clone())
        };
        let fingerprint = insert(body, &items);
        Ok(Some(Scope {
            store: self.clone(),
            key,
            generation,
            fingerprint,
            model: body["model"].as_str().unwrap_or(&request.model).to_owned(),
        }))
    }
}
impl Scope {
    /// Only correlated, successfully completed output may enter the cache.
    pub(crate) async fn completed(
        &self,
        event: &Value,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        if cancel.is_cancelled() {
            return Ok(());
        }
        if !matches!(
            event["type"].as_str(),
            Some("response.completed" | "response.done")
        ) || event["response"]
            .get("status")
            .is_some_and(|v| !matches!(v.as_str().unwrap_or(""), "" | "completed"))
        {
            return Ok(());
        }
        let Some(output) = event.pointer("/response/output").and_then(Value::as_array) else {
            return Ok(());
        };
        let mut items = Vec::new();
        let mut calls = Vec::new();
        let mut assistant = String::new();
        for item in output {
            match item["type"].as_str().unwrap_or("") {
                "message" => {
                    if let Some(fingerprint) = assistant_fingerprint(item) {
                        assistant = fingerprint;
                    }
                }
                "function_call" | "custom_tool_call" => {
                    if let Some(item) = normalize(item, &self.model) {
                        calls.push(item["call_id"].clone());
                        items.push(item);
                    }
                }
                "reasoning" => {
                    if let Some(item) = normalize(item, &self.model) {
                        items.push(item);
                    }
                }
                _ => {}
            }
        }
        if items.is_empty() {
            return Ok(());
        }
        let id = hash(
            &serde_json::to_vec(&(&self.fingerprint, &assistant, &calls, &items))
                .map_err(storage)?,
        );
        items.insert(0, json!({"type":TURN,"id":id,"request_fingerprint":self.fingerprint,"assistant_fingerprint":assistant,"call_ids":calls}));
        if serde_json::to_vec(&items).map_err(storage)?.len() > MAX_BYTES {
            return Ok(());
        }
        if let Some(home) = &self.store.home {
            for _ in 0..32 {
                if cancel.is_cancelled() {
                    return Ok(());
                }
                let Some(raw) = home.kv_get(&self.key, cancel).await.map_err(storage)? else {
                    return Ok(());
                };
                let (generation, mut existing) = decode(&raw, &self.model)?;
                if generation != self.generation {
                    return Ok(());
                }
                append(&mut existing, &items);
                let updated = encode(&generation, &existing)?;
                if home
                    .kv_cas(&self.key, Some(&raw), &updated, TTL, cancel)
                    .await
                    .map_err(storage)?
                {
                    return Ok(());
                }
            }
            return Err(storage("replay append contention"));
        }
        let mut entries = self.store.local.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = entries
            .get_mut(&self.key)
            .filter(|entry| entry.generation == self.generation && Instant::now() < entry.expires)
        {
            append(&mut entry.items, &items);
            entry.expires = Instant::now() + TTL;
        }
        Ok(())
    }
    /// Match CPA's classifier precedence, not a generic signature/code heuristic.
    pub(crate) async fn invalidate(
        &self,
        status: StatusCode,
        body: &[u8],
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        let value: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
        let message = value
            .pointer("/error/message")
            .or_else(|| value.get("message"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let code = value
            .pointer("/error/code")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let kind = value
            .pointer("/error/type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if status == StatusCode::PAYLOAD_TOO_LARGE
            || matches!(
                code.as_str(),
                "context_length_exceeded" | "context_too_large"
            )
            || (kind.is_empty() || kind.eq_ignore_ascii_case("invalid_request_error"))
                && [
                    "context length",
                    "context_length",
                    "maximum context",
                    "too many tokens",
                ]
                .iter()
                .any(|needle| message.contains(needle))
        {
            return Ok(());
        }
        let lower = String::from_utf8_lossy(body).to_ascii_lowercase();
        if !lower.contains("invalid signature in thinking block")
            && !lower.contains("invalid_encrypted_content")
            && !code.eq_ignore_ascii_case("thinking_signature_invalid")
        {
            return Ok(());
        }
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        let generation = uuid::Uuid::new_v4().to_string();
        if let Some(home) = &self.store.home {
            for _ in 0..32 {
                let Some(raw) = home.kv_get(&self.key, cancel).await.map_err(storage)? else {
                    return Ok(());
                };
                let (current, _) = decode(&raw, &self.model)?;
                if current != self.generation {
                    return Ok(());
                }
                let empty = encode(&generation, &[])?;
                if home
                    .kv_cas(&self.key, Some(&raw), &empty, TTL, cancel)
                    .await
                    .map_err(storage)?
                {
                    return Ok(());
                }
            }
            return Err(storage("replay invalidation contention"));
        }
        let mut entries = self.store.local.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = entries
            .get_mut(&self.key)
            .filter(|entry| entry.generation == self.generation)
        {
            entry.generation = generation;
            entry.items.clear();
            entry.expires = Instant::now() + TTL;
        }
        Ok(())
    }
}
fn storage(error: impl std::fmt::Display) -> ExecutionError {
    request_error(
        StatusCode::SERVICE_UNAVAILABLE,
        format!("Codex reasoning replay storage unavailable: {error}"),
    )
}
fn hash(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
fn scope_key(
    body: &Value,
    request: &ExecutionRequest,
    credential: &CredentialSnapshot,
    context: &RequestContext,
) -> Option<String> {
    let caller = context.caller_scope.trim();
    if caller.is_empty() {
        return None;
    }
    let raw: Value = serde_json::from_slice(&request.payload).ok()?;
    let header = |name: &str| {
        request
            .headers
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|v| !v.is_empty())
    };
    let claude_session = header("x-claude-code-session-id")
        .map(str::to_owned)
        .or_else(|| {
            let user = raw.pointer("/metadata/user_id")?.as_str()?;
            if user.starts_with('{') {
                return serde_json::from_str::<Value>(user).ok()?["session_id"]
                    .as_str()
                    .map(str::to_owned);
            }
            let (_, session) = user.rsplit_once("_session_")?;
            (!session.is_empty()
                && session
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b) || b == b'-'))
            .then(|| session.to_owned())
        });
    let session = context
        .execution_session_id
        .as_deref()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(|v| format!("execution:{v}"))
        .or_else(|| {
            claude_session.map(|session| {
                format!(
                    "claude:{session}:agent:{}",
                    header("x-claude-code-agent-id").unwrap_or("main")
                )
            })
        })
        .or_else(|| payload_session(&raw))
        .or_else(|| header("x-codex-turn-metadata").and_then(turn_session))
        .or_else(|| header("x-codex-window-id").map(|v| format!("window:{v}")))
        .or_else(|| {
            header("session_id")
                .or_else(|| header("session-id"))
                .or_else(|| header("x-session-id"))
                .map(|v| format!("session-id:{v}"))
        })
        .or_else(|| header("conversation_id").map(|v| format!("conversation_id:{v}")))?;
    let model = body["model"].as_str().unwrap_or(&request.model).trim();
    if model.is_empty() || session.is_empty() || credential.id.is_empty() {
        return None;
    }
    // Trusted execution authority and caller stay separate from client affinity keys.
    let owner = serde_json::to_vec(&(
        &credential.id,
        credential.registration_epoch,
        credential.generation,
        &credential.auth_index,
        &credential.attributes.get("base_url"),
        &credential.attributes.get("api_key"),
        &credential.attributes.get("account_id"),
        &credential.metadata.get("account_id"),
        &credential.metadata.get("chatgpt_account_id"),
        &credential.metadata.get("refresh_token"),
    ))
    .ok()?;
    Some(format!(
        "cpa:codex:reasoning-replay:{}:{}",
        hash(model.as_bytes()),
        hash(&serde_json::to_vec(&(caller, session, hash(&owner))).ok()?)
    ))
}
fn payload_session(body: &Value) -> Option<String> {
    body.get("prompt_cache_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(|v| format!("prompt-cache:{v}"))
        .or_else(|| {
            body.pointer("/client_metadata/x-codex-window-id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(|v| format!("window:{v}"))
        })
        .or_else(|| {
            body.pointer("/client_metadata/x-codex-turn-metadata")
                .and_then(Value::as_str)
                .and_then(turn_session)
        })
}
fn turn_session(raw: &str) -> Option<String> {
    let value: Value = serde_json::from_str(raw).ok()?;
    value["prompt_cache_key"]
        .as_str()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(|v| format!("prompt-cache:{v}"))
        .or_else(|| {
            value["window_id"]
                .as_str()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(|v| format!("window:{v}"))
        })
}
fn encode(generation: &str, items: &[Value]) -> Result<Vec<u8>, ExecutionError> {
    let mut raw = Vec::new();
    raw.push(b'[');
    serde_json::to_writer(
        &mut raw,
        &json!({"type":GENERATION,"generation":generation}),
    )
    .map_err(storage)?;
    for item in items {
        raw.push(b',');
        serde_json::to_writer(&mut raw, item).map_err(storage)?;
    }
    raw.push(b']');
    Ok(raw)
}
fn decode(raw: &[u8], model: &str) -> Result<(String, Vec<Value>), ExecutionError> {
    if raw.len() > MAX_BYTES + (1 << 20) {
        return Err(storage("oversized replay state"));
    }
    let mut items: Vec<Value> = serde_json::from_slice(raw).map_err(storage)?;
    if items.first().is_none_or(|v| v["type"] != GENERATION) {
        return Err(storage("missing replay generation"));
    }
    let marker = items.remove(0);
    let generation = marker["generation"]
        .as_str()
        .filter(|v| !v.is_empty() && v.len() <= 256)
        .ok_or_else(|| storage("invalid replay generation"))?
        .to_owned();
    let mut turns = 0;
    for item in &mut items {
        if item["type"] == TURN {
            turns += 1;
            if item["id"].as_str().is_none_or(|v| v.is_empty())
                || item.get("call_ids").is_some_and(|v| {
                    !v.is_array() || v.as_array().unwrap().iter().any(|v| !v.is_string())
                })
            {
                return Err(storage("invalid replay turn"));
            }
        } else {
            *item = normalize(item, model).ok_or_else(|| storage("invalid replay item"))?;
        }
    }
    if turns > MAX_TURNS || (!items.is_empty() && items[0]["type"] != TURN) {
        return Err(storage("invalid replay turn bounds"));
    }
    Ok((generation, items))
}
fn normalize(item: &Value, model: &str) -> Option<Value> {
    match item["type"].as_str()? {
        "reasoning" => {
            let raw = item["encrypted_content"].as_str()?;
            if raw != raw.trim() {
                return None;
            }
            let signature = if crate::translate::common::signature::provider_for_model(model)
                == crate::translate::common::signature::Provider::Meta
            {
                crate::translate::common::signature::normalize_meta(raw)?
            } else if crate::translate::openai::valid_gpt_signature(raw) {
                raw.to_owned()
            } else {
                return None;
            };
            Some(
                json!({"type":"reasoning","summary":[],"content":null,"encrypted_content":signature}),
            )
        }
        "function_call" => Some(
            json!({"type":"function_call","call_id":item["call_id"].as_str().filter(|v| !v.trim().is_empty())?,"name":item["name"].as_str().filter(|v| !v.trim().is_empty())?,"arguments":item["arguments"].as_str()?}),
        ),
        "custom_tool_call" => Some(
            json!({"type":"custom_tool_call","status":"completed","call_id":item["call_id"].as_str().filter(|v| !v.trim().is_empty())?,"name":item["name"].as_str().filter(|v| !v.trim().is_empty())?,"input":item.get("input")?}),
        ),
        _ => None,
    }
}
fn append(existing: &mut Vec<Value>, items: &[Value]) {
    if existing
        .iter()
        .any(|v| v["type"] == TURN && v["id"] == items[0]["id"])
    {
        return;
    }
    existing.extend_from_slice(items);
    let mut bytes = existing
        .iter()
        .map(|v| serde_json::to_vec(v).expect("JSON value").len())
        .sum::<usize>();
    let starts: Vec<usize> = existing
        .iter()
        .enumerate()
        .filter_map(|(i, v)| (v["type"] == TURN).then_some(i))
        .collect();
    let mut remove = 0;
    for (index, &start) in starts.iter().enumerate() {
        if starts.len() - index <= MAX_TURNS && bytes <= MAX_BYTES {
            break;
        }
        let end = starts.get(index + 1).copied().unwrap_or(existing.len());
        bytes -= existing[start..end]
            .iter()
            .map(|v| serde_json::to_vec(v).expect("JSON value").len())
            .sum::<usize>();
        remove = end;
    }
    existing.drain(..remove);
}
fn assistant_fingerprint(item: &Value) -> Option<String> {
    if item.get("type").is_some_and(|v| v != "message") || item["role"] != "assistant" {
        return None;
    }
    let mut text = String::new();
    if let Some(content) = item["content"].as_str() {
        text.push_str(content);
    } else {
        for part in item["content"].as_array()? {
            match part["type"].as_str()? {
                "input_text" | "output_text" => text.push_str(part["text"].as_str()?),
                "refusal" => {
                    text.push_str("\0refusal\0");
                    text.push_str(part["refusal"].as_str()?);
                }
                _ => return None,
            }
        }
    }
    (!text.is_empty()).then(|| hash(text.as_bytes()))
}
fn prefixes(items: &[Value]) -> Vec<String> {
    let mut hasher = Sha256::new();
    let mut sums = Vec::with_capacity(items.len() + 1);
    sums.push(format!("{:x}", hasher.clone().finalize()));
    for item in items {
        // Restored reasoning is intentionally absent from the next Claude request.
        if item["type"] != "reasoning" {
            hasher.update(b"\0item\0");
            hasher.update(serde_json::to_vec(item).expect("JSON value"));
        }
        sums.push(format!("{:x}", hasher.clone().finalize()));
    }
    sums
}
fn comparable_call_ids(id: &str) -> [String; 2] {
    let visible = crate::translate::claude::sanitize_id(id);
    let visible = if visible.len() > 64 {
        format!("{}_{}", &visible[..47], &hash(visible.as_bytes())[..16])
    } else {
        visible
    };
    [id.trim().to_owned(), visible]
}
fn same_call(a: &Value, b: &Value) -> bool {
    let a = a["call_id"].as_str().unwrap_or("");
    let b = b["call_id"].as_str().unwrap_or("");
    !a.is_empty()
        && !b.is_empty()
        && comparable_call_ids(a)
            .iter()
            .any(|a| comparable_call_ids(b).contains(a))
}
fn signature_key(value: &Value) -> &str {
    let raw = value["encrypted_content"].as_str().unwrap_or("").trim();
    let raw = raw.split_once('#').map_or(raw, |(_, raw)| raw);
    raw.split_once('.').map_or(raw, |(raw, _)| raw)
}
fn insert(body: &mut Value, cached: &[Value]) -> String {
    let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) else {
        return hash(&[]);
    };
    if cached.is_empty() {
        let mut hasher = Sha256::new();
        for item in input {
            if item["type"] != "reasoning" {
                hasher.update(b"\0item\0");
                hasher.update(serde_json::to_vec(item).expect("JSON value"));
            }
        }
        return format!("{:x}", hasher.finalize());
    }
    let sums = prefixes(input);
    let fingerprint = sums.last().expect("empty prefix is included").clone();
    let mut insertions: BTreeMap<usize, Vec<Value>> = BTreeMap::new();
    let mut used = std::collections::HashSet::new();
    let starts: Vec<usize> = cached
        .iter()
        .enumerate()
        .filter_map(|(i, v)| (v["type"] == TURN).then_some(i))
        .collect();
    for (turn, &start) in starts.iter().enumerate().rev() {
        let marker = &cached[start];
        let replay = &cached[start + 1..starts.get(turn + 1).copied().unwrap_or(cached.len())];
        let request = marker["request_fingerprint"].as_str().unwrap_or("");
        let calls = marker["call_ids"].as_array();
        let assistant = marker["assistant_fingerprint"].as_str().unwrap_or("");
        let anchor = (0..input.len()).rev().find(|&index| {
            if used.contains(&index) || (!request.is_empty() && sums[index] != request) {
                return false;
            }
            let item = &input[index];
            let call_matches = matches!(
                item["type"].as_str(),
                Some(
                    "function_call"
                        | "custom_tool_call"
                        | "function_call_output"
                        | "custom_tool_call_output"
                )
            ) && calls.is_some_and(|calls| {
                calls
                    .iter()
                    .any(|call| same_call(item, &json!({"call_id":call})))
            });
            call_matches
                || !assistant.is_empty()
                    && assistant_fingerprint(item).as_deref() == Some(assistant)
        });
        let Some(anchor) = anchor else {
            continue;
        };
        used.insert(anchor);
        let mut pending = Vec::new();
        for item in replay {
            match item["type"].as_str().unwrap_or("") {
                "reasoning" => {
                    if signature_key(item).is_empty()
                        || input.iter().any(|existing| {
                            existing["type"] == "reasoning"
                                && signature_key(existing) == signature_key(item)
                        })
                        || insertions.values().flatten().any(|existing| {
                            existing["type"] == "reasoning"
                                && signature_key(existing) == signature_key(item)
                        })
                    {
                        continue;
                    }
                    pending.push(item.clone());
                }
                "function_call" | "custom_tool_call" => {
                    if input.iter().any(|existing| {
                        existing["type"] == item["type"] && same_call(existing, item)
                    }) {
                        continue;
                    }
                    let output = input.iter().find(|existing| {
                        matches!(
                            existing["type"].as_str(),
                            Some("function_call_output" | "custom_tool_call_output")
                        ) && same_call(existing, item)
                    });
                    if let Some(output) = output {
                        let mut aligned = item.clone();
                        aligned["call_id"] = output["call_id"].clone();
                        pending.push(aligned);
                    }
                }
                _ => {}
            }
        }
        if !pending.is_empty() {
            insertions.entry(anchor).or_default().extend(pending);
        }
    }
    if insertions.is_empty() {
        return fingerprint;
    }
    let old = std::mem::take(input);
    input.reserve(old.len() + insertions.values().map(Vec::len).sum::<usize>());
    for (index, item) in old.into_iter().enumerate() {
        if let Some(items) = insertions.remove(&index) {
            input.extend(items);
        }
        input.push(item);
    }
    fingerprint
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine, engine::general_purpose::URL_SAFE};
    fn completed() -> Value {
        let mut bytes = [0_u8; 73];
        bytes[0] = 0x80;
        json!({"type":"response.completed","response":{"status":"completed","output":[{"type":"reasoning","encrypted_content":URL_SAFE.encode(bytes)},{"type":"function_call","call_id":"call:one","name":"lookup","arguments":"{}"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"answer"}]}]}})
    }
    fn scope() -> Scope {
        let store = Arc::new(Store::new(None));
        store.local.lock().unwrap().insert(
            "key".into(),
            Entry {
                generation: "generation".into(),
                items: Vec::new(),
                expires: Instant::now() + TTL,
            },
        );
        Scope {
            store,
            key: "key".into(),
            generation: "generation".into(),
            fingerprint: hash(&[]),
            model: "gpt-5.4".into(),
        }
    }
    #[tokio::test]
    async fn exact_signature_rejection_fences_late_completion_but_unrelated_errors_do_not() {
        let scope = scope();
        let cancel = CancellationToken::new();
        scope.completed(&completed(), &cancel).await.unwrap();
        for (status, body) in [(
            StatusCode::PAYLOAD_TOO_LARGE,
            br#"{"error":{"code":"invalid_encrypted_content"}}"#.as_slice(),
        )] {
            scope.invalidate(status, body, &cancel).await.unwrap();
            assert!(!scope.store.local.lock().unwrap()["key"].items.is_empty());
        }
        for code in ["invalid_encrypted_content", "thinking_signature_invalid"] {
            let scope = self::scope();
            scope.completed(&completed(), &cancel).await.unwrap();
            scope
                .invalidate(
                    StatusCode::BAD_REQUEST,
                    json!({"error":{"code":code}}).to_string().as_bytes(),
                    &cancel,
                )
                .await
                .unwrap();
            assert!(scope.store.local.lock().unwrap()["key"].items.is_empty());
            scope.completed(&completed(), &cancel).await.unwrap();
            assert!(scope.store.local.lock().unwrap()["key"].items.is_empty());
        }
    }
    #[tokio::test(start_paused = true)]
    async fn cancelled_incomplete_and_expired_turns_do_not_publish() {
        let scope = scope();
        let cancel = CancellationToken::new();
        cancel.cancel();
        scope.completed(&completed(), &cancel).await.unwrap();
        let mut incomplete = completed();
        incomplete["type"] = json!("response.incomplete");
        scope
            .completed(&incomplete, &CancellationToken::new())
            .await
            .unwrap();
        assert!(scope.store.local.lock().unwrap()["key"].items.is_empty());
        tokio::time::advance(TTL + Duration::from_secs(1)).await;
        scope
            .completed(&completed(), &CancellationToken::new())
            .await
            .unwrap();
        assert!(scope.store.local.lock().unwrap()["key"].items.is_empty());
    }
    #[tokio::test]
    async fn replay_aligns_claude_tool_ids_deduplicates_and_refuses_other_branches() {
        let scope = scope();
        scope
            .completed(&completed(), &CancellationToken::new())
            .await
            .unwrap();
        let items = scope.store.local.lock().unwrap()["key"].items.clone();
        let mut request =
            json!({"input":[{"type":"function_call_output","call_id":"call_one","output":"ok"}]});
        insert(&mut request, &items);
        assert_eq!(request["input"][0]["type"], "reasoning");
        assert_eq!(request["input"][1]["call_id"], "call_one");
        assert_eq!(request["input"][2]["type"], "function_call_output");
        let before = request.clone();
        insert(&mut request, &items);
        assert_eq!(request, before);
        let mut branch = json!({"input":[{"role":"user","content":"different branch"},{"type":"function_call_output","call_id":"call_one","output":"ok"}]});
        let before = branch.clone();
        insert(&mut branch, &items);
        assert_eq!(branch, before);
    }
}
