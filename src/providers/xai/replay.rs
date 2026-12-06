use super::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::time::Instant;
const TTL: Duration = Duration::from_secs(3600);
#[derive(Clone, Debug, Hash, Eq, PartialEq)]
pub(super) struct Key {
    model: String,
    session: String,
}
impl Key {
    pub fn from_request(
        request: &ExecutionRequest,
        context: &RequestContext,
        body: &Value,
    ) -> Option<Self> {
        if !matches!(
            request.source_format.trim().to_ascii_lowercase().as_str(),
            "claude" | "openai-response"
        ) {
            return None;
        }
        let source: Value = serde_json::from_slice(&request.payload).ok()?;
        if request.metadata.get("downstream_websocket") == Some(&Value::Bool(true))
            && source
                .get("previous_response_id")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty())
        {
            return None;
        }
        let session = if request.source_format.as_ref() == "claude" {
            claude_session(request, &source).map(|s| {
                format!(
                    "claude:{s}:agent:{}",
                    header(request, "x-claude-code-agent-id").unwrap_or("main")
                )
            })
        } else {
            None
        }
        .or_else(|| explicit_session(request, context).map(|s| format!("execution:{s}")))
        .or_else(|| payload_session(body))
        .or_else(|| payload_session(&source))
        .or_else(|| headers_session(request))?;
        let session = if session.starts_with("execution:") {
            session
        } else {
            let secret = caller_key(request)?;
            let hash = Sha256::digest(secret.as_bytes());
            format!(
                "caller:{}:{session}",
                hash[..8]
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>()
            )
        };
        let model = crate::translate::common::thinking::parse_suffix(&request.model)
            .model
            .trim()
            .to_owned();
        if model.is_empty() {
            return None;
        }
        Some(Self { model, session })
    }
    fn kv_key(&self) -> String {
        format!(
            "cpa:xai:reasoning-replay:{:x}:{:x}",
            Sha256::digest(self.model.trim().as_bytes()),
            Sha256::digest(self.session.trim().as_bytes())
        )
    }
}
pub(super) fn explicit_session<'a>(
    request: &'a ExecutionRequest,
    context: &'a RequestContext,
) -> Option<&'a str> {
    context
        .execution_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            request
                .metadata
                .get("execution_session_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
}
fn header<'a>(request: &'a ExecutionRequest, name: &str) -> Option<&'a str> {
    request
        .headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
}
fn caller_key(request: &ExecutionRequest) -> Option<&str> {
    request
        .metadata
        .get("api_key")
        .and_then(Value::as_str)
        .or_else(|| {
            header(request, "authorization").and_then(|v| {
                v.split_once(' ')
                    .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
                    .map(|(_, key)| key)
            })
        })
        .or_else(|| header(request, "x-goog-api-key"))
        .or_else(|| header(request, "x-api-key"))
        .or_else(|| {
            request
                .query
                .iter()
                .find(|(key, _)| matches!(key.as_str(), "key" | "auth_token"))
                .map(|(_, value)| value.as_str())
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())
}
fn payload_session(body: &Value) -> Option<String> {
    body.get("prompt_cache_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("prompt-cache:{s}"))
        .or_else(|| {
            body.pointer("/client_metadata/x-codex-window-id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| format!("window:{s}"))
        })
        .or_else(|| {
            body.pointer("/client_metadata/x-codex-turn-metadata")
                .and_then(Value::as_str)
                .and_then(turn_session)
        })
}
fn turn_session(raw: &str) -> Option<String> {
    let body: Value = serde_json::from_str(raw).ok()?;
    body.get("prompt_cache_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("prompt-cache:{s}"))
        .or_else(|| {
            body.get("window_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| format!("window:{s}"))
        })
}
fn headers_session(request: &ExecutionRequest) -> Option<String> {
    header(request, "x-codex-turn-metadata")
        .and_then(turn_session)
        .or_else(|| header(request, "x-codex-window-id").map(|s| format!("window:{s}")))
        .or_else(|| {
            header(request, "session_id")
                .or_else(|| header(request, "session-id"))
                .map(|s| format!("session-id:{s}"))
        })
        .or_else(|| header(request, "conversation_id").map(|s| format!("conversation_id:{s}")))
}
fn claude_session(request: &ExecutionRequest, source: &Value) -> Option<String> {
    header(request, "x-claude-code-session-id")
        .map(str::to_owned)
        .or_else(|| {
            let user = source
                .pointer("/metadata/user_id")
                .and_then(Value::as_str)?;
            if let Some((_, id)) = user.rsplit_once("_session_") {
                if !id.is_empty()
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f' | b'-'))
                {
                    return Some(id.into());
                }
            }
            if user.starts_with('{') {
                let value: Value = serde_json::from_str(user).ok()?;
                value
                    .get("session_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            } else {
                None
            }
        })
}
pub(super) fn conversation_session(
    request: &ExecutionRequest,
    context: &RequestContext,
    source: &Value,
    model: &str,
) -> String {
    if let Some(session) = explicit_session(request, context) {
        return session.into();
    }
    if let Some(session) = source
        .get("prompt_cache_key")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return session.into();
    }
    let derived = request
        .metadata
        .get("derived_session_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    if let Some(id) = derived {
        return uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_OID,
            format!("cli-proxy-api\0xai\0derived-session\0{id}").as_bytes(),
        )
        .to_string();
    }
    if model
        .trim()
        .to_ascii_lowercase()
        .starts_with("grok-composer-")
    {
        if let Some(session) = claude_session(request, source) {
            let scope = format!(
                "claude:{session}:agent:{}",
                header(request, "x-claude-code-agent-id").unwrap_or("main")
            );
            return uuid::Uuid::new_v5(
                &uuid::Uuid::NAMESPACE_OID,
                format!("cli-proxy-api:codex:claude-code\0{}\0{scope}", model.trim()).as_bytes(),
            )
            .to_string();
        }
        return uuid::Uuid::new_v4().to_string();
    }
    String::new()
}
#[derive(Debug, Default)]
pub(super) struct Cache {
    entries: HashMap<Key, (Instant, Vec<Value>)>,
}
impl Cache {
    fn get(&mut self, key: &Key) -> Option<Vec<Value>> {
        let now = Instant::now();
        let entry = self.entries.get_mut(key)?;
        if now.duration_since(entry.0) > TTL {
            self.entries.remove(key);
            return None;
        }
        entry.0 = now;
        Some(entry.1.clone())
    }
    fn set(&mut self, key: &Key, items: Option<Vec<Value>>) {
        let Some(items) = items else {
            self.entries.remove(key);
            return;
        };
        self.entries.insert(key.clone(), (Instant::now(), items));
        if self.entries.len() > 10240 {
            let mut oldest: Vec<_> = self
                .entries
                .iter()
                .map(|(k, (time, _))| (k.clone(), *time))
                .collect();
            oldest.sort_unstable_by_key(|(_, time)| *time);
            for (key, _) in oldest.into_iter().take(128) {
                self.entries.remove(&key);
            }
        }
    }
}
pub(super) async fn restore(
    cache: &Mutex<Cache>,
    home: Option<&crate::home::HomeClient>,
    key: &Key,
    body: &mut Value,
    cancel: &CancellationToken,
) {
    let items = if let Some(home) = home {
        let k = key.kv_key();
        match home.kv_get(&k, cancel).await {
            Ok(Some(bytes)) => {
                let parsed = serde_json::from_slice::<Vec<Value>>(&bytes).ok();
                if let Err(err) = home.kv_expire(&k, TTL, cancel).await {
                    tracing::warn!(%err,"xAI reasoning replay expiry failed");
                }
                parsed
            }
            Ok(None) => None,
            Err(err) => {
                tracing::warn!(%err,"xAI reasoning replay read failed");
                None
            }
        }
    } else {
        cache.lock().unwrap_or_else(|e| e.into_inner()).get(key)
    };
    if let Some(items) = items {
        restore_items(body, &items);
    }
}
pub(super) async fn remember(
    cache: &Mutex<Cache>,
    home: Option<&crate::home::HomeClient>,
    key: &Key,
    value: &Value,
    cancel: &CancellationToken,
) {
    let Some(output) = value.pointer("/response/output").and_then(Value::as_array) else {
        return;
    };
    let items = normalize(output);
    if let Some(home) = home {
        let k = key.kv_key();
        let result = if let Some(items) = items {
            let bytes = serde_json::to_vec(&items).unwrap_or_default();
            home.kv_set(
                &k,
                &bytes,
                crate::runtime::kv::SetOptions {
                    ex: TTL,
                    ..Default::default()
                },
                cancel,
            )
            .await
            .map(|_| ())
        } else {
            home.kv_delete(&[&k], cancel).await.map(|_| ())
        };
        if let Err(err) = result {
            tracing::warn!(%err,"xAI reasoning replay write failed; retaining prior backend state");
        }
    } else {
        cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .set(key, items);
    }
}
fn normalize(output: &[Value]) -> Option<Vec<Value>> {
    let mut items = Vec::new();
    let mut anchor = false;
    for item in output {
        match item.get("type").and_then(Value::as_str).unwrap_or("") {
            "reasoning" => {
                if let Some(signature) = item
                    .get("encrypted_content")
                    .and_then(Value::as_str)
                    .filter(|s| super::normalize::valid_signature(s).is_some())
                {
                    items.push(json!({"type":"reasoning","summary":[],"content":null,"encrypted_content":signature}));
                    anchor = true;
                }
            }
            "message"
                if item
                    .get("role")
                    .and_then(Value::as_str)
                    .is_some_and(|s| s.eq_ignore_ascii_case("assistant")) =>
            {
                if let Some(parts) = item.get("content").and_then(Value::as_array) {
                    let parts: Vec<Value> = parts
                        .iter()
                        .filter_map(|p| match p.get("type").and_then(Value::as_str) {
                            Some("output_text") => p
                                .get("text")
                                .and_then(Value::as_str)
                                .map(|text| json!({"type":"output_text","text":text})),
                            Some("refusal") => p
                                .get("refusal")
                                .and_then(Value::as_str)
                                .map(|text| json!({"type":"refusal","refusal":text})),
                            _ => None,
                        })
                        .collect();
                    if !parts.is_empty() {
                        items.push(json!({"type":"message","role":"assistant","content":parts}));
                    }
                }
            }
            "function_call" | "custom_tool_call" => {
                let ty = item["type"].as_str().unwrap();
                let id = item
                    .get("call_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                let name = item
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                let field = if ty == "function_call" {
                    "arguments"
                } else {
                    "input"
                };
                if id.is_empty() || name.is_empty() {
                    continue;
                }
                if let Some(args) = item
                    .get(field)
                    .filter(|v| ty != "function_call" || v.is_string())
                {
                    let mut call = json!({"type":ty,"call_id":id,"name":name});
                    call[field] = args.clone();
                    if ty == "custom_tool_call" {
                        call["status"] = item
                            .get("status")
                            .cloned()
                            .unwrap_or_else(|| json!("completed"));
                    }
                    items.push(call);
                    anchor = true;
                }
            }
            _ => {}
        }
    }
    anchor.then_some(items)
}
fn text_parts(content: &Value) -> Option<Vec<(String, String)>> {
    if let Some(text) = content.as_str() {
        return Some(vec![("output_text".into(), text.into())]);
    }
    let mut parts = Vec::new();
    for part in content.as_array()? {
        let ty = part.get("type").and_then(Value::as_str).unwrap_or("");
        let (key, kind) = if matches!(ty, "output_text") {
            ("text", "output_text")
        } else if ty == "refusal" {
            ("refusal", "refusal")
        } else {
            return None;
        };
        parts.push((kind.into(), part.get(key).and_then(Value::as_str)?.into()));
    }
    Some(parts)
}
fn restore_items(body: &mut Value, cached: &[Value]) {
    let Some(input) = body.get_mut("input").and_then(Value::as_array_mut) else {
        return;
    };
    let last_assistant = input
        .iter()
        .rev()
        .filter(|item| {
            item.get("type")
                .and_then(Value::as_str)
                .is_none_or(|s| s.is_empty() || s == "message")
        })
        .find(|item| {
            item.get("role")
                .and_then(Value::as_str)
                .is_some_and(|s| s.eq_ignore_ascii_case("assistant"))
        });
    let cached_assistant = cached
        .iter()
        .find(|item| item.get("role").and_then(Value::as_str) == Some("assistant"));
    let assistant_match = match (last_assistant, cached_assistant) {
        (Some(left), Some(right)) => {
            let left = text_parts(&left["content"]);
            let right = text_parts(&right["content"]);
            if left.is_none() || left != right {
                return;
            }
            true
        }
        _ => false,
    };
    let mut insert = Vec::new();
    for item in cached {
        match item.get("type").and_then(Value::as_str).unwrap_or("") {
            "reasoning" => {
                let sig = canonical_signature(
                    item.get("encrypted_content")
                        .and_then(Value::as_str)
                        .unwrap_or(""),
                );
                if input.iter().any(|i| {
                    i.get("type").and_then(Value::as_str) == Some("reasoning")
                        && i.get("encrypted_content")
                            .and_then(Value::as_str)
                            .is_some_and(|s| canonical_signature(s) == sig)
                }) {
                    continue;
                }
            }
            "message" if assistant_match => continue,
            "function_call" | "custom_tool_call" => {
                let id = item.get("call_id").and_then(Value::as_str).unwrap_or("");
                if input.iter().any(|i| {
                    matches!(
                        i.get("type").and_then(Value::as_str),
                        Some("function_call" | "custom_tool_call")
                    ) && comparable(
                        i.get("call_id").and_then(Value::as_str).unwrap_or(""),
                        item.get("call_id").and_then(Value::as_str).unwrap_or(""),
                    )
                }) {
                    continue;
                }
                if !input.iter().any(|i| {
                    matches!(
                        i.get("type").and_then(Value::as_str),
                        Some("function_call_output" | "custom_tool_call_output")
                    ) && i
                        .get("call_id")
                        .and_then(Value::as_str)
                        .is_some_and(|output| comparable(output, id))
                }) {
                    continue;
                }
            }
            _ => {}
        }
        let mut item = item.clone();
        if matches!(
            item.get("type").and_then(Value::as_str),
            Some("function_call" | "custom_tool_call")
        ) {
            if let Some(id) = item.get("call_id").and_then(Value::as_str) {
                if let Some(output) = input
                    .iter()
                    .filter(|i| {
                        matches!(
                            i.get("type").and_then(Value::as_str),
                            Some("function_call_output" | "custom_tool_call_output")
                        )
                    })
                    .filter_map(|i| i.get("call_id").and_then(Value::as_str))
                    .find(|output| comparable(output, id))
                {
                    item["call_id"] = json!(output);
                }
            }
        }
        insert.push(item);
    }
    if !insert.is_empty() {
        let calls: Vec<&str> = insert
            .iter()
            .filter(|item| {
                matches!(
                    item.get("type").and_then(Value::as_str),
                    Some("function_call" | "custom_tool_call")
                )
            })
            .filter_map(|item| item.get("call_id").and_then(Value::as_str))
            .collect();
        let index = input
            .iter()
            .position(|item| {
                !calls.is_empty()
                    && matches!(
                        item.get("type").and_then(Value::as_str),
                        Some("function_call_output" | "custom_tool_call_output")
                    )
                    && item
                        .get("call_id")
                        .and_then(Value::as_str)
                        .is_none_or(|id| {
                            id.is_empty() || calls.iter().any(|call| comparable(call, id))
                        })
            })
            .or_else(|| {
                input
                    .iter()
                    .rposition(|item| item.get("role").and_then(Value::as_str) == Some("assistant"))
            })
            .or_else(|| {
                input.iter().position(|item| {
                    matches!(
                        item.get("type").and_then(Value::as_str),
                        Some("function_call_output" | "custom_tool_call_output")
                    )
                })
            })
            .unwrap_or(input.len());
        input.splice(index..index, insert);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn mismatched_assistant_history_does_not_replay() {
        let mut body = json!({"input":[{"role":"assistant","content":"new"}]});
        let old = body.clone();
        restore_items(
            &mut body,
            &[
                json!({"type":"message","role":"assistant","content":[{"type":"output_text","text":"old"}]}),
                json!({"type":"function_call","call_id":"x","name":"f","arguments":"{}"}),
            ],
        );
        assert_eq!(body, old);
    }
}
pub(super) async fn clear(
    cache: &Mutex<Cache>,
    home: Option<&crate::home::HomeClient>,
    key: &Key,
    cancel: &CancellationToken,
) {
    if let Some(home) = home {
        let k = key.kv_key();
        if let Err(err) = home.kv_delete(&[&k], cancel).await {
            tracing::warn!(%err,"xAI replay delete failed");
        }
    } else {
        cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .remove(key);
    }
}

fn canonical_signature(raw: &str) -> &str {
    let raw = raw.trim();
    let raw = raw.split_once('#').map_or(raw, |(_, payload)| payload);
    raw.split('.').next().unwrap_or(raw)
}
fn visible_id(raw: &str) -> String {
    let id: String = raw
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if id.len() <= 64 {
        return id;
    }
    let hash = Sha256::digest(id.as_bytes());
    format!(
        "{}_{}",
        &id[..47],
        hash[..8]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    )
}
fn comparable(left: &str, right: &str) -> bool {
    let left = left.trim();
    let right = right.trim();
    !left.is_empty()
        && !right.is_empty()
        && (left == right
            || visible_id(left) == right
            || left == visible_id(right)
            || visible_id(left) == visible_id(right))
}

#[cfg(test)]
mod source_fixtures {
    use super::*;
    fn context() -> RequestContext {
        RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: "fixture".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            caller_scope: "".into(),
            client_key_hash: None,
            scope: Default::default(),
            requested_model: "grok-4.6".into(),
            route: "/v1/responses".into(),
            source_format: "openai-response".into(),
            target_format: "codex".into(),
            session_id: Some("must-not-be-execution".into()),
            execution_session_id: None,
            parent_session_id: None,
            translation_hooks: None,
            request_capture: None,
        }
    }
    #[test]
    fn source_session_derivation_and_caller_scope() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compat/xai/sessions.json"
        ))
        .unwrap();
        for case in fixture["cases"].as_array().unwrap() {
            let source = case["input"].clone();
            let payload = Bytes::from(source.to_string());
            let mut metadata: BTreeMap<String, Value> =
                serde_json::from_value(case["metadata"].clone()).unwrap_or_default();
            metadata.insert("api_key".into(), case["caller"].clone());
            let mut headers = HeaderMap::new();
            if let Some(values) = case["headers"].as_object() {
                for (name, values) in values {
                    headers.insert(
                        http::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                        crate::providers::xai::header(values[0].as_str().unwrap()).unwrap(),
                    );
                }
            }
            let request = ExecutionRequest {
                model: "grok-4.6(high)".into(),
                payload: payload.clone(),
                original_payload: payload,
                source_format: case["format"].as_str().unwrap().into(),
                response_format: case["format"].as_str().unwrap().into(),
                stream: false,
                operation: "generate".into(),
                method: Method::POST,
                path: "/v1/responses".into(),
                headers,
                query: Vec::new(),
                metadata,
                proxy_override: None,
            };
            let context = context();
            let key = Key::from_request(&request, &context, &source);
            assert_eq!(
                key.map(|key| key.session).unwrap_or_default(),
                case["session_key"].as_str().unwrap(),
                "{} / {}",
                case["name"],
                case["caller"]
            );
            assert_eq!(
                conversation_session(&request, &context, &source, "grok-4.6"),
                case["conversation_session"].as_str().unwrap()
            );
        }
    }
    #[test]
    fn cache_bounds_expiry_and_touch() {
        let key = Key {
            model: "grok".into(),
            session: "base".into(),
        };
        let mut cache = Cache::default();
        cache.entries.insert(
            key.clone(),
            (
                Instant::now() - TTL - Duration::from_secs(1),
                vec![json!({"type":"function_call"})],
            ),
        );
        assert!(cache.get(&key).is_none());
        for i in 0..10241 {
            let key = Key {
                model: "grok".into(),
                session: i.to_string(),
            };
            cache.set(&key, Some(vec![json!({"type":"function_call"})]));
        }
        assert_eq!(cache.entries.len(), 10241 - 128);
    }
}
