use super::{ClaudeState, state, wire};
use crate::{
    core::{CredentialSnapshot, ExecutionRequest, RequestContext},
    translate::claude::responses_tools::{
        empty_web_search_result, strip_unbacked_search_citations, web_search_restore_candidates,
    },
};
use bytes::Bytes;
use serde_json::Value;
use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    sync::{LazyLock, Mutex},
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

const DEFAULT_TTL: Duration = Duration::from_secs(86400);
const DEFAULT_LIMIT: usize = 1024;

struct Entry {
    content: Value,
    expires: Instant,
    access: u64,
}
#[derive(Default)]
struct Cache {
    entries: HashMap<String, Entry>,
    order: BTreeMap<u64, String>,
    sequence: u64,
}
// CPA's standalone cache survives executor/config reloads, but never backs Home misses.
static LOCAL: LazyLock<Mutex<Cache>> = LazyLock::new(Mutex::default);

impl Cache {
    fn remove(&mut self, key: &str) {
        if let Some(entry) = self.entries.remove(key) {
            self.order.remove(&entry.access);
        }
    }
    fn insert(&mut self, key: String, content: Value, ttl: Duration, limit: usize, now: Instant) {
        self.remove(&key);
        if self.entries.len() >= limit {
            self.entries.retain(|_, entry| now < entry.expires);
            self.order.retain(|_, key| self.entries.contains_key(key));
        }
        while self.entries.len() >= limit {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.entries.remove(&oldest);
        }
        self.sequence += 1;
        self.order.insert(self.sequence, key.clone());
        self.entries.insert(
            key,
            Entry {
                content,
                expires: now + ttl,
                access: self.sequence,
            },
        );
    }
    fn get(&mut self, key: &str, ttl: Duration, now: Instant) -> Option<Value> {
        if now >= self.entries.get(key)?.expires {
            self.remove(key);
            return None;
        }
        let entry = self.entries.get_mut(key)?;
        self.order.remove(&entry.access);
        self.sequence += 1;
        entry.access = self.sequence;
        entry.expires = now + ttl;
        self.order.insert(entry.access, key.to_owned());
        Some(entry.content.clone())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Scope {
    state: ClaudeState,
    session: String,
    ttl: Duration,
    limit: usize,
}
impl Scope {
    pub(super) fn for_request(
        config: &Value,
        state: &ClaudeState,
        request: &ExecutionRequest,
        credential: &CredentialSnapshot,
        context: &RequestContext,
    ) -> Option<Self> {
        let config = &config["client"]["codex"]["web-search-result-cache"];
        if config["enabled"] != true || request.source_format.as_ref() != "openai-response" {
            return None;
        }
        let original: Value = serde_json::from_slice(if request.original_payload.is_empty() {
            &request.payload
        } else {
            &request.original_payload
        })
        .ok()?;
        let session = context
            .execution_session_id
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .or_else(|| {
                request
                    .metadata
                    .get("execution_session_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
            })
            .map(|value| format!("execution:{value}"))
            .or_else(|| payload_session(&original))
            .or_else(|| {
                if request.original_payload.is_empty()
                    || request.payload == request.original_payload
                {
                    return None;
                }
                serde_json::from_slice::<Value>(&request.payload)
                    .ok()
                    .as_ref()
                    .and_then(payload_session)
            })
            .or_else(|| header(request, "x-codex-turn-metadata").and_then(turn_session))
            .or_else(|| header(request, "x-codex-window-id").map(|value| format!("window:{value}")))
            .or_else(|| {
                header(request, "session_id")
                    .or_else(|| header(request, "session-id"))
                    .map(|value| format!("session-id:{value}"))
            })
            .or_else(|| {
                header(request, "conversation_id").map(|value| format!("conversation_id:{value}"))
            })?;
        let session = if session.starts_with("execution:") {
            session
        } else {
            let hash = context.client_key_hash?;
            let caller: String = hash[..8].iter().map(|byte| format!("{byte:02x}")).collect();
            format!("caller:{caller}:{session}")
        };
        let identity = if !credential.id.trim().is_empty() {
            Cow::Borrowed(credential.id.trim())
        } else if !credential.auth_index.trim().is_empty() {
            Cow::Owned(format!("auth-index|{}", credential.auth_index.trim()))
        } else if !credential.file_name.trim().is_empty() {
            Cow::Owned(format!("auth-file|{}", credential.file_name.trim()))
        } else if !wire::token(credential).trim().is_empty() {
            Cow::Borrowed(wire::token(credential).trim())
        } else {
            Cow::Borrowed(wire::attr(credential, "base_url").trim())
        };
        let session = if identity.is_empty() {
            session
        } else {
            format!("claude:{}:{session}", &state::hash(&identity)[..16])
        };
        let ttl = config["ttl"]
            .as_str()
            .and_then(|raw| {
                let raw = raw.trim();
                raw.parse::<u64>()
                    .ok()
                    .and_then(|seconds| seconds.checked_mul(1_000_000_000))
                    .or_else(|| {
                        crate::runtime::cli::parse_duration(raw)
                            .and_then(|nanos| u64::try_from(nanos).ok())
                    })
            })
            .or_else(|| {
                config["ttl"]
                    .as_u64()
                    .and_then(|seconds| seconds.checked_mul(1_000_000_000))
            })
            .filter(|nanos| *nanos > 0)
            .map(Duration::from_nanos)
            .unwrap_or(DEFAULT_TTL);
        let limit = config["limit"]
            .as_u64()
            .and_then(|limit| usize::try_from(limit).ok())
            .filter(|limit| *limit > 0)
            .unwrap_or(DEFAULT_LIMIT);
        Some(Self {
            state: state.clone(),
            session,
            ttl,
            limit,
        })
    }

    fn key(&self, tool_use_id: &str) -> Option<String> {
        let tool_use_id = tool_use_id.trim();
        if tool_use_id.is_empty() {
            return None;
        }
        Some(format!(
            "cpa:claude:web-search-result:{}",
            state::hash(&format!("{}\0{tool_use_id}", self.session))
        ))
    }

    async fn lookup(&self, tool_use_id: &str, cancel: &CancellationToken) -> Option<Value> {
        let key = self.key(tool_use_id)?;
        if !matches!(self.state, ClaudeState::Home(_)) {
            return LOCAL.lock().unwrap_or_else(|error| error.into_inner()).get(
                &key,
                self.ttl,
                Instant::now(),
            );
        }
        let raw = self.state.get(&key, cancel).await.ok()??;
        let content = serde_json::from_slice(&raw).ok()?;
        let _ = self.state.expire(&key, self.ttl, cancel).await;
        Some(content)
    }

    async fn record(&self, block: &Value, cancel: &CancellationToken) {
        if block["type"] != "web_search_tool_result" || empty_web_search_result(&block["content"]) {
            return;
        }
        let Some(key) = block["tool_use_id"].as_str().and_then(|id| self.key(id)) else {
            return;
        };
        if !matches!(self.state, ClaudeState::Home(_)) {
            LOCAL
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .insert(
                    key,
                    block["content"].clone(),
                    self.ttl,
                    self.limit,
                    Instant::now(),
                );
        } else {
            let Ok(raw) = serde_json::to_vec(&block["content"]) else {
                return;
            };
            let _ = self
                .state
                .set(&key, Bytes::from(raw), self.ttl, false, cancel)
                .await;
        }
    }

    pub(super) async fn record_data(&self, data: &[u8], cancel: &CancellationToken) {
        if !data
            .windows(b"web_search_tool_result".len())
            .any(|value| value == b"web_search_tool_result")
        {
            return;
        }
        if let Ok(message) = serde_json::from_slice::<Value>(data) {
            if let Some(content) = message["content"].as_array() {
                for block in content {
                    self.record(block, cancel).await;
                }
            } else if message["type"] == "content_block_start" {
                self.record(&message["content_block"], cancel).await;
            }
            return;
        }
        let mut decoder = crate::translate::claude::SseDecoder::default();
        decoder.push(data);
        while let Some(frame) = decoder.next_frame().or_else(|| decoder.finish()) {
            let Ok(event) =
                serde_json::from_slice::<Value>(&crate::translate::claude::event_data(&frame))
            else {
                continue;
            };
            if event["type"] == "content_block_start" {
                self.record(&event["content_block"], cancel).await;
            }
        }
    }

    pub(super) async fn hydrate_request(
        &self,
        request: &mut ExecutionRequest,
        cancel: &CancellationToken,
    ) {
        let Ok(mut body) = serde_json::from_slice::<Value>(&request.payload) else {
            return;
        };
        let Some(items) = body["input"].as_array_mut() else {
            return;
        };
        let candidates = web_search_restore_candidates(items);
        let mut changed = false;
        for (index, id) in candidates {
            if let Some(content) = self.lookup(&id, cancel).await {
                items[index]["results"] = content;
                changed = true;
            }
        }
        if changed {
            if request.original_payload.is_empty() {
                request.original_payload = request.payload.clone();
            }
            request.payload = Bytes::from(body.to_string());
        }
    }
}

pub(super) async fn restore(body: &mut Value, scope: Option<&Scope>, cancel: &CancellationToken) {
    if let Some(scope) = scope {
        if let Some(messages) = body["messages"].as_array_mut() {
            for message in messages {
                if message["role"] != "assistant" {
                    continue;
                }
                if let Some(parts) = message["content"].as_array_mut() {
                    for part in parts {
                        if part["type"] == "web_search_tool_result"
                            && empty_web_search_result(&part["content"])
                        {
                            if let Some(id) = part["tool_use_id"].as_str() {
                                if let Some(content) = scope.lookup(id, cancel).await {
                                    part["content"] = content;
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    strip_unbacked_search_citations(body);
}

fn header<'a>(request: &'a ExecutionRequest, name: &str) -> Option<&'a str> {
    request
        .headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
}
fn turn_session(raw: &str) -> Option<String> {
    let body: Value = serde_json::from_str(raw).ok()?;
    [
        ("prompt_cache_key", "prompt-cache"),
        ("window_id", "window"),
    ]
    .into_iter()
    .find_map(|(key, prefix)| {
        body[key]
            .as_str()
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| format!("{prefix}:{value}"))
    })
}
fn payload_session(body: &Value) -> Option<String> {
    [
        ("/prompt_cache_key", "prompt-cache"),
        ("/client_metadata/x-codex-window-id", "window"),
    ]
    .into_iter()
    .find_map(|(key, prefix)| {
        body.pointer(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| format!("{prefix}:{value}"))
    })
    .or_else(|| {
        body.pointer("/client_metadata/x-codex-turn-metadata")
            .and_then(Value::as_str)
            .and_then(turn_session)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn home_search_restoration_uses_only_its_authority() {
        let transport =
            std::sync::Arc::new(crate::transport::Transport::new(Default::default()).unwrap());
        let home = crate::home::HomeClient::new(
            crate::home::HomeConfig::new("127.0.0.1:9".into()),
            transport,
        );
        home.close();
        let scope = Scope {
            state: ClaudeState::Home(home),
            session: uuid::Uuid::new_v4().to_string(),
            ttl: DEFAULT_TTL,
            limit: DEFAULT_LIMIT,
        };
        let key = scope.key("srvtoolu_search").unwrap();
        LOCAL.lock().unwrap().insert(
            key.clone(),
            json!([{"type":"web_search_result","encrypted_content":"standalone-result"}]),
            DEFAULT_TTL,
            DEFAULT_LIMIT,
            Instant::now(),
        );
        let mut body = json!({"messages":[{"role":"assistant","content":[
            {"type":"server_tool_use","id":"srvtoolu_search","name":"web_search","input":{"query":"q"}},
            {"type":"web_search_tool_result","tool_use_id":"srvtoolu_search","content":[]}
        ]}]});
        restore(&mut body, Some(&scope), &CancellationToken::new()).await;
        assert_eq!(body["messages"][0]["content"][1]["content"], json!([]));
        LOCAL.lock().unwrap().remove(&key);
    }

    #[tokio::test]
    async fn multiline_search_events_restore_native_results() {
        let directory = tempfile::tempdir().unwrap();
        let scope = Scope {
            state: ClaudeState::Local(std::sync::Arc::new(
                crate::runtime::kv::BoltStore::open(&directory.path().join("kv.db")).unwrap(),
            )),
            session: uuid::Uuid::new_v4().to_string(),
            ttl: DEFAULT_TTL,
            limit: DEFAULT_LIMIT,
        };
        let cancel = CancellationToken::new();
        scope.record_data(b"event: content_block_start\ndata: {\ndata: \"type\":\"content_block_start\",\"content_block\":{\"type\":\"web_search_tool_result\",\"tool_use_id\":\"srvtoolu_search\",\"content\":[{\"type\":\"web_search_result\",\"encrypted_content\":\"opaque\"}]}}\n\n", &cancel).await;
        let mut body = json!({"messages":[{"role":"assistant","content":[{"type":"web_search_tool_result","tool_use_id":"srvtoolu_search","content":[]}]}]});
        restore(&mut body, Some(&scope), &cancel).await;
        assert_eq!(
            body["messages"][0]["content"][0]["content"][0]["encrypted_content"],
            "opaque"
        );
        LOCAL
            .lock()
            .unwrap()
            .remove(&scope.key("srvtoolu_search").unwrap());
    }

    #[test]
    fn lru_slides_expiry_and_purges_expired_before_live_entries() {
        let mut cache = Cache::default();
        let start = Instant::now();
        let ttl = Duration::from_secs(10);
        cache.insert("a".into(), json!(["a"]), ttl, 2, start);
        cache.insert("b".into(), json!(["b"]), Duration::from_secs(3), 2, start);
        assert_eq!(
            cache.get("a", ttl, start + Duration::from_secs(2)),
            Some(json!(["a"]))
        );
        cache.insert(
            "c".into(),
            json!(["c"]),
            ttl,
            2,
            start + Duration::from_secs(4),
        );
        assert!(
            cache
                .get("b", ttl, start + Duration::from_secs(4))
                .is_none()
        );
        assert!(
            cache
                .get("a", ttl, start + Duration::from_secs(11))
                .is_some()
        );
        cache.insert(
            "d".into(),
            json!(["d"]),
            ttl,
            2,
            start + Duration::from_secs(11),
        );
        assert!(
            cache
                .get("c", ttl, start + Duration::from_secs(11))
                .is_none()
        );
        assert!(
            cache
                .get("a", ttl, start + Duration::from_secs(22))
                .is_none()
        );
    }
}
