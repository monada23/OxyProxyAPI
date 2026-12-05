use super::{ClaudeState, failure, state::hash};
use crate::core::ExecutionError;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug)]
pub struct Diagnostics {
    key: String,
    generation: String,
    sequence: u64,
    pub prompt_id: String,
    pub previous_message: String,
    pub previous_request: String,
}
#[derive(Default, Serialize, Deserialize)]
#[serde(default)]
struct Entry {
    generation: String,
    started: u64,
    committed: u64,
    #[serde(default)]
    message: String,
    #[serde(default)]
    request: String,
    #[serde(default)]
    prompt: String,
}
fn storage(error: impl std::fmt::Display) -> ExecutionError {
    failure(
        http::StatusCode::SERVICE_UNAVAILABLE,
        format!("Claude continuity store unavailable: {error}"),
    )
}
fn prompt_id(value: &str) -> bool {
    value.len() == 36
        && uuid::Uuid::parse_str(value)
            .is_ok_and(|id| id.get_version_num() == 4 && id.get_variant() == uuid::Variant::RFC4122)
}
fn request_id(value: &str) -> bool {
    value.strip_prefix("req_").is_some_and(|suffix| {
        !suffix.is_empty()
            && suffix.len() <= 36
            && suffix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    })
}
pub fn tags(body: &Value) -> (String, String) {
    let system = &body["system"];
    let billing = system
        .as_str()
        .or_else(|| system.pointer("/0/text").and_then(Value::as_str))
        .unwrap_or("");
    if !billing.starts_with("x-anthropic-billing-header:") {
        return Default::default();
    }
    let extract = |name: &str| {
        billing
            .split_once(name)
            .map(|(_, tail)| tail.split(';').next().unwrap_or(""))
            .unwrap_or("")
    };
    let request = extract("cc_prev_req=");
    let prompt = extract("cc_prompt_id=");
    (
        if request_id(request) {
            request.into()
        } else {
            String::new()
        },
        if prompt_id(prompt) {
            prompt.to_ascii_lowercase()
        } else {
            String::new()
        },
    )
}
pub fn billing(body: &mut Value, previous_request: &str, prompt: &str) {
    let Some(value) = body.pointer_mut("/system/0/text") else {
        return;
    };
    let Some(text) = value
        .as_str()
        .filter(|s| s.starts_with("x-anthropic-billing-header:"))
    else {
        return;
    };
    let mut clean = String::new();
    for part in text.split_inclusive(';') {
        if !part.trim_start().starts_with("cc_prev_req=")
            && !part.trim_start().starts_with("cc_prompt_id=")
        {
            clean.push_str(part);
        }
    }
    clean.truncate(clean.trim_end().len());
    if !clean.ends_with(';') {
        clean.push(';');
    }
    if !previous_request.is_empty() {
        clean.push_str(&format!(" cc_prev_req={previous_request};"));
    }
    if !prompt.is_empty() {
        clean.push_str(&format!(" cc_prompt_id={prompt};"));
    }
    *value = json!(clean);
}
pub fn new_prompt(body: &Value) -> bool {
    if super::detection::probe(body) || super::detection::helper(body) {
        return false;
    }
    let Some(last) = body["messages"]
        .as_array()
        .and_then(|messages| messages.last())
    else {
        return true;
    };
    last["role"] == "user"
        && !last["content"]
            .as_array()
            .is_some_and(|parts| parts.iter().any(|part| part["type"] == "tool_result"))
}
impl ClaudeState {
    pub async fn begin_continuity(
        &self,
        credential: &str,
        session: &str,
        body: &Value,
        execution_metadata: bool,
        cancel: &CancellationToken,
    ) -> Result<Option<Diagnostics>, ExecutionError> {
        if credential.trim().is_empty() || session.trim().is_empty() {
            return Ok(None);
        }
        let key = format!(
            "cpa:claude:continuity:{}",
            hash(&format!("id:{}\0{}", credential.trim(), session.trim()))
        );
        let (explicit_request, explicit_prompt) = tags(body);
        loop {
            let previous = self.get(&key, cancel).await?;
            let mut entry: Entry = previous
                .as_ref()
                .map(|raw| serde_json::from_slice(raw))
                .transpose()
                .map_err(storage)?
                .unwrap_or_default();
            if entry.generation.is_empty() {
                entry.generation = uuid::Uuid::new_v4().to_string();
            }
            entry.started = entry
                .started
                .checked_add(1)
                .ok_or_else(|| storage("continuity sequence exhausted"))?;
            let new_turn = new_prompt(body);
            let active_prompt = if !explicit_prompt.is_empty() {
                explicit_prompt.clone()
            } else if new_turn || entry.prompt.is_empty() {
                uuid::Uuid::new_v4().to_string()
            } else {
                entry.prompt.clone()
            };
            let prompt = if !explicit_prompt.is_empty() {
                explicit_prompt.clone()
            } else if !entry.message.is_empty()
                && !active_prompt.is_empty()
                && (execution_metadata || !new_turn)
            {
                active_prompt
            } else if !execution_metadata {
                let text = body["messages"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|message| message["role"] == "user")
                    .map(|message| {
                        message["content"]
                            .as_str()
                            .map(str::to_owned)
                            .unwrap_or_else(|| {
                                message["content"]
                                    .as_array()
                                    .into_iter()
                                    .flatten()
                                    .filter_map(|part| part["text"].as_str())
                                    .collect::<Vec<_>>()
                                    .join("")
                            })
                    })
                    .unwrap_or_default();
                let digest = Sha256::digest(format!("cpa:prompt:{text}").as_bytes());
                let mut bytes = [0; 16];
                bytes.copy_from_slice(&digest[..16]);
                bytes[6] = (bytes[6] & 15) | 64;
                bytes[8] = (bytes[8] & 63) | 128;
                uuid::Uuid::from_bytes(bytes).to_string()
            } else {
                active_prompt
            };
            let inherit = execution_metadata || !explicit_request.is_empty();
            let state = Diagnostics {
                key: key.clone(),
                generation: entry.generation.clone(),
                sequence: entry.started,
                prompt_id: prompt,
                previous_message: if inherit {
                    entry.message.clone()
                } else {
                    String::new()
                },
                previous_request: if inherit && !entry.request.is_empty() {
                    entry.request.clone()
                } else {
                    explicit_request.clone()
                },
            };
            let raw = Bytes::from(serde_json::to_vec(&entry).map_err(storage)?);
            if self
                .cas(
                    &key,
                    previous,
                    raw.clone(),
                    Duration::from_secs(3600),
                    cancel,
                )
                .await?
            {
                self.bound_state("continuity", &key, &raw, cancel).await?;
                return Ok(Some(state));
            }
        }
    }
    pub async fn commit_continuity(
        &self,
        state: &Diagnostics,
        message: &str,
        request: &str,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        if message.trim().is_empty() {
            return Ok(());
        }
        loop {
            let Some(previous) = self.get(&state.key, cancel).await? else {
                return Ok(());
            };
            let mut entry: Entry = serde_json::from_slice(&previous).map_err(storage)?;
            if entry.generation != state.generation || state.sequence < entry.committed {
                return Ok(());
            }
            entry.committed = state.sequence;
            entry.message = message.trim().into();
            entry.request = if request_id(request.trim()) {
                request.trim().into()
            } else {
                String::new()
            };
            entry.prompt = state.prompt_id.clone();
            let raw = Bytes::from(serde_json::to_vec(&entry).map_err(storage)?);
            if self
                .cas(
                    &state.key,
                    Some(previous),
                    raw.clone(),
                    Duration::from_secs(3600),
                    cancel,
                )
                .await?
            {
                self.bound_state("continuity", &state.key, &raw, cancel)
                    .await?;
                return Ok(());
            }
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::kv::BoltStore;
    use std::sync::Arc;
    #[tokio::test]
    async fn completion_order_and_reopen_preserve_authority() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("kv.db");
        let cancel = CancellationToken::new();
        let body = json!({"messages":[{"role":"user","content":"hello"}]});
        {
            let store = ClaudeState::Local(Arc::new(BoltStore::open(&path).unwrap()));
            let older = store
                .begin_continuity("credential", "session", &body, true, &cancel)
                .await
                .unwrap()
                .unwrap();
            let newer = store
                .begin_continuity("credential", "session", &body, true, &cancel)
                .await
                .unwrap()
                .unwrap();
            store
                .commit_continuity(&newer, "msg_new", "req_123", &cancel)
                .await
                .unwrap();
            store
                .commit_continuity(&older, "msg_old", "req_old", &cancel)
                .await
                .unwrap();
        }
        let store = ClaudeState::Local(Arc::new(BoltStore::open(&path).unwrap()));
        let turn = store
            .begin_continuity(
                "credential",
                "session",
                &json!({"messages":[{"role":"user","content":[{"type":"tool_result"}]}]}),
                true,
                &cancel,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn.previous_message, "msg_new");
        assert_eq!(turn.previous_request, "req_123");
        assert!(prompt_id(&turn.prompt_id));
    }
}
