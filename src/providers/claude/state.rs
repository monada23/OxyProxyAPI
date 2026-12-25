use super::failure;
use crate::{
    core::ExecutionError,
    home::HomeClient,
    runtime::kv::{BoltStore, KvStoreHandle, SetOptions},
};
use bytes::Bytes;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;
#[derive(Clone)]
pub enum ClaudeState {
    Local(Arc<BoltStore>),
    Home(Arc<HomeClient>),
    Managed(KvStoreHandle),
}
impl std::fmt::Debug for ClaudeState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Local(_) => "ClaudeState::Local",
            Self::Home(_) => "ClaudeState::Home",
            Self::Managed(_) => "ClaudeState::Managed",
        })
    }
}
fn storage(error: impl std::fmt::Display) -> ExecutionError {
    failure(
        http::StatusCode::SERVICE_UNAVAILABLE,
        format!("Claude state store unavailable: {error}"),
    )
}
impl ClaudeState {
    fn local(&self) -> Result<Option<Arc<BoltStore>>, ExecutionError> {
        match self {
            Self::Local(store) => Ok(Some(store.clone())),
            Self::Managed(handle) => handle.current().map(Some).map_err(storage),
            Self::Home(_) => Ok(None),
        }
    }

    pub async fn get(
        &self,
        key: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<Bytes>, ExecutionError> {
        match self {
            Self::Local(_) | Self::Managed(_) => {
                let store = self.local()?.expect("local Claude state");
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || {
                    store.get(&key).map(|value| value.map(Bytes::from))
                })
                .await
                .map_err(storage)?
                .map_err(storage)
            }
            Self::Home(client) => client.kv_get(key, cancel).await.map_err(storage),
        }
    }
    pub async fn set(
        &self,
        key: &str,
        value: Bytes,
        ttl: Duration,
        nx: bool,
        cancel: &CancellationToken,
    ) -> Result<bool, ExecutionError> {
        let options = SetOptions {
            ex: ttl,
            nx,
            ..Default::default()
        };
        match self {
            Self::Local(_) | Self::Managed(_) => {
                let store = self.local()?.expect("local Claude state");
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || store.set(&key, &value, options))
                    .await
                    .map_err(storage)?
                    .map_err(storage)
            }
            Self::Home(client) => client
                .kv_set(key, &value, options, cancel)
                .await
                .map_err(storage),
        }
    }
    pub async fn cas(
        &self,
        key: &str,
        expected: Option<Bytes>,
        value: Bytes,
        ttl: Duration,
        cancel: &CancellationToken,
    ) -> Result<bool, ExecutionError> {
        match self {
            Self::Local(_) | Self::Managed(_) => {
                let store = self.local()?.expect("local Claude state");
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || {
                    store.compare_and_swap(&key, expected.as_deref(), &value, ttl)
                })
                .await
                .map_err(storage)?
                .map_err(storage)
            }
            Self::Home(client) => client
                .kv_cas(key, expected.as_deref(), &value, ttl, cancel)
                .await
                .map_err(storage),
        }
    }
    pub async fn expire(
        &self,
        key: &str,
        ttl: Duration,
        cancel: &CancellationToken,
    ) -> Result<bool, ExecutionError> {
        match self {
            Self::Local(_) | Self::Managed(_) => {
                let store = self.local()?.expect("local Claude state");
                let key = key.to_owned();
                tokio::task::spawn_blocking(move || store.expire(&key, Some(ttl)))
                    .await
                    .map_err(storage)?
                    .map_err(storage)
            }
            Self::Home(client) => client.kv_expire(key, ttl, cancel).await.map_err(storage),
        }
    }
    pub async fn pin_date(
        &self,
        session: &str,
        date: &str,
        cancel: &CancellationToken,
    ) -> Result<String, ExecutionError> {
        let key = format!("cpa:claude:session-date-pin:{}", hash(session));
        let previous = self.get(&key, cancel).await?;
        if let Some(raw) = &previous {
            if let Ok(date) = std::str::from_utf8(raw) {
                if chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok() {
                    return Ok(date.to_owned());
                }
            }
        }
        if self
            .cas(
                &key,
                previous,
                Bytes::copy_from_slice(date.as_bytes()),
                Duration::ZERO,
                cancel,
            )
            .await?
        {
            return Ok(date.to_owned());
        }
        let raw = self
            .get(&key, cancel)
            .await?
            .ok_or_else(|| storage("date pin vanished after concurrent write"))?;
        let pinned = std::str::from_utf8(&raw).map_err(storage)?;
        chrono::NaiveDate::parse_from_str(pinned, "%Y-%m-%d").map_err(storage)?;
        Ok(pinned.to_owned())
    }
    pub async fn bind_thread(
        &self,
        scope: &str,
        body: &Value,
        betas: &str,
        policy: &str,
        payload_configured: bool,
        body_betas: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<ThreadProfile>, ExecutionError> {
        if !body["thread"].is_object() {
            return Ok(None);
        }
        let mut profile = ThreadProfile {
            scope: scope.into(),
            betas: betas.into(),
            policy: policy.into(),
            body_betas: body_betas.into(),
            aliases: None,
        };
        if let Some(previous) = body
            .pointer("/thread/previous_message_id")
            .and_then(Value::as_str)
            .filter(|v| !v.is_empty())
        {
            let key = thread_key(scope, previous);
            let raw = self.get(&key, cancel).await?.ok_or_else(thread_conflict)?;
            let raw = std::str::from_utf8(&raw).map_err(|_| thread_conflict())?;
            let (previous_policy, rest) = raw.split_once('\n').ok_or_else(thread_conflict)?;
            let (previous_body, previous_betas) =
                rest.split_once('\n').ok_or_else(thread_conflict)?;
            let (previous_betas, aliases) = previous_betas
                .split_once('\n')
                .map_or((previous_betas, None), |(betas, aliases)| {
                    (betas, Some(aliases))
                });
            profile.aliases = aliases
                .map(serde_json::from_str)
                .transpose()
                .map_err(|_| thread_conflict())?;
            if previous_betas.contains(['\r', '\n'])
                || previous_body.contains(['\r', '\n'])
                || (previous_policy != policy && previous_betas != betas)
                || (payload_configured
                    && (previous_body
                        .split(',')
                        .filter(|s| !s.is_empty())
                        .any(|b| !betas.split(',').any(|v| v == b))
                        || body_betas
                            .split(',')
                            .filter(|s| !s.is_empty())
                            .any(|b| !previous_betas.split(',').any(|v| v == b))))
            {
                return Err(thread_conflict());
            }
            profile.betas = previous_betas.into();
            profile.policy = previous_policy.into();
            profile.body_betas = previous_body.into();
        }
        for (beta, needed) in [
            ("fast-mode-2026-02-01", body["speed"] == "fast"),
            (
                "thinking-binding-controls-2026-08-01",
                body.pointer("/thinking/block_binding").is_some(),
            ),
            (
                "advisor-tool-2026-03-01",
                body["tools"].as_array().is_some_and(|tools| {
                    tools.iter().any(|t| {
                        t["type"]
                            .as_str()
                            .is_some_and(|s| s.starts_with("advisor_"))
                    })
                }),
            ),
        ] {
            if needed && !profile.betas.split(',').any(|v| v == beta) {
                return Err(thread_conflict());
            }
        }
        Ok(Some(profile))
    }
    pub async fn commit_thread(
        &self,
        profile: &ThreadProfile,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        if !id.is_empty() {
            let mut raw = format!(
                "{}\n{}\n{}",
                profile.policy, profile.body_betas, profile.betas
            );
            if let Some(aliases) = &profile.aliases {
                raw.push('\n');
                raw.push_str(&serde_json::to_string(aliases).map_err(storage)?);
            }
            self.set(
                &thread_key(&profile.scope, id),
                Bytes::from(raw),
                Duration::from_secs(86400),
                true,
                cancel,
            )
            .await?;
        }
        Ok(())
    }
    pub async fn advisor_owner(
        &self,
        id: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<String>, ExecutionError> {
        let key = advisor_key(id);
        let Some(raw) = self.get(&key, cancel).await? else {
            return Ok(None);
        };
        let owner = std::str::from_utf8(&raw).map_err(storage)?.to_owned();
        self.cas(
            &key,
            Some(raw.clone()),
            raw,
            Duration::from_secs(86400),
            cancel,
        )
        .await?;
        Ok(Some(owner))
    }
    pub async fn remember_advisor(
        &self,
        id: &str,
        owner: &str,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        if !id.is_empty() {
            self.set(
                &advisor_key(id),
                Bytes::copy_from_slice(owner.as_bytes()),
                Duration::from_secs(86400),
                true,
                cancel,
            )
            .await?;
        }
        Ok(())
    }
    pub async fn strip_advisors(
        &self,
        body: &mut Value,
        owner: &str,
        cancel: &CancellationToken,
    ) -> Result<Vec<String>, ExecutionError> {
        let mut ids = std::collections::HashSet::new();
        let mut ordinary = std::collections::HashSet::new();
        for message in body["messages"].as_array().into_iter().flatten() {
            let content = &message["content"];
            if let Some(parts) = content.as_array() {
                for part in parts {
                    if part["type"] == "tool_use" {
                        if let Some(id) = part["id"].as_str() {
                            ordinary.insert(id.trim().to_owned());
                        }
                    }
                    if let Some(id) = advisor_id(part) {
                        ids.insert(id.trim().to_owned());
                    }
                }
            } else if let Some(id) = advisor_id(content) {
                ids.insert(id.trim().to_owned());
            }
        }
        let mut foreign = std::collections::HashSet::new();
        let mut unknown = Vec::new();
        for id in ids {
            if id.is_empty() {
                continue;
            }
            match self.advisor_owner(&id, cancel).await? {
                Some(recorded) if recorded != owner => {
                    foreign.insert(id);
                }
                None => unknown.push(id),
                _ => {}
            }
        }
        if let Some(messages) = body["messages"].as_array_mut() {
            messages.retain_mut(|message| {
                let content = &mut message["content"];
                if let Some(parts) = content.as_array_mut() {
                    parts.retain_mut(|part| {
                        let Some(id) = advisor_id(part).map(|s| s.trim().to_owned()) else {
                            return true;
                        };
                        if !foreign.contains(&id) {
                            return true;
                        }
                        if part["type"] != "tool_result" || !ordinary.contains(&id) {
                            return false;
                        }
                        if let Some(inner) = part["content"].as_array_mut() {
                            inner.retain(|p| p["type"] != "advisor_redacted_result");
                            if inner.is_empty() {
                                part["content"] = json!("");
                            }
                        } else {
                            part["content"] = json!("");
                        }
                        true
                    });
                    !parts.is_empty()
                } else {
                    advisor_id(content).is_none_or(|id| !foreign.contains(id.trim()))
                }
            });
        }
        Ok(unknown)
    }
}
#[derive(Clone, Debug)]
pub struct ThreadProfile {
    pub scope: String,
    pub betas: String,
    pub policy: String,
    pub body_betas: String,
    pub aliases: Option<std::collections::BTreeMap<String, String>>,
}
#[derive(Clone, Debug)]
pub struct ReplaySnapshot {
    pub key: String,
    pub raw: Option<Bytes>,
    pub contents: Vec<Value>,
}
#[derive(Clone, Debug, Default)]
pub struct PreparedState {
    pub thread: Option<ThreadProfile>,
    pub advisor_unknown_ids: Vec<String>,
    pub owner: String,
    pub aliases: std::collections::BTreeMap<String, String>,
    pub replay: Option<ReplaySnapshot>,
    pub replay_applied: bool,
    pub local_count: bool,
    pub diagnostics: Option<super::diagnostics::Diagnostics>,
    pub tool_search: bool,
    pub compact: bool,
    pub response_model: Option<std::sync::Arc<str>>,
    pub(crate) web_search: Option<super::search_history::Scope>,
}
pub fn hash(value: &str) -> String {
    format!("{:x}", Sha256::digest(value.as_bytes()))
}
fn thread_key(scope: &str, id: &str) -> String {
    format!("claude:thread-beta:v1:{}:{}", hash(scope), hash(id))
}
fn advisor_key(id: &str) -> String {
    format!("claude:advisor-auth:v1:{}:{}", hash("claude"), hash(id))
}
pub fn advisor_id(block: &Value) -> Option<&str> {
    match block["type"].as_str().unwrap_or("") {
        "server_tool_use" if block["name"] == "advisor" => block["id"].as_str(),
        "advisor_tool_result" | "advisor_redacted_result" => block["tool_use_id"].as_str(),
        "tool_result"
            if block["content"]["type"] == "advisor_redacted_result"
                || block["content"].as_array().is_some_and(|parts| {
                    parts.iter().any(|p| p["type"] == "advisor_redacted_result")
                }) =>
        {
            block["tool_use_id"].as_str()
        }
        _ => None,
    }
    .filter(|s| !s.is_empty())
}
fn thread_conflict() -> ExecutionError {
    failure(
        http::StatusCode::CONFLICT,
        "The Thread beta profile conflicts with the current header policy or cannot be reconstructed. Replay the full conversation with thread create.",
    )
}
impl ClaudeState {
    pub async fn replay_snapshot(
        &self,
        family: &str,
        session: &str,
        cancel: &CancellationToken,
    ) -> Result<ReplaySnapshot, ExecutionError> {
        let key = format!(
            "cpa:claude:thinking-replay:{}:{}",
            hash(family.trim()),
            hash(session.trim())
        );
        let raw = loop {
            if let Some(raw) = self.get(&key, cancel).await? {
                break Some(raw);
            }
            let reserved =
                Bytes::from(json!({"generation":uuid::Uuid::new_v4(),"deleted":true}).to_string());
            if self
                .cas(
                    &key,
                    None,
                    reserved.clone(),
                    Duration::from_secs(3600),
                    cancel,
                )
                .await?
            {
                break Some(reserved);
            }
        };
        if let Some(raw) = &raw {
            if matches!(self, Self::Local(_) | Self::Managed(_)) {
                self.bound_state("replay", &key, raw, cancel).await?;
            }
            self.cas(
                &key,
                Some(raw.clone()),
                raw.clone(),
                Duration::from_secs(3600),
                cancel,
            )
            .await?;
        }
        let value: Value = serde_json::from_slice(raw.as_ref().unwrap()).map_err(storage)?;
        if raw.as_ref().unwrap().len() > (8 << 20) + 1024
            || value["generation"]
                .as_str()
                .is_none_or(|s| s.trim().is_empty())
        {
            return Err(storage("invalid Claude thinking replay content"));
        }
        let contents = if value["deleted"] == true {
            Vec::new()
        } else {
            let contents = value["contents"]
                .as_array()
                .ok_or_else(|| storage("invalid Claude thinking replay content"))?;
            if contents.is_empty()
                || contents.len() > 64
                || contents.iter().any(|content| {
                    !content
                        .as_array()
                        .is_some_and(|parts| !parts.is_empty() && parts.len() <= 512)
                })
            {
                return Err(storage("invalid Claude thinking replay content"));
            }
            contents.clone()
        };
        Ok(ReplaySnapshot { key, raw, contents })
    }
    pub async fn replay_commit(
        &self,
        snapshot: &ReplaySnapshot,
        content: Value,
        cancel: &CancellationToken,
    ) -> Result<bool, ExecutionError> {
        let replayable = content.as_array().is_some_and(|parts| {
            !parts.is_empty()
                && parts.len() <= 512
                && parts.iter().any(|p| {
                    p["type"] == "thinking"
                        && p["signature"]
                            .as_str()
                            .is_some_and(|s| !s.trim().is_empty())
                })
                && parts.iter().any(|p| {
                    p["type"] == "tool_use"
                        && p["id"].as_str().is_some_and(|s| !s.trim().is_empty())
                })
        });
        if !replayable {
            return self.replay_clear(snapshot, cancel).await;
        }
        if serde_json::to_vec(&content).map_err(storage)?.len() > 8 << 20 {
            return Ok(false);
        }
        let mut contents = snapshot.contents.clone();
        if !contents.contains(&content) {
            contents.push(content);
        }
        while contents.len() > 64
            || contents
                .iter()
                .try_fold(0usize, |size, content| {
                    serde_json::to_vec(content).map(|raw| size + raw.len())
                })
                .map_err(storage)?
                > 8 << 20
        {
            contents.remove(0);
        }
        let raw =
            Bytes::from(json!({"generation":uuid::Uuid::new_v4(),"contents":contents}).to_string());
        let committed = self
            .cas(
                &snapshot.key,
                snapshot.raw.clone(),
                raw.clone(),
                Duration::from_secs(3600),
                cancel,
            )
            .await?;
        if committed && matches!(self, Self::Local(_) | Self::Managed(_)) {
            self.bound_state("replay", &snapshot.key, &raw, cancel)
                .await?;
        }
        Ok(committed)
    }
    pub async fn replay_clear(
        &self,
        snapshot: &ReplaySnapshot,
        cancel: &CancellationToken,
    ) -> Result<bool, ExecutionError> {
        self.cas(
            &snapshot.key,
            snapshot.raw.clone(),
            Bytes::from(json!({"generation":uuid::Uuid::new_v4(),"deleted":true}).to_string()),
            Duration::from_secs(3600),
            cancel,
        )
        .await
    }
    pub fn restore_replay(body: &mut Value, snapshot: &ReplaySnapshot) -> bool {
        let Some(messages) = body["messages"].as_array_mut() else {
            return false;
        };
        let mut restored = false;
        for cached in &snapshot.contents {
            let Some(parts) = cached.as_array() else {
                continue;
            };
            let non_thinking: Vec<_> = parts
                .iter()
                .filter(|p| !matches!(p["type"].as_str(), Some("thinking" | "redacted_thinking")))
                .collect();
            if !non_thinking.iter().any(|p| {
                p["type"] == "tool_use" && p["id"].as_str().is_some_and(|s| !s.trim().is_empty())
            }) {
                continue;
            }
            for message in messages.iter_mut().rev() {
                if !message["role"]
                    .as_str()
                    .is_some_and(|r| r.trim().eq_ignore_ascii_case("assistant"))
                {
                    continue;
                }
                if message["content"] == *cached {
                    break;
                }
                let Some(current) = message["content"].as_array() else {
                    continue;
                };
                if current
                    .iter()
                    .any(|p| matches!(p["type"].as_str(), Some("thinking" | "redacted_thinking")))
                {
                    continue;
                }
                if current.iter().collect::<Vec<_>>() == non_thinking {
                    message["content"] = cached.clone();
                    restored = true;
                    break;
                }
            }
        }
        restored
    }
}
#[derive(serde::Serialize, serde::Deserialize)]
struct CacheIndexEntry {
    key: String,
    digest: String,
    bytes: usize,
    access: i64,
}
impl ClaudeState {
    // The index holds sizes and generations only; all content stays in the runtime-owned KV.
    pub(super) async fn bound_state(
        &self,
        family: &str,
        key: &str,
        raw: &Bytes,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        let (maximum_entries, batch, maximum_bytes) = if family == "replay" {
            (10240, 128, 256 << 20)
        } else {
            (4096, 256, usize::MAX)
        };
        let index_key = format!("cpa:claude:{family}:bounds:v1");
        loop {
            let previous = self.get(&index_key, cancel).await?;
            let mut index: Vec<CacheIndexEntry> = previous
                .as_ref()
                .map(|raw| serde_json::from_slice(raw))
                .transpose()
                .map_err(storage)?
                .unwrap_or_default();
            let now = chrono::Utc::now().timestamp_micros();
            index.retain(|entry| {
                entry.key != key && now.saturating_sub(entry.access) <= 3_600_000_000
            });
            index.push(CacheIndexEntry {
                key: key.into(),
                digest: hash_bytes(raw),
                bytes: raw.len(),
                access: now,
            });
            let mut evicted = Vec::new();
            let mut total: usize = index.iter().map(|entry| entry.bytes).sum();
            while index.len() > maximum_entries || total > maximum_bytes {
                index.sort_unstable_by_key(|entry| entry.access);
                let count = batch.min(index.len());
                for entry in index.drain(..count) {
                    total -= entry.bytes;
                    evicted.push(entry);
                }
            }
            if !self
                .cas(
                    &index_key,
                    previous,
                    Bytes::from(serde_json::to_vec(&index).map_err(storage)?),
                    Duration::from_secs(3600),
                    cancel,
                )
                .await?
            {
                continue;
            }
            for entry in evicted {
                if let Some(current) = self.get(&entry.key, cancel).await? {
                    if hash_bytes(&current) == entry.digest {
                        self.cas(
                            &entry.key,
                            Some(current),
                            Bytes::from(
                                json!({"generation":uuid::Uuid::new_v4(),"deleted":true})
                                    .to_string(),
                            ),
                            Duration::from_secs(3600),
                            cancel,
                        )
                        .await?;
                    }
                }
            }
            return Ok(());
        }
    }
}
fn hash_bytes(value: &[u8]) -> String {
    format!("{:x}", Sha256::digest(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn durable_date_thread_and_advisor_survive_reopen() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("kv.db");
        let cancel = CancellationToken::new();
        {
            let store = ClaudeState::Local(Arc::new(BoltStore::open(&path).unwrap()));
            assert_eq!(
                store
                    .pin_date("session", "2026-12-03", &cancel)
                    .await
                    .unwrap(),
                "2026-12-03"
            );
            let profile = ThreadProfile {
                scope: "scope".into(),
                betas: "one,two".into(),
                policy: "policy".into(),
                body_betas: "two".into(),
                aliases: None,
            };
            store
                .commit_thread(&profile, "msg_1", &cancel)
                .await
                .unwrap();
            store
                .remember_advisor("tool_1", "credential-a", &cancel)
                .await
                .unwrap();
            store
                .remember_advisor("tool_1", "credential-b", &cancel)
                .await
                .unwrap();
        }
        let store = ClaudeState::Local(Arc::new(BoltStore::open(&path).unwrap()));
        assert_eq!(
            store
                .pin_date("session", "2026-12-04", &cancel)
                .await
                .unwrap(),
            "2026-12-03"
        );
        assert_eq!(
            store
                .advisor_owner("tool_1", &cancel)
                .await
                .unwrap()
                .as_deref(),
            Some("credential-a")
        );
        let body = json!({"thread":{"previous_message_id":"msg_1"}});
        let profile = store
            .bind_thread("scope", &body, "three", "policy", false, "", &cancel)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(profile.betas, "one,two");
        assert!(profile.aliases.is_none());
        assert!(
            store
                .bind_thread("scope", &body, "three", "changed", false, "", &cancel)
                .await
                .is_err()
        );
    }
    #[tokio::test]
    async fn replay_cas_rejects_late_completion() {
        let directory = tempfile::tempdir().unwrap();
        let store = ClaudeState::Local(Arc::new(
            BoltStore::open(&directory.path().join("kv.db")).unwrap(),
        ));
        let cancel = CancellationToken::new();
        let first = store
            .replay_snapshot("family", "session", &cancel)
            .await
            .unwrap();
        let second = store
            .replay_snapshot("family", "session", &cancel)
            .await
            .unwrap();
        assert!(
            store
                .replay_commit(&first, json!([{"type":"thinking","thinking":"first","signature":"signed"},{"type":"tool_use","id":"call_1","name":"read","input":{}}]), &cancel)
                .await
                .unwrap()
        );
        assert!(
            !store
                .replay_commit(&second, json!([{"type":"text","text":"late"}]), &cancel)
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .replay_snapshot("family", "session", &cancel)
                .await
                .unwrap()
                .contents,
            json!([[{"type":"thinking","thinking":"first","signature":"signed"},{"type":"tool_use","id":"call_1","name":"read","input":{}}]])
                .as_array()
                .unwrap()
                .clone()
        );
    }
}

#[cfg(test)]
mod advisor_tests {
    use super::*;
    #[tokio::test]
    async fn foreign_nested_advisor_does_not_destroy_ordinary_tool_output() {
        let directory = tempfile::tempdir().unwrap();
        let store = ClaudeState::Local(Arc::new(
            BoltStore::open(&directory.path().join("kv.db")).unwrap(),
        ));
        let cancel = CancellationToken::new();
        store
            .remember_advisor("shared", "foreign", &cancel)
            .await
            .unwrap();
        let mut body = json!({"messages":[{"role":"assistant","content":[{"type":"tool_use","id":"shared","name":"ordinary","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"shared","content":[{"type":"text","text":"keep"},{"type":"advisor_redacted_result","data":"secret"}]}]}]});
        assert!(
            store
                .strip_advisors(&mut body, "current", &cancel)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            body["messages"][1]["content"][0]["content"],
            json!([{"type":"text","text":"keep"}])
        );
    }
}

#[cfg(test)]
mod bounds_and_home_tests {
    use super::*;
    use crate::{
        home::{
            HomeConfig,
            resp::{Connection, Frame},
        },
        transport::{Transport, TransportConfig},
    };
    use std::collections::HashMap;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn aggregate_eviction_clears_content_and_fences_old_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let store = ClaudeState::Local(Arc::new(
            BoltStore::open(&directory.path().join("kv.db")).unwrap(),
        ));
        let cancel = CancellationToken::new();
        let snapshot = store
            .replay_snapshot("family", "victim", &cancel)
            .await
            .unwrap();
        let raw = snapshot.raw.as_ref().unwrap();
        let now = chrono::Utc::now().timestamp_micros();
        let mut index: Vec<_> = (0..10240)
            .map(|i| CacheIndexEntry {
                key: format!("expired-candidate-{i}"),
                digest: String::new(),
                bytes: 0,
                access: now,
            })
            .collect();
        index[0] = CacheIndexEntry {
            key: snapshot.key.clone(),
            digest: hash_bytes(raw),
            bytes: raw.len(),
            access: now - 1,
        };
        store
            .set(
                "cpa:claude:replay:bounds:v1",
                Bytes::from(serde_json::to_vec(&index).unwrap()),
                Duration::from_secs(3600),
                false,
                &cancel,
            )
            .await
            .unwrap();
        store
            .replay_snapshot("family", "new", &cancel)
            .await
            .unwrap();
        assert!(!store.replay_commit(&snapshot, json!([{"type":"thinking","thinking":"late","signature":"sig"},{"type":"tool_use","id":"call_1","name":"read","input":{}}]), &cancel).await.unwrap());
        let current = store
            .replay_snapshot("family", "victim", &cancel)
            .await
            .unwrap();
        assert!(current.contents.is_empty());
        assert_ne!(current.raw, snapshot.raw);
        let index = store
            .get("cpa:claude:replay:bounds:v1", &cancel)
            .await
            .unwrap()
            .unwrap();
        let index: Vec<CacheIndexEntry> = serde_json::from_slice(&index).unwrap();
        assert!(index.len() <= 10240);
    }

    #[tokio::test]
    async fn home_kv_is_authoritative_for_thread_replay_and_continuity() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let values = Arc::new(std::sync::Mutex::new(HashMap::<Bytes, Bytes>::new()));
        let commands = Arc::new(std::sync::Mutex::new(Vec::<Vec<Bytes>>::new()));
        let captured = commands.clone();
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let values = values.clone();
                let commands = captured.clone();
                tokio::spawn(async move {
                    let mut connection = Connection::new(stream);
                    while let Ok(Frame::Array(Some(args))) = connection.receive().await {
                        let args: Vec<Bytes> = args
                            .into_iter()
                            .map(|frame| frame.bytes().unwrap().unwrap())
                            .collect();
                        commands.lock().unwrap().push(args.clone());
                        let response = {
                            let mut values = values.lock().unwrap();
                            match args[0].as_ref() {
                                b"GET" => match values.get(&args[1]) {
                                    Some(value) => {
                                        let mut out = format!("${}\r\n", value.len()).into_bytes();
                                        out.extend_from_slice(value);
                                        out.extend_from_slice(b"\r\n");
                                        out
                                    }
                                    None => b"$-1\r\n".to_vec(),
                                },
                                b"CAS" => {
                                    let matched = if args[2] == "1" {
                                        values.get(&args[1]) == Some(&args[3])
                                    } else {
                                        !values.contains_key(&args[1])
                                    };
                                    if matched {
                                        values.insert(args[1].clone(), args[4].clone());
                                    }
                                    if matched {
                                        b":1\r\n".to_vec()
                                    } else {
                                        b":0\r\n".to_vec()
                                    }
                                }
                                b"SET" => {
                                    let nx = args.iter().skip(3).any(|arg| arg == "NX");
                                    if nx && values.contains_key(&args[1]) {
                                        b"$-1\r\n".to_vec()
                                    } else {
                                        values.insert(args[1].clone(), args[2].clone());
                                        b"+OK\r\n".to_vec()
                                    }
                                }
                                _ => panic!("unexpected Home command: {:?}", args[0]),
                            }
                        };
                        if connection.stream.write_all(&response).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        let mut config = HomeConfig::new(address.to_string());
        config.cluster_discovery = false;
        let transport = Arc::new(Transport::new(TransportConfig::default()).unwrap());
        let home = HomeClient::new(config.clone(), transport.clone());
        let store = ClaudeState::Home(home);
        let cancel = CancellationToken::new();
        let snapshot = store
            .replay_snapshot("family", "session", &cancel)
            .await
            .unwrap();
        assert!(store.replay_commit(&snapshot, json!([{"type":"thinking","thinking":"private","signature":"sig"},{"type":"tool_use","id":"call_1","name":"read","input":{}}]), &cancel).await.unwrap());
        let profile = ThreadProfile {
            scope: "scope".into(),
            betas: "one,two".into(),
            policy: "policy".into(),
            body_betas: String::new(),
            aliases: Some(std::collections::BTreeMap::from([(
                "mcp__server__read".into(),
                "read".into(),
            )])),
        };
        store
            .commit_thread(&profile, "msg_one", &cancel)
            .await
            .unwrap();
        let body = json!({"messages":[{"role":"user","content":"hello"}]});
        let continuity = store
            .begin_continuity("credential", "session", &body, true, &cancel)
            .await
            .unwrap()
            .unwrap();
        store
            .commit_continuity(&continuity, "msg_one", "req_one", &cancel)
            .await
            .unwrap();
        let other = ClaudeState::Home(HomeClient::new(config, transport));
        assert_eq!(
            other
                .replay_snapshot("family", "session", &cancel)
                .await
                .unwrap()
                .contents
                .len(),
            1
        );
        let restored = other
            .bind_thread(
                "scope",
                &json!({"thread":{"previous_message_id":"msg_one"}}),
                "ignored",
                "policy",
                false,
                "",
                &cancel,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(restored.betas, "one,two");
        assert_eq!(restored.aliases, profile.aliases);
        let continuity = other
            .begin_continuity("credential", "session", &body, true, &cancel)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(continuity.previous_message, "msg_one");
        assert_eq!(continuity.previous_request, "req_one");
        assert!(
            commands
                .lock()
                .unwrap()
                .iter()
                .any(|args| args[0] == "CAS" && args.last().is_some_and(|arg| arg == "3600000"))
        );
        server.abort();
    }
}
