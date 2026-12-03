use super::failure;
use crate::{
    core::ExecutionError,
    home::HomeClient,
    runtime::kv::{BoltStore, SetOptions},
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
}
impl std::fmt::Debug for ClaudeState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Local(_) => "ClaudeState::Local",
            Self::Home(_) => "ClaudeState::Home",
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
    pub async fn get(
        &self,
        key: &str,
        cancel: &CancellationToken,
    ) -> Result<Option<Bytes>, ExecutionError> {
        match self {
            Self::Local(store) => {
                let store = store.clone();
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
            Self::Local(store) => {
                let store = store.clone();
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
            Self::Local(store) => {
                let store = store.clone();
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
            let raw = format!(
                "{}\n{}\n{}",
                profile.policy, profile.body_betas, profile.betas
            );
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
    pub local_count: bool,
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
            hash(family),
            hash(session)
        );
        let raw = self.get(&key, cancel).await?;
        let contents = raw
            .as_ref()
            .map(|raw| serde_json::from_slice::<Value>(raw))
            .transpose()
            .map_err(storage)?
            .filter(|v| v["deleted"] != true)
            .and_then(|v| v["contents"].as_array().cloned())
            .unwrap_or_default();
        Ok(ReplaySnapshot { key, raw, contents })
    }
    pub async fn replay_commit(
        &self,
        snapshot: &ReplaySnapshot,
        content: Value,
        cancel: &CancellationToken,
    ) -> Result<bool, ExecutionError> {
        let Some(parts) = content
            .as_array()
            .filter(|v| !v.is_empty() && v.len() <= 512)
        else {
            return Ok(false);
        };
        let _ = parts;
        let mut contents = snapshot.contents.clone();
        if !contents.contains(&content) {
            contents.push(content);
        }
        while contents.len() > 64 || serde_json::to_vec(&contents).map_err(storage)?.len() > 8 << 20
        {
            contents.remove(0);
        }
        let raw = json!({"generation":uuid::Uuid::new_v4(),"contents":contents});
        self.cas(
            &snapshot.key,
            snapshot.raw.clone(),
            Bytes::from(raw.to_string()),
            Duration::from_secs(3600),
            cancel,
        )
        .await
    }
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
                .replay_commit(&first, json!([{"type":"text","text":"first"}]), &cancel)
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
            json!([[{"type":"text","text":"first"}]])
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
