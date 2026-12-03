use super::{HomeClient, HomeError, Result, resp::Frame};
use bytes::Bytes;
use serde_json::Value;
use std::{collections::BTreeMap, time::Duration};
use tokio_util::sync::CancellationToken;
impl HomeClient {
    pub async fn kv_delete(&self, keys: &[&str], cancel: &CancellationToken) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }
        let mut args = vec![b"DEL".as_slice()];
        args.extend(keys.iter().map(|key| key.as_bytes()));
        self.command(&args, cancel).await?.integer()
    }
    pub async fn kv_expire(
        &self,
        key: &str,
        ttl: Duration,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        let seconds = ttl.as_nanos().div_ceil(1_000_000_000).to_string();
        Ok(self
            .command(&[b"EXPIRE", key.as_bytes(), seconds.as_bytes()], cancel)
            .await?
            .integer()?
            == 1)
    }
    pub async fn kv_ttl(&self, key: &str, cancel: &CancellationToken) -> Result<Option<Duration>> {
        let ttl = self
            .command(&[b"TTL", key.as_bytes()], cancel)
            .await?
            .integer()?;
        Ok(if ttl <= -2 {
            None
        } else if ttl == -1 {
            Some(Duration::ZERO)
        } else {
            Some(Duration::from_secs(ttl as u64))
        })
    }
    pub async fn kv_increment(
        &self,
        key: &str,
        delta: i64,
        cancel: &CancellationToken,
    ) -> Result<i64> {
        let delta = delta.to_string();
        self.command(&[b"INCRBY", key.as_bytes(), delta.as_bytes()], cancel)
            .await?
            .integer()
    }
    pub async fn kv_mget(
        &self,
        keys: &[&str],
        cancel: &CancellationToken,
    ) -> Result<Vec<Option<Bytes>>> {
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut args = vec![b"MGET".as_slice()];
        args.extend(keys.iter().map(|key| key.as_bytes()));
        match self.command(&args, cancel).await? {
            Frame::Array(Some(items)) if items.len() == keys.len() => {
                items.into_iter().map(Frame::bytes).collect()
            }
            _ => Err(HomeError::Protocol("invalid MGET reply".into())),
        }
    }
    pub async fn kv_mset(
        &self,
        pairs: &BTreeMap<String, Bytes>,
        cancel: &CancellationToken,
    ) -> Result<()> {
        if pairs.is_empty() {
            return Ok(());
        }
        let mut args = vec![b"MSET".as_slice()];
        for (key, value) in pairs {
            args.extend([key.as_bytes(), value.as_ref()]);
        }
        self.command(&args, cancel).await?.bytes()?;
        Ok(())
    }
    pub async fn plugin_tasks(&self, cancel: &CancellationToken) -> Result<Vec<Value>> {
        match self
            .command(&[b"GET", b"plugin-tasks"], cancel)
            .await?
            .bytes()?
        {
            None => Ok(Vec::new()),
            Some(bytes) if bytes.is_empty() => Ok(Vec::new()),
            Some(bytes) => Ok(serde_json::from_slice(&bytes)?),
        }
    }
    pub async fn plugin_sync(&self, request: &Value, cancel: &CancellationToken) -> Result<Value> {
        let body = serde_json::to_vec(request)?;
        let raw = self
            .pooled(
                &self.command_pool,
                &[b"GET", b"plugin-sync", &body],
                Duration::from_secs(120),
                cancel,
            )
            .await?
            .bytes()?
            .ok_or(HomeError::NotFound)?;
        Ok(serde_json::from_slice(&raw)?)
    }
    pub async fn authorize_local_executor(
        &self,
        model: &str,
        headers: BTreeMap<String, String>,
        query: BTreeMap<String, String>,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        let mut request = serde_json::json!({"model":model});
        if !headers.is_empty() {
            request["headers"] = serde_json::to_value(headers)?;
        }
        if !query.is_empty() {
            request["query"] = serde_json::to_value(query)?;
        }
        let bytes = self
            .dynamic_get("local-plugin-dispatch", request, cancel)
            .await?;
        if self
            .dispatch_fenced
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(HomeError::Fenced);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
    pub async fn scheduler_continuity(
        &self,
        query: Value,
        cancel: &CancellationToken,
    ) -> Result<Option<(Value, bool)>> {
        if self.scheduler_protocol() < 1 {
            return Ok(None);
        }
        let mut request = query;
        request["type"] = Value::String("scheduler-continuity".into());
        let bytes = serde_json::to_vec(&request)?;
        let reply = self
            .command(&[b"RPOP", &bytes], cancel)
            .await?
            .bytes()?
            .ok_or(HomeError::NotFound)?;
        let reply: Value = serde_json::from_slice(&reply)?;
        if !reply["error"].is_null() {
            return Err(HomeError::Server(serde_json::to_string(&reply["error"])?));
        }
        let handled = reply["handled"].as_bool().ok_or_else(|| {
            HomeError::Protocol("scheduler continuity response missing handled".into())
        })?;
        let response = reply
            .get("response")
            .filter(|response| response.is_object())
            .ok_or_else(|| {
                HomeError::Protocol("scheduler continuity response missing envelope".into())
            })?;
        Ok(Some((response.clone(), handled)))
    }
    pub async fn refresh_auth(
        &self,
        auth_index: &str,
        observed_access_token_sha256: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        let mut request = serde_json::json!({"auth_index":auth_index});
        if let Some(hash) = observed_access_token_sha256.filter(|hash| !hash.is_empty()) {
            request["access_token_sha256"] = Value::String(hash.into());
        }
        let bytes = self.dynamic_get("refresh", request, cancel).await?;
        Ok(serde_json::from_slice(&bytes)?)
    }
    pub async fn aicode_token(
        &self,
        auth_index: &str,
        grant_scope: &str,
        observed_hash: &str,
        rejected_hash: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<Value> {
        let mut request = serde_json::json!({"auth_index":auth_index});
        if !grant_scope.is_empty() {
            request["grant_scope"] = Value::String(grant_scope.into());
        }
        if !observed_hash.is_empty() {
            request["access_token_sha256"] = Value::String(observed_hash.into());
        }
        if let Some(hash) = rejected_hash {
            request["force_refresh"] = Value::Bool(true);
            request["rejected_aicode_token_sha256"] = Value::String(hash.into());
        }
        let raw = self.dynamic_get("aicode-token", request, cancel).await?;
        if raw.len() > 1 << 20 {
            return Err(HomeError::Protocol(
                "Home aicode-token response too large".into(),
            ));
        }
        let response: Value = serde_json::from_slice(&raw)?;
        if !response["error"].is_null() {
            return Err(HomeError::Server(response["error"].to_string()));
        }
        let (expected, actual) = if !grant_scope.is_empty() {
            (grant_scope, response["verified_grant_scope"].as_str())
        } else {
            (
                observed_hash,
                response["verified_access_token_sha256"].as_str(),
            )
        };
        if expected.is_empty() || actual != Some(expected) {
            return Err(HomeError::NotFound);
        }
        if !response["access_token"]
            .as_str()
            .is_some_and(|token| !token.is_empty())
        {
            return Err(HomeError::Protocol("Home aicode-token is unusable".into()));
        }
        Ok(response)
    }
}
