use super::{HomeClient, HomeError, Result, resp::Frame};
use crate::core::{CredentialSnapshot, ExecutionError};
use bytes::Bytes;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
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
        let seconds = if ttl.is_zero() {
            0
        } else {
            ttl.as_secs().max(1)
        }
        .to_string();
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
            Some(bytes) => {
                Ok(serde_json::from_slice::<Option<Vec<Value>>>(&bytes)?.unwrap_or_default())
            }
        }
    }
    pub async fn plugin_sync(&self, request: &Value, cancel: &CancellationToken) -> Result<Value> {
        let body = serde_json::to_vec(request)?;
        let raw = self
            .pooled(
                &super::Pool::new(1),
                &[b"GET", b"plugin-sync", &body],
                Duration::from_secs(120),
                cancel,
            )
            .await?
            .bytes()?
            .ok_or(HomeError::NotFound)?;
        Ok(serde_json::from_slice(&raw)?)
    }
    pub async fn plugin_status(&self, payload: &[u8], cancel: &CancellationToken) -> Result<()> {
        self.pooled(
            &super::Pool::new(1),
            &[b"RPUSH", b"plugin-status", payload],
            Duration::from_secs(10),
            cancel,
        )
        .await?
        .integer()?;
        Ok(())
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
            return Err(HomeError::SchedulerContinuity(reply["error"].clone()));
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
    pub async fn refresh_credential(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: &CancellationToken,
    ) -> std::result::Result<Arc<CredentialSnapshot>, ExecutionError> {
        use http::{HeaderMap, StatusCode};
        use serde_json::Value;
        let fail = |status: StatusCode, message: String, body: Bytes| ExecutionError {
            status,
            message: message.into(),
            body,
            headers: HeaderMap::new(),
            retry_after: None,
            request_scoped: true,
            credential_scoped: false,
            stream_truncated: false,
            transient_rate_limit: false,
            accepted: false,
            replay: Default::default(),
            home_request_retry: None,
            home_scheduler_rejected: false,
        };
        if !self.heartbeat_ok()
            || self
                .dispatch_fenced
                .load(std::sync::atomic::Ordering::Acquire)
        {
            return Err(fail(
                StatusCode::SERVICE_UNAVAILABLE,
                "home control center unavailable".into(),
                Bytes::new(),
            ));
        }
        let mut index = credential.auth_index.trim().to_owned();
        if index.is_empty() {
            let seed = if let Some(seed) = credential
                .attributes
                .get("auth_index_seed")
                .map(|value| value.trim())
                .filter(|value| !value.is_empty())
            {
                format!("auth_index_seed:{seed}")
            } else {
                let provider = credential.provider.trim().to_lowercase();
                let path = ["path", "source"]
                    .into_iter()
                    .filter_map(|key| credential.attributes.get(key))
                    .map(|value| value.trim())
                    .find(|value| !value.is_empty())
                    .or_else(|| {
                        (!credential.file_name.trim().is_empty())
                            .then_some(credential.file_name.trim())
                    })
                    .unwrap_or(credential.id.trim());
                let kind = credential
                    .metadata
                    .get("type")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .unwrap_or(&provider);
                if path.to_ascii_lowercase().ends_with(".json") && !kind.is_empty() {
                    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.into());
                    let mut clean = std::path::PathBuf::new();
                    for component in absolute.components() {
                        match component {
                            std::path::Component::CurDir => {}
                            std::path::Component::ParentDir => {
                                clean.pop();
                            }
                            other => clean.push(other.as_os_str()),
                        }
                    }
                    format!("{}:{}", kind.to_lowercase(), clean.display())
                } else if let Some(key) = credential
                    .attributes
                    .get("api_key")
                    .map(|value| value.trim())
                    .filter(|value| !value.is_empty())
                {
                    let prefix = if credential
                        .attributes
                        .get("compat_name")
                        .is_some_and(|value| !value.trim().is_empty())
                        || provider == "openai-compatibility"
                    {
                        "openai-compatibility"
                    } else {
                        match provider.as_str() {
                            "gemini" => "gemini-api-key",
                            "gemini-interactions" => "interactions-api-key",
                            "codex" => "codex-api-key",
                            "xai" => "xai-api-key",
                            "claude" => "claude-api-key",
                            "meta" => "meta-api-key",
                            _ => "",
                        }
                    };
                    if prefix.is_empty() {
                        if credential.id.trim().is_empty() {
                            String::new()
                        } else {
                            format!("id:{}", credential.id.trim())
                        }
                    } else {
                        let base = credential
                            .attributes
                            .get("base_url")
                            .map(|value| value.trim())
                            .unwrap_or("");
                        let mut seed = format!("{prefix}:{base}+{key}");
                        if let Some(pool) = &credential.proxy_connection_pool {
                            seed.push_str("\0pool:");
                            if let Some(enabled) = pool.enabled {
                                seed.push_str(if enabled { "true" } else { "false" });
                            }
                            seed.push('\0');
                            seed.push_str(pool.idle_conn_timeout.trim());
                            seed.push('\0');
                            if let Some(max) = pool.max_idle_conns_per_host {
                                seed.push_str(&max.to_string());
                            }
                        }
                        seed
                    }
                } else if credential.id.trim().is_empty() {
                    String::new()
                } else {
                    format!("id:{}", credential.id.trim())
                }
            };
            if !seed.is_empty() {
                index = format!("{:x}", Sha256::digest(seed.as_bytes()));
                index.truncate(16);
            }
        }
        if index.is_empty() {
            return Err(fail(
                StatusCode::BAD_GATEWAY,
                "home refresh: auth_index is empty".into(),
                Bytes::new(),
            ));
        }
        let access_token = ["access_token", "accessToken"]
            .into_iter()
            .find_map(|key| {
                credential
                    .metadata
                    .get(key)
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
            })
            .or_else(|| {
                ["token", "Token"].into_iter().find_map(|key| {
                    let token = credential.metadata.get(key)?;
                    ["access_token", "accessToken"].into_iter().find_map(|key| {
                        token
                            .get(key)
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .filter(|value| !value.is_empty())
                    })
                })
            });
        let access_hash =
            access_token.map(|token| format!("{:x}", Sha256::digest(token.as_bytes())));
        let mut response = match self
            .refresh_auth(&index, access_hash.as_deref(), cancel)
            .await
        {
            Ok(response) => response,
            Err(HomeError::Cancelled) => {
                return Err(fail(
                    StatusCode::REQUEST_TIMEOUT,
                    "request cancelled".into(),
                    Bytes::new(),
                ));
            }
            Err(HomeError::Fenced) => {
                return Err(fail(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "home control center unavailable".into(),
                    Bytes::new(),
                ));
            }
            Err(error) => {
                tracing::debug!(%error, "Home credential refresh failed");
                return Err(fail(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "home refresh temporarily unavailable".into(),
                    Bytes::new(),
                ));
            }
        };
        if let Some(detail) = response.get("error").filter(|value| !value.is_null()) {
            let code = detail
                .get("type")
                .and_then(Value::as_str)
                .filter(|value| !value.trim().is_empty())
                .or_else(|| detail.get("code").and_then(Value::as_str))
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase();
            if let Some(upstream) = detail.get("upstream") {
                let status = upstream
                    .get("status")
                    .and_then(Value::as_u64)
                    .and_then(|value| u16::try_from(value).ok())
                    .and_then(|value| StatusCode::from_u16(value).ok())
                    .unwrap_or(StatusCode::BAD_GATEWAY);
                let body = match upstream.get("body") {
                    Some(Value::String(value)) => {
                        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, value)
                            .map(Bytes::from)
                            .unwrap_or_else(|_| Bytes::copy_from_slice(value.as_bytes()))
                    }
                    Some(Value::Array(values)) => Bytes::from(
                        values
                            .iter()
                            .filter_map(Value::as_u64)
                            .filter_map(|value| u8::try_from(value).ok())
                            .collect::<Vec<_>>(),
                    ),
                    _ => Bytes::new(),
                };
                return Err(fail(
                    status,
                    String::from_utf8_lossy(&body).into_owned(),
                    body,
                ));
            }
            let status = match code.as_str() {
                "authentication_error"
                | "unauthorized"
                | "invalid_grant"
                | "refresh_token_expired"
                | "refresh_token_revoked"
                | "refresh_token_reused" => StatusCode::UNAUTHORIZED,
                "model_not_found" => StatusCode::NOT_FOUND,
                _ => StatusCode::SERVICE_UNAVAILABLE,
            };
            let message = match status {
                StatusCode::UNAUTHORIZED => "credential unauthorized",
                StatusCode::NOT_FOUND => "credential refresh target not found",
                _ => "credential refresh temporarily unavailable",
            };
            return Err(fail(status, message.into(), Bytes::new()));
        }
        let returned_index = response
            .get("auth_index")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(Arc::from)
            .unwrap_or_else(|| Arc::from(index));
        let updated = match response.get_mut("auth") {
            Some(auth) => auth.take(),
            None => response,
        };
        let mut refreshed: CredentialSnapshot = serde_json::from_value(updated).map_err(|_| {
            fail(
                StatusCode::BAD_GATEWAY,
                "home returned invalid auth payload".into(),
                Bytes::new(),
            )
        })?;
        if refreshed.disabled || refreshed.status.eq_ignore_ascii_case("disabled") {
            return Err(fail(
                StatusCode::UNAUTHORIZED,
                "credential unauthorized".into(),
                Bytes::new(),
            ));
        }
        refreshed.auth_index = returned_index;
        refreshed.file_name = credential.file_name.clone();
        Ok(Arc::new(refreshed))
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
