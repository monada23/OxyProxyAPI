use super::*;
use crate::{
    runtime::{
        RuntimeError,
        credentials::{CodexRefreshPatch, validate_file_name},
    },
    transport::TransportRequest,
};
use base64::{
    Engine,
    engine::general_purpose::{URL_SAFE, URL_SAFE_NO_PAD},
};
use http::{HeaderName, HeaderValue};
use serde_json::json;
use sha2::{Digest, Sha256};
pub(super) fn boolean(v: &str) -> Option<bool> {
    match v.trim() {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}
pub(super) fn use_siwc(auth: &CredentialSnapshot) -> bool {
    auth.attributes
        .get("use_siwc")
        .and_then(|v| boolean(v))
        .unwrap_or(false)
        || auth
            .metadata
            .get("use_siwc")
            .is_some_and(|v| v.as_bool().or_else(|| v.as_str().and_then(boolean)) == Some(true))
}
pub(super) fn use_siwc_for_request(auth: &CredentialSnapshot, headers: &HeaderMap) -> bool {
    use_siwc(auth) && !is_codex_client(headers)
}
pub(super) fn is_codex_client(headers: &HeaderMap) -> bool {
    headers
        .get(http::header::USER_AGENT)
        .and_then(|value| value.to_str().ok())
        .is_some_and(crate::http::common::is_codex_client_user_agent)
}
pub(super) fn is_api_key(auth: &CredentialSnapshot) -> bool {
    auth.attributes
        .get("api_key")
        .is_some_and(|v| !v.trim().is_empty())
}
pub(super) fn active_token(auth: &CredentialSnapshot, siwc: bool) -> &str {
    if siwc {
        auth.metadata
            .get("siwc")
            .and_then(|v| v.get("access_token").or_else(|| v.get("access")))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
    } else {
        auth.attributes
            .get("api_key")
            .map(String::as_str)
            .filter(|v| !v.trim().is_empty())
            .or_else(|| auth.metadata.get("access_token").and_then(Value::as_str))
            .unwrap_or("")
            .trim()
    }
}
pub(super) fn base_url(auth: &CredentialSnapshot, siwc: bool) -> &str {
    auth.attributes
        .get("base_url")
        .map(String::as_str)
        .filter(|v| !v.trim().is_empty())
        .unwrap_or(if siwc {
            "https://api.openai.com/v1"
        } else {
            "https://chatgpt.com/backend-api/codex"
        })
}
pub(super) fn validate_token(
    auth: &CredentialSnapshot,
    headers: &HeaderMap,
    token: &str,
    alpha: bool,
) -> Result<(), ExecutionError> {
    if use_siwc(auth) && token.is_empty() {
        return Err(request_error(
            StatusCode::UNAUTHORIZED,
            if alpha {
                "codex executor: original OAuth access_token is required for ChatGPT Alpha Search"
            } else if is_codex_client(headers) {
                "codex executor: original OAuth access_token is required for Codex client requests"
            } else {
                "codex executor: use_siwc is enabled but siwc access_token is missing"
            },
        ));
    }
    Ok(())
}
pub(super) fn authorize(headers: &mut HeaderMap, token: &str) -> Result<(), ExecutionError> {
    if token.is_empty() {
        headers.remove(http::header::AUTHORIZATION);
    } else {
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}"))
                .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
        );
    }
    Ok(())
}
pub(super) fn custom_headers(
    headers: &mut HeaderMap,
    auth: &CredentialSnapshot,
    incoming: Option<&HeaderMap>,
) -> Result<(), ExecutionError> {
    for (key, value) in &auth.attributes {
        let Some(name) = key
            .strip_prefix("header:")
            .map(str::trim)
            .filter(|v| !v.is_empty())
        else {
            continue;
        };
        let value = if let Some(reference) = value.strip_prefix('$') {
            incoming.and_then(|headers| headers.get(reference)).cloned()
        } else {
            Some(
                HeaderValue::from_str(value)
                    .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
            )
        };
        if let Some(value) = value {
            headers.insert(
                HeaderName::try_from(name)
                    .map_err(|e| request_error(StatusCode::BAD_REQUEST, e.to_string()))?,
                value,
            );
        }
    }
    Ok(())
}
pub(super) fn websockets_enabled(auth: &CredentialSnapshot) -> bool {
    if let Some(v) = auth.attributes.get("websockets").and_then(|v| boolean(v)) {
        return v;
    }
    auth.metadata
        .get("websockets")
        .is_some_and(|v| v.as_bool().or_else(|| v.as_str().and_then(boolean)) == Some(true))
}
fn runtime_error(error: RuntimeError) -> ExecutionError {
    request_error(StatusCode::SERVICE_UNAVAILABLE, error.to_string())
}
struct RefreshGrant<'a> {
    endpoint: &'a str,
    refresh: &'a str,
    client_id: &'a str,
    device: Option<&'a str>,
    siwc: bool,
}
impl CodexProvider {
    pub async fn refresh(
        &self,
        mut credential: Arc<CredentialSnapshot>,
        cancel: CancellationToken,
    ) -> Result<Arc<CredentialSnapshot>, ExecutionError> {
        if credential.refresh_outcome.is_some() {
            Arc::make_mut(&mut credential).refresh_outcome = None;
        }
        if let Some(home) = &self.home {
            return home.refresh_credential(credential, &cancel).await;
        }
        if self.config.pointer("/home/enabled") == Some(&Value::Bool(true)) {
            return Err(request_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Home refresh authority is unavailable",
            ));
        }
        if is_api_key(&credential) {
            return Ok(credential);
        }
        let gate = self
            .refresh_gates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(Arc::from(format!("auth:{}", credential.id)))
            .or_default()
            .clone();
        let _guard = tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),guard=gate.lock()=>guard};
        let before = raw_metadata(&credential);
        let mut current = before.clone();
        let mut disk_before = None;
        let mut file_lock = None;
        let now = chrono::Utc::now();
        let explicit =
            !refresh_due(&before, false, now) && !refresh_due(&before["siwc"], true, now);
        if let Some(store) = self
            .credentials
            .as_ref()
            .filter(|_| !credential.file_name.is_empty())
        {
            validate_file_name(&credential.file_name).map_err(runtime_error)?;
            let path = store.source_path(&credential).map_err(runtime_error)?;
            let lock = crate::runtime::secure_options()
                .create(true)
                .read(true)
                .write(true)
                .open(path.with_extension("json.lock"))
                .map_err(|e| request_error(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
            let lock = tokio::task::spawn_blocking(move || {
                lock.lock()?;
                Ok::<_, std::io::Error>(lock)
            })
            .await
            .map_err(|e| request_error(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?
            .map_err(|e| request_error(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
            let bytes = std::fs::read(&path)
                .map_err(|e| request_error(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
            let disk: Value = serde_json::from_slice(&bytes)
                .map_err(|e| request_error(StatusCode::SERVICE_UNAVAILABLE, e.to_string()))?;
            if disk.get("type").and_then(Value::as_str) != Some("codex") {
                return Err(runtime_error(RuntimeError::StaleCredential));
            }
            current = disk.clone();
            disk_before = Some(disk);
            file_lock = Some(lock);
        }
        let siwc_before = current.get("siwc").cloned().unwrap_or(json!({}));
        let outer_due = refresh_due(&current, false, now);
        let siwc_due = refresh_due(&siwc_before, true, now);
        let outer_rotated = ["refresh_token", "access_token"]
            .iter()
            .any(|key| current.get(*key).is_some() && current.get(*key) != before.get(*key));
        let siwc_rotated = ["refresh_token", "access_token"].iter().any(|key| {
            siwc_before.get(*key).is_some()
                && siwc_before.get(*key) != before.get("siwc").and_then(|v| v.get(*key))
        });
        let mut outer = outer_rotated;
        let mut siwc = siwc_rotated;
        let mut renewal = crate::core::CredentialRefreshOutcome::default();
        let mut errors = Vec::new();
        if outer_due || (explicit && !outer_rotated) {
            if let Some(refresh) = current
                .get("refresh_token")
                .and_then(Value::as_str)
                .filter(|v| !v.trim().is_empty())
            {
                match self
                    .refresh_grant(
                        RefreshGrant {
                            endpoint: CODEX_OAUTH_TOKEN_URL,
                            refresh,
                            client_id: CODEX_CLIENT_ID,
                            device: None,
                            siwc: false,
                        },
                        &credential,
                        cancel.clone(),
                    )
                    .await
                {
                    Ok(token) => {
                        merge_token(&mut current, &token, false)?;
                        renewal.upstream = true;
                        renewal.outer_renewed = true;
                        outer = true
                    }
                    Err(error) => {
                        renewal.outer_rejection =
                            crate::runtime::credentials::terminal_renewal_code(
                                "codex",
                                error.status.as_u16(),
                                &error.message,
                            )
                            .map(Arc::from);
                        errors.push(error);
                    }
                }
            }
        }
        let earliest = siwc_before.get("earliest_refresh_at").and_then(parse_time);
        if (siwc_due || (explicit && !siwc_rotated)) && earliest.is_none_or(|t| now >= t) {
            if let (Some(refresh), Some(client)) = (
                siwc_before
                    .get("refresh_token")
                    .and_then(Value::as_str)
                    .filter(|v| !v.trim().is_empty()),
                siwc_before
                    .get("client_id")
                    .and_then(Value::as_str)
                    .filter(|v| !v.trim().is_empty()),
            ) {
                let device = siwc_before.get("device_id").and_then(Value::as_str);
                match self
                    .refresh_grant(
                        RefreshGrant {
                            endpoint: SIWC_OAUTH_TOKEN_URL,
                            refresh,
                            client_id: client,
                            device,
                            siwc: true,
                        },
                        &credential,
                        cancel,
                    )
                    .await
                {
                    Ok(token) => {
                        let mut nested = siwc_before.clone();
                        merge_token(&mut nested, &token, true)?;
                        current["siwc"] = nested;
                        renewal.upstream = true;
                        renewal.siwc_renewed = true;
                        siwc = true
                    }
                    Err(error) => {
                        renewal.siwc_rejection =
                            crate::runtime::credentials::terminal_renewal_code(
                                "codex",
                                error.status.as_u16(),
                                &error.message,
                            )
                            .map(Arc::from);
                        errors.push(error);
                    }
                }
            }
        }
        drop(file_lock);
        if !outer && !siwc {
            if let Some(mut error) = errors.into_iter().next() {
                let classifications: Vec<_> = [
                    ("outer", renewal.outer_rejection.as_ref()),
                    ("siwc", renewal.siwc_rejection.as_ref()),
                ]
                .into_iter()
                .filter_map(|(partition, code)| {
                    code.map(|code| format!("{partition}_refresh_error={code}"))
                })
                .collect();
                if !classifications.is_empty() {
                    error.message = classifications.join("; ").into();
                }
                return Err(error);
            }
            return Ok(credential);
        }
        let patch = CodexRefreshPatch::with_disk_baseline(
            &before,
            disk_before.as_ref(),
            &current,
            outer,
            siwc,
        );
        if let Some(store) = self
            .credentials
            .as_ref()
            .filter(|_| !credential.file_name.is_empty())
        {
            let mut updated = store
                .apply_codex_patch(&credential, &patch)
                .await
                .map_err(runtime_error)?;
            let adopted = raw_metadata(&updated);
            let outer_matches = ["access_token", "refresh_token", "id_token"]
                .iter()
                .all(|key| current.get(*key) == adopted.get(*key));
            let siwc_matches = ["access_token", "refresh_token", "id_token", "client_id"]
                .iter()
                .all(|key| {
                    current.get("siwc").and_then(|value| value.get(*key))
                        == adopted.get("siwc").and_then(|value| value.get(*key))
                });
            renewal.outer_renewed &= outer_matches;
            renewal.siwc_renewed &= siwc_matches;
            if !outer_matches {
                renewal.outer_rejection = None;
            }
            if !siwc_matches {
                renewal.siwc_rejection = None;
            }
            renewal.upstream = renewal.outer_renewed || renewal.siwc_renewed;
            Arc::make_mut(&mut updated).refresh_outcome = Some(renewal);
            return Ok(updated);
        }
        let mut updated = (*credential).clone();
        updated.metadata = patch
            .apply(&before)
            .as_object()
            .ok_or_else(|| {
                request_error(StatusCode::BAD_GATEWAY, "invalid Codex refresh metadata")
            })?
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        updated.generation += 1;
        updated.credential_version += 1;
        updated.refresh_outcome = Some(renewal);
        Ok(Arc::new(updated))
    }
    async fn refresh_grant(
        &self,
        grant: RefreshGrant<'_>,
        credential: &CredentialSnapshot,
        cancel: CancellationToken,
    ) -> Result<Value, ExecutionError> {
        let RefreshGrant {
            endpoint,
            refresh,
            client_id,
            device,
            siwc,
        } = grant;
        let key = grant_key(client_id, refresh);
        let gate = self
            .refresh_gates
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(Arc::from(format!("grant:{key}")))
            .or_default()
            .clone();
        let _guard = tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),guard=gate.lock()=>guard};
        for attempt in 0..3 {
            if attempt > 0 {
                tokio::select! {_ = cancel.cancelled()=>return Err(cancelled()),_ = tokio::time::sleep(Duration::from_secs(attempt))=>{}}
            }
            let request = refresh_request(endpoint, refresh, client_id, device, siwc, credential)?;
            let claimed = if let Some(journal) = &self.refresh_journal {
                journal
                    .claim(&key)
                    .await
                    .map_err(|_| refresh_unknown("claim"))?
            } else {
                let mut receipts = self
                    .refresh_receipts
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                if receipts.contains_key(&key) {
                    false
                } else {
                    receipts.insert(key.clone(), br#"{"stage":"pending"}"#.to_vec());
                    true
                }
            };
            if !claimed {
                return self.read_refresh_chain(client_id, &key, siwc).await;
            }
            if cancel.is_cancelled() {
                self.release_refresh(&key).await?;
                return Err(cancelled());
            }
            self.save_refresh_stage(&key, "dispatched").await?;
            let response = match self.transport.send_with_dispatch(request).await {
                Ok(response) => response,
                Err(error) if error.dispatch == crate::transport::DispatchStatus::NotDispatched => {
                    self.release_refresh(&key).await?;
                    if attempt < 2 {
                        continue;
                    }
                    return Err(request_error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "token refresh failed before send (connect)",
                    ));
                }
                Err(_) => return Err(refresh_unknown("transport")),
            };
            // Caller cancellation cannot discard a grant that may already have rotated.
            let status = response.status;
            let body = match tokio::time::timeout(
                Duration::from_secs(30),
                collect(response.body, &CancellationToken::new()),
            )
            .await
            {
                Ok(Ok(body)) => body,
                _ => {
                    self.save_refresh_stage(&key, "response-read").await?;
                    return Err(refresh_unknown("response-read"));
                }
            };
            if status != StatusCode::OK {
                if let Some(code) = refresh_rejection(status, &body) {
                    if let Some(journal) = &self.refresh_journal {
                        journal
                            .reject(&key, &code)
                            .await
                            .map_err(|_| refresh_unknown("receipt-write"))?
                    } else {
                        self.save_refresh_receipt(&key, &json!({"rejected":code}))
                            .await?;
                    }
                    return Err(request_error(
                        StatusCode::UNAUTHORIZED,
                        format!("token refresh rejected: {code}"),
                    ));
                }
                self.save_refresh_stage(&key, "response-status").await?;
                return Err(refresh_unknown("response-status"));
            }
            let token = serde_json::from_slice::<Value>(&body)
                .ok()
                .and_then(|token| normalize_token(token, client_id, device, siwc));
            let Some(token) = token else {
                self.save_refresh_stage(&key, "response-decode").await?;
                return Err(refresh_unknown("response-decode"));
            };
            self.save_refresh_receipt(&key, &json!({"value":token}))
                .await?;
            return Ok(token);
        }
        Err(request_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "token refresh failed before send",
        ))
    }
    async fn read_refresh_chain(
        &self,
        client_id: &str,
        initial: &str,
        siwc: bool,
    ) -> Result<Value, ExecutionError> {
        let mut key = initial.to_owned();
        let mut seen = std::collections::HashSet::new();
        let mut latest = None;
        for _ in 0..1024 {
            if !seen.insert(key.clone()) {
                return Err(refresh_unknown("receipt-cycle"));
            }
            let receipt = if let Some(journal) = &self.refresh_journal {
                journal
                    .read(&key)
                    .await
                    .map_err(|_| refresh_unknown("receipt-read"))?
            } else {
                self.refresh_receipts
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&key)
                    .cloned()
            };
            let Some(receipt) = receipt else {
                return latest
                    .ok_or_else(|| {
                        request_error(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "token refresh failed before send (claim-released)",
                        )
                    })
                    .and_then(usable_receipt);
            };
            let receipt: Value =
                serde_json::from_slice(&receipt).map_err(|_| refresh_unknown("pending"))?;
            if let Some(stage) = receipt
                .get("stage")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                return Err(refresh_unknown(stage));
            }
            if let Some(code) = receipt
                .get("rejected")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                return Err(request_error(
                    StatusCode::UNAUTHORIZED,
                    format!("token refresh rejected: {code}"),
                ));
            }
            let token = receipt
                .get("value")
                .filter(|v| {
                    v.is_object()
                        && v.get("access_token")
                            .and_then(Value::as_str)
                            .is_some_and(|s| !s.is_empty())
                        && v.get("expired")
                            .and_then(Value::as_str)
                            .is_some_and(|s| !s.is_empty())
                })
                .ok_or_else(|| refresh_unknown("receipt-decode"))?;
            if siwc
                && (token
                    .get("refresh_token")
                    .and_then(Value::as_str)
                    .is_none_or(str::is_empty)
                    || token
                        .get("client_id")
                        .and_then(Value::as_str)
                        .is_none_or(str::is_empty))
            {
                return Err(refresh_unknown("receipt-decode"));
            }
            let next = token
                .get("refresh_token")
                .and_then(Value::as_str)
                .unwrap_or("");
            latest = Some(token.clone());
            if next.is_empty() {
                return usable_receipt(token.clone());
            }
            let next = grant_key(client_id, next);
            if next == key {
                return usable_receipt(token.clone());
            }
            key = next;
        }
        Err(refresh_unknown("receipt-chain-limit"))
    }
    async fn release_refresh(&self, key: &str) -> Result<(), ExecutionError> {
        if let Some(journal) = &self.refresh_journal {
            journal
                .release_before_send(key)
                .await
                .map_err(|_| refresh_unknown("claim-release"))?;
        } else {
            self.refresh_receipts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(key);
        }
        Ok(())
    }
    async fn save_refresh_stage(&self, key: &str, stage: &str) -> Result<(), ExecutionError> {
        if stage == "dispatched" {
            if let Some(journal) = &self.refresh_journal {
                return journal
                    .mark_dispatched(key)
                    .await
                    .map_err(|_| refresh_unknown("dispatch-journal"));
            }
        }
        self.save_refresh_receipt(key, &json!({"stage":stage}))
            .await
    }
    async fn save_refresh_receipt(&self, key: &str, value: &Value) -> Result<(), ExecutionError> {
        let receipt = serde_json::to_vec(value).map_err(|_| refresh_unknown("receipt-encode"))?;
        if let Some(journal) = &self.refresh_journal {
            journal
                .complete(key, &receipt)
                .await
                .map_err(|_| refresh_unknown("receipt-write"))?;
        } else {
            self.refresh_receipts
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(key.to_owned(), receipt);
        }
        Ok(())
    }
}
fn parse_time(v: &Value) -> Option<chrono::DateTime<chrono::Utc>> {
    v.as_str()
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|v| v.with_timezone(&chrono::Utc))
        .or_else(|| {
            v.as_i64()
                .and_then(|ts| chrono::DateTime::from_timestamp(ts, 0))
        })
}
fn jwt(token: &str) -> Option<Value> {
    let mut parts = token.split('.');
    parts.next()?;
    let payload = parts.next()?;
    parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(payload)
        .or_else(|_| URL_SAFE.decode(payload))
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}
fn expiration(v: &Value) -> Option<chrono::DateTime<chrono::Utc>> {
    v.get("access_token")
        .and_then(Value::as_str)
        .and_then(jwt)
        .and_then(|v| v.get("exp").and_then(Value::as_i64))
        .and_then(|ts| chrono::DateTime::from_timestamp(ts, 0))
        .or_else(|| v.get("expires_at").and_then(parse_time))
        .or_else(|| v.get("expired").and_then(parse_time))
}
fn grant_key(client_id: &str, refresh: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(client_id);
    hash.update([0]);
    hash.update(refresh);
    format!("{:x}", hash.finalize())
}
fn refresh_unknown(stage: &str) -> ExecutionError {
    request_error(
        StatusCode::SERVICE_UNAVAILABLE,
        format!("refresh_outcome_unknown: {stage}; reconcile the refresh result or sign in again"),
    )
}
fn usable_receipt(token: Value) -> Result<Value, ExecutionError> {
    if token
        .get("expired")
        .and_then(parse_time)
        .is_none_or(|v| v <= chrono::Utc::now())
    {
        return Err(refresh_unknown("receipt-expired"));
    }
    Ok(token)
}
fn refresh_due(token: &Value, siwc: bool, now: chrono::DateTime<chrono::Utc>) -> bool {
    if token
        .get("refresh_token")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
        || siwc
            && token
                .get("client_id")
                .and_then(Value::as_str)
                .is_none_or(|s| s.trim().is_empty())
    {
        return false;
    }
    if siwc
        && token
            .get("earliest_refresh_at")
            .and_then(parse_time)
            .is_some_and(|v| now < v)
    {
        return false;
    }
    if token
        .get("access_token")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
    {
        return true;
    }
    let lead = if siwc {
        chrono::Duration::minutes(5)
    } else {
        chrono::Duration::hours(96)
    };
    (if siwc {
        token
            .get("expires_at")
            .and_then(parse_time)
            .or_else(|| expiration(token))
    } else {
        expiration(token)
    })
    .map(|expiry| now >= expiry - lead)
    .or_else(|| {
        token
            .get("last_refresh")
            .and_then(parse_time)
            .map(|last| now >= last + lead)
    })
    .unwrap_or(true)
}
fn refresh_request(
    endpoint: &str,
    refresh: &str,
    client_id: &str,
    device: Option<&str>,
    siwc: bool,
    credential: &CredentialSnapshot,
) -> Result<TransportRequest, ExecutionError> {
    let mut form = url::form_urlencoded::Serializer::new(String::new());
    form.append_pair("client_id", client_id)
        .append_pair("grant_type", "refresh_token")
        .append_pair("refresh_token", refresh);
    if siwc {
        form.append_pair("resource", "https://api.openai.com/v1");
    } else {
        form.append_pair("scope", "openid profile email");
    }
    let mut headers = HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-www-form-urlencoded"),
    );
    headers.insert(
        http::header::ACCEPT,
        HeaderValue::from_static("application/json"),
    );
    if let Some(device) = device.filter(|v| !v.is_empty()) {
        headers.insert(
            "x-openai-ext-agent-host-id",
            HeaderValue::from_str(&format!("urn:uuid:{device}")).map_err(|_| {
                request_error(StatusCode::BAD_REQUEST, "invalid Codex device identifier")
            })?,
        );
    }
    Ok(TransportRequest {
        method: Method::POST,
        uri: endpoint
            .parse()
            .map_err(|_| request_error(StatusCode::BAD_REQUEST, "invalid Codex OAuth endpoint"))?,
        headers,
        ordered_headers: vec![],
        body: Bytes::from(form.finish()),
        profile: TransportProfile::Standard,
        proxy: match credential.proxy_url.as_ref() {
            "" => ProxyConfig::Inherit,
            "none" | "direct" => ProxyConfig::Direct,
            value => ProxyConfig::Explicit(Arc::from(value)),
        },
        tls: None,
        pool: ConnectionPool::Disabled,
        timeout: Some(Duration::from_secs(30)),
    })
}
fn refresh_rejection(status: StatusCode, body: &[u8]) -> Option<String> {
    let body = String::from_utf8_lossy(body).to_ascii_lowercase();
    for code in [
        "refresh_token_reused",
        "refresh_token_expired",
        "refresh_token_invalidated",
        "token_revoked",
        "invalid_grant",
        "invalid_client",
    ] {
        if body.contains(code) {
            return Some(code.into());
        }
    }
    (status == StatusCode::UNAUTHORIZED).then(|| "401 unauthorized".into())
}
fn normalize_token(
    mut token: Value,
    client_id: &str,
    device: Option<&str>,
    siwc: bool,
) -> Option<Value> {
    let raw = token.get("expires_in")?;
    let seconds = if siwc {
        let parsed = raw
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| raw.to_string());
        parsed
            .parse::<i64>()
            .ok()
            .or_else(|| {
                let value = parsed.parse::<f64>().ok()?;
                (value.is_finite()
                    && value.fract() == 0.0
                    && value > 0.0
                    && value <= (i64::MAX / 1_000_000_000) as f64)
                    .then_some(value as i64)
            })
            .filter(|seconds| *seconds > 0 && *seconds <= i64::MAX / 1_000_000_000)?
    } else {
        raw.as_i64().filter(|seconds| *seconds > 0)?
    };
    if token
        .get("access_token")
        .and_then(Value::as_str)
        .is_none_or(|s| s.trim().is_empty())
        || token
            .get("refresh_token")
            .and_then(Value::as_str)
            .is_none_or(|s| s.trim().is_empty())
    {
        return None;
    }
    if siwc
        && token.get("scope").is_some_and(|scope| {
            !scope.as_str().is_some_and(|value| {
                value
                    .split_whitespace()
                    .any(|scope| scope == "chatgpt.tokens.use.direct")
            })
        })
    {
        return None;
    }
    let now = chrono::Utc::now();
    let expires = now.checked_add_signed(chrono::Duration::try_seconds(seconds)?)?;
    token["expired"] = json!(
        (expires
            - if siwc && seconds > 180 {
                chrono::Duration::seconds(180)
            } else {
                chrono::Duration::zero()
            })
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
    );
    token["last_refresh"] = json!(now.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
    if siwc {
        token["expires_at"] = json!(expires.to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
        token["client_id"] = json!(client_id);
        if let Some(device) = device {
            token["device_id"] = json!(device)
        }
        let scope = token.get("scope").and_then(Value::as_str).unwrap_or("");
        token["scopes"] = json!(scope.split_whitespace().collect::<Vec<_>>());
    } else {
        let claims = token
            .get("id_token")
            .and_then(Value::as_str)
            .and_then(jwt)
            .unwrap_or(Value::Null);
        token["email"] = claims.get("email").cloned().unwrap_or(json!(""));
        token["account_id"] = claims
            .pointer("/https:~1~1api.openai.com~1auth/chatgpt_account_id")
            .cloned()
            .unwrap_or(json!(""));
        token["plan_type"] = claims
            .pointer("/https:~1~1api.openai.com~1auth/chatgpt_plan_type")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|plan| !plan.is_empty())
            .map_or_else(|| json!("free"), |plan| json!(plan));
        token["type"] = json!("codex");
    }
    let fields = if siwc {
        &[
            "access_token",
            "refresh_token",
            "id_token",
            "client_id",
            "device_id",
            "expired",
            "expires_at",
            "earliest_refresh_at",
            "last_refresh",
            "scope",
            "scopes",
        ][..]
    } else {
        &[
            "access_token",
            "refresh_token",
            "id_token",
            "account_id",
            "email",
            "expired",
            "last_refresh",
            "plan_type",
            "type",
        ][..]
    };
    Some(Value::Object(
        fields
            .iter()
            .filter_map(|key| {
                token
                    .get(*key)
                    .map(|value| ((*key).to_owned(), value.clone()))
            })
            .collect(),
    ))
}
fn merge_token(target: &mut Value, token: &Value, siwc: bool) -> Result<(), ExecutionError> {
    let fields = if siwc {
        &[
            "access_token",
            "refresh_token",
            "id_token",
            "client_id",
            "device_id",
            "expired",
            "expires_at",
            "earliest_refresh_at",
            "last_refresh",
            "scope",
            "scopes",
        ][..]
    } else {
        &[
            "access_token",
            "refresh_token",
            "id_token",
            "account_id",
            "email",
            "expired",
            "last_refresh",
            "plan_type",
            "type",
        ][..]
    };
    if siwc {
        let map = target.as_object_mut().ok_or_else(|| {
            request_error(StatusCode::BAD_GATEWAY, "invalid SIWC credential partition")
        })?;
        map.remove("expires_at");
        map.remove("earliest_refresh_at");
    }
    for key in fields {
        if let Some(value) = token.get(*key) {
            target[*key] = value.clone();
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, routing::post};
    use std::sync::atomic::{AtomicUsize, Ordering};
    fn provider(journal: Arc<RefreshJournal>) -> CodexProvider {
        CodexProvider::new(
            Arc::new(Transport::new(crate::transport::TransportConfig::default()).unwrap()),
            None,
            Some(journal),
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        )
    }
    #[tokio::test]
    async fn authoritative_receipt_survives_restart_without_replaying_rotated_grant() {
        let directory = tempfile::tempdir().unwrap();
        let journal = Arc::new(RefreshJournal::open(directory.path().to_owned()).unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let cancel = CancellationToken::new();
        let server_cancel = cancel.clone();
        let app=Router::new().route("/token",post(move|body:Bytes|{let calls=seen.clone();let cancel=server_cancel.clone();async move{calls.fetch_add(1,Ordering::SeqCst);let fields=url::form_urlencoded::parse(&body).into_owned().collect::<BTreeMap<_,_>>();assert_eq!(fields["client_id"],"client");assert_eq!(fields["refresh_token"],"original");assert_eq!(fields["scope"],"openid profile email");cancel.cancel();axum::Json(json!({"access_token":"access-rotated","refresh_token":"rotated","expires_in":3600}))}}));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/token", listener.local_addr().unwrap());
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let credential = CredentialSnapshot {
            proxy_url: Arc::from("direct"),
            ..Default::default()
        };
        let token = provider(journal.clone())
            .refresh_grant(
                RefreshGrant {
                    endpoint: &endpoint,
                    refresh: "original",
                    client_id: "client",
                    device: None,
                    siwc: false,
                },
                &credential,
                cancel,
            )
            .await
            .unwrap();
        let receipt: Value = serde_json::from_slice(
            &journal
                .read(&grant_key("client", "original"))
                .await
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(receipt["value"], token);
        assert!(receipt.get("stage").is_none());
        let reopened = Arc::new(RefreshJournal::open(directory.path().to_owned()).unwrap());
        let replay = provider(reopened)
            .refresh_grant(
                RefreshGrant {
                    endpoint: &endpoint,
                    refresh: "original",
                    client_id: "client",
                    device: None,
                    siwc: false,
                },
                &credential,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(token, replay);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            grant_key("client", "original"),
            format!("{:x}", Sha256::digest(b"client\0original"))
        );
        task.abort();
    }
    #[tokio::test]
    async fn uncertain_and_rejected_grants_remain_consumed_without_retry() {
        for (status, response, stage) in [
            (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error":"upstream unavailable"}),
                "response-status",
            ),
            (
                StatusCode::BAD_REQUEST,
                json!({"error":"invalid_grant"}),
                "rejected",
            ),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let journal = Arc::new(RefreshJournal::open(directory.path().to_owned()).unwrap());
            let provider = provider(journal.clone());
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            let app = Router::new().route(
                "/token",
                post(move || {
                    let calls = seen.clone();
                    let body = response.clone();
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        (status, axum::Json(body))
                    }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("http://{}/token", listener.local_addr().unwrap());
            let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let credential = CredentialSnapshot {
                proxy_url: Arc::from("direct"),
                ..Default::default()
            };
            for _ in 0..2 {
                let error = provider
                    .refresh_grant(
                        RefreshGrant {
                            endpoint: &endpoint,
                            refresh: "original",
                            client_id: "client",
                            device: None,
                            siwc: false,
                        },
                        &credential,
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap_err();
                assert!(!error.message.contains("secret"));
            }
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            let receipt: Value = serde_json::from_slice(
                &journal
                    .read(&grant_key("client", "original"))
                    .await
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            if stage == "rejected" {
                assert_eq!(receipt["rejected"], "invalid_grant")
            } else {
                assert_eq!(receipt["stage"], stage)
            }
            task.abort();
        }
    }
    #[test]
    fn refreshed_identity_accepts_padded_claims_and_normalizes_plan() {
        let claims = json!({"email":"refresh@example.invalid","https://api.openai.com/auth":{"chatgpt_account_id":"account","chatgpt_plan_type":" plus "}});
        for encoder in [URL_SAFE_NO_PAD, URL_SAFE] {
            let payload = encoder.encode(serde_json::to_vec(&claims).unwrap());
            let token = normalize_token(json!({"access_token":"new","refresh_token":"rotated","expires_in":3600,"id_token":format!("e30.{payload}.signature")}), "client", None, false).unwrap();
            assert_eq!(token["email"], "refresh@example.invalid");
            assert_eq!(token["account_id"], "account");
            assert_eq!(token["plan_type"], "plus");
        }
    }
    #[test]
    fn siwc_renewal_preserves_unknown_metadata_and_real_expiry() {
        let token=normalize_token(json!({"access_token":"new","refresh_token":"refresh-new","expires_in":3600,"scope":"openid chatgpt.tokens.use.direct","earliest_refresh_at":"2099-01-01T00:00:00Z"}),"siwc-client",Some("device"),true).unwrap();
        let mut target =
            json!({"unknown":{"keep":true},"earliest_refresh_at":"old","expires_at":"old"});
        merge_token(&mut target, &token, true).unwrap();
        assert_eq!(target["unknown"], json!({"keep":true}));
        assert_eq!(target["client_id"], "siwc-client");
        assert_eq!(target["device_id"], "device");
        assert_eq!(target["earliest_refresh_at"], "2099-01-01T00:00:00Z");
        assert_eq!(
            parse_time(&target["expires_at"]).unwrap() - parse_time(&target["expired"]).unwrap(),
            chrono::Duration::seconds(180)
        );
        assert!(
            normalize_token(
                json!({"access_token":"a","refresh_token":"r","expires_in":"3600"}),
                "c",
                None,
                false
            )
            .is_none()
        );
        assert!(
            normalize_token(
                json!({"access_token":"a","refresh_token":"r","expires_in":3600,"scope":"openid"}),
                "c",
                None,
                true
            )
            .is_none()
        );
    }
    #[tokio::test]
    async fn receipt_chains_follow_rotations_and_fail_closed_on_cycles() {
        let directory = tempfile::tempdir().unwrap();
        let journal = Arc::new(RefreshJournal::open(directory.path().to_owned()).unwrap());
        let provider = provider(journal.clone());
        let expiry = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
        for (grant, next, access) in [("first", "second", "a"), ("second", "third", "b")] {
            let key = grant_key("c", grant);
            assert!(journal.claim(&key).await.unwrap());
            journal.mark_dispatched(&key).await.unwrap();
            journal.complete(&key,&serde_json::to_vec(&json!({"value":{"access_token":access,"refresh_token":next,"expired":expiry}})).unwrap()).await.unwrap();
        }
        assert_eq!(
            provider
                .read_refresh_chain("c", &grant_key("c", "first"), false)
                .await
                .unwrap()["access_token"],
            "b"
        );
        let key = grant_key("c", "third");
        assert!(journal.claim(&key).await.unwrap());
        journal.mark_dispatched(&key).await.unwrap();
        journal
            .complete(
                &key,
                &serde_json::to_vec(
                    &json!({"value":{"access_token":"c","refresh_token":"first","expired":expiry}}),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(
            provider
                .read_refresh_chain("c", &grant_key("c", "first"), false)
                .await
                .unwrap_err()
                .message
                .contains("receipt-cycle")
        );
    }
}
