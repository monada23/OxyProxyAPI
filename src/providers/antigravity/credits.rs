use super::auth::aicode::{self, Kind, ProbeFailure};
use super::*;
use crate::runtime::kv::SetOptions;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const HINT_TTL: Duration = Duration::from_secs(600);
const KV_TTL: Duration = Duration::from_secs(1800);
const TOS_PAUSE_KEY: &str = "cpa:antigravity:tos-pause:until";
static TOS_PAUSE_UNTIL: Mutex<Option<DateTime<Utc>>> = Mutex::new(None);

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Hint {
    known: bool,
    available: bool,
    credit_amount: f64,
    min_credit_amount: f64,
    #[serde(rename = "PaidTierID")]
    paid_tier_id: String,
    updated_at: Option<DateTime<Utc>>,
}
impl Hint {
    fn fresh(&self, now: DateTime<Utc>) -> bool {
        self.known
            && self
                .updated_at
                .is_some_and(|updated| now.signed_duration_since(updated).num_seconds() < 600)
    }
}
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, rename_all = "PascalCase")]
struct Balance {
    credit_amount: f64,
    min_credit_amount: f64,
    #[serde(rename = "credit_amount_int64", skip_serializing_if = "zero")]
    credit_amount_int64: i64,
    #[serde(rename = "min_credit_amount_int64", skip_serializing_if = "zero")]
    min_credit_amount_int64: i64,
    #[serde(rename = "exact_int64", skip_serializing_if = "std::ops::Not::not")]
    exact_int64: bool,
    #[serde(rename = "PaidTierID")]
    paid_tier_id: String,
    known: bool,
    #[serde(rename = "write_version", skip_serializing_if = "String::is_empty")]
    write_version: String,
}
fn zero(value: &i64) -> bool {
    *value == 0
}
impl Balance {
    fn available(&self) -> bool {
        self.known
            && if self.exact_int64 {
                self.min_credit_amount_int64 >= 0
                    && self.credit_amount_int64 > 0
                    && self.credit_amount_int64 >= self.min_credit_amount_int64
            } else {
                self.credit_amount.is_finite()
                    && self.min_credit_amount.is_finite()
                    && self.min_credit_amount >= 0.0
                    && self.credit_amount > 0.0
                    && self.credit_amount >= self.min_credit_amount
            }
    }
}
struct Entry {
    owner: (u64, u64, u64),
    scope: String,
    hint: Option<Hint>,
    balance: Option<Balance>,
    failed: bool,
    last_attempt: Option<Instant>,
    short: HashMap<String, Instant>,
    shadow_in_flight: bool,
    probe: CancellationToken,
}
#[derive(Default)]
pub(super) struct Credits {
    entries: Mutex<HashMap<Arc<str>, Arc<tokio::sync::Mutex<Entry>>>>,
    shutdown: CancellationToken,
}
impl Drop for Credits {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}
fn scope(credential: &CredentialSnapshot, home: bool) -> String {
    if credential.registration_epoch != 0 {
        return format!("epoch:{}", credential.registration_epoch);
    }
    let refresh = meta(credential, "refresh_token").trim();
    let access = token(credential).trim();
    if !home {
        let (prefix, grant) = if refresh.is_empty() {
            ("access:", access)
        } else {
            ("refresh:", refresh)
        };
        if grant.is_empty() {
            return String::new();
        }
        let mut hash = Sha256::new();
        hash.update(prefix);
        hash.update(grant);
        return format!("credential:{:x}", hash.finalize());
    }
    let email = meta(credential, "email").trim();
    let account = meta(credential, "account_id").trim();
    let fingerprint = if refresh.is_empty() && access.is_empty() {
        String::new()
    } else {
        format!(
            "{:x}",
            Sha256::digest(
                format!(
                    "{access}\0{refresh}\0{}\0{}",
                    email.to_ascii_lowercase(),
                    account.to_ascii_lowercase()
                )
                .as_bytes()
            )
        )
    };
    let created = meta(credential, "created_at").trim();
    if fingerprint.is_empty() && email.is_empty() && account.is_empty() && created.is_empty() {
        return String::new();
    }
    let created = if created.is_empty() {
        "0001-01-01T00:00:00Z"
    } else {
        created
    };
    format!(
        "credential:{:x}",
        Sha256::digest(format!("{fingerprint}\0{email}\0{account}\0{created}").as_bytes())
    )
}
fn key(kind: &str, credential: &CredentialSnapshot, scope: &str) -> String {
    if scope.is_empty() {
        format!("cpa:antigravity:{kind}:{}", credential.id.trim())
    } else {
        format!(
            "cpa:antigravity:{kind}:{}:{}",
            credential.id.trim(),
            scope.replace(':', "-")
        )
    }
}
fn storage(error: impl std::fmt::Display) -> ExecutionError {
    failure(
        StatusCode::SERVICE_UNAVAILABLE,
        format!("home kv store unavailable: {error}"),
    )
}
fn enabled(config: &Value) -> bool {
    config
        .pointer("/quota-exceeded/antigravity-credits")
        .or_else(|| config.pointer("/oauth/providers/antigravity/antigravity-credits"))
        .and_then(Value::as_bool)
        == Some(true)
}
fn cooling_disabled(config: &Value, credential: &CredentialSnapshot) -> bool {
    credential
        .metadata
        .get("disable_cooling")
        .and_then(Value::as_bool)
        .or_else(|| config.get("disable-cooling").and_then(Value::as_bool))
        .or_else(|| {
            config
                .pointer("/routing/disable-cooling")
                .and_then(Value::as_bool)
        })
        .unwrap_or(false)
}

impl AntigravityProvider {
    pub(super) async fn apply_tos_pause(
        &self,
        status: StatusCode,
        body: &[u8],
        cancel: &CancellationToken,
    ) {
        apply_tos_pause(&self.config, self.home.as_deref(), status, body, cancel).await;
    }

    pub(super) async fn check_tos_pause(
        &self,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        if tos_pause_window(&self.config).is_none() {
            return Ok(());
        }
        let now = Utc::now();
        let mut paused = {
            let mut until = TOS_PAUSE_UNTIL
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if until.is_some_and(|until| until > now) {
                true
            } else {
                *until = None;
                false
            }
        };
        if !paused {
            if let Some(home) = &self.home {
                if let Ok(Some(raw)) = home.kv_get(TOS_PAUSE_KEY, cancel).await {
                    paused = std::str::from_utf8(&raw)
                        .ok()
                        .and_then(|raw| raw.trim().parse::<i64>().ok())
                        .is_some_and(|until| DateTime::<Utc>::from_timestamp_nanos(until) > now);
                }
            }
        }
        if !paused {
            return Ok(());
        }
        let mut error = failure(
            StatusCode::SERVICE_UNAVAILABLE,
            "antigravity pool paused after TOS_VIOLATION",
        );
        error.request_scoped = true;
        error.body = Bytes::from_static(br#"{"error":{"code":"antigravity_tos_pool_paused","message":"antigravity pool paused after TOS_VIOLATION"}}"#);
        Err(error)
    }

    async fn credits_entry(
        &self,
        credential: &CredentialSnapshot,
    ) -> Option<Arc<tokio::sync::Mutex<Entry>>> {
        let scope = scope(credential, self.home.is_some());
        let owner = (
            credential.registration_epoch,
            credential.generation,
            credential.credential_version,
        );
        let entry = {
            let mut entries = self
                .credits
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if entries.len() >= 4096 && !entries.contains_key(&credential.id) {
                entries.retain(|_, entry| Arc::strong_count(entry) > 1);
                if entries.len() >= 4096 {
                    return None;
                }
            }
            entries
                .entry(credential.id.clone())
                .or_insert_with(|| {
                    Arc::new(tokio::sync::Mutex::new(Entry {
                        owner,
                        scope: scope.clone(),
                        hint: None,
                        balance: None,
                        failed: false,
                        last_attempt: None,
                        short: HashMap::new(),
                        shadow_in_flight: false,
                        probe: self.credits.shutdown.child_token(),
                    }))
                })
                .clone()
        };
        {
            let mut state = entry.lock().await;
            if owner < state.owner {
                return None;
            }
            if state.scope != scope {
                state.probe.cancel();
                *state = Entry {
                    owner,
                    scope,
                    hint: None,
                    balance: None,
                    failed: false,
                    last_attempt: None,
                    short: HashMap::new(),
                    shadow_in_flight: false,
                    probe: self.credits.shutdown.child_token(),
                };
            } else {
                state.owner = owner;
            }
        }
        Some(entry)
    }
    pub(crate) async fn credits_candidate_rank(
        &self,
        credential: &CredentialSnapshot,
        cancel: &CancellationToken,
    ) -> Result<Option<bool>, ExecutionError> {
        let Some(entry) = self.credits_entry(credential).await else {
            return Ok(None);
        };
        let mut state = entry.lock().await;
        if let Some(home) = &self.home {
            state.hint = home
                .kv_get(&key("credits-hint", credential, &state.scope), cancel)
                .await
                .map_err(storage)?
                .map(|raw| serde_json::from_slice(&raw).map_err(storage))
                .transpose()?;
        }
        if let Some(hint) = &state.hint {
            if hint.known {
                return Ok((hint.available || !hint.fresh(Utc::now())).then_some(hint.available));
            }
        }
        if let Some(home) = &self.home {
            let raw = home
                .kv_get(&key("credits-balance", credential, &state.scope), cancel)
                .await
                .map_err(storage)?;
            state.balance = raw
                .filter(|raw| raw.as_ref() != b"null")
                .map(|raw| serde_json::from_slice(&raw).map_err(storage))
                .transpose()?;
        }
        Ok(state
            .balance
            .as_ref()
            .is_none_or(Balance::available)
            .then_some(false))
    }
    pub(super) fn apply_credits(
        &self,
        body: &mut Value,
        request: &ExecutionRequest,
        context: &RequestContext,
    ) -> Result<(), ExecutionError> {
        if !context.antigravity_credits
            || !enabled(&self.config)
            || request.operation.as_ref() == "count_tokens"
        {
            return Ok(());
        }
        let initial = [
            "/enabledCreditTypes",
            "/enabled_credit_types",
            "/request/enabledCreditTypes",
            "/request/enabled_credit_types",
        ]
        .iter()
        .find_map(|path| body.pointer(path).filter(|value| !value.is_null()));
        let mut credits = initial
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        credits.retain(|value| {
            !value.as_str().is_some_and(|value| {
                value.trim().eq_ignore_ascii_case("GOOGLE_ONE_HELIUM") || value.trim() == "4"
            }) && value.as_i64() != Some(4)
        });
        if !credits.iter().any(|value| {
            value
                .as_str()
                .is_some_and(|value| value.trim().eq_ignore_ascii_case("GOOGLE_ONE_AI"))
                || value.as_i64() == Some(1)
        }) {
            credits.push(json!("GOOGLE_ONE_AI"));
        }
        let Some(object) = body.as_object_mut() else {
            return Ok(());
        };
        object.insert("enabledCreditTypes".into(), Value::Array(credits));
        if let Some(request) = body.get_mut("request").and_then(Value::as_object_mut) {
            request.remove("enabledCreditTypes");
            request.remove("enabled_credit_types");
        }
        if let Some(log) = &context.http_log {
            log.mark_credits_used();
        }
        Ok(())
    }
    pub(super) async fn maybe_refresh_credits(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: &CancellationToken,
    ) {
        self.refresh_credits(credential, cancel, "").await;
    }
    async fn refresh_credits(
        &self,
        credential: Arc<CredentialSnapshot>,
        cancel: &CancellationToken,
        endpoint_override: &str,
    ) {
        if !enabled(&self.config)
            || cooling_disabled(&self.config, &credential)
            || credential.disabled
            || cancel.is_cancelled()
            || token(&credential).is_empty()
        {
            return;
        }
        let Some(entry) = self.credits_entry(&credential).await else {
            return;
        };
        let mut state = entry.lock().await;
        if let Some(home) = &self.home {
            match home
                .kv_get(&key("credits-hint", &credential, &state.scope), cancel)
                .await
            {
                Ok(raw) => state.hint = raw.and_then(|raw| serde_json::from_slice(&raw).ok()),
                Err(error) => {
                    tracing::warn!(%error, "Antigravity credits hint load failed");
                    return;
                }
            }
        }
        if state
            .hint
            .as_ref()
            .is_some_and(|hint| hint.fresh(Utc::now()))
            || state
                .last_attempt
                .is_some_and(|last| last.elapsed() < HINT_TTL)
        {
            return;
        }
        if let Some(home) = &self.home {
            match home
                .kv_set(
                    &key("credits-refresh-lock", &credential, &state.scope),
                    b"1",
                    SetOptions {
                        ex: HINT_TTL,
                        nx: true,
                        ..Default::default()
                    },
                    cancel,
                )
                .await
            {
                Ok(true) => {}
                Ok(false) => return,
                Err(error) => {
                    tracing::warn!(%error, "Antigravity credits refresh throttle failed");
                    return;
                }
            }
        }
        state.last_attempt = Some(Instant::now());
        let probe_cancel = state.probe.child_token();
        let owner_scope = state.scope.clone();
        drop(state);
        let mut headers = match auth_headers(token(&credential)) {
            Ok(headers) => headers,
            Err(_) => return,
        };
        let Ok(user_agent) = HeaderValue::from_str(user_agent(&credential)) else {
            return;
        };
        headers.insert(http::header::USER_AGENT, user_agent);
        for (name, value) in &credential.attributes {
            if let Some(name) = name.strip_prefix("header:") {
                if let (Ok(name), Ok(value)) = (
                    http::HeaderName::from_bytes(name.as_bytes()),
                    HeaderValue::from_str(value),
                ) {
                    headers.insert(name, value);
                }
            }
        }
        headers.remove("x-cli-proxy-antigravity-project");
        let request = PreparedRequest {
            method: Method::POST,
            url: match url::Url::parse(&format!(
                "{}/v1internal:loadCodeAssist",
                base_url(&credential).trim_end_matches('/')
            )) {
                Ok(url) => url,
                Err(_) => return,
            },
            headers,
            body: Bytes::from_static(
                br#"{"metadata":{"ideType":"ANTIGRAVITY"},"mode":"FULL_ELIGIBILITY_CHECK"}"#,
            ),
            proxy_override: None,
        };
        let selection = self.select_model(&credential, "", "", cancel).await.ok();
        let snapshot = selection
            .as_ref()
            .and_then(|selection| selection.snapshot.as_ref());
        let (mode, use_aicode, preprod) = aicode::target(&self.config, snapshot.map(Arc::as_ref));
        let shadow = !use_aicode
            && mode == "auto"
            && snapshot.is_some_and(|snapshot| {
                snapshot.aicode_flags_loaded
                    && snapshot
                        .aicode_experiment_flags
                        .get("dark-launch-aicode-quota-status")
                        == Some(&true)
            });
        let warn_missing_scope = snapshot.is_some_and(|snapshot| {
            snapshot.aicode_flags_loaded
                && snapshot
                    .aicode_experiment_flags
                    .get("sign-out-missing-aicode-scope")
                    == Some(&true)
        });
        let quota = if use_aicode || shadow {
            let token = self.aicode_probe_token(credential.clone(), probe_cancel.clone());
            let base = if endpoint_override.is_empty() {
                aicode::endpoint(&credential, preprod)
            } else {
                endpoint_override.to_owned()
            };
            let mut url = match url::Url::parse(&format!(
                "{}/v1alpha:fetchQuotaStatus",
                base.trim_end_matches('/')
            )) {
                Ok(url) => url,
                Err(_) => return,
            };
            let business = url.host_str().is_some_and(|host| {
                host == "businessaicode.googleapis.com"
                    || host.ends_with(".businessaicode.googleapis.com")
                    || host.ends_with("-businessaicode.sandbox.googleapis.com")
            });
            let paid_tier = snapshot
                .map(|snapshot| snapshot.aicode_user_tier.as_str())
                .filter(|tier| !tier.is_empty())
                .or_else(|| {
                    ["aicode_user_tier", "paid_tier"].iter().find_map(|key| {
                        credential
                            .attributes
                            .get(*key)
                            .map(String::as_str)
                            .filter(|tier| !tier.trim().is_empty())
                    })
                })
                .unwrap_or_else(|| {
                    let tier = meta(&credential, "aicode_user_tier");
                    if tier.is_empty() {
                        meta(&credential, "paid_tier")
                    } else {
                        tier
                    }
                })
                .trim()
                .to_owned();
            if business {
                let project = meta(&credential, "quota_project").trim();
                let project = if project.is_empty() {
                    meta(&credential, "project_id").trim()
                } else {
                    project
                };
                if !project.is_empty() {
                    url.query_pairs_mut().append_pair(
                        "parent",
                        &format!("projects/{}", project.trim_start_matches("projects/")),
                    );
                }
            }
            let quota = PreparedRequest {
                method: Method::GET,
                url,
                headers: request.headers.clone(),
                body: Bytes::new(),
                proxy_override: None,
            };
            let mut wire = request_transport(&quota, &credential, &self.config);
            wire.pool = crate::transport::ConnectionPool::Disabled;
            let transport = self.transport.clone();
            let cancel = probe_cancel.clone();
            let credential = credential.clone();
            Some(async move {
                let generation = aicode::check_probe(&credential).map_err(|error| {
                    if error.message.as_ref() == "antigravity: credential missing auth/aicode scope"
                    {
                        aicode::warn_scope(&credential, warn_missing_scope);
                    }
                    ProbeFailure {
                        error,
                        kind: Kind::Cached,
                    }
                })?;
                let token = tokio::time::timeout(Duration::from_secs(5), token)
                    .await
                    .map_err(|_| {
                        ProbeFailure::from(failure(
                            StatusCode::GATEWAY_TIMEOUT,
                            "Antigravity quota token acquisition timed out",
                        ))
                    })?
                    .map_err(|error| ProbeFailure {
                        kind: aicode::classify(error.status, &error.body),
                        error,
                    })?;
                wire.headers.insert(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&format!("Bearer {token}")).map_err(storage)?,
                );
                let value = probe_response(&transport, wire, &cancel).await?;
                let (mut balance, mut hint) =
                    parse_aicode_balance(&value, business).ok_or_else(|| {
                        failure(
                            StatusCode::BAD_GATEWAY,
                            "invalid Antigravity quota response",
                        )
                    })?;
                if let Some(balance) = &mut balance {
                    balance.paid_tier_id = paid_tier.clone();
                }
                hint.paid_tier_id = paid_tier;
                let parsed = (balance, hint);
                Ok::<_, ProbeFailure>((parsed, generation))
            })
        } else {
            None
        };
        let mut wire = request_transport(&request, &credential, &self.config);
        wire.tls = Some(crate::transport::TlsConfig {
            alpn: Some(Arc::from([])),
            ..Default::default()
        });
        wire.pool = crate::transport::ConnectionPool::Disabled;
        let transport = self.transport.clone();
        let home = self.home.clone();
        let config = self.config.clone();
        let tokens = self.aicode_tokens.clone();
        let mut authoritative_quota = false;
        tokio::spawn(async move {
            let mut quota = quota;
            let result = async {
                if use_aicode {
                    match quota.take().expect("authoritative quota probe").await {
                        Ok((parsed, generation)) => {
                            aicode::clear_location(&credential, generation);
                            return Ok(parsed);
                        }
                        Err(error) if error.kind != Kind::Transient => {
                            authoritative_quota = true;
                            return Err(error);
                        }
                        Err(_) => {}
                    }
                }
                let load = async {
                    let value = probe_response(&transport, wire, &probe_cancel).await?;
                    parse_balance(&value).ok_or_else(|| {
                        ProbeFailure::from(failure(
                            StatusCode::BAD_GATEWAY,
                            "invalid Antigravity credits response",
                        ))
                    })
                };
                if use_aicode {
                    load.await
                } else {
                    tokio::time::timeout(Duration::from_secs(5), load)
                        .await
                        .map_err(|_| {
                            ProbeFailure::from(failure(
                                StatusCode::GATEWAY_TIMEOUT,
                                "Antigravity credits probe timed out",
                            ))
                        })?
                }
            }
            .await;
            let mut state = entry.lock().await;
            if state.scope != owner_scope || probe_cancel.is_cancelled() {
                return;
            }
            let (balance, hint) = match result {
                Ok(parsed) => parsed,
                Err(error) => {
                    if authoritative_quota {
                        aicode::observe_error(&credential, error.kind, false, &tokens);
                    }
                    if error.kind == Kind::Scope
                        || error.error.message.as_ref()
                            == "antigravity: credential missing auth/aicode scope"
                    {
                        aicode::warn_scope(&credential, warn_missing_scope);
                    }
                    let tos_status = if authoritative_quota && error.kind == Kind::Strict {
                        StatusCode::FORBIDDEN
                    } else {
                        error.error.status
                    };
                    apply_tos_pause(
                        &config,
                        home.as_deref(),
                        tos_status,
                        &error.error.body,
                        &probe_cancel,
                    )
                    .await;
                    return;
                }
            };
            if let Some(home) = &home {
                if publish_home(
                    home,
                    &credential,
                    &state.scope,
                    balance.as_ref(),
                    &hint,
                    &probe_cancel,
                )
                .await
                .is_err()
                {
                    return;
                }
            }
            if hint.available {
                state.failed = false;
            }
            let authoritative_available = hint.available;
            state.hint = Some(hint);
            state.balance = balance;
            if !shadow || state.shadow_in_flight {
                return;
            }
            state.shadow_in_flight = true;
            drop(state);
            // Shadow quota cannot hold the authoritative refresh or change its hint/TOS state.
            tokio::spawn(async move {
                let result = quota.expect("shadow quota probe").await;
                let mut state = entry.lock().await;
                if state.scope != owner_scope || probe_cancel.is_cancelled() {
                    return;
                }
                state.shadow_in_flight = false;
                match result {
                    Ok(((_, observed), generation)) => {
                        aicode::clear_location(&credential, generation);
                        if observed.available != authoritative_available {
                            tracing::debug!(auth_id = %credential.id, authoritative_available, shadow_available = observed.available, "Antigravity dark-launch quota shadow difference");
                        }
                    }
                    Err(error) => {
                        aicode::observe_error(&credential, error.kind, true, &tokens);
                        if error.kind == Kind::Scope {
                            aicode::warn_scope(&credential, warn_missing_scope);
                        }
                        tracing::debug!(auth_id = %credential.id, status = %error.error.status, "Antigravity dark-launch quota shadow failed");
                    }
                }
            });
        });
    }
    pub(super) async fn credits_response(
        &self,
        credential: &CredentialSnapshot,
        model: &str,
        paid: bool,
        status: StatusCode,
        headers: &HeaderMap,
        body: &[u8],
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        let Some(entry) = self.credits_entry(credential).await else {
            return Ok(());
        };
        if status.is_success() {
            if paid && enabled(&self.config) {
                self.clear_credits_failure(credential, &entry, cancel).await;
            }
            return Ok(());
        }
        self.apply_tos_pause(status, body, cancel).await;
        if cooling_disabled(&self.config, credential) || status != StatusCode::TOO_MANY_REQUESTS {
            return Ok(());
        }
        let raw: Value = serde_json::from_slice(body).unwrap_or(Value::Null);
        let explicit_exhaustion = policy::details(&raw).any(|detail| {
            matches!(
                detail["reason"].as_str().unwrap_or(""),
                "INSUFFICIENT_G1_CREDITS_BALANCE" | "PREPAID_BALANCE_EXHAUSTED"
            )
        });
        let mut state = entry.lock().await;
        if paid && enabled(&self.config) && explicit_exhaustion {
            let balance = Balance {
                known: true,
                min_credit_amount: 1.0,
                write_version: uuid::Uuid::new_v4().to_string(),
                ..Default::default()
            };
            let hint = Hint {
                known: true,
                available: false,
                min_credit_amount: 1.0,
                updated_at: Some(Utc::now()),
                ..Default::default()
            };
            if let Some(home) = &self.home {
                let _ = publish_home(
                    home,
                    credential,
                    &state.scope,
                    Some(&balance),
                    &hint,
                    cancel,
                )
                .await;
            }
            state.failed = true;
            state.balance = Some(balance);
            state.hint = Some(hint);
        }
        let delay = super::retry::delay(headers, &raw);
        if let Some(delay) =
            delay.filter(|delay| !delay.is_zero() && *delay < Duration::from_secs(300))
        {
            let reason = policy::details(&raw)
                .filter_map(|detail| detail["reason"].as_str())
                .next()
                .unwrap_or("");
            if (reason == "MODEL_CAPACITY_EXHAUSTED" || reason == "RATE_LIMIT_EXCEEDED")
                && delay >= Duration::from_secs(3)
                && !policy::classify(&raw).request_terminal
            {
                if let Some(home) = &self.home {
                    let key = format!(
                        "{}:{:x}",
                        key("short-cooldown", credential, &state.scope),
                        Sha256::digest(model.as_bytes())
                    );
                    let until = Utc::now() + chrono::Duration::from_std(delay).map_err(storage)?;
                    if !home
                        .kv_set(
                            &key,
                            until
                                .timestamp_nanos_opt()
                                .unwrap_or_default()
                                .to_string()
                                .as_bytes(),
                            SetOptions {
                                ex: delay + Duration::from_secs(5),
                                ..Default::default()
                            },
                            cancel,
                        )
                        .await
                        .map_err(storage)?
                    {
                        return Err(storage("cooldown write rejected"));
                    }
                }
                state.short.insert(model.to_owned(), Instant::now() + delay);
            }
        }
        Ok(())
    }
    pub(super) async fn check_short_cooldown(
        &self,
        credential: &CredentialSnapshot,
        model: &str,
        paid: bool,
        cancel: &CancellationToken,
    ) -> Result<(), ExecutionError> {
        self.check_tos_pause(cancel).await?;
        if paid || cooling_disabled(&self.config, credential) {
            return Ok(());
        }
        let Some(entry) = self.credits_entry(credential).await else {
            return Ok(());
        };
        let state = entry.lock().await;
        let remaining = if let Some(home) = &self.home {
            let key = format!(
                "{}:{:x}",
                key("short-cooldown", credential, &state.scope),
                Sha256::digest(model.as_bytes())
            );
            match home.kv_get(&key, cancel).await.map_err(storage)? {
                Some(raw) => {
                    let until = std::str::from_utf8(&raw)
                        .map_err(storage)?
                        .trim()
                        .parse::<i64>()
                        .map_err(storage)?;
                    let remaining = DateTime::<Utc>::from_timestamp_nanos(until)
                        .signed_duration_since(Utc::now())
                        .to_std()
                        .ok();
                    if remaining.is_none() {
                        home.kv_delete(&[&key], cancel).await.map_err(storage)?;
                    }
                    remaining
                }
                None => None,
            }
        } else {
            state
                .short
                .get(model)
                .and_then(|until| until.checked_duration_since(Instant::now()))
        };
        if let Some(remaining) = remaining {
            let mut error = failure(
                StatusCode::TOO_MANY_REQUESTS,
                "selected Antigravity model is in short cooldown",
            );
            error.retry_after = Some(remaining);
            return Err(error);
        }
        Ok(())
    }
    async fn clear_credits_failure(
        &self,
        credential: &CredentialSnapshot,
        entry: &Arc<tokio::sync::Mutex<Entry>>,
        cancel: &CancellationToken,
    ) {
        let mut state = entry.lock().await;
        if let Some(home) = &self.home {
            let balance_key = key("credits-balance", credential, &state.scope);
            let hint_key = key("credits-hint", credential, &state.scope);
            let result = async {
                let balance = home.kv_get(&balance_key, cancel).await?;
                let raw_hint = home.kv_get(&hint_key, cancel).await?;
                let Some(raw_hint) = raw_hint else {
                    return Ok::<_, crate::home::HomeError>(true);
                };
                let Ok(hint) = serde_json::from_slice::<Hint>(&raw_hint) else {
                    return Ok(false);
                };
                if !hint.known || hint.available {
                    return Ok(true);
                }
                if !state.failed && hint.fresh(Utc::now()) {
                    return Ok(true);
                }
                let empty = serde_json::to_vec(&Hint {
                    updated_at: Some(Utc::now()),
                    ..Default::default()
                })
                .expect("finite hint");
                if let Some(balance) = balance.filter(|raw| raw.as_ref() != b"null") {
                    let Ok(record) = serde_json::from_slice::<Balance>(&balance) else {
                        return Ok(false);
                    };
                    if record.write_version.trim().is_empty() {
                        return Ok(false);
                    }
                    let mut guard = hint;
                    guard.updated_at = Some(
                        guard.updated_at.unwrap_or_else(Utc::now)
                            - chrono::Duration::nanoseconds(1),
                    );
                    let guard = serde_json::to_vec(&guard).expect("finite hint");
                    if !home
                        .kv_cas(&hint_key, Some(&raw_hint), &guard, KV_TTL, cancel)
                        .await?
                    {
                        return Ok(false);
                    }
                    if !home
                        .kv_cas(&balance_key, Some(&balance), b"null", KV_TTL, cancel)
                        .await?
                    {
                        return Ok(false);
                    }
                    home.kv_cas(&hint_key, Some(&guard), &empty, KV_TTL, cancel)
                        .await
                } else {
                    home.kv_cas(&hint_key, Some(&raw_hint), &empty, KV_TTL, cancel)
                        .await
                }
            }
            .await;
            if matches!(result, Ok(true)) {
                state.failed = false;
                state.balance = None;
                state.hint = None;
            }
        } else {
            let clear = state.hint.as_ref().is_some_and(|hint| {
                hint.known && !hint.available && (state.failed || !hint.fresh(Utc::now()))
            });
            state.failed = false;
            if clear {
                state.balance = None;
                state.hint = None;
            }
        }
    }
}

fn tos_pause_window(config: &Value) -> Option<Duration> {
    let raw = config
        .pointer("/antigravity/tos-pause-window")
        .or_else(|| config.pointer("/oauth/providers/antigravity/tos-pause-window"))
        .and_then(Value::as_str)?
        .trim();
    let nanos = crate::runtime::cli::parse_duration(raw)?;
    (nanos > 0).then(|| Duration::from_nanos(nanos as u64))
}

async fn apply_tos_pause(
    config: &Value,
    home: Option<&crate::home::HomeClient>,
    status: StatusCode,
    body: &[u8],
    cancel: &CancellationToken,
) {
    if status != StatusCode::FORBIDDEN || cancel.is_cancelled() {
        return;
    }
    let Some(window) = tos_pause_window(config) else {
        return;
    };
    let Ok(value) = serde_json::from_slice::<Value>(body) else {
        return;
    };
    let value = value
        .as_array()
        .and_then(|items| items.first())
        .unwrap_or(&value);
    let value = value
        .get("response")
        .filter(|response| response.get("error").is_some())
        .unwrap_or(value);
    let code = value
        .pointer("/error/code")
        .and_then(|code| code.as_i64().or_else(|| code.as_str()?.parse().ok()));
    let rpc_status = value
        .pointer("/error/status")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if !(code == Some(403) && rpc_status.eq_ignore_ascii_case("PERMISSION_DENIED")
        || code == Some(7)
            && (rpc_status.is_empty() || rpc_status.eq_ignore_ascii_case("PERMISSION_DENIED")))
        || !policy::details(value).any(|detail| {
            detail["reason"]
                .as_str()
                .is_some_and(|reason| reason.trim().eq_ignore_ascii_case("TOS_VIOLATION"))
        })
    {
        return;
    }
    let until = Utc::now() + chrono::Duration::from_std(window).expect("Go duration fits chrono");
    *TOS_PAUSE_UNTIL
        .lock()
        .unwrap_or_else(|error| error.into_inner()) = Some(until);
    if let Some(home) = home {
        let payload = until.timestamp_nanos_opt().unwrap_or_default().to_string();
        if let Err(error) = home
            .kv_set(
                TOS_PAUSE_KEY,
                payload.as_bytes(),
                SetOptions {
                    ex: window + Duration::from_secs(5),
                    ..Default::default()
                },
                cancel,
            )
            .await
        {
            tracing::warn!(%error, "Antigravity TOS pause write failed");
        }
    }
    tracing::warn!(?window, %until, "Antigravity pool TOS pause armed");
}

async fn probe_response(
    transport: &Transport,
    wire: crate::transport::TransportRequest,
    cancel: &CancellationToken,
) -> Result<Value, ProbeFailure> {
    let response = tokio::select! { biased;
        _ = cancel.cancelled() => return Err(cancelled().into()),
        response = transport.send(wire) => response.map_err(|error| failure(StatusCode::BAD_GATEWAY, error.to_string()))?,
    };
    let status = response.status;
    let headers = response.headers;
    let raw = bounded(response.body, cancel, 1 << 20).await?;
    if !status.is_success() {
        return Err(ProbeFailure {
            kind: aicode::classify(status, &raw),
            error: upstream_error(status, headers, raw),
        });
    }
    let value: Value = serde_json::from_slice(&raw)
        .map_err(|error| failure(StatusCode::BAD_GATEWAY, error.to_string()))?;
    if let Some(error) = rpc_error(&value, &headers) {
        return Err(ProbeFailure {
            kind: aicode::classify(status, &raw),
            error,
        });
    }
    Ok(value)
}
async fn publish_home(
    home: &crate::home::HomeClient,
    credential: &CredentialSnapshot,
    scope: &str,
    balance: Option<&Balance>,
    hint: &Hint,
    cancel: &CancellationToken,
) -> Result<(), ExecutionError> {
    let hint = serde_json::to_vec(hint).map_err(storage)?;
    if !home
        .kv_set(
            &key("credits-hint", credential, scope),
            &hint,
            SetOptions {
                ex: KV_TTL,
                ..Default::default()
            },
            cancel,
        )
        .await
        .map_err(storage)?
    {
        return Err(storage("hint write rejected"));
    }
    let balance_key = key("credits-balance", credential, scope);
    if let Some(balance) = balance {
        let balance = serde_json::to_vec(balance).map_err(storage)?;
        home.kv_set(
            &balance_key,
            &balance,
            SetOptions {
                ex: KV_TTL,
                ..Default::default()
            },
            cancel,
        )
        .await
        .map_err(storage)?;
    } else {
        home.kv_delete(&[&balance_key], cancel)
            .await
            .map_err(storage)?;
    }
    Ok(())
}
fn parse_balance(value: &Value) -> Option<(Option<Balance>, Hint)> {
    if !value.is_object() {
        return None;
    }
    let tier = value
        .pointer("/paidTier/id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_owned();
    let mut hint = Hint {
        known: true,
        paid_tier_id: tier.clone(),
        updated_at: Some(Utc::now()),
        ..Default::default()
    };
    for credit in value
        .pointer("/paidTier/availableCredits")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if !credit["creditType"]
            .as_str()
            .is_some_and(|kind| kind.eq_ignore_ascii_case("GOOGLE_ONE_AI"))
        {
            continue;
        }
        let parse = |value: &Value| {
            value
                .as_f64()
                .or_else(|| value.as_str()?.trim().parse::<f64>().ok())
                .filter(|value| value.is_finite())
        };
        let Some(amount) = parse(&credit["creditAmount"]) else {
            continue;
        };
        let minimum = &credit["minimumCreditAmountForUsage"];
        let min = if minimum.is_null() || minimum.as_str() == Some("") {
            Some(0.0)
        } else {
            parse(minimum)
        };
        let Some(min) = min.filter(|value| *value >= 0.0) else {
            continue;
        };
        let integer = |value: &Value| {
            value
                .as_i64()
                .or_else(|| value.as_str()?.trim().parse::<i64>().ok())
        };
        let exact = integer(&credit["creditAmount"]).zip(
            if minimum.is_null() || minimum.as_str() == Some("") {
                Some(0)
            } else {
                integer(minimum)
            },
        );
        let balance = Balance {
            credit_amount: amount,
            min_credit_amount: min,
            credit_amount_int64: exact.map_or(0, |(amount, _)| amount),
            min_credit_amount_int64: exact.map_or(0, |(_, min)| min),
            exact_int64: exact.is_some(),
            paid_tier_id: tier,
            known: true,
            write_version: uuid::Uuid::new_v4().to_string(),
        };
        hint.available = balance.available();
        hint.credit_amount = amount;
        hint.min_credit_amount = min;
        return Some((Some(balance), hint));
    }
    Some((None, hint))
}
fn parse_aicode_balance(value: &Value, business: bool) -> Option<(Option<Balance>, Hint)> {
    let summary = value
        .get("quotaSummary")
        .or_else(|| value.get("quota_summary"));
    let overage = value
        .get("overageInfo")
        .or_else(|| value.get("overage_info"));
    let groups = value.get("groups").and_then(Value::as_array);
    if !summary.is_some_and(Value::is_object)
        && !groups.is_some_and(|groups| {
            groups.iter().any(|group| {
                group["buckets"]
                    .as_array()
                    .is_some_and(|buckets| !buckets.is_empty())
            })
        })
        && !(business && overage.is_some_and(Value::is_object))
    {
        return None;
    }
    let mut hint = Hint {
        known: true,
        updated_at: Some(Utc::now()),
        ..Default::default()
    };
    for credit in value
        .get("availableCredits")
        .or_else(|| value.get("available_credits"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let kind = credit
            .get("creditType")
            .or_else(|| credit.get("credit_type"));
        if !kind.is_some_and(|kind| {
            kind.as_str()
                .is_some_and(|kind| kind.eq_ignore_ascii_case("GOOGLE_ONE_AI") || kind == "1")
                || kind.as_i64() == Some(1)
        }) {
            continue;
        }
        let integer = |camel: &str, snake: &str| -> Option<i64> {
            match credit
                .get(camel)
                .or_else(|| credit.get(snake))
                .filter(|value| !value.is_null())
            {
                None => Some(0),
                Some(value) => value
                    .as_i64()
                    .or_else(|| value.as_str()?.trim().parse().ok()),
            }
        };
        let amount = integer("creditAmount", "credit_amount")?;
        let min = integer("minimumUsableCreditAmount", "minimum_usable_credit_amount")?;
        if min < 0 {
            continue;
        }
        let balance = Balance {
            known: true,
            credit_amount: amount as f64,
            min_credit_amount: min as f64,
            credit_amount_int64: amount,
            min_credit_amount_int64: min,
            exact_int64: true,
            write_version: uuid::Uuid::new_v4().to_string(),
            ..Default::default()
        };
        hint.available = balance.available();
        hint.credit_amount = amount as f64;
        hint.min_credit_amount = min as f64;
        return Some((Some(balance), hint));
    }
    hint.available = overage
        .and_then(|overage| overage.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    Some((None, hint))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parsed_balances_reject_nonfinite_zero_and_negative_minima_and_keep_exact_integers() {
        for (amount, minimum, expected) in [
            ("10", "", true),
            ("10", "0", true),
            ("0", "0", false),
            ("10", "11", false),
            ("10", "-1", false),
            ("NaN", "1", false),
            ("inf", "1", false),
        ] {
            let value = json!({"paidTier":{"availableCredits":[{"creditType":"GOOGLE_ONE_AI","creditAmount":amount,"minimumCreditAmountForUsage":minimum}]}});
            assert_eq!(
                parse_balance(&value).unwrap().1.available,
                expected,
                "{value}"
            );
        }
        let (balance, hint) = parse_balance(&json!({"paidTier":{"availableCredits":[{"creditType":"GOOGLE_ONE_AI","creditAmount":"9007199254740992","minimumCreditAmountForUsage":"9007199254740993"}]}})).unwrap();
        assert!(balance.unwrap().exact_int64);
        assert!(!hint.available);
        assert!(
            !parse_balance(&json!({"paidTier":{"availableCredits":[]}}))
                .unwrap()
                .1
                .available
        );
        assert!(!parse_balance(&json!({"paidTier":{"availableCredits":[{"creditType":"OTHER","creditAmount":"10"}]}})).unwrap().1.available);
    }
    #[test]
    fn scope_keys_follow_epoch_and_grant_identity_not_access_token_refresh() {
        let mut credential = CredentialSnapshot {
            id: "auth".into(),
            ..Default::default()
        };
        credential
            .metadata
            .insert("refresh_token".into(), json!("grant"));
        let first = scope(&credential, false);
        credential
            .metadata
            .insert("access_token".into(), json!("new"));
        assert_eq!(scope(&credential, false), first);
        credential.registration_epoch = 9;
        assert_eq!(
            key("credits-hint", &credential, &scope(&credential, true)),
            "cpa:antigravity:credits-hint:auth:epoch-9"
        );
    }
    #[test]
    fn aicode_balance_preserves_int64_minimum_and_business_overage() {
        let (_, hint) = parse_aicode_balance(&json!({"quotaSummary":{},"availableCredits":[{"creditType":1,"creditAmount":"9007199254740992","minimumUsableCreditAmount":"9007199254740993"}]}), false).unwrap();
        assert!(!hint.available);
        assert!(
            parse_aicode_balance(&json!({"overage_info":{"enabled":true}}), true)
                .unwrap()
                .1
                .available
        );
        assert!(parse_aicode_balance(&json!({"overage_info":{"enabled":true}}), false).is_none());
        assert!(parse_aicode_balance(&json!({"availableCredits":[]}), false).is_none());
    }

    #[tokio::test]
    async fn registration_change_cancels_old_probe_and_stale_owner_cannot_rewind_hints() {
        let provider = AntigravityProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let mut credential = CredentialSnapshot {
            id: "auth".into(),
            registration_epoch: 1,
            ..Default::default()
        };
        let entry = provider.credits_entry(&credential).await.unwrap();
        let old_probe = entry.lock().await.probe.clone();
        credential.registration_epoch = 2;
        provider.credits_entry(&credential).await.unwrap();
        assert!(old_probe.is_cancelled());
        assert_eq!(entry.lock().await.scope, "epoch:2");
        credential.registration_epoch = 1;
        assert!(provider.credits_entry(&credential).await.is_none());
    }

    #[tokio::test]
    async fn unavailable_hint_expires_and_success_clears_only_unavailable_state() {
        let provider = AntigravityProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let credential = CredentialSnapshot {
            id: "auth".into(),
            registration_epoch: 1,
            ..Default::default()
        };
        let entry = provider.credits_entry(&credential).await.unwrap();
        entry.lock().await.hint = Some(Hint {
            known: true,
            available: false,
            updated_at: Some(Utc::now()),
            ..Default::default()
        });
        let cancel = CancellationToken::new();
        assert_eq!(
            provider
                .credits_candidate_rank(&credential, &cancel)
                .await
                .unwrap(),
            None
        );
        entry.lock().await.hint.as_mut().unwrap().updated_at =
            Some(Utc::now() - chrono::Duration::seconds(601));
        assert_eq!(
            provider
                .credits_candidate_rank(&credential, &cancel)
                .await
                .unwrap(),
            Some(false)
        );
        provider
            .clear_credits_failure(&credential, &entry, &cancel)
            .await;
        assert!(entry.lock().await.hint.is_none());
        entry.lock().await.hint = Some(Hint {
            known: true,
            available: true,
            updated_at: Some(Utc::now()),
            ..Default::default()
        });
        provider
            .clear_credits_failure(&credential, &entry, &cancel)
            .await;
        assert!(entry.lock().await.hint.as_ref().unwrap().available);
    }
}

#[cfg(test)]
mod rank_tests {
    use super::*;

    #[tokio::test]
    async fn credits_rank_prefers_known_available_and_rejects_fresh_unavailable_or_stale_owner() {
        let provider = AntigravityProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(json!({})),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let mut credential = CredentialSnapshot {
            id: "rank".into(),
            registration_epoch: 2,
            ..Default::default()
        };
        let cancel = CancellationToken::new();
        assert_eq!(
            provider
                .credits_candidate_rank(&credential, &cancel)
                .await
                .unwrap(),
            Some(false)
        );
        let entry = provider.credits_entry(&credential).await.unwrap();
        for (available, age, rank) in [
            (true, 0, Some(true)),
            (true, 601, Some(true)),
            (false, 0, None),
            (false, 601, Some(false)),
        ] {
            entry.lock().await.hint = Some(Hint {
                known: true,
                available,
                updated_at: Some(Utc::now() - chrono::Duration::seconds(age)),
                ..Default::default()
            });
            assert_eq!(
                provider
                    .credits_candidate_rank(&credential, &cancel)
                    .await
                    .unwrap(),
                rank
            );
        }
        entry.lock().await.hint = None;
        entry.lock().await.balance = Some(Balance {
            known: true,
            ..Default::default()
        });
        assert_eq!(
            provider
                .credits_candidate_rank(&credential, &cancel)
                .await
                .unwrap(),
            None
        );
        credential.registration_epoch = 1;
        assert_eq!(
            provider
                .credits_candidate_rank(&credential, &cancel)
                .await
                .unwrap(),
            None
        );
    }

    #[test]
    fn tos_pause_is_opt_in_and_accepts_only_positive_go_durations() {
        for raw in [
            "", "0", "off", "OFF", "false", "none", "disabled", "-1s", "garbage",
        ] {
            assert!(tos_pause_window(&json!({"antigravity":{"tos-pause-window":raw}})).is_none());
        }
        assert_eq!(
            tos_pause_window(&json!({"antigravity":{"tos-pause-window":" 1h30m "}})),
            Some(Duration::from_secs(5400))
        );
    }
}

#[cfg(test)]
mod probe_tests {
    use super::*;
    use axum::{Router, extract::State, response::Response, routing::any};
    use tokio::sync::{mpsc, oneshot};

    type ProbeReply = (StatusCode, Body);
    static TOS_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    async fn upstream() -> (
        String,
        mpsc::UnboundedReceiver<(String, oneshot::Sender<ProbeReply>)>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (send, received) = mpsc::unbounded_channel::<(String, oneshot::Sender<ProbeReply>)>();
        let app = Router::new()
            .route(
                "/{*path}",
                any(
                    async |State(send): State<
                        mpsc::UnboundedSender<(String, oneshot::Sender<ProbeReply>)>,
                    >,
                           uri: http::Uri| {
                        let (reply, result) = oneshot::channel();
                        send.send((uri.path().to_owned(), reply)).unwrap();
                        let (status, body) = result.await.unwrap();
                        Response::builder()
                            .status(status)
                            .header("content-type", "application/json")
                            .body(body)
                            .unwrap()
                    },
                ),
            )
            .with_state(send);
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (base, received, server)
    }

    #[tokio::test]
    async fn bounded_probe_errors_preserve_complete_tos_evidence_but_never_partial_or_oversized_bodies()
     {
        let (base, mut requests, server) = upstream().await;
        let transport = Arc::new(Transport::new(Default::default()).unwrap());
        let tos = json!({"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"TOS_VIOLATION"}]}}).to_string();
        for (status, body, preserved) in [
            (StatusCode::FORBIDDEN, Body::from(tos.clone()), true),
            (StatusCode::OK, Body::from(tos.clone()), true),
            (
                StatusCode::FORBIDDEN,
                Body::from(format!("{tos}{}", " ".repeat(1 << 20))),
                false,
            ),
            (
                StatusCode::FORBIDDEN,
                Body::from_stream(futures_util::stream::iter([
                    Ok(Bytes::from(tos.clone())),
                    Err(std::io::Error::other("truncated probe body")),
                ])),
                false,
            ),
        ] {
            let request = PreparedRequest {
                method: Method::POST,
                url: url::Url::parse(&format!("{base}/probe")).unwrap(),
                headers: HeaderMap::new(),
                body: Bytes::new(),
                proxy_override: None,
            };
            let wire = request_transport(&request, &CredentialSnapshot::default(), &json!({}));
            let transport = transport.clone();
            let pending = tokio::spawn(async move {
                probe_response(&transport, wire, &CancellationToken::new()).await
            });
            requests
                .recv()
                .await
                .unwrap()
                .1
                .send((status, body))
                .unwrap();
            let error = pending.await.unwrap().unwrap_err().error;
            let evidence: Value = serde_json::from_slice(&error.body).unwrap_or(Value::Null);
            assert_eq!(
                policy::details(&evidence).any(|detail| detail["reason"] == "TOS_VIOLATION"),
                preserved
            );
            if preserved {
                assert_eq!(error.status, StatusCode::FORBIDDEN);
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn auto_dark_launch_is_decoupled_deduplicated_read_only_and_shutdown_cancellable() {
        let _tos = TOS_TEST.lock().await;
        let (base, mut requests, server) = upstream().await;
        let provider = AntigravityProvider::new(
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(
                json!({"quota-exceeded":{"antigravity-credits":true},"antigravity":{"aicode-endpoint-mode":"auto","tos-pause-window":"1h"}}),
            ),
            Arc::new(Catalogs::embedded().unwrap()),
            None,
        );
        let credential = Arc::new(CredentialSnapshot {
            id: "shadow".into(),
            registration_epoch: 1,
            provider: "antigravity".into(),
            metadata: BTreeMap::from([
                ("access_token".into(), json!("access")),
                ("project_id".into(), json!("project")),
                ("base_url".into(), json!(base)),
                ("aicode_base_url".into(), json!(base)),
            ]),
            ..Default::default()
        });
        provider.reconcile_catalog_owners(std::slice::from_ref(&credential));
        assert!(
            provider
                .install_catalog(
                    &credential,
                    catalog::CatalogSnapshot {
                        aicode_flags_loaded: true,
                        aicode_experiment_flags: BTreeMap::from([(
                            "dark-launch-aicode-quota-status".into(),
                            true
                        )]),
                        ..Default::default()
                    }
                )
                .await
                .unwrap()
        );
        provider.aicode_tokens.lock().unwrap().insert(
            aicode::cache_key(&credential),
            (Instant::now() + Duration::from_secs(3600), "aicode".into()),
        );
        let entry = provider.credits_entry(&credential).await.unwrap();
        for (quota_status, quota_body) in [
            (
                StatusCode::OK,
                json!({"quotaSummary":{},"availableCredits":[{"creditType":1,"creditAmount":"999","minimumUsableCreditAmount":"1"}]}),
            ),
            (
                StatusCode::FORBIDDEN,
                json!({"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"TOS_VIOLATION"}]}}),
            ),
        ] {
            {
                let mut state = entry.lock().await;
                state.hint = None;
                state.last_attempt = None;
            }
            provider
                .refresh_credits(credential.clone(), &CancellationToken::new(), &base)
                .await;
            let (path, reply) = requests.recv().await.unwrap();
            assert_eq!(path, "/v1internal:loadCodeAssist");
            reply
                .send((
                    StatusCode::OK,
                    Body::from(json!({"paidTier":{"availableCredits":[]}}).to_string()),
                ))
                .unwrap();
            let (path, quota_reply) = requests.recv().await.unwrap();
            assert_eq!(path, "/v1alpha:fetchQuotaStatus");
            assert!(!entry.lock().await.hint.as_ref().unwrap().available);
            // A second authoritative refresh completes even while the first shadow is stalled.
            {
                let mut state = entry.lock().await;
                state.hint = None;
                state.last_attempt = None;
            }
            provider
                .refresh_credits(credential.clone(), &CancellationToken::new(), &base)
                .await;
            let (path, reply) = requests.recv().await.unwrap();
            assert_eq!(path, "/v1internal:loadCodeAssist");
            reply.send((StatusCode::OK, Body::from(json!({"paidTier":{"availableCredits":[{"creditType":"GOOGLE_ONE_AI","creditAmount":"400","minimumCreditAmountForUsage":"1"}]}}).to_string()))).unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while entry
                    .lock()
                    .await
                    .hint
                    .as_ref()
                    .is_none_or(|hint| hint.credit_amount != 400.0)
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(requests.try_recv().is_err());
            quota_reply
                .send((quota_status, Body::from(quota_body.to_string())))
                .unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while entry.lock().await.shadow_in_flight {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                entry.lock().await.hint.as_ref().unwrap().credit_amount,
                400.0
            );
            provider
                .check_tos_pause(&CancellationToken::new())
                .await
                .unwrap();
        }
        {
            let mut state = entry.lock().await;
            state.hint = None;
            state.last_attempt = None;
        }
        provider
            .refresh_credits(credential, &CancellationToken::new(), &base)
            .await;
        requests
            .recv()
            .await
            .unwrap()
            .1
            .send((StatusCode::OK, Body::from("{}")))
            .unwrap();
        let (_, blocked_shadow) = requests.recv().await.unwrap();
        let lifetime = entry.lock().await.probe.clone();
        drop(provider);
        assert!(
            lifetime.is_cancelled(),
            "detached token acquisition must not retain Credits"
        );
        drop(blocked_shadow);
        server.abort();
    }

    #[tokio::test]
    async fn authoritative_aicode_http_and_inband_tos_errors_arm_pause_without_fallback_or_hint() {
        let _tos = TOS_TEST.lock().await;
        for status in [StatusCode::FORBIDDEN, StatusCode::OK] {
            *TOS_PAUSE_UNTIL.lock().unwrap() = None;
            let (base, mut requests, server) = upstream().await;
            let provider = AntigravityProvider::new(
                Arc::new(Transport::new(Default::default()).unwrap()),
                None,
                Arc::new(
                    json!({"quota-exceeded":{"antigravity-credits":true},"antigravity":{"aicode-endpoint-mode":"v1alpha","tos-pause-window":"1h"}}),
                ),
                Arc::new(Catalogs::embedded().unwrap()),
                None,
            );
            let credential = Arc::new(CredentialSnapshot {
                id: "authoritative-tos".into(),
                registration_epoch: 1,
                metadata: BTreeMap::from([
                    ("access_token".into(), json!("tos-probe-token")),
                    ("base_url".into(), json!(base)),
                ]),
                ..Default::default()
            });
            provider.aicode_tokens.lock().unwrap().insert(
                aicode::cache_key(&credential),
                (Instant::now() + Duration::from_secs(3600), "aicode".into()),
            );
            let entry = provider.credits_entry(&credential).await.unwrap();
            provider
                .refresh_credits(credential, &CancellationToken::new(), &base)
                .await;
            let (path, reply) = requests.recv().await.unwrap();
            assert_eq!(path, "/v1alpha:fetchQuotaStatus");
            reply.send((status, Body::from(json!({"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"TOS_VIOLATION"}]}}).to_string()))).unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                while TOS_PAUSE_UNTIL.lock().unwrap().is_none() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(entry.lock().await.hint.is_none());
            assert!(requests.try_recv().is_err());
            assert!(
                provider
                    .check_tos_pause(&CancellationToken::new())
                    .await
                    .unwrap_err()
                    .request_scoped
            );
            server.abort();
        }
        *TOS_PAUSE_UNTIL.lock().unwrap() = None;
    }
}
