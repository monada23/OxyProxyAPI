//! Serialized, durable standalone ledger.
//!
//! A Store owns one SQLite connection on one blocking worker.  Every mutation
//! (including admission and settlement) therefore has a single linearization
//! point and never races a second connection.

use crate::core::{
    Admission, AdmissionRequest, AttemptStart, ResetCommand, ResetResult, Scope, ScopeSnapshot,
    Settlement,
};
use crate::usage::{self, BillingStatus, PriceResult, PriceSpec, PricingMode};
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use base64::Engine;
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    path::Path,
    sync::Arc,
    thread,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;
mod ledger;
mod phases;
mod statistics;
use ledger::migrate_usage_parts;
use ledger::{
    admit, migrate_counters, recover_started, reset, settle, start_attempt, usage_summary,
};

pub const COMMAND_CAPACITY: usize = 256;

#[derive(Debug, thiserror::Error, Clone)]
pub enum StoreError {
    #[error("storage unavailable")]
    Storage(String),
    #[error("accounting overflow")]
    Accounting,
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("not found")]
    NotFound,
    #[error("conflict: {0}")]
    Conflict(String),
    #[error("key quota exhausted")]
    QuotaExhausted { code: String, retry_at: Option<i64> },
    #[error("key expired")]
    Expired,
    #[error("key disabled")]
    Disabled,
    #[error("usage reconciliation is pending")]
    PendingReconciliation,
    #[error("pricing unavailable")]
    PricingUnavailable,
    #[error("key policy changed")]
    PolicyChanged,
    #[error("request channel closed")]
    Closed,
}

impl IntoResponse for StoreError {
    fn into_response(self) -> Response {
        let (status, code, message, retry_at): (StatusCode, String, String, Option<i64>) =
            match self {
                Self::Storage(_) => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "storage_unavailable".into(),
                    "The storage service is unavailable.".into(),
                    None,
                ),
                Self::Accounting => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "accounting_error".into(),
                    "Usage accounting could not be completed.".into(),
                    None,
                ),
                Self::Invalid(message) => (
                    StatusCode::BAD_REQUEST,
                    "invalid_request".into(),
                    message,
                    None,
                ),
                Self::NotFound => (
                    StatusCode::NOT_FOUND,
                    "not_found".into(),
                    "The requested resource was not found.".into(),
                    None,
                ),
                Self::Conflict(code) => (
                    StatusCode::CONFLICT,
                    code,
                    "The requested change conflicts with current state.".into(),
                    None,
                ),
                Self::QuotaExhausted { code, retry_at } => (
                    StatusCode::TOO_MANY_REQUESTS,
                    code,
                    "The API key quota is exhausted.".into(),
                    retry_at,
                ),
                Self::Expired => (
                    StatusCode::FORBIDDEN,
                    "api_key_expired".into(),
                    "The API key has expired.".into(),
                    None,
                ),
                Self::Disabled => (
                    StatusCode::FORBIDDEN,
                    "api_key_disabled".into(),
                    "The API key is disabled.".into(),
                    None,
                ),
                Self::PendingReconciliation => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "usage_pending_reconciliation".into(),
                    "Usage requires reconciliation.".into(),
                    None,
                ),
                Self::PricingUnavailable => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "pricing_unavailable".into(),
                    "No price is configured for this request.".into(),
                    None,
                ),
                Self::PolicyChanged => (
                    StatusCode::CONFLICT,
                    "policy_changed".into(),
                    "The key policy changed; retry selection.".into(),
                    None,
                ),
                Self::Closed => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "storage_unavailable".into(),
                    "The storage service is unavailable.".into(),
                    None,
                ),
            };
        let mut response = (status, Json(serde_json::json!({"error":{"type":if status.is_server_error(){"server_error"}else if status==StatusCode::TOO_MANY_REQUESTS {"rate_limit_error"}else{"invalid_request_error"},"code":code,"message":message}}))).into_response();
        if let Some(at) = retry_at {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs() as i64);
            if let Ok(value) = (at.saturating_sub(now)).max(0).to_string().parse() {
                response
                    .headers_mut()
                    .insert(axum::http::header::RETRY_AFTER, value);
            }
        }
        response
    }
}

impl From<rusqlite::Error> for StoreError {
    fn from(value: rusqlite::Error) -> Self {
        Self::Storage(value.to_string())
    }
}
impl From<usage::UsageError> for StoreError {
    fn from(value: usage::UsageError) -> Self {
        match value {
            usage::UsageError::Overflow => Self::Accounting,
            other => Self::Invalid(other.to_string()),
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ProviderGroup {
    pub id: i64,
    pub name: String,
    pub provider_ids: Vec<String>,
}
#[derive(Clone, Debug, Serialize)]
pub struct CredentialGroup {
    pub id: i64,
    pub name: String,
    pub credential_ids: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderInfo {
    pub provider_id: String,
    pub display_name: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialInfo {
    pub credential_id: String,
    pub provider_id: String,
    pub name: String,
    pub auth_index: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupPatch {
    pub name: Option<String>,
    pub provider_ids: Option<Vec<String>>,
    pub credential_ids: Option<Vec<String>>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupCreate {
    pub name: String,
    #[serde(default)]
    pub provider_ids: Vec<String>,
    #[serde(default)]
    pub credential_ids: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct KeyResource {
    pub id: i64,
    pub name: String,
    pub key_prefix: String,
    pub source: String,
    pub status: String,
    pub provider_group_id: Option<i64>,
    pub credential_group_id: Option<i64>,
    pub quota_usd: String,
    pub limit_5h_usd: String,
    pub limit_1d_usd: String,
    pub limit_7d_usd: String,
    pub expires_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
    pub revoked: bool,
    pub config_present: bool,
    pub policy_managed: bool,
}
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyCreate {
    pub name: String,
    #[serde(default, deserialize_with = "non_null")]
    pub key: Option<String>,
    pub provider_group_id: Option<i64>,
    pub credential_group_id: Option<i64>,
    #[serde(default, deserialize_with = "non_null")]
    pub quota_usd: Option<String>,
    #[serde(default, deserialize_with = "non_null")]
    pub limit_5h_usd: Option<String>,
    #[serde(default, deserialize_with = "non_null")]
    pub limit_1d_usd: Option<String>,
    #[serde(default, deserialize_with = "non_null")]
    pub limit_7d_usd: Option<String>,
    pub expires_at: Option<String>,
}
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyPatch {
    #[serde(default, deserialize_with = "non_null")]
    pub name: Option<String>,
    #[serde(default, deserialize_with = "non_null")]
    pub status: Option<String>,
    #[serde(default, deserialize_with = "nullable")]
    pub provider_group_id: Option<Option<i64>>,
    #[serde(default, deserialize_with = "nullable")]
    pub credential_group_id: Option<Option<i64>>,
    #[serde(default, deserialize_with = "non_null")]
    pub quota_usd: Option<String>,
    #[serde(default, deserialize_with = "non_null")]
    pub limit_5h_usd: Option<String>,
    #[serde(default, deserialize_with = "non_null")]
    pub limit_1d_usd: Option<String>,
    #[serde(default, deserialize_with = "non_null")]
    pub limit_7d_usd: Option<String>,
    #[serde(default, deserialize_with = "nullable")]
    pub expires_at: Option<Option<String>>,
}
fn non_null<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}
fn nullable<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    deserializer: D,
) -> Result<Option<Option<T>>, D::Error> {
    Option::<T>::deserialize(deserializer).map(Some)
}
#[derive(Clone, Debug, Serialize)]
pub struct CreatedKey {
    #[serde(flatten)]
    pub resource: KeyResource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}
#[derive(Clone, Debug, Serialize)]
pub struct KeyIdentity {
    pub resource: KeyResource,
    pub self_usage_only: bool,
}
#[derive(Clone, Debug, Serialize)]
pub struct UsageSummary {
    pub key_id: i64,
    #[serde(serialize_with = "serialize_time")]
    pub as_of: i64,
    pub quota: CounterView,
    pub windows: BTreeMap<String, CounterView>,
    pub totals: UsageTotals,
    pub daily: Vec<DailyUsage>,
    pub unresolved_attempts: i64,
}
#[derive(Clone, Debug, Serialize)]
pub struct CounterView {
    pub limit_usd: String,
    pub used_usd: String,
    pub remaining_usd: Option<String>,
    pub generation: i64,
    #[serde(serialize_with = "serialize_optional_time")]
    pub window_start: Option<i64>,
    #[serde(serialize_with = "serialize_optional_time")]
    pub reset_at: Option<i64>,
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct UsageTotals {
    pub requests: i64,
    pub successes: i64,
    pub failures: i64,
    pub attempts: i64,
    pub input_tokens: i64,
    pub output_tokens: i64,
    pub cache_read_tokens: i64,
    pub cache_write_tokens: i64,
    pub reasoning_tokens: i64,
    pub unclassified_tokens: i64,
    pub token_breakdown: usage::TokenBreakdown,
    pub submodal_tokens: BTreeMap<String, i64>,
    pub cache_creation_tokens_by_ttl: BTreeMap<String, i64>,
    pub iterations: Vec<IterationTotals>,
    pub media: BTreeMap<String, String>,
    pub tool: BTreeMap<String, i64>,
    pub charged_usd: String,
    pub unpriced: i64,
    pub pending: i64,
}
#[derive(Clone, Debug, Serialize)]
pub struct DailyUsage {
    pub date: String,
    #[serde(flatten)]
    pub totals: UsageTotals,
}
#[derive(Clone, Debug, Default, Serialize)]
pub struct IterationTotals {
    #[serde(rename = "type")]
    pub kind: String,
    pub model: String,
    pub count: i64,
    pub tokens: BTreeMap<String, i64>,
    pub cache_creation_tokens_by_ttl: BTreeMap<String, i64>,
}
#[derive(Clone, Debug, Serialize)]
pub struct UsageRecordView {
    pub id: i64,
    pub scope_revision: u64,
    pub pricing_revision: Option<(i64, i64)>,
    pub usage_quality: Option<usage::AccountingQuality>,
    pub raw_cost: Option<String>,
    pub execution_id: Uuid,
    pub parent_attempt_id: Uuid,
    pub request_id: Uuid,
    pub attempt_id: Uuid,
    pub key_id: i64,
    pub provider: String,
    pub credential_id: String,
    pub model: String,
    pub requested_model: String,
    pub service_tier: String,
    pub operation: String,
    pub additional: bool,
    pub failed: bool,
    #[serde(serialize_with = "serialize_time")]
    pub completed_at: i64,
    pub billing_status: String,
    pub cost_usd: Option<String>,
    pub detail: Value,
}

#[derive(Clone, Debug, Serialize)]
pub struct PriceResource {
    pub id: i64,
    pub revision: i64,
    pub provider_id: String,
    pub upstream_model: String,
    pub service_tier: String,
    pub operation: String,
    pub active: bool,
    #[serde(flatten)]
    pub spec: PriceSpec,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PriceSnapshot {
    pub id: i64,
    pub revision: i64,
    pub provider_id: String,
    pub upstream_model: String,
    pub service_tier: String,
    pub operation: String,
    pub spec: PriceSpec,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PriceBook {
    snapshots: Arc<[PriceSnapshot]>,
}
impl PriceBook {
    pub fn find(
        &self,
        provider: &str,
        model: &str,
        tier: &str,
        operation: &str,
    ) -> Option<&PriceSnapshot> {
        self.snapshots
            .iter()
            .find(|p| {
                p.provider_id == provider
                    && p.upstream_model == model
                    && p.operation == operation
                    && p.service_tier == tier
            })
            .or_else(|| {
                self.snapshots.iter().find(|p| {
                    p.provider_id == provider
                        && p.upstream_model == model
                        && p.operation == operation
                        && p.service_tier == "*"
                })
            })
    }
}
#[derive(Clone, Debug)]
pub struct PriceCreate {
    pub provider_id: String,
    pub upstream_model: String,
    pub service_tier: String,
    pub operation: String,
    pub spec: PriceSpec,
}
impl<'de> Deserialize<'de> for PriceCreate {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Input {
            provider_id: String,
            upstream_model: String,
            #[serde(default)]
            service_tier: String,
            operation: String,
            mode: PricingMode,
            #[serde(default, deserialize_with = "non_null")]
            reported_field: Option<String>,
            #[serde(default, deserialize_with = "non_null")]
            token_rates: Option<usage::TokenRates>,
            #[serde(default)]
            metric_rates: Vec<usage::MetricRate>,
        }
        let input = Input::deserialize(deserializer)?;
        Ok(Self {
            provider_id: input.provider_id,
            upstream_model: input.upstream_model,
            service_tier: input.service_tier,
            operation: input.operation,
            spec: PriceSpec {
                mode: input.mode,
                reported_field: input.reported_field,
                token_rates: input.token_rates,
                metric_rates: input.metric_rates,
            },
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct Inventory {
    pub providers: Vec<ProviderInfo>,
    pub credentials: Vec<CredentialInfo>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ScopeInfo {
    pub scope: Scope,
    pub providers: Vec<String>,
    pub credentials: Vec<String>,
}
impl ScopeInfo {
    pub fn snapshot(&self) -> ScopeSnapshot {
        scope_from_info(self.clone())
    }
}

#[derive(Clone, Debug)]
pub struct PhaseStart {
    pub execution_id: Uuid,
    pub parent_attempt_id: Uuid,
    pub model: Arc<str>,
    pub service_tier: Arc<str>,
    pub operation: Arc<str>,
    pub now: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct PhaseCompletion {
    pub execution_id: Uuid,
    pub accepted: bool,
    pub terminal: bool,
    pub failed: bool,
    pub primary: bool,
    pub additional_execution_ids: Vec<Uuid>,
}

#[derive(Clone, Debug)]
struct Reconcile {
    execution_id: Uuid,
    cost_ticks: i64,
    reason: String,
    now: i64,
}

type Reply<T> = oneshot::Sender<Result<T, StoreError>>;
enum Command {
    ProviderGroupList {
        after: Option<i64>,
        limit: i64,
        reply: Reply<Vec<ProviderGroup>>,
    },
    ProviderGroupCreate {
        input: GroupCreate,
        reply: Reply<ProviderGroup>,
    },
    ProviderGroupGet {
        id: i64,
        reply: Reply<ProviderGroup>,
    },
    ProviderGroupPatch {
        id: i64,
        input: GroupPatch,
        reply: Reply<ProviderGroup>,
    },
    ProviderGroupDelete {
        id: i64,
        reply: Reply<()>,
    },
    CredentialGroupList {
        after: Option<i64>,
        limit: i64,
        reply: Reply<Vec<CredentialGroup>>,
    },
    CredentialGroupCreate {
        input: GroupCreate,
        reply: Reply<CredentialGroup>,
    },
    CredentialGroupGet {
        id: i64,
        reply: Reply<CredentialGroup>,
    },
    CredentialGroupPatch {
        id: i64,
        input: GroupPatch,
        reply: Reply<CredentialGroup>,
    },
    CredentialGroupDelete {
        id: i64,
        reply: Reply<()>,
    },
    KeyList {
        after: Option<i64>,
        limit: i64,
        reply: Reply<Vec<KeyResource>>,
    },
    KeyCreate {
        input: KeyCreate,
        now: i64,
        reply: Reply<CreatedKey>,
    },
    KeyGet {
        id: i64,
        reply: Reply<KeyResource>,
    },
    KeyPatch {
        id: i64,
        input: KeyPatch,
        now: i64,
        reply: Reply<KeyResource>,
    },
    KeyDelete {
        id: i64,
        now: i64,
        reply: Reply<()>,
    },
    Authenticate {
        secret: String,
        now: i64,
        self_usage: bool,
        reply: Reply<Option<KeyIdentity>>,
    },
    AuthenticationRequired {
        reply: Reply<bool>,
    },
    UpsertConfigKeys {
        keys: Vec<(String, Option<String>)>,
        now: i64,
        reply: Reply<()>,
    },
    SetInventory {
        inventory: Inventory,
        reply: Reply<()>,
    },
    Scope {
        key_id: i64,
        reply: Reply<ScopeInfo>,
    },
    ProviderList {
        after: Option<String>,
        limit: i64,
        reply: Reply<Vec<ProviderInfo>>,
    },
    CredentialList {
        after: Option<String>,
        limit: i64,
        reply: Reply<Vec<CredentialInfo>>,
    },
    Admit {
        request: AdmissionRequest,
        reply: Reply<Admission>,
    },
    Start {
        request: AttemptStart,
        prices: Option<PriceBook>,
        reply: Reply<()>,
    },
    BeginPhase {
        phase: PhaseStart,
        reply: Reply<()>,
    },
    SettlePhases {
        settlement: Settlement,
        completions: Vec<PhaseCompletion>,
        reply: Reply<()>,
    },
    Settle {
        settlement: Settlement,
        reply: Reply<()>,
    },
    Reset {
        request: ResetCommand,
        reply: Reply<ResetResult>,
    },
    Usage {
        key_id: i64,
        from: Option<String>,
        to: Option<String>,
        now: i64,
        reply: Reply<UsageSummary>,
    },
    Records {
        key_id: i64,
        after: Option<i64>,
        limit: i64,
        reply: Reply<Vec<UsageRecordView>>,
    },
    Reconcile {
        key_id: i64,
        command: Reconcile,
        reply: Reply<UsageRecordView>,
    },
    PriceList {
        after: Option<i64>,
        limit: i64,
        reply: Reply<Vec<PriceResource>>,
    },
    PriceCreate {
        input: PriceCreate,
        reply: Reply<PriceResource>,
    },
    PriceGet {
        id: i64,
        reply: Reply<PriceResource>,
    },
    PriceReplace {
        id: i64,
        input: PriceCreate,
        reply: Reply<PriceResource>,
    },
    PriceDelete {
        id: i64,
        reply: Reply<()>,
    },
    PriceMatch {
        provider: String,
        model: String,
        tier: String,
        operation: String,
        reply: Reply<Option<PriceSnapshot>>,
    },
    PriceBook {
        reply: Reply<PriceBook>,
    },
    Shutdown {
        reply: Reply<()>,
    },
}

pub struct Store {
    tx: mpsc::Sender<Command>,
}

impl Store {
    /// Open (or create) the authoritative SQLite ledger.  The schema is
    /// migrated before this returns, so an unavailable database is fatal.
    pub fn open(path: impl AsRef<Path>) -> Result<Arc<Self>, StoreError> {
        let path = path.as_ref().to_path_buf();
        let (tx, mut rx) = mpsc::channel(COMMAND_CAPACITY);
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
        thread::Builder::new()
            .name("oxyproxy-ledger".into())
            .spawn(move || {
                let result = open_connection(&path).and_then(|(mut conn, lock)| {
                    migrate(&mut conn)?;
                    recover_started(&mut conn)?;
                    Ok((conn, lock))
                });
                match result {
                    Ok((mut conn, _lock)) => {
                        let _ = ready_tx.send(Ok(()));
                        let mut faulted_keys = HashSet::new();
                        loop {
                            let Some(command) = rx.blocking_recv() else {
                                break;
                            };
                            if let Command::Shutdown { reply } = command {
                                drop(conn);
                                drop(_lock);
                                let _ = reply.send(Ok(()));
                                break;
                            }
                            dispatch(&mut conn, command, &mut faulted_keys);
                        }
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(e));
                    }
                }
            })
            .map_err(|e| StoreError::Storage(e.to_string()))?;
        match ready_rx.recv().map_err(|_| StoreError::Closed)? {
            Ok(()) => Ok(Arc::new(Self { tx })),
            Err(e) => Err(e),
        }
    }

    pub async fn shutdown(&self) -> Result<(), StoreError> {
        self.send(|reply| Command::Shutdown { reply }).await
    }
    async fn send<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> Result<T, StoreError> {
        let (reply, result) = oneshot::channel();
        self.tx
            .send(make(reply))
            .await
            .map_err(|_| StoreError::Closed)?;
        result.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn provider_groups(
        &self,
        after: Option<i64>,
        limit: i64,
    ) -> Result<Vec<ProviderGroup>, StoreError> {
        self.send(|reply| Command::ProviderGroupList {
            after,
            limit,
            reply,
        })
        .await
    }
    pub async fn create_provider_group(
        &self,
        name: String,
        provider_ids: Vec<String>,
    ) -> Result<ProviderGroup, StoreError> {
        self.send(|reply| Command::ProviderGroupCreate {
            input: GroupCreate {
                name,
                provider_ids,
                credential_ids: vec![],
            },
            reply,
        })
        .await
    }
    pub async fn provider_group(&self, id: i64) -> Result<ProviderGroup, StoreError> {
        self.send(|reply| Command::ProviderGroupGet { id, reply })
            .await
    }
    pub async fn patch_provider_group(
        &self,
        id: i64,
        name: Option<String>,
        provider_ids: Option<Vec<String>>,
    ) -> Result<ProviderGroup, StoreError> {
        self.send(|reply| Command::ProviderGroupPatch {
            id,
            input: GroupPatch {
                name,
                provider_ids,
                credential_ids: None,
            },
            reply,
        })
        .await
    }
    pub async fn delete_provider_group(&self, id: i64) -> Result<(), StoreError> {
        self.send(|reply| Command::ProviderGroupDelete { id, reply })
            .await
    }
    pub async fn credential_groups(
        &self,
        after: Option<i64>,
        limit: i64,
    ) -> Result<Vec<CredentialGroup>, StoreError> {
        self.send(|reply| Command::CredentialGroupList {
            after,
            limit,
            reply,
        })
        .await
    }
    pub async fn create_credential_group(
        &self,
        name: String,
        credential_ids: Vec<String>,
    ) -> Result<CredentialGroup, StoreError> {
        self.send(|reply| Command::CredentialGroupCreate {
            input: GroupCreate {
                name,
                provider_ids: vec![],
                credential_ids,
            },
            reply,
        })
        .await
    }
    pub async fn credential_group(&self, id: i64) -> Result<CredentialGroup, StoreError> {
        self.send(|reply| Command::CredentialGroupGet { id, reply })
            .await
    }
    pub async fn patch_credential_group(
        &self,
        id: i64,
        name: Option<String>,
        credential_ids: Option<Vec<String>>,
    ) -> Result<CredentialGroup, StoreError> {
        self.send(|reply| Command::CredentialGroupPatch {
            id,
            input: GroupPatch {
                name,
                provider_ids: None,
                credential_ids,
            },
            reply,
        })
        .await
    }
    pub async fn delete_credential_group(&self, id: i64) -> Result<(), StoreError> {
        self.send(|reply| Command::CredentialGroupDelete { id, reply })
            .await
    }

    pub async fn keys(
        &self,
        after: Option<i64>,
        limit: i64,
    ) -> Result<Vec<KeyResource>, StoreError> {
        self.send(|reply| Command::KeyList {
            after,
            limit,
            reply,
        })
        .await
    }
    pub async fn create_key(&self, input: KeyCreate, now: i64) -> Result<CreatedKey, StoreError> {
        self.send(|reply| Command::KeyCreate { input, now, reply })
            .await
    }
    pub async fn key(&self, id: i64) -> Result<KeyResource, StoreError> {
        self.send(|reply| Command::KeyGet { id, reply }).await
    }
    pub async fn patch_key(
        &self,
        id: i64,
        input: KeyPatch,
        now: i64,
    ) -> Result<KeyResource, StoreError> {
        self.send(|reply| Command::KeyPatch {
            id,
            input,
            now,
            reply,
        })
        .await
    }
    pub async fn delete_key(&self, id: i64, now: i64) -> Result<(), StoreError> {
        self.send(|reply| Command::KeyDelete { id, now, reply })
            .await
    }
    pub async fn authenticate(
        &self,
        secret: impl Into<String>,
        now: i64,
        self_usage: bool,
    ) -> Result<Option<KeyIdentity>, StoreError> {
        self.send(|reply| Command::Authenticate {
            secret: secret.into(),
            now,
            self_usage,
            reply,
        })
        .await
    }
    pub async fn authentication_required(&self) -> Result<bool, StoreError> {
        self.send(|reply| Command::AuthenticationRequired { reply })
            .await
    }
    pub async fn upsert_config_keys(
        &self,
        keys: Vec<(String, Option<String>)>,
        now: i64,
    ) -> Result<(), StoreError> {
        self.send(|reply| Command::UpsertConfigKeys { keys, now, reply })
            .await
    }
    pub async fn set_inventory(&self, inventory: Inventory) -> Result<(), StoreError> {
        self.send(|reply| Command::SetInventory { inventory, reply })
            .await
    }
    pub async fn scope(&self, key_id: i64) -> Result<ScopeInfo, StoreError> {
        self.send(|reply| Command::Scope { key_id, reply }).await
    }
    pub async fn providers(
        &self,
        after: Option<String>,
        limit: i64,
    ) -> Result<Vec<ProviderInfo>, StoreError> {
        self.send(|reply| Command::ProviderList {
            after,
            limit,
            reply,
        })
        .await
    }
    pub async fn credentials(
        &self,
        after: Option<String>,
        limit: i64,
    ) -> Result<Vec<CredentialInfo>, StoreError> {
        self.send(|reply| Command::CredentialList {
            after,
            limit,
            reply,
        })
        .await
    }

    pub async fn admit(&self, request: AdmissionRequest) -> Result<Admission, StoreError> {
        self.send(|reply| Command::Admit { request, reply }).await
    }
    pub async fn start_attempt(&self, request: AttemptStart) -> Result<(), StoreError> {
        self.send(|reply| Command::Start {
            request,
            prices: None,
            reply,
        })
        .await
    }
    pub async fn start_attempt_with_prices(
        &self,
        request: AttemptStart,
        prices: PriceBook,
    ) -> Result<(), StoreError> {
        self.send(|reply| Command::Start {
            request,
            prices: Some(prices),
            reply,
        })
        .await
    }
    pub async fn begin_phase(&self, phase: PhaseStart) -> Result<(), StoreError> {
        self.send(|reply| Command::BeginPhase { phase, reply })
            .await
    }
    pub async fn settle_phases(
        &self,
        settlement: Settlement,
        completions: Vec<PhaseCompletion>,
    ) -> Result<(), StoreError> {
        self.send(|reply| Command::SettlePhases {
            settlement,
            completions,
            reply,
        })
        .await
    }
    pub async fn settle(&self, settlement: Settlement) -> Result<(), StoreError> {
        self.send(|reply| Command::Settle { settlement, reply })
            .await
    }
    pub async fn reset(&self, request: ResetCommand) -> Result<ResetResult, StoreError> {
        self.send(|reply| Command::Reset { request, reply }).await
    }
    pub async fn usage(
        &self,
        key_id: i64,
        from: Option<String>,
        to: Option<String>,
        now: i64,
    ) -> Result<UsageSummary, StoreError> {
        self.send(|reply| Command::Usage {
            key_id,
            from,
            to,
            now,
            reply,
        })
        .await
    }
    pub async fn usage_records(
        &self,
        key_id: i64,
        after: Option<i64>,
        limit: i64,
    ) -> Result<Vec<UsageRecordView>, StoreError> {
        self.send(|reply| Command::Records {
            key_id,
            after,
            limit,
            reply,
        })
        .await
    }
    pub async fn reconcile(
        &self,
        key_id: i64,
        execution_id: Uuid,
        cost_usd: String,
        reason: String,
        now: i64,
    ) -> Result<UsageRecordView, StoreError> {
        let cost_ticks = usage::decimal_ticks(&cost_usd)?;
        self.send(|reply| Command::Reconcile {
            key_id,
            command: Reconcile {
                execution_id,
                cost_ticks,
                reason,
                now,
            },
            reply,
        })
        .await
    }
    pub async fn prices(
        &self,
        after: Option<i64>,
        limit: i64,
    ) -> Result<Vec<PriceResource>, StoreError> {
        self.send(|reply| Command::PriceList {
            after,
            limit,
            reply,
        })
        .await
    }
    pub async fn create_price(&self, input: PriceCreate) -> Result<PriceResource, StoreError> {
        self.send(|reply| Command::PriceCreate { input, reply })
            .await
    }
    pub async fn price(&self, id: i64) -> Result<PriceResource, StoreError> {
        self.send(|reply| Command::PriceGet { id, reply }).await
    }
    pub async fn replace_price(
        &self,
        id: i64,
        input: PriceCreate,
    ) -> Result<PriceResource, StoreError> {
        self.send(|reply| Command::PriceReplace { id, input, reply })
            .await
    }
    pub async fn delete_price(&self, id: i64) -> Result<(), StoreError> {
        self.send(|reply| Command::PriceDelete { id, reply }).await
    }
    pub async fn price_for(
        &self,
        provider: String,
        model: String,
        tier: String,
        operation: String,
    ) -> Result<Option<PriceSnapshot>, StoreError> {
        self.send(|reply| Command::PriceMatch {
            provider,
            model,
            tier,
            operation,
            reply,
        })
        .await
    }
    pub async fn price_book(&self) -> Result<PriceBook, StoreError> {
        self.send(|reply| Command::PriceBook { reply }).await
    }
}

fn open_connection(path: &Path) -> Result<(Connection, std::fs::File), StoreError> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| StoreError::Storage(e.to_string()))?;
    }
    let mut options = std::fs::OpenOptions::new();
    options.create(true).read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut lock_path = path.as_os_str().to_os_string();
    lock_path.push(".lock");
    let lock = options
        .open(lock_path)
        .map_err(|e| StoreError::Storage(e.to_string()))?;
    lock.try_lock()
        .map_err(|e| StoreError::Storage(format!("ledger already locked: {e}")))?;
    let file = options
        .open(path)
        .map_err(|e| StoreError::Storage(e.to_string()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .map_err(|e| StoreError::Storage(e.to_string()))?;
    }
    drop(file);
    let conn = Connection::open(path)?;
    conn.busy_timeout(std::time::Duration::from_secs(5))?;
    conn.set_prepared_statement_cache_capacity(64);
    conn.pragma_update(None, "foreign_keys", true)?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    Ok((conn, lock))
}

fn migrate(conn: &mut Connection) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    tx.execute_batch(r#"
      CREATE TABLE IF NOT EXISTS schema_migrations(version INTEGER PRIMARY KEY);
      CREATE TABLE IF NOT EXISTS provider_groups(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE);
      CREATE TABLE IF NOT EXISTS provider_inventory(provider_id TEXT PRIMARY KEY, display_name TEXT NOT NULL, active INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS provider_group_members(group_id INTEGER NOT NULL REFERENCES provider_groups(id) ON DELETE CASCADE, provider_id TEXT NOT NULL, PRIMARY KEY(group_id,provider_id));
      CREATE TABLE IF NOT EXISTS credential_groups(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE);
      CREATE TABLE IF NOT EXISTS credential_inventory(credential_id TEXT PRIMARY KEY, provider_id TEXT NOT NULL, name TEXT NOT NULL, auth_index TEXT NOT NULL, active INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS credential_group_members(group_id INTEGER NOT NULL REFERENCES credential_groups(id) ON DELETE CASCADE, credential_id TEXT NOT NULL, PRIMARY KEY(group_id,credential_id));
      CREATE TABLE IF NOT EXISTS client_keys(id INTEGER PRIMARY KEY AUTOINCREMENT, key_hash BLOB NOT NULL UNIQUE CHECK(length(key_hash)=32), key_prefix TEXT NOT NULL, name TEXT NOT NULL, source TEXT NOT NULL, status TEXT NOT NULL, policy_managed INTEGER NOT NULL DEFAULT 0, revoked INTEGER NOT NULL DEFAULT 0, config_present INTEGER NOT NULL DEFAULT 1, expires_at INTEGER, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS key_policy(key_id INTEGER PRIMARY KEY REFERENCES client_keys(id), provider_group_id INTEGER REFERENCES provider_groups(id), credential_group_id INTEGER REFERENCES credential_groups(id), quota_usd INTEGER NOT NULL DEFAULT 0, limit_5h_usd INTEGER NOT NULL DEFAULT 0, limit_1d_usd INTEGER NOT NULL DEFAULT 0, limit_7d_usd INTEGER NOT NULL DEFAULT 0, policy_revision INTEGER NOT NULL DEFAULT 1);
      CREATE TABLE IF NOT EXISTS quota_counters(key_id INTEGER NOT NULL REFERENCES client_keys(id), counter_kind TEXT NOT NULL, generation INTEGER NOT NULL DEFAULT 0, used_usd INTEGER NOT NULL DEFAULT 0, window_start INTEGER, PRIMARY KEY(key_id,counter_kind));
      CREATE TABLE IF NOT EXISTS admissions(request_id TEXT PRIMARY KEY, key_id INTEGER NOT NULL REFERENCES client_keys(id), admitted_at INTEGER NOT NULL, quota_generation INTEGER NOT NULL, generation_5h INTEGER NOT NULL, generation_1d INTEGER NOT NULL, generation_7d INTEGER NOT NULL, provider_group_id INTEGER, credential_group_id INTEGER, policy_revision INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS attempts(attempt_id TEXT PRIMARY KEY, request_id TEXT NOT NULL REFERENCES admissions(request_id), key_id INTEGER NOT NULL, credential_id TEXT NOT NULL, provider_id TEXT NOT NULL, model TEXT NOT NULL, requested_model TEXT NOT NULL, service_tier TEXT NOT NULL, operation TEXT NOT NULL, pricing_id INTEGER, pricing_revision INTEGER, started_at INTEGER NOT NULL, settled_at INTEGER, accepted INTEGER NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0, billing_status TEXT NOT NULL DEFAULT 'started');
      CREATE TABLE IF NOT EXISTS usage_parts(id INTEGER PRIMARY KEY AUTOINCREMENT, execution_id TEXT NOT NULL UNIQUE, attempt_id TEXT NOT NULL REFERENCES attempts(attempt_id), parent_attempt_id TEXT NOT NULL, request_id TEXT NOT NULL, key_id INTEGER NOT NULL, provider_id TEXT NOT NULL, credential_id TEXT NOT NULL, model TEXT NOT NULL, requested_model TEXT NOT NULL, service_tier TEXT NOT NULL, operation TEXT NOT NULL, additional INTEGER NOT NULL, failed INTEGER NOT NULL, completed_at INTEGER NOT NULL, detail TEXT NOT NULL, billing_status TEXT NOT NULL, cost_usd INTEGER, raw_cost TEXT, pricing_id INTEGER, pricing_revision INTEGER);
      CREATE TABLE IF NOT EXISTS billing_settlements(key_id INTEGER NOT NULL, execution_id TEXT NOT NULL, cost_usd INTEGER, status TEXT NOT NULL, PRIMARY KEY(key_id,execution_id));
      CREATE TABLE IF NOT EXISTS reconciliation_audit(key_id INTEGER NOT NULL, execution_id TEXT NOT NULL, cost_usd INTEGER NOT NULL, reason TEXT NOT NULL, reconciled_at INTEGER NOT NULL, PRIMARY KEY(key_id,execution_id));
      CREATE TABLE IF NOT EXISTS quota_resets(id INTEGER PRIMARY KEY AUTOINCREMENT,key_id INTEGER NOT NULL REFERENCES client_keys(id),counter_kind TEXT NOT NULL,old_generation INTEGER NOT NULL,new_generation INTEGER NOT NULL,reset_at INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS attempt_price_books(attempt_id TEXT PRIMARY KEY REFERENCES attempts(attempt_id),book TEXT NOT NULL,scope_revision INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS execution_phases(execution_id TEXT PRIMARY KEY,parent_attempt_id TEXT NOT NULL REFERENCES attempts(attempt_id),model TEXT NOT NULL,service_tier TEXT NOT NULL,operation TEXT NOT NULL,started_at INTEGER NOT NULL,pricing_id INTEGER,pricing_revision INTEGER,accepted INTEGER,terminal INTEGER,failed INTEGER,selected_primary INTEGER,FOREIGN KEY(pricing_id,pricing_revision) REFERENCES price_revisions(price_id,revision));
      CREATE INDEX IF NOT EXISTS execution_phases_attempt ON execution_phases(parent_attempt_id);
      CREATE TABLE IF NOT EXISTS execution_phase_children(execution_id TEXT PRIMARY KEY,phase_execution_id TEXT NOT NULL REFERENCES execution_phases(execution_id));
      CREATE TABLE IF NOT EXISTS liability_blocks(attempt_id TEXT PRIMARY KEY REFERENCES attempts(attempt_id),key_id INTEGER NOT NULL REFERENCES client_keys(id));
      CREATE TABLE IF NOT EXISTS settlement_deliveries(attempt_id TEXT PRIMARY KEY REFERENCES attempts(attempt_id),digest BLOB NOT NULL);
      CREATE TABLE IF NOT EXISTS usage_daily(key_id INTEGER NOT NULL, day TEXT NOT NULL, requests INTEGER NOT NULL DEFAULT 0, successes INTEGER NOT NULL DEFAULT 0, failures INTEGER NOT NULL DEFAULT 0, charged_usd INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(key_id,day));
      CREATE TABLE IF NOT EXISTS request_outcomes(request_id TEXT PRIMARY KEY, key_id INTEGER NOT NULL, day TEXT NOT NULL, failed INTEGER NOT NULL);
      CREATE TABLE IF NOT EXISTS prices(id INTEGER PRIMARY KEY AUTOINCREMENT, provider_id TEXT NOT NULL, upstream_model TEXT NOT NULL, service_tier TEXT NOT NULL, operation TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 1, current_revision INTEGER NOT NULL DEFAULT 1);
      CREATE TABLE IF NOT EXISTS price_revisions(price_id INTEGER NOT NULL REFERENCES prices(id), revision INTEGER NOT NULL, spec TEXT NOT NULL, PRIMARY KEY(price_id,revision));
      CREATE INDEX IF NOT EXISTS usage_parts_key_id_id ON usage_parts(key_id,id);
      CREATE INDEX IF NOT EXISTS admissions_key_id ON admissions(key_id);
      CREATE INDEX IF NOT EXISTS attempts_key_id ON attempts(key_id);
      CREATE UNIQUE INDEX IF NOT EXISTS active_price_identity ON prices(provider_id,upstream_model,service_tier,operation) WHERE active=1;
      CREATE INDEX IF NOT EXISTS credential_group_id ON credential_group_members(credential_id);
    "#)?;
    // Older databases may contain the entire short secret in this display-only field.
    tx.execute("UPDATE client_keys SET key_prefix='[redacted]' WHERE length(key_prefix)<=8", [])?;
    let has_present = {
        let mut q = tx.prepare("PRAGMA table_info(client_keys)")?;
        q.query_map([], |r| r.get::<_, String>(1))?
            .collect::<Result<Vec<_>, _>>()?
            .iter()
            .any(|n| n == "config_present")
    };
    if !has_present {
        tx.execute(
            "ALTER TABLE client_keys ADD COLUMN config_present INTEGER NOT NULL DEFAULT 1",
            [],
        )?;
    }
    migrate_counters(&tx)?;
    migrate_usage_parts(&tx)?;
    tx.execute(
        "INSERT OR IGNORE INTO schema_migrations(version) VALUES (2)",
        [],
    )?;
    tx.commit()?;
    Ok(())
}

fn dispatch(conn: &mut Connection, command: Command, faulted_keys: &mut HashSet<i64>) {
    macro_rules! run {
        ($reply:expr, $body:expr) => {{
            let _ = $reply.send($body);
        }};
    }
    match command {
        Command::ProviderGroupList {
            after,
            limit,
            reply,
        } => run!(reply, list_provider_groups(conn, after, limit)),
        Command::ProviderGroupCreate { input, reply } => {
            run!(reply, create_provider_group(conn, input))
        }
        Command::ProviderGroupGet { id, reply } => run!(reply, get_provider_group(conn, id)),
        Command::ProviderGroupPatch { id, input, reply } => {
            run!(reply, patch_provider_group(conn, id, input))
        }
        Command::ProviderGroupDelete { id, reply } => run!(reply, delete_group(conn, id, true)),
        Command::CredentialGroupList {
            after,
            limit,
            reply,
        } => run!(reply, list_credential_groups(conn, after, limit)),
        Command::CredentialGroupCreate { input, reply } => {
            run!(reply, create_credential_group(conn, input))
        }
        Command::CredentialGroupGet { id, reply } => run!(reply, get_credential_group(conn, id)),
        Command::CredentialGroupPatch { id, input, reply } => {
            run!(reply, patch_credential_group(conn, id, input))
        }
        Command::CredentialGroupDelete { id, reply } => run!(reply, delete_group(conn, id, false)),
        Command::KeyList {
            after,
            limit,
            reply,
        } => run!(reply, list_keys(conn, after, limit)),
        Command::KeyCreate { input, now, reply } => run!(reply, create_key(conn, input, now)),
        Command::KeyGet { id, reply } => run!(reply, key_resource(conn, id)),
        Command::KeyPatch {
            id,
            input,
            now,
            reply,
        } => run!(reply, patch_key(conn, id, input, now)),
        Command::KeyDelete { id, now, reply } => run!(reply, delete_key(conn, id, now)),
        Command::Authenticate {
            secret,
            now,
            self_usage,
            reply,
        } => run!(reply, authenticate(conn, &secret, now, self_usage)),
        Command::AuthenticationRequired { reply } => run!(reply, authentication_required(conn)),
        Command::UpsertConfigKeys { keys, now, reply } => {
            run!(reply, upsert_config_keys(conn, keys, now))
        }
        Command::SetInventory { inventory, reply } => run!(reply, set_inventory(conn, inventory)),
        Command::ProviderList {
            after,
            limit,
            reply,
        } => run!(reply, list_providers(conn, after, limit)),
        Command::CredentialList {
            after,
            limit,
            reply,
        } => run!(reply, list_credentials(conn, after, limit)),
        Command::Scope { key_id, reply } => run!(reply, scope_info(conn, key_id)),
        Command::Admit { request, reply } => {
            let blocked = faulted_keys.contains(&request.key_id);
            run!(
                reply,
                if blocked && ledger::has_finite_limits(conn, request.key_id).unwrap_or(true) {
                    Err(StoreError::PendingReconciliation)
                } else {
                    admit(conn, request)
                }
            );
        }
        Command::Settle {
            mut settlement,
            reply,
        } => {
            let key = settlement.key_id;
            let attempt = settlement.attempt_id;
            let result = settle(conn, &mut settlement);
            if matches!(
                &result,
                Err(StoreError::Storage(_) | StoreError::Accounting)
            ) {
                faulted_keys.insert(key);
                let _ = if settlement.records.is_empty() {
                    ledger::recover_attempt(conn, Some(attempt))
                } else {
                    ledger::persist_failed_settlement(conn, &settlement)
                };
            }
            run!(reply, result);
        }
        Command::BeginPhase { phase, reply } => run!(reply, phases::begin_phase(conn, phase)),
        Command::SettlePhases {
            mut settlement,
            completions,
            reply,
        } => {
            let original = settlement.clone();
            let result = ledger::settle_phases(conn, &mut settlement, completions.clone());
            if matches!(
                &result,
                Err(StoreError::Storage(_) | StoreError::Accounting)
            ) {
                faulted_keys.insert(original.key_id);
                let _ = ledger::persist_failed_phases(conn, original, completions);
            }
            run!(reply, result);
        }
        Command::Start {
            request,
            prices,
            reply,
        } => run!(reply, start_attempt(conn, request, prices)),
        Command::Reset { request, reply } => run!(reply, reset(conn, request)),
        Command::Usage {
            key_id,
            from,
            to,
            now,
            reply,
        } => run!(reply, usage_summary(conn, key_id, from, to, now)),
        Command::Records {
            key_id,
            after,
            limit,
            reply,
        } => run!(reply, records(conn, key_id, after, limit)),
        Command::Reconcile {
            key_id,
            command,
            reply,
        } => {
            let result = reconcile(conn, key_id, command);
            if result.is_ok() {
                faulted_keys.remove(&key_id);
            }
            run!(reply, result);
        }
        Command::PriceList {
            after,
            limit,
            reply,
        } => run!(reply, list_prices(conn, after, limit)),
        Command::PriceCreate { input, reply } => run!(reply, create_price(conn, input)),
        Command::PriceGet { id, reply } => run!(reply, price_resource(conn, id)),
        Command::PriceReplace { id, input, reply } => run!(reply, replace_price(conn, id, input)),
        Command::PriceMatch {
            provider,
            model,
            tier,
            operation,
            reply,
        } => run!(
            reply,
            price_match(conn, &provider, &model, &tier, &operation)
        ),
        Command::PriceDelete { id, reply } => run!(reply, delete_price(conn, id)),
        Command::PriceBook { reply } => run!(reply, price_book(conn)),
        Command::Shutdown { reply } => run!(reply, Ok(())),
    }
}

fn normalize_name(name: String) -> Result<String, StoreError> {
    let name = name.trim().to_string();
    if name.is_empty() || name.chars().count() > 100 {
        return Err(StoreError::Invalid(
            "name must contain 1-100 characters".into(),
        ));
    }
    Ok(name)
}
fn check_limit(limit: i64) -> i64 {
    limit.clamp(1, 1001)
}
fn check_after(after: Option<i64>) -> Result<Option<i64>, StoreError> {
    if after.is_some_and(|n| n <= 0) {
        Err(StoreError::Invalid("after must be positive".into()))
    } else {
        Ok(after)
    }
}
fn dedup(values: &[String]) -> Result<Vec<String>, StoreError> {
    let mut set = HashSet::new();
    for value in values {
        if value.is_empty() || !set.insert(value) {
            return Err(StoreError::Invalid(
                "members must be non-empty and unique".into(),
            ));
        }
    }
    Ok(values.to_vec())
}

fn list_provider_groups(
    conn: &Connection,
    after: Option<i64>,
    limit: i64,
) -> Result<Vec<ProviderGroup>, StoreError> {
    let after = check_after(after)?;
    let ids = {
        let mut q = conn.prepare(
            "SELECT id FROM provider_groups WHERE (?1 IS NULL OR id>?1) ORDER BY id LIMIT ?2",
        )?;
        q.query_map(params![after, check_limit(limit)], |r| r.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    ids.into_iter()
        .map(|id| get_provider_group(conn, id))
        .collect()
}
fn list_credential_groups(
    conn: &Connection,
    after: Option<i64>,
    limit: i64,
) -> Result<Vec<CredentialGroup>, StoreError> {
    let after = check_after(after)?;
    let ids = {
        let mut q = conn.prepare(
            "SELECT id FROM credential_groups WHERE (?1 IS NULL OR id>?1) ORDER BY id LIMIT ?2",
        )?;
        q.query_map(params![after, check_limit(limit)], |r| r.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    ids.into_iter()
        .map(|id| get_credential_group(conn, id))
        .collect()
}
fn check_members(
    tx: &Transaction<'_>,
    members: &[String],
    table: &str,
    col: &str,
) -> Result<Vec<String>, StoreError> {
    let members = dedup(members)?;
    for id in &members {
        let sql = format!("SELECT active FROM {table} WHERE {col}=?");
        if tx
            .query_row(&sql, [id], |r| r.get::<_, i64>(0))
            .optional()?
            != Some(1)
        {
            return Err(StoreError::Invalid(format!("unknown member: {id}")));
        }
    }
    Ok(members)
}
fn create_provider_group(
    conn: &mut Connection,
    input: GroupCreate,
) -> Result<ProviderGroup, StoreError> {
    if !input.credential_ids.is_empty() {
        return Err(StoreError::Invalid(
            "provider_ids required; credential_ids are not accepted".into(),
        ));
    }
    let name = normalize_name(input.name)?;
    let tx = conn.transaction()?;
    let members = check_members(
        &tx,
        &input.provider_ids,
        "provider_inventory",
        "provider_id",
    )?;
    tx.execute("INSERT INTO provider_groups(name) VALUES (?)", [&name])
        .map_err(map_unique("group_name_exists"))?;
    let id = tx.last_insert_rowid();
    for member in &members {
        tx.execute(
            "INSERT INTO provider_group_members(group_id,provider_id) VALUES (?,?)",
            params![id, member],
        )?;
    }
    tx.commit()?;
    Ok(ProviderGroup {
        id,
        name,
        provider_ids: members,
    })
}
fn create_credential_group(
    conn: &mut Connection,
    input: GroupCreate,
) -> Result<CredentialGroup, StoreError> {
    if !input.provider_ids.is_empty() {
        return Err(StoreError::Invalid(
            "credential_ids required; provider_ids are not accepted".into(),
        ));
    }
    let name = normalize_name(input.name)?;
    let tx = conn.transaction()?;
    let members = check_members(
        &tx,
        &input.credential_ids,
        "credential_inventory",
        "credential_id",
    )?;
    tx.execute("INSERT INTO credential_groups(name) VALUES (?)", [&name])
        .map_err(map_unique("group_name_exists"))?;
    let id = tx.last_insert_rowid();
    for member in &members {
        tx.execute(
            "INSERT INTO credential_group_members(group_id,credential_id) VALUES (?,?)",
            params![id, member],
        )?;
    }
    tx.commit()?;
    Ok(CredentialGroup {
        id,
        name,
        credential_ids: members,
    })
}
fn get_provider_group(conn: &Connection, id: i64) -> Result<ProviderGroup, StoreError> {
    let name = conn
        .query_row("SELECT name FROM provider_groups WHERE id=?", [id], |r| {
            r.get(0)
        })
        .optional()?
        .ok_or(StoreError::NotFound)?;
    let mut q = conn.prepare(
        "SELECT provider_id FROM provider_group_members WHERE group_id=? ORDER BY provider_id",
    )?;
    let provider_ids = q
        .query_map([id], |r| r.get(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(ProviderGroup {
        id,
        name,
        provider_ids,
    })
}
fn get_credential_group(conn: &Connection, id: i64) -> Result<CredentialGroup, StoreError> {
    let name = conn
        .query_row("SELECT name FROM credential_groups WHERE id=?", [id], |r| {
            r.get(0)
        })
        .optional()?
        .ok_or(StoreError::NotFound)?;
    let mut q = conn.prepare("SELECT credential_id FROM credential_group_members WHERE group_id=? ORDER BY credential_id")?;
    let credential_ids = q
        .query_map([id], |r| r.get(0))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(CredentialGroup {
        id,
        name,
        credential_ids,
    })
}
fn bump_group_policy(tx: &Transaction<'_>, id: i64, provider: bool) -> Result<(), StoreError> {
    let col = if provider {
        "provider_group_id"
    } else {
        "credential_group_id"
    };
    tx.execute(
        &format!("UPDATE key_policy SET policy_revision=policy_revision+1 WHERE {col}=?"),
        [id],
    )?;
    Ok(())
}
fn patch_provider_group(
    conn: &mut Connection,
    id: i64,
    input: GroupPatch,
) -> Result<ProviderGroup, StoreError> {
    if input.credential_ids.is_some() {
        return Err(StoreError::Invalid(
            "credential_ids are not accepted".into(),
        ));
    }
    let tx = conn.transaction()?;
    if tx
        .query_row("SELECT 1 FROM provider_groups WHERE id=?", [id], |r| {
            r.get::<_, i64>(0)
        })
        .optional()?
        .is_none()
    {
        return Err(StoreError::NotFound);
    }
    if let Some(name) = input.name {
        tx.execute(
            "UPDATE provider_groups SET name=? WHERE id=?",
            params![normalize_name(name)?, id],
        )
        .map_err(map_unique("group_name_exists"))?;
    }
    if let Some(members) = input.provider_ids {
        let members = check_members(&tx, &members, "provider_inventory", "provider_id")?;
        tx.execute("DELETE FROM provider_group_members WHERE group_id=?", [id])?;
        for member in &members {
            tx.execute(
                "INSERT INTO provider_group_members(group_id,provider_id) VALUES (?,?)",
                params![id, member],
            )?;
        }
    }
    bump_group_policy(&tx, id, true)?;
    tx.commit()?;
    get_provider_group(conn, id)
}
fn patch_credential_group(
    conn: &mut Connection,
    id: i64,
    input: GroupPatch,
) -> Result<CredentialGroup, StoreError> {
    if input.provider_ids.is_some() {
        return Err(StoreError::Invalid("provider_ids are not accepted".into()));
    }
    let tx = conn.transaction()?;
    if tx
        .query_row("SELECT 1 FROM credential_groups WHERE id=?", [id], |r| {
            r.get::<_, i64>(0)
        })
        .optional()?
        .is_none()
    {
        return Err(StoreError::NotFound);
    }
    if let Some(name) = input.name {
        tx.execute(
            "UPDATE credential_groups SET name=? WHERE id=?",
            params![normalize_name(name)?, id],
        )
        .map_err(map_unique("group_name_exists"))?;
    }
    if let Some(members) = input.credential_ids {
        let members = check_members(&tx, &members, "credential_inventory", "credential_id")?;
        tx.execute(
            "DELETE FROM credential_group_members WHERE group_id=?",
            [id],
        )?;
        for member in &members {
            tx.execute(
                "INSERT INTO credential_group_members(group_id,credential_id) VALUES (?,?)",
                params![id, member],
            )?;
        }
    }
    bump_group_policy(&tx, id, false)?;
    tx.commit()?;
    get_credential_group(conn, id)
}
fn map_unique(code: &'static str) -> impl FnOnce(rusqlite::Error) -> StoreError {
    move |error| match &error {
        rusqlite::Error::SqliteFailure(failure, _)
            if failure.code == rusqlite::ErrorCode::ConstraintViolation =>
        {
            StoreError::Conflict(code.into())
        }
        _ => StoreError::from(error),
    }
}

fn delete_group(conn: &mut Connection, id: i64, provider: bool) -> Result<(), StoreError> {
    let table = if provider {
        "provider_groups"
    } else {
        "credential_groups"
    };
    let col = if provider {
        "provider_group_id"
    } else {
        "credential_group_id"
    };
    let count: i64 = conn.query_row(
        &format!("SELECT COUNT(*) FROM key_policy WHERE {col}=?"),
        [id],
        |r| r.get(0),
    )?;
    if count > 0 {
        return Err(StoreError::Conflict("group_in_use".into()));
    }
    let changed = conn.execute(&format!("DELETE FROM {table} WHERE id=?"), [id])?;
    if changed == 0 {
        return Err(StoreError::NotFound);
    }
    Ok(())
}

fn hash_secret(secret: &str) -> Vec<u8> {
    Sha256::digest(secret.as_bytes()).to_vec()
}
fn prefix(secret: &str) -> String {
    if secret.chars().count() <= 8 {
        "[redacted]".into()
    } else {
        secret.chars().take(8).collect()
    }
}
fn validate_expiry(expires: Option<String>) -> Result<Option<i64>, StoreError> {
    expires
        .map(|value| {
            chrono::DateTime::parse_from_rfc3339(&value)
                .ok()
                .filter(|d| d.offset().local_minus_utc() == 0)
                .map(|d| d.timestamp())
                .ok_or_else(|| StoreError::Invalid("expires_at must be UTC RFC3339".into()))
        })
        .transpose()
}
fn format_time(epoch: i64) -> String {
    chrono::DateTime::from_timestamp(epoch, 0)
        .unwrap_or(chrono::DateTime::UNIX_EPOCH)
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}
fn serialize_time<S: serde::Serializer>(epoch: &i64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&format_time(*epoch))
}
fn serialize_optional_time<S: serde::Serializer>(
    epoch: &Option<i64>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    epoch.map(format_time).serialize(serializer)
}

fn row_key(conn: &Connection, id: i64) -> Result<KeyResource, StoreError> {
    conn.query_row("SELECT c.id,c.name,c.key_prefix,c.source,c.status,p.provider_group_id,p.credential_group_id,p.quota_usd,p.limit_5h_usd,p.limit_1d_usd,p.limit_7d_usd,c.expires_at,c.created_at,c.updated_at,c.revoked,c.config_present,c.policy_managed FROM client_keys c JOIN key_policy p ON p.key_id=c.id WHERE c.id=?", [id], |r| key_from_row(r)).optional()?.ok_or(StoreError::NotFound)
}
fn key_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<KeyResource> {
    let expires: Option<i64> = r.get(11)?;
    Ok(KeyResource {
        id: r.get(0)?,
        name: r.get(1)?,
        key_prefix: r.get(2)?,
        source: r.get(3)?,
        status: r.get(4)?,
        provider_group_id: r.get(5)?,
        credential_group_id: r.get(6)?,
        quota_usd: usage::ticks_decimal(r.get::<_, i64>(7)?),
        limit_5h_usd: usage::ticks_decimal(r.get::<_, i64>(8)?),
        limit_1d_usd: usage::ticks_decimal(r.get::<_, i64>(9)?),
        limit_7d_usd: usage::ticks_decimal(r.get::<_, i64>(10)?),
        expires_at: expires.map(format_time),
        created_at: format_time(r.get(12)?),
        updated_at: format_time(r.get(13)?),
        revoked: r.get(14)?,
        config_present: r.get(15)?,
        policy_managed: r.get(16)?,
    })
}
fn key_resource(conn: &Connection, id: i64) -> Result<KeyResource, StoreError> {
    row_key(conn, id)
}
fn list_keys(
    conn: &Connection,
    after: Option<i64>,
    limit: i64,
) -> Result<Vec<KeyResource>, StoreError> {
    let after = check_after(after)?;
    let mut stmt=conn.prepare("SELECT c.id,c.name,c.key_prefix,c.source,c.status,p.provider_group_id,p.credential_group_id,p.quota_usd,p.limit_5h_usd,p.limit_1d_usd,p.limit_7d_usd,c.expires_at,c.created_at,c.updated_at,c.revoked,c.config_present,c.policy_managed FROM client_keys c JOIN key_policy p ON p.key_id=c.id WHERE (?1 IS NULL OR c.id>?1) ORDER BY c.id LIMIT ?2")?;
    Ok(stmt
        .query_map(params![after, check_limit(limit)], key_from_row)?
        .collect::<Result<Vec<_>, _>>()?)
}
fn insert_counters(tx: &Transaction<'_>, key_id: i64) -> Result<(), StoreError> {
    for kind in ["quota", "5h", "1d", "7d"] {
        tx.execute(
            "INSERT INTO quota_counters(key_id,counter_kind) VALUES (?,?)",
            params![key_id, kind],
        )?;
    }
    Ok(())
}

fn create_key(conn: &mut Connection, input: KeyCreate, now: i64) -> Result<CreatedKey, StoreError> {
    let name = normalize_name(input.name)?;
    let expires = validate_expiry(input.expires_at)?;
    let ticks = [
        decimal_or_zero(input.quota_usd)?,
        decimal_or_zero(input.limit_5h_usd)?,
        decimal_or_zero(input.limit_1d_usd)?,
        decimal_or_zero(input.limit_7d_usd)?,
    ];
    if input.provider_group_id.is_some_and(|x| x <= 0)
        || input.credential_group_id.is_some_and(|x| x <= 0)
    {
        return Err(StoreError::Invalid("group id must be positive".into()));
    }
    let secret = match input.key {
        Some(key) if key.is_empty() => {
            return Err(StoreError::Invalid("key must not be empty".into()));
        }
        Some(key) => key,
        None => format!(
            "oxy_{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(random_bytes(32)?)
        ),
    };
    let hash = hash_secret(&secret);
    let tx = conn.transaction()?;
    validate_groups(&tx, input.provider_group_id, input.credential_group_id)?;
    let existing: Option<(i64, String, i64, i64)> = tx
        .query_row(
            "SELECT id,source,policy_managed,revoked FROM client_keys WHERE key_hash=?",
            [&hash],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let id = if let Some((id, source, managed, revoked)) = existing {
        if source != "config" || managed != 0 || revoked != 0 {
            return Err(StoreError::Conflict("key_exists".into()));
        }
        tx.execute("UPDATE client_keys SET name=?,status='active',policy_managed=1,expires_at=?,updated_at=? WHERE id=?",params![name,expires,now,id])?;
        tx.execute("UPDATE key_policy SET provider_group_id=?,credential_group_id=?,quota_usd=?,limit_5h_usd=?,limit_1d_usd=?,limit_7d_usd=?,policy_revision=policy_revision+1 WHERE key_id=?",params![input.provider_group_id,input.credential_group_id,ticks[0],ticks[1],ticks[2],ticks[3],id])?;
        if ticks.iter().any(|n| *n > 0) {
            mark_existing_liability(&tx, id)?;
        }
        id
    } else {
        tx.execute("INSERT INTO client_keys(key_hash,key_prefix,name,source,status,policy_managed,created_at,updated_at,expires_at) VALUES (?,?,?,'managed','active',1,?,?,?)",params![hash,prefix(&secret),name,now,now,expires])?;
        let id = tx.last_insert_rowid();
        tx.execute("INSERT INTO key_policy(key_id,provider_group_id,credential_group_id,quota_usd,limit_5h_usd,limit_1d_usd,limit_7d_usd) VALUES (?,?,?,?,?,?,?)",params![id,input.provider_group_id,input.credential_group_id,ticks[0],ticks[1],ticks[2],ticks[3]])?;
        insert_counters(&tx, id)?;
        id
    };
    tx.commit()?;
    Ok(CreatedKey {
        resource: row_key(conn, id)?,
        key: Some(secret),
    })
}

fn decimal_or_zero(value: Option<String>) -> Result<i64, StoreError> {
    Ok(value
        .map(|v| usage::decimal_ticks(&v))
        .transpose()?
        .unwrap_or(0))
}
fn random_bytes(len: usize) -> Result<Vec<u8>, StoreError> {
    let mut bytes = vec![0; len];
    getrandom::fill(&mut bytes).map_err(|e| StoreError::Storage(e.to_string()))?;
    Ok(bytes)
}
fn validate_groups(
    tx: &Transaction<'_>,
    provider: Option<i64>,
    credential: Option<i64>,
) -> Result<(), StoreError> {
    if let Some(id) = provider {
        if tx
            .query_row("SELECT 1 FROM provider_groups WHERE id=?", [id], |r| {
                r.get::<_, i64>(0)
            })
            .optional()?
            .is_none()
        {
            return Err(StoreError::Invalid("unknown provider group".into()));
        }
    }
    if let Some(id) = credential {
        if tx
            .query_row("SELECT 1 FROM credential_groups WHERE id=?", [id], |r| {
                r.get::<_, i64>(0)
            })
            .optional()?
            .is_none()
        {
            return Err(StoreError::Invalid("unknown credential group".into()));
        }
    }
    Ok(())
}

fn patch_key(
    conn: &mut Connection,
    id: i64,
    input: KeyPatch,
    now: i64,
) -> Result<KeyResource, StoreError> {
    let tx = conn.transaction()?;
    let old:(Option<i64>,Option<i64>,i64,i64,i64,i64,String,String,Option<i64>,i64)=tx.query_row("SELECT p.provider_group_id,p.credential_group_id,p.quota_usd,p.limit_5h_usd,p.limit_1d_usd,p.limit_7d_usd,c.name,c.status,c.expires_at,p.policy_revision FROM key_policy p JOIN client_keys c ON c.id=p.key_id WHERE p.key_id=?",[id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?,r.get(9)?))).optional()?.ok_or(StoreError::NotFound)?;
    let provider = input.provider_group_id.unwrap_or(old.0);
    let credential = input.credential_group_id.unwrap_or(old.1);
    validate_groups(&tx, provider, credential)?;
    let q = match input.quota_usd {
        Some(v) => usage::decimal_ticks(&v)?,
        None => old.2,
    };
    let h = match input.limit_5h_usd {
        Some(v) => usage::decimal_ticks(&v)?,
        None => old.3,
    };
    let d = match input.limit_1d_usd {
        Some(v) => usage::decimal_ticks(&v)?,
        None => old.4,
    };
    let w = match input.limit_7d_usd {
        Some(v) => usage::decimal_ticks(&v)?,
        None => old.5,
    };
    let name = normalize_name(input.name.unwrap_or(old.6))?;
    let status = input.status.unwrap_or(old.7);
    if status != "active" && status != "disabled" {
        return Err(StoreError::Invalid(
            "status must be active or disabled".into(),
        ));
    }
    let expires = match input.expires_at {
        Some(v) => validate_expiry(v)?,
        None => old.8,
    };
    tx.execute("UPDATE client_keys SET name=?,status=?,policy_managed=1,expires_at=?,updated_at=? WHERE id=?",params![name,status,expires,now,id])?;
    tx.execute("UPDATE key_policy SET provider_group_id=?,credential_group_id=?,quota_usd=?,limit_5h_usd=?,limit_1d_usd=?,limit_7d_usd=?,policy_revision=policy_revision+1 WHERE key_id=?",params![provider,credential,q,h,d,w,id])?;
    if [old.2, old.3, old.4, old.5].iter().all(|n| *n == 0) && [q, h, d, w].iter().any(|n| *n > 0) {
        mark_existing_liability(&tx, id)?;
    }
    tx.commit()?;
    row_key(conn, id)
}
fn mark_existing_liability(tx: &Transaction<'_>, id: i64) -> Result<(), StoreError> {
    tx.execute("UPDATE usage_parts SET billing_status='pending' WHERE key_id=? AND billing_status='unpriced'",[id])?;
    tx.execute("INSERT OR IGNORE INTO liability_blocks(attempt_id,key_id) SELECT attempt_id,key_id FROM attempts WHERE key_id=? AND billing_status='started'",[id])?;
    Ok(())
}
fn delete_key(conn: &mut Connection, id: i64, now: i64) -> Result<(), StoreError> {
    let changed=conn.execute("UPDATE client_keys SET status='disabled',revoked=1,policy_managed=1,updated_at=? WHERE id=?",params![now,id])?;
    if changed == 0 {
        Err(StoreError::NotFound)
    } else {
        Ok(())
    }
}

fn authenticate(
    conn: &Connection,
    secret: &str,
    now: i64,
    self_usage: bool,
) -> Result<Option<KeyIdentity>, StoreError> {
    let hash = hash_secret(secret);
    let row:Option<(i64,i64,String,Option<i64>)>=conn.query_row("SELECT id,revoked,CASE WHEN source='config' AND config_present=0 THEN 'disabled' ELSE status END,expires_at FROM client_keys WHERE key_hash=?",[&hash],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    let Some((id, revoked, status, expires)) = row else {
        return Ok(None);
    };
    if revoked != 0 {
        return if self_usage {
            Ok(None)
        } else {
            Err(StoreError::Disabled)
        };
    }
    let expired = expires.is_some_and(|at| at <= now);
    if !self_usage {
        if status != "active" {
            return Err(StoreError::Disabled);
        }
        if expired {
            return Err(StoreError::Expired);
        }
    }
    Ok(Some(KeyIdentity {
        resource: row_key(conn, id)?,
        self_usage_only: status != "active" || expired,
    }))
}
fn authentication_required(conn: &Connection) -> Result<bool, StoreError> {
    Ok(conn.query_row("SELECT EXISTS(SELECT 1 FROM client_keys WHERE policy_managed=1 OR (source='config' AND config_present=1 AND status='active' AND revoked=0))",[],|r|r.get::<_,bool>(0))?)
}
fn upsert_config_keys(
    conn: &mut Connection,
    keys: Vec<(String, Option<String>)>,
    now: i64,
) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    tx.execute(
        "UPDATE client_keys SET config_present=0 WHERE source='config'",
        [],
    )?;
    for (secret, name) in keys {
        if secret.is_empty() {
            return Err(StoreError::Invalid(
                "configured key must not be empty".into(),
            ));
        }
        let hash = hash_secret(&secret);
        if let Some((id, source, managed)) = tx
            .query_row(
                "SELECT id,source,policy_managed FROM client_keys WHERE key_hash=?",
                [&hash],
                |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?
        {
            if source == "config" {
                tx.execute(
                    "UPDATE client_keys SET config_present=1,updated_at=? WHERE id=?",
                    params![now, id],
                )?;
                if managed == 0 {
                    let name = normalize_name(name.unwrap_or_else(|| format!("key-{id}")))?;
                    tx.execute(
                        "UPDATE client_keys SET name=? WHERE id=?",
                        params![name, id],
                    )?;
                }
            }
        } else {
            tx.execute("INSERT INTO client_keys(key_hash,key_prefix,name,source,status,created_at,updated_at) VALUES (?,?,'','config','active',?,?)",params![hash,prefix(&secret),now,now])?;
            let id = tx.last_insert_rowid();
            let name = normalize_name(name.unwrap_or_else(|| format!("key-{id}")))?;
            tx.execute(
                "UPDATE client_keys SET name=? WHERE id=?",
                params![name, id],
            )?;
            tx.execute("INSERT INTO key_policy(key_id) VALUES (?)", [id])?;
            insert_counters(&tx, id)?;
        }
    }
    tx.execute("UPDATE key_policy SET policy_revision=policy_revision+1 WHERE key_id IN(SELECT id FROM client_keys WHERE source='config')",[])?;
    tx.commit()?;
    Ok(())
}
fn set_inventory(conn: &mut Connection, inventory: Inventory) -> Result<(), StoreError> {
    let tx = conn.transaction()?;
    tx.execute("UPDATE provider_inventory SET active=0", [])?;
    tx.execute("UPDATE credential_inventory SET active=0", [])?;
    let mut p = HashSet::new();
    for provider in inventory.providers {
        if provider.provider_id.trim().is_empty() || !p.insert(provider.provider_id.clone()) {
            return Err(StoreError::Invalid(
                "provider inventory IDs must be non-empty and unique".into(),
            ));
        }
        tx.execute("INSERT INTO provider_inventory(provider_id,display_name,active) VALUES (?,?,1) ON CONFLICT(provider_id) DO UPDATE SET display_name=excluded.display_name,active=1",params![provider.provider_id,provider.display_name])?;
    }
    let mut c = HashSet::new();
    for credential in inventory.credentials {
        if credential.credential_id.trim().is_empty()
            || !p.contains(&credential.provider_id)
            || !c.insert(credential.credential_id.clone())
        {
            return Err(StoreError::Invalid("credential inventory IDs must be non-empty, unique, and refer to a registered provider".into()));
        }
        tx.execute("INSERT INTO credential_inventory(credential_id,provider_id,name,auth_index,active) VALUES (?,?,?, ?,1) ON CONFLICT(credential_id) DO UPDATE SET provider_id=excluded.provider_id,name=excluded.name,auth_index=excluded.auth_index,active=1",params![credential.credential_id,credential.provider_id,credential.name,credential.auth_index])?;
    }
    tx.execute("UPDATE key_policy SET policy_revision=policy_revision+1 WHERE provider_group_id IS NOT NULL OR credential_group_id IS NOT NULL",[])?;
    tx.commit()?;
    Ok(())
}

fn scope_info(conn: &Connection, key_id: i64) -> Result<ScopeInfo, StoreError> {
    read_scope_info(conn, key_id)
}

fn admission_read(conn: &Connection, id: Uuid) -> Result<Admission, StoreError> {
    let (key,gens,provider_group,credential_group,revision):(i64,[i64;4],Option<i64>,Option<i64>,i64)=conn.query_row("SELECT key_id,quota_generation,generation_5h,generation_1d,generation_7d,provider_group_id,credential_group_id,policy_revision FROM admissions WHERE request_id=?",[id.to_string()],|r|Ok((r.get(0)?,[r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?],r.get(5)?,r.get(6)?,r.get(7)?)))?;
    let providers = if let Some(group) = provider_group {
        let mut q = conn.prepare(
            "SELECT provider_id FROM provider_group_members WHERE group_id=? ORDER BY provider_id",
        )?;
        q.query_map([group], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?
    } else {
        vec![]
    };
    let credentials = if let Some(group) = credential_group {
        let mut q=conn.prepare("SELECT credential_id FROM credential_group_members WHERE group_id=? ORDER BY credential_id")?;
        q.query_map([group], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?
    } else {
        vec![]
    };
    let info = ScopeInfo {
        scope: Scope {
            provider_group_id: provider_group,
            credential_group_id: credential_group,
            revision: revision.max(0) as u64,
        },
        providers,
        credentials,
    };
    Ok(Admission {
        request_id: id,
        key_id: key,
        scope: scope_from_info(info),
        generations: gens,
    })
}
fn scope_from_info(info: ScopeInfo) -> ScopeSnapshot {
    ScopeSnapshot {
        scope: info.scope.clone(),
        providers: info
            .scope
            .provider_group_id
            .map(|_| Arc::new(info.providers.into_iter().map(Arc::<str>::from).collect())),
        credentials: info
            .scope
            .credential_group_id
            .map(|_| Arc::new(info.credentials.into_iter().map(Arc::<str>::from).collect())),
    }
}
fn read_scope_info(conn: &Connection, key_id: i64) -> Result<ScopeInfo, StoreError> {
    let(pg,cg,revision):(Option<i64>,Option<i64>,i64)=conn.query_row("SELECT provider_group_id,credential_group_id,policy_revision FROM key_policy WHERE key_id=?",[key_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let providers = if let Some(group) = pg {
        let mut q = conn.prepare(
            "SELECT provider_id FROM provider_group_members WHERE group_id=? ORDER BY provider_id",
        )?;
        q.query_map([group], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?
    } else {
        vec![]
    };
    let credentials = if let Some(group) = cg {
        let mut q=conn.prepare("SELECT credential_id FROM credential_group_members WHERE group_id=? ORDER BY credential_id")?;
        q.query_map([group], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?
    } else {
        vec![]
    };
    Ok(ScopeInfo {
        scope: Scope {
            provider_group_id: pg,
            credential_group_id: cg,
            revision: revision.max(0) as u64,
        },
        providers,
        credentials,
    })
}
fn scope_info_tx(tx: &Transaction<'_>, key_id: i64) -> Result<ScopeInfo, StoreError> {
    let(pg,cg,revision):(Option<i64>,Option<i64>,i64)=tx.query_row("SELECT provider_group_id,credential_group_id,policy_revision FROM key_policy WHERE key_id=?",[key_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let providers = if let Some(group) = pg {
        let mut q = tx.prepare(
            "SELECT provider_id FROM provider_group_members WHERE group_id=? ORDER BY provider_id",
        )?;
        q.query_map([group], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?
    } else {
        vec![]
    };
    let credentials = if let Some(group) = cg {
        let mut q=tx.prepare("SELECT credential_id FROM credential_group_members WHERE group_id=? ORDER BY credential_id")?;
        q.query_map([group], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?
    } else {
        vec![]
    };
    Ok(ScopeInfo {
        scope: Scope {
            provider_group_id: pg,
            credential_group_id: cg,
            revision: revision.max(0) as u64,
        },
        providers,
        credentials,
    })
}

fn insert_usage_part(
    tx: &Transaction<'_>,
    execution: Uuid,
    attempt: Uuid,
    parent: Uuid,
    request: Uuid,
    key: i64,
    provider: &str,
    credential: &str,
    model: &str,
    requested: &str,
    tier: &str,
    operation: &str,
    additional: bool,
    failed: bool,
    completed: i64,
    detail: &Value,
    status: &str,
    cost: Option<i64>,
    raw: Option<&str>,
    price_id: Option<i64>,
    price_rev: Option<i64>,
) -> Result<(), StoreError> {
    tx.execute("INSERT INTO usage_parts(execution_id,attempt_id,parent_attempt_id,request_id,key_id,provider_id,credential_id,model,requested_model,service_tier,operation,additional,failed,completed_at,detail,billing_status,cost_usd,raw_cost,pricing_id,pricing_revision) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",params![execution.to_string(),attempt.to_string(),parent.to_string(),request.to_string(),key,provider,credential,model,requested,tier,operation,additional as i64,failed as i64,completed,detail.to_string(),status,cost,raw,price_id,price_rev])?;
    Ok(())
}
fn price_revision(
    conn: &Connection,
    id: i64,
    revision: i64,
) -> Result<Option<PriceSpec>, StoreError> {
    let text: Option<String> = conn
        .query_row(
            "SELECT spec FROM price_revisions WHERE price_id=? AND revision=?",
            params![id, revision],
            |r| r.get(0),
        )
        .optional()?;
    text.map(|s| serde_json::from_str(&s).map_err(|e| StoreError::Invalid(e.to_string())))
        .transpose()
}

fn records(
    conn: &Connection,
    key_id: i64,
    after: Option<i64>,
    limit: i64,
) -> Result<Vec<UsageRecordView>, StoreError> {
    row_key(conn, key_id)?;
    let after = check_after(after)?;
    let mut stmt=conn.prepare("SELECT id,execution_id,parent_attempt_id,request_id,attempt_id,key_id,provider_id,credential_id,model,requested_model,service_tier,operation,additional,failed,completed_at,billing_status,cost_usd,detail FROM usage_parts WHERE key_id=? AND (?2 IS NULL OR id>?2) ORDER BY id LIMIT ?3")?;
    let rows = stmt
        .query_map(params![key_id, after, check_limit(limit)], record_from_row)?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|row| enrich_record(conn, row))
        .collect()
}
fn record_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<UsageRecordView> {
    let detail: String = r.get(17)?;
    let detail: Value = serde_json::from_str(&detail).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(17, rusqlite::types::Type::Text, Box::new(e))
    })?;
    Ok(UsageRecordView {
        id: r.get(0)?,
        scope_revision: 0,
        pricing_revision: None,
        usage_quality: usage::parse_token_breakdown(&detail)
            .ok()
            .flatten()
            .map(|b| b.quality),
        raw_cost: None,
        execution_id: Uuid::parse_str(&r.get::<_, String>(1)?).unwrap_or(Uuid::nil()),
        parent_attempt_id: Uuid::parse_str(&r.get::<_, String>(2)?).unwrap_or(Uuid::nil()),
        request_id: Uuid::parse_str(&r.get::<_, String>(3)?).unwrap_or(Uuid::nil()),
        attempt_id: Uuid::parse_str(&r.get::<_, String>(4)?).unwrap_or(Uuid::nil()),
        key_id: r.get(5)?,
        provider: r.get(6)?,
        credential_id: r.get(7)?,
        model: r.get(8)?,
        requested_model: r.get(9)?,
        service_tier: r.get(10)?,
        operation: r.get(11)?,
        additional: r.get::<_, i64>(12)? != 0,
        failed: r.get::<_, i64>(13)? != 0,
        completed_at: r.get(14)?,
        billing_status: r.get(15)?,
        cost_usd: r.get::<_, Option<i64>>(16)?.map(usage::ticks_decimal),
        detail,
    })
}
fn enrich_record(
    conn: &Connection,
    mut record: UsageRecordView,
) -> Result<UsageRecordView, StoreError> {
    let (price,revision,raw,scope):(Option<i64>,Option<i64>,Option<String>,i64)=conn.query_row("SELECT u.pricing_id,u.pricing_revision,u.raw_cost,COALESCE(b.scope_revision,a.policy_revision) FROM usage_parts u JOIN admissions a ON a.request_id=u.request_id LEFT JOIN attempt_price_books b ON b.attempt_id=u.attempt_id WHERE u.id=?",[record.id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    record.pricing_revision = price.zip(revision);
    record.raw_cost = raw;
    record.scope_revision = scope as u64;
    Ok(record)
}

fn reconcile(
    conn: &mut Connection,
    key_id: i64,
    command: Reconcile,
) -> Result<UsageRecordView, StoreError> {
    let reason = command.reason.trim();
    if reason.is_empty() {
        return Err(StoreError::Invalid("reason must not be empty".into()));
    }
    let tx = conn.transaction()?;
    let execution = command.execution_id.to_string();
    let current: Option<(String, Option<i64>)> = tx
        .query_row(
            "SELECT billing_status,cost_usd FROM usage_parts WHERE key_id=? AND execution_id=?",
            params![key_id, execution],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((status, _)) = current else {
        return Err(StoreError::NotFound);
    };
    if let Some((cost, old_reason)) = tx
        .query_row(
            "SELECT cost_usd,reason FROM reconciliation_audit WHERE key_id=? AND execution_id=?",
            params![key_id, execution],
            |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
        )
        .optional()?
    {
        if cost != command.cost_ticks || old_reason != reason {
            return Err(StoreError::Conflict("reconciliation_conflict".into()));
        }
        let row=tx.query_row("SELECT id,execution_id,parent_attempt_id,request_id,attempt_id,key_id,provider_id,credential_id,model,requested_model,service_tier,operation,additional,failed,completed_at,billing_status,cost_usd,detail FROM usage_parts WHERE key_id=? AND execution_id=?",params![key_id,execution],record_from_row)?;
        let row = enrich_record(&tx, row)?;
        tx.commit()?;
        return Ok(row);
    }
    if status != "pending" && status != "unpriced" {
        return Err(StoreError::Conflict("execution_already_settled".into()));
    }
    let claimed=tx.execute("INSERT OR IGNORE INTO billing_settlements(key_id,execution_id,cost_usd,status) VALUES (?,?,?,'reconciled')",params![key_id,execution,command.cost_ticks])?;
    if claimed == 0 {
        return Err(StoreError::Conflict("execution_already_settled".into()));
    }
    tx.execute(
        "UPDATE usage_parts SET billing_status=?,cost_usd=? WHERE key_id=? AND execution_id=?",
        params![
            if command.cost_ticks == 0 {
                "zero"
            } else {
                "charged"
            },
            command.cost_ticks,
            key_id,
            execution
        ],
    )?;
    tx.execute("INSERT INTO reconciliation_audit(key_id,execution_id,cost_usd,reason,reconciled_at) VALUES (?,?,?,?,?)",params![key_id,execution,command.cost_ticks,reason,command.now])?;
    let completed: i64 = tx.query_row(
        "SELECT completed_at FROM usage_parts WHERE key_id=? AND execution_id=?",
        params![key_id, execution],
        |r| r.get(0),
    )?;
    ledger::add_charge(&tx, key_id, command.cost_ticks, command.now, completed)?;
    tx.execute("UPDATE attempts SET billing_status=CASE WHEN EXISTS(SELECT 1 FROM usage_parts u WHERE u.attempt_id=attempts.attempt_id AND u.billing_status='pending') THEN 'pending' ELSE 'settled' END WHERE attempt_id=(SELECT attempt_id FROM usage_parts WHERE key_id=? AND execution_id=?)",params![key_id,execution])?;
    let row=tx.query_row("SELECT id,execution_id,parent_attempt_id,request_id,attempt_id,key_id,provider_id,credential_id,model,requested_model,service_tier,operation,additional,failed,completed_at,billing_status,cost_usd,detail FROM usage_parts WHERE key_id=? AND execution_id=?",params![key_id,execution],record_from_row)?;
    let row = enrich_record(&tx, row)?;
    tx.commit()?;
    Ok(row)
}

fn spec_validate(spec: &PriceSpec) -> Result<(), StoreError> {
    Ok(usage::validate_spec(spec)?)
}
fn create_price(conn: &mut Connection, input: PriceCreate) -> Result<PriceResource, StoreError> {
    validate_price_input(&input)?;
    spec_validate(&input.spec)?;
    let tx = conn.transaction()?;
    if tx.query_row("SELECT 1 FROM prices WHERE active=1 AND provider_id=? AND upstream_model=? AND service_tier=? AND operation=?",params![input.provider_id,input.upstream_model,input.service_tier,input.operation],|r|r.get::<_,i64>(0)).optional()?.is_some(){return Err(StoreError::Conflict("price_exists".into()));}
    tx.execute(
        "INSERT INTO prices(provider_id,upstream_model,service_tier,operation) VALUES (?,?,?,?)",
        params![
            input.provider_id,
            input.upstream_model,
            input.service_tier,
            input.operation
        ],
    )?;
    let id = tx.last_insert_rowid();
    let spec =
        serde_json::to_string(&input.spec).map_err(|e| StoreError::Invalid(e.to_string()))?;
    tx.execute(
        "INSERT INTO price_revisions(price_id,revision,spec) VALUES (?,1,?)",
        params![id, spec],
    )?;
    tx.commit()?;
    price_resource(conn, id)
}
fn validate_price_input(input: &PriceCreate) -> Result<(), StoreError> {
    if input.provider_id.is_empty() || input.upstream_model.is_empty() {
        return Err(StoreError::Invalid("price identity".into()));
    }
    if !matches!(
        input.operation.as_str(),
        "generate" | "count_tokens" | "images" | "video" | "audio" | "search" | "realtime"
    ) {
        return Err(StoreError::Invalid("operation".into()));
    }
    Ok(())
}
fn price_resource(conn: &Connection, id: i64) -> Result<PriceResource, StoreError> {
    conn.query_row("SELECT p.id,p.current_revision,p.provider_id,p.upstream_model,p.service_tier,p.operation,r.spec,p.active FROM prices p JOIN price_revisions r ON r.price_id=p.id AND r.revision=p.current_revision WHERE p.id=?",[id],|r|{let spec:String=r.get(6)?;Ok(PriceResource{id:r.get(0)?,revision:r.get(1)?,provider_id:r.get(2)?,upstream_model:r.get(3)?,service_tier:r.get(4)?,operation:r.get(5)?,active:r.get(7)?,spec:serde_json::from_str(&spec).map_err(|e|rusqlite::Error::FromSqlConversionFailure(6,rusqlite::types::Type::Text,Box::new(e)))?})}).optional()?.ok_or(StoreError::NotFound)
}
fn list_prices(
    conn: &Connection,
    after: Option<i64>,
    limit: i64,
) -> Result<Vec<PriceResource>, StoreError> {
    let after = check_after(after)?;
    let ids: Vec<i64> = {
        let mut stmt =
            conn.prepare("SELECT id FROM prices WHERE (?1 IS NULL OR id>?1) ORDER BY id LIMIT ?2")?;
        stmt.query_map(params![after, check_limit(limit)], |r| r.get(0))?
            .collect::<Result<Vec<_>, _>>()?
    };
    ids.into_iter().map(|id| price_resource(conn, id)).collect()
}
fn replace_price(
    conn: &mut Connection,
    id: i64,
    input: PriceCreate,
) -> Result<PriceResource, StoreError> {
    validate_price_input(&input)?;
    spec_validate(&input.spec)?;
    let tx = conn.transaction()?;
    let Some((provider,model,tier,operation,current))=tx.query_row("SELECT provider_id,upstream_model,service_tier,operation,current_revision FROM prices WHERE id=?",[id],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?,r.get::<_,String>(3)?,r.get::<_,i64>(4)?))).optional()? else{return Err(StoreError::NotFound)};
    if provider != input.provider_id
        || model != input.upstream_model
        || tier != input.service_tier
        || operation != input.operation
    {
        return Err(StoreError::Invalid("price identity is immutable".into()));
    }
    let revision = current.checked_add(1).ok_or(StoreError::Accounting)?;
    tx.execute(
        "UPDATE prices SET current_revision=?,active=1 WHERE id=?",
        params![revision, id],
    )
    .map_err(map_unique("price_exists"))?;
    tx.execute(
        "INSERT INTO price_revisions(price_id,revision,spec) VALUES (?,?,?)",
        params![
            id,
            revision,
            serde_json::to_string(&input.spec).map_err(|e| StoreError::Invalid(e.to_string()))?
        ],
    )?;
    tx.commit()?;
    price_resource(conn, id)
}
fn delete_price(conn: &Connection, id: i64) -> Result<(), StoreError> {
    let changed = conn.execute("UPDATE prices SET active=0 WHERE id=?", [id])?;
    if changed == 0 {
        Err(StoreError::NotFound)
    } else {
        Ok(())
    }
}
fn list_providers(
    conn: &Connection,
    after: Option<String>,
    limit: i64,
) -> Result<Vec<ProviderInfo>, StoreError> {
    if after.as_ref().is_some_and(|s| s.is_empty()) {
        return Err(StoreError::Invalid("after cursor must not be empty".into()));
    }
    let mut q=conn.prepare("SELECT provider_id,display_name FROM provider_inventory WHERE active=1 AND (?1 IS NULL OR provider_id>?1) ORDER BY provider_id LIMIT ?2")?;
    Ok(q.query_map(params![after, check_limit(limit)], |r| {
        Ok(ProviderInfo {
            provider_id: r.get(0)?,
            display_name: r.get(1)?,
        })
    })?
    .collect::<Result<Vec<_>, _>>()?)
}
fn list_credentials(
    conn: &Connection,
    after: Option<String>,
    limit: i64,
) -> Result<Vec<CredentialInfo>, StoreError> {
    if after.as_ref().is_some_and(|s| s.is_empty()) {
        return Err(StoreError::Invalid("after cursor must not be empty".into()));
    }
    let mut q=conn.prepare("SELECT credential_id,provider_id,name,auth_index FROM credential_inventory WHERE active=1 AND (?1 IS NULL OR credential_id>?1) ORDER BY credential_id LIMIT ?2")?;
    Ok(q.query_map(params![after, check_limit(limit)], |r| {
        Ok(CredentialInfo {
            credential_id: r.get(0)?,
            provider_id: r.get(1)?,
            name: r.get(2)?,
            auth_index: r.get(3)?,
        })
    })?
    .collect::<Result<Vec<_>, _>>()?)
}
fn price_match(
    conn: &Connection,
    provider: &str,
    model: &str,
    tier: &str,
    operation: &str,
) -> Result<Option<PriceSnapshot>, StoreError> {
    let row:Option<(i64,i64,String,String,String,String,String)>=conn.query_row("SELECT p.id,p.current_revision,p.provider_id,p.upstream_model,p.service_tier,p.operation,r.spec FROM prices p JOIN price_revisions r ON r.price_id=p.id AND r.revision=p.current_revision WHERE p.active=1 AND p.provider_id=? AND p.upstream_model=? AND p.operation=? AND (p.service_tier=? OR p.service_tier='*') ORDER BY CASE WHEN p.service_tier=? THEN 0 ELSE 1 END LIMIT 1",params![provider,model,operation,tier,tier],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?))).optional()?;
    row.map(
        |(id, revision, provider_id, upstream_model, service_tier, operation, spec)| {
            Ok(PriceSnapshot {
                id,
                revision,
                provider_id,
                upstream_model,
                service_tier,
                operation,
                spec: serde_json::from_str(&spec)
                    .map_err(|e| StoreError::Invalid(e.to_string()))?,
            })
        },
    )
    .transpose()
}
fn price_book(conn: &Connection) -> Result<PriceBook, StoreError> {
    let mut q=conn.prepare("SELECT p.id,p.current_revision,p.provider_id,p.upstream_model,p.service_tier,p.operation,r.spec FROM prices p JOIN price_revisions r ON r.price_id=p.id AND r.revision=p.current_revision WHERE p.active=1 ORDER BY p.provider_id,p.upstream_model,p.service_tier,p.operation")?;
    let snapshots = q
        .query_map([], |r| {
            let spec: String = r.get(6)?;
            Ok(PriceSnapshot {
                id: r.get(0)?,
                revision: r.get(1)?,
                provider_id: r.get(2)?,
                upstream_model: r.get(3)?,
                service_tier: r.get(4)?,
                operation: r.get(5)?,
                spec: serde_json::from_str(&spec).map_err(|e| {
                    rusqlite::Error::FromSqlConversionFailure(
                        6,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    )
                })?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(PriceBook {
        snapshots: snapshots.into(),
    })
}
