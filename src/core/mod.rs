pub mod coordinator;
mod credential;
pub mod execution;
pub(crate) mod home_execution;
pub(crate) mod home_session_alias;
mod inflight;
pub mod lifecycle;
pub(crate) mod model_alias;
mod observation;
pub(crate) mod plugin_execution;
pub mod presentation;
pub(crate) mod request_scoped;
pub mod stream_preparation;
pub mod usage_publication;
pub use observation::{
    AdditionalUsage, ExecutionObservation, ExecutionPhase, ObservedUsage, PluginUsageAttribution,
};

use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use uuid::Uuid;

pub type ProviderId = Arc<str>;
pub type CredentialId = Arc<str>;
pub const UPSTREAM_REVISION: &str = "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd";

#[derive(Clone, Debug, Default)]
pub struct ScopeSnapshot {
    pub providers: Option<Arc<HashSet<ProviderId>>>,
    pub credentials: Option<Arc<HashSet<CredentialId>>>,
}

#[derive(Clone, Default, PartialEq, Eq)]
pub struct AccessIdentity {
    pub principal: Arc<str>,
    pub provider: Arc<str>,
    pub is_native_key: bool,
    pub metadata: BTreeMap<String, String>,
}

impl std::fmt::Debug for AccessIdentity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AccessIdentity")
            .field("principal", &"[REDACTED]")
            .field("provider", &self.provider)
            .field("is_native_key", &self.is_native_key)
            .field("metadata", &"[REDACTED]")
            .finish()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ClientRequestMetadata {
    pub endpoint: Arc<str>,
    pub client_ip: Arc<str>,
    pub resolved_client_ip: Arc<str>,
    pub x_forwarded_for: Arc<str>,
    pub user_agent: Arc<str>,
    pub node_kind: Arc<str>,
    pub is_fork: bool,
    pub is_compaction: bool,
}

#[derive(Clone, Debug)]
pub struct RequestContext {
    pub request_id: Uuid,
    pub trace_id: Arc<str>,
    pub access: AccessIdentity,
    pub client_metadata: ClientRequestMetadata,
    pub scope: ScopeSnapshot,
    pub requested_model: Arc<str>,
    pub route: Arc<str>,
    pub source_format: Arc<str>,
    pub target_format: Arc<str>,
    pub session_id: Option<Arc<str>>,
    pub parent_session_id: Option<Arc<str>>,
    pub execution_session_id: Option<Arc<str>>,
    pub translation_hooks: Option<Arc<crate::plugin::TranslationHooks>>,
    pub caller_scope: Arc<str>,
    pub client_key_hash: Option<[u8; 32]>,
    pub plugin_nested_execution: Option<Arc<AtomicBool>>,
    pub request_capture: Option<Arc<crate::logging::RequestCapture>>,
    pub http_log: Option<Arc<crate::logging::RequestLogState>>,
    pub antigravity_credits: bool,
}

/// Transient native renewal result; never part of credential storage or Home/plugin wire.
#[derive(Clone, Debug, Default)]
pub struct CredentialRefreshOutcome {
    pub upstream: bool,
    pub outer_renewed: bool,
    pub siwc_renewed: bool,
    pub outer_rejection: Option<Arc<str>>,
    pub siwc_rejection: Option<Arc<str>>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ProxyConnectionPoolOverride {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(rename = "idle-conn-timeout", skip_serializing_if = "String::is_empty")]
    pub idle_conn_timeout: String,
    #[serde(
        rename = "max-idle-conns-per-host",
        skip_serializing_if = "Option::is_none"
    )]
    pub max_idle_conns_per_host: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct RenewalError {
    pub code: Arc<str>,
    pub message: Arc<str>,
    pub http_status: u16,
    pub occurred_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CredentialSnapshot {
    pub id: CredentialId,
    pub provider: ProviderId,
    pub registration_epoch: u64,
    pub credential_version: u64,
    pub generation: u64,
    pub auth_index: Arc<str>,
    pub prefix: Arc<str>,
    pub label: Arc<str>,
    pub file_name: Arc<str>,
    pub status: Arc<str>,
    pub disabled: bool,
    pub unavailable: bool,
    pub proxy_url: Arc<str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy_connection_pool: Option<ProxyConnectionPoolOverride>,
    pub attributes: BTreeMap<String, String>,
    pub metadata: BTreeMap<String, Value>,
    pub models: Arc<[Arc<str>]>,
    pub priority: i64,
    pub weight: u32,
    pub capacity: usize,
    #[serde(skip)]
    pub pool_generation: u64,
    #[serde(skip)]
    pub refresh_outcome: Option<CredentialRefreshOutcome>,
    #[serde(skip)]
    pub renewal_error: Option<Arc<RenewalError>>,
    #[serde(skip)]
    pub created_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(skip)]
    pub adopted_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(skip)]
    pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Clone, Debug, Default)]
pub struct SelectionRequest {
    pub provider: ProviderId,
    pub model: Arc<str>,
    pub scope: ScopeSnapshot,
    pub excluded: HashSet<CredentialId>,
    pub pinned: Option<CredentialId>,
    pub session_id: Option<Arc<str>>,
    pub transport: Option<Arc<str>>,
}

#[derive(Debug)]
pub struct CredentialLease {
    pub credential: Arc<CredentialSnapshot>,
    pub epoch: u64,
    pub version: u64,
    pub sequence: u64,
    /// Public route identity, retained for affinity and plugin/continuity requests.
    pub model: Arc<str>,
    /// Credential-specific cooldown key, frozen when this grant was issued.
    pub(crate) state_model: Arc<str>,
    pub acquired_at: Instant,
    pub(crate) affinity_keys: Vec<Arc<str>>,
    pub(crate) lcp_binding: Option<(Arc<str>, Vec<String>, u64)>,
    pub(crate) in_flight: Arc<AtomicUsize>,
}
impl Drop for CredentialLease {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Clone, Debug, Default)]
pub struct AttemptOutcome {
    pub success: bool,
    pub status: Option<u16>,
    pub retry_after: Option<Duration>,
    pub request_scoped: bool,
    pub stream_truncated: bool,
    pub transient_rate_limit: bool,
    pub count_tokens: bool,
    pub accepted: bool,
    pub credential_scoped: bool,
    pub operator_verification: bool,
    pub error_code: Option<Arc<str>>,
    pub error_message: Option<Arc<str>>,
    pub response_headers: HeaderMap,
}

#[derive(Clone, Debug)]
pub struct ExecutionRequest {
    pub model: Arc<str>,
    pub payload: Bytes,
    pub original_payload: Bytes,
    pub source_format: Arc<str>,
    pub response_format: Arc<str>,
    pub stream: bool,
    pub operation: Arc<str>,
    pub method: Method,
    pub path: Arc<str>,
    pub headers: HeaderMap,
    pub query: Vec<(String, String)>,
    pub metadata: BTreeMap<String, Value>,
    pub proxy_override: Option<Arc<str>>,
}

#[derive(Clone, Debug)]
pub struct PreparedRequest {
    pub method: Method,
    pub url: url::Url,
    pub headers: HeaderMap,
    pub body: Bytes,
    pub proxy_override: Option<Arc<str>>,
}

#[derive(Clone, Debug)]
pub struct PreparedExecution {
    pub request: PreparedRequest,
    pub upstream_model: Arc<str>,
    pub service_tier: Arc<str>,
    pub operation: Arc<str>,
    pub source_format: Arc<str>,
    pub target_format: Arc<str>,
    pub stream: bool,
    pub original_payload: Bytes,
    pub translated_payload: Bytes,
    pub observation: Option<ExecutionObservation>,
    pub state: Option<crate::providers::PreparedState>,
    pub metadata: BTreeMap<String, Value>,
}

impl PreparedExecution {
    pub(crate) fn observe_response_headers(&self, headers: &HeaderMap) {
        if let Some(observation) = &self.observation {
            observation.observe_response_headers(headers);
        }
    }
}

pub struct ExecutionResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Body,
    pub incomplete: bool,
    pub metadata: BTreeMap<String, Value>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ReplayDisposition {
    #[default]
    Never,
    StructuredRejection,
}

#[derive(Clone, Debug, thiserror::Error)]
#[error("{message}")]
pub struct ExecutionError {
    pub status: StatusCode,
    pub message: Box<str>,
    pub body: Bytes,
    pub headers: HeaderMap,
    pub retry_after: Option<Duration>,
    pub request_scoped: bool,
    pub credential_scoped: bool,
    pub stream_truncated: bool,
    pub transient_rate_limit: bool,
    pub accepted: bool,
    pub replay: ReplayDisposition,
    pub home_request_retry: Option<u32>,
    pub home_scheduler_rejected: bool,
}

impl ExecutionError {
    pub(crate) fn from_body_error(mut source: &(dyn std::error::Error + 'static)) -> Option<Self> {
        loop {
            if let Some(error) = source.downcast_ref::<Self>() {
                return Some(error.clone());
            }
            source = source
                .downcast_ref::<std::io::Error>()
                .and_then(std::io::Error::get_ref)
                .map(|error| error as &(dyn std::error::Error + 'static))
                .or_else(|| source.source())?;
        }
    }
}
