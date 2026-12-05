pub mod coordinator;
mod credential;
pub mod execution;
pub(crate) mod home_execution;
mod inflight;
pub mod lifecycle;
mod observation;
pub(crate) mod plugin_execution;
pub mod presentation;
pub(crate) mod request_scoped;
pub mod stream_preparation;
pub mod usage_publication;
pub use observation::{AdditionalUsage, ExecutionObservation, ExecutionPhase, ObservedUsage};

use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use uuid::Uuid;

pub type ProviderId = Arc<str>;
pub type CredentialId = Arc<str>;
pub const UPSTREAM_REVISION: &str = "1c0d1cd5fea1cb2aeda5a06358bf74ae9277a3cd";

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Scope {
    pub provider_group_id: Option<i64>,
    pub credential_group_id: Option<i64>,
    pub revision: u64,
}

#[derive(Clone, Debug, Default)]
pub struct ScopeSnapshot {
    pub scope: Scope,
    pub providers: Option<Arc<HashSet<ProviderId>>>,
    pub credentials: Option<Arc<HashSet<CredentialId>>>,
}

#[derive(Clone, Debug)]
pub struct RequestContext {
    pub request_id: Uuid,
    pub trace_id: Arc<str>,
    pub key_id: Option<i64>,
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
    pub request_capture: Option<Arc<crate::logging::RequestCapture>>,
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
    pub attributes: BTreeMap<String, String>,
    pub metadata: BTreeMap<String, Value>,
    pub models: Arc<[Arc<str>]>,
    pub priority: i64,
    pub weight: u32,
    pub capacity: usize,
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
    pub model: Arc<str>,
    pub acquired_at: Instant,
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct UsageRecord {
    pub execution_id: Uuid,
    pub parent_attempt_id: Uuid,
    pub request_id: Uuid,
    pub key_id: i64,
    pub provider: ProviderId,
    pub credential_id: CredentialId,
    pub model: Arc<str>,
    pub requested_model: Arc<str>,
    pub service_tier: Arc<str>,
    pub operation: Arc<str>,
    pub pricing_revision: Option<(i64, i64)>,
    pub additional: bool,
    pub failed: bool,
    pub completed_at: i64,
    pub detail: Value,
}

#[derive(Clone, Debug)]
pub struct AdmissionRequest {
    pub request_id: Uuid,
    pub key_id: i64,
    pub now: i64,
}

#[derive(Clone, Debug)]
pub struct Admission {
    pub request_id: Uuid,
    pub key_id: i64,
    pub scope: ScopeSnapshot,
    pub generations: [i64; 4],
}

#[derive(Clone, Debug)]
pub struct AttemptStart {
    pub attempt_id: Uuid,
    pub admission: Admission,
    pub credential_id: CredentialId,
    pub provider: ProviderId,
    pub model: Arc<str>,
    pub requested_model: Arc<str>,
    pub service_tier: Arc<str>,
    pub operation: Arc<str>,
    pub pricing_revision: Option<(i64, i64)>,
    pub now: i64,
}

#[derive(Clone, Debug)]
pub struct Settlement {
    pub attempt_id: Uuid,
    pub key_id: i64,
    pub records: Vec<UsageRecord>,
    pub completed_at: i64,
    pub accepted: bool,
    pub failed: bool,
}

#[derive(Clone, Debug)]
pub struct ResetCommand {
    pub key_id: i64,
    pub counters: Vec<String>,
    pub now: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResetResult {
    pub key_id: i64,
    pub generations: [i64; 4],
}
