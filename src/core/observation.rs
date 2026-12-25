use std::{
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use http::{HeaderMap, StatusCode};
use serde_json::Value;
use tokio::time::Instant;
use uuid::Uuid;

use super::{CredentialSnapshot, ExecutionError, RequestContext};
use crate::plugin::{RequestInterceptors, interceptors::WebsocketResponseObserver};

#[derive(Debug)]
pub struct AdditionalUsage {
    pub execution_id: Uuid,
    pub model: Arc<str>,
    pub service_tier: Arc<str>,
    pub operation: Arc<str>,
    pub detail: Value,
}

#[derive(Clone, Debug)]
pub struct ExecutionPhase {
    pub execution_id: Uuid,
    pub model: Arc<str>,
    pub service_tier: Arc<str>,
    pub operation: Arc<str>,
    pub observation: ExecutionObservation,
}

#[derive(Debug, Default, serde::Deserialize)]
#[serde(default)]
pub struct PluginUsageAttribution {
    pub auth_index: String,
    pub auth_type: String,
    pub source: String,
}

#[derive(Debug, Default)]
pub struct ObservedUsage {
    pub accepted: bool,
    pub terminal: bool,
    pub failed: bool,
    pub failure: Option<Arc<ExecutionError>>,
    pub completed: Option<Duration>,
    pub response_headers: HeaderMap,
    pub response_headers_observed: bool,
    pub primary_detail: Option<Value>,
    pub additional: Vec<AdditionalUsage>,
    pub phases: Vec<ExecutionPhase>,
    pub primary_phase: Option<Uuid>,
    pub first_byte: Option<Duration>,
    pub first_token_event: Option<Duration>,
    pub reasoning_effort: Option<Arc<str>>,
    pub access_token_sha256: Option<String>,
    pub executor_type: Option<Arc<str>>,
    pub plugin_attribution: Option<PluginUsageAttribution>,
}

impl ObservedUsage {
    fn phase_index(&self, phase: &ExecutionPhase) -> Result<usize, ExecutionError> {
        self.phases
            .iter()
            .position(|candidate| {
                candidate.execution_id == phase.execution_id
                    && Arc::ptr_eq(&candidate.observation.0, &phase.observation.0)
            })
            .ok_or_else(|| phase_error("execution phase does not belong to this attempt".into()))
    }
}

struct ObservationState {
    usage: Mutex<ObservedUsage>,
    failure: Mutex<Option<Arc<ExecutionError>>>,
    websocket_observer: Mutex<Option<WebsocketResponseObserver>>,
    started: Instant,
    requested_at: chrono::DateTime<chrono::Utc>,
}

impl Default for ObservationState {
    fn default() -> Self {
        Self {
            usage: Mutex::new(ObservedUsage::default()),
            failure: Mutex::new(None),
            websocket_observer: Mutex::new(None),
            started: Instant::now(),
            requested_at: chrono::Utc::now(),
        }
    }
}

#[derive(Clone, Default)]
pub struct ExecutionObservation(Arc<ObservationState>);

impl fmt::Debug for ExecutionObservation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExecutionObservation")
            .finish_non_exhaustive()
    }
}

impl ExecutionObservation {
    pub(crate) fn bind_websocket_observer(
        &self,
        interceptors: RequestInterceptors,
        context: Arc<RequestContext>,
        credential: Arc<CredentialSnapshot>,
    ) {
        *self
            .0
            .websocket_observer
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = interceptors
            .has_websocket_observer()
            .then_some(WebsocketResponseObserver {
                interceptors,
                context,
                credential,
            });
    }

    pub(crate) fn websocket_observer(&self) -> Option<WebsocketResponseObserver> {
        self.0
            .websocket_observer
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    pub async fn begin_phase(
        &self,
        model: Arc<str>,
        service_tier: Arc<str>,
        operation: Arc<str>,
    ) -> Result<ExecutionPhase, ExecutionError> {
        let execution_id = Uuid::new_v4();
        let phase = ExecutionPhase {
            execution_id,
            model,
            service_tier,
            operation,
            observation: Self::default(),
        };
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        usage.primary_phase.get_or_insert(execution_id);
        usage.phases.push(phase.clone());
        Ok(phase)
    }

    pub fn select_primary(&self, phase: &ExecutionPhase) -> Result<(), ExecutionError> {
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        usage.phase_index(phase)?;
        usage.primary_phase = Some(phase.execution_id);
        Ok(())
    }

    // The attempt drains phases in publication order, not necessarily request order.
    pub(crate) fn publish_phase_before(
        &self,
        phase: &ExecutionPhase,
        pending: &ExecutionPhase,
    ) -> Result<(), ExecutionError> {
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        let from = usage.phase_index(phase)?;
        let to = usage.phase_index(pending)?;
        if from > to {
            usage.phases[to..=from].rotate_right(1);
        }
        Ok(())
    }

    pub(super) fn flags(&self) -> (bool, bool, bool) {
        let usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        let accepted =
            usage.accepted || usage.phases.iter().any(|phase| phase.observation.flags().0);
        let (terminal, failed) = usage
            .primary_phase
            .and_then(|id| usage.phases.iter().find(|phase| phase.execution_id == id))
            .map_or((usage.terminal, usage.failed), |phase| {
                let (_, terminal, failed) = phase.observation.flags();
                (terminal, failed)
            });
        (accepted, terminal, failed)
    }
    pub fn observe_access_token_fingerprint(&self, credential: &CredentialSnapshot) {
        self.0
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .access_token_sha256 = Some(access_token_fingerprint(credential));
    }

    pub fn observe_executor_type(&self, executor_type: Arc<str>) {
        self.0
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .executor_type = Some(executor_type);
    }

    pub(crate) fn observe_plugin_attribution(&self, attribution: PluginUsageAttribution) {
        self.0
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .plugin_attribution = Some(attribution);
    }

    pub fn observe_reasoning_effort(&self, effort: Arc<str>) {
        self.0
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .reasoning_effort = Some(effort);
    }

    pub fn observe_first_byte(&self) {
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        usage
            .first_byte
            .get_or_insert_with(|| self.0.started.elapsed());
    }

    pub fn observe_token_event(&self) {
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        usage
            .first_token_event
            .get_or_insert_with(|| self.0.started.elapsed());
    }

    pub fn mark_accepted(&self) {
        self.0
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .accepted = true;
    }

    pub fn mark_terminal(&self) {
        self.0
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .terminal = true;
    }

    pub fn mark_failed(&self) {
        self.0
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .failed = true;
    }

    pub fn record_failure(&self, error: Arc<ExecutionError>) {
        *self.0.failure.lock().unwrap_or_else(|e| e.into_inner()) = Some(error.clone());
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        usage.failed = true;
        usage
            .completed
            .get_or_insert_with(|| self.0.started.elapsed());
        if !usage.response_headers_observed && !error.headers.is_empty() {
            usage.response_headers = error.headers.clone();
        }
        usage.failure = Some(error);
    }

    pub(super) fn recorded_failure(&self) -> Option<Arc<ExecutionError>> {
        self.0
            .failure
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
            .or_else(|| {
                let usage = self
                    .0
                    .usage
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                usage
                    .primary_phase
                    .and_then(|id| usage.phases.iter().find(|phase| phase.execution_id == id))
                    .and_then(|phase| phase.observation.recorded_failure())
                    .or_else(|| usage.failure.clone())
            })
    }

    pub fn observe_response_headers(&self, headers: &HeaderMap) {
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        usage.response_headers_observed = true;
        usage.response_headers = headers.clone();
    }

    pub(crate) fn observe_response_headers_if_missing(&self, headers: &HeaderMap) {
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        if !usage.response_headers_observed {
            usage.response_headers_observed = true;
            usage.response_headers = headers.clone();
        }
    }

    pub(crate) fn merge_response_headers(&self, headers: HeaderMap) {
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        usage.response_headers_observed = true;
        for (name, value) in headers {
            if let Some(name) = name {
                let _ = usage.response_headers.try_insert(name, value);
            }
        }
    }

    pub fn complete(&self) {
        self.0
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .completed
            .get_or_insert_with(|| self.0.started.elapsed());
    }

    pub(crate) fn started_at(&self) -> (chrono::DateTime<chrono::Utc>, Duration) {
        (self.0.requested_at, self.0.started.elapsed())
    }

    pub fn observe_response_model(&self, model: &str) {
        let model = model.trim();
        if model.is_empty() {
            return;
        }
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        let detail = usage
            .primary_detail
            .get_or_insert_with(|| Value::Object(Default::default()));
        if let Some(detail) = detail.as_object_mut() {
            detail.insert("response_model".into(), Value::String(model.into()));
        }
    }

    pub fn replace_primary_detail(&self, mut detail: Value) {
        let mut usage = self.0.usage.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(object) = detail.as_object_mut() {
            if !object.contains_key("response_model") {
                if let Some(model) = usage
                    .primary_detail
                    .as_ref()
                    .and_then(|value| value.get("response_model"))
                {
                    object.insert("response_model".into(), model.clone());
                }
            }
        }
        usage.primary_detail = Some(detail);
    }

    pub fn publish_additional(
        &self,
        model: Arc<str>,
        service_tier: Arc<str>,
        operation: Arc<str>,
        detail: Value,
    ) -> Uuid {
        let execution_id = Uuid::new_v4();
        self.0
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .additional
            .push(AdditionalUsage {
                execution_id,
                model,
                service_tier,
                operation,
                detail,
            });
        execution_id
    }

    pub fn take(&self) -> ObservedUsage {
        std::mem::take(&mut *self.0.usage.lock().unwrap_or_else(|e| e.into_inner()))
    }
}

pub(crate) fn access_token_fingerprint(credential: &CredentialSnapshot) -> String {
    ["access_token", "accessToken"]
        .into_iter()
        .filter_map(|key| credential.metadata.get(key).and_then(Value::as_str))
        .chain(
            ["token", "Token"]
                .into_iter()
                .filter_map(|key| credential.metadata.get(key))
                .flat_map(|token| {
                    ["access_token", "accessToken"]
                        .into_iter()
                        .filter_map(move |key| token.get(key).and_then(Value::as_str))
                }),
        )
        .map(str::trim)
        .find(|token| !token.is_empty())
        .map(|token| {
            use sha2::Digest;
            format!("{:x}", sha2::Sha256::digest(token.as_bytes()))
        })
        .unwrap_or_default()
}

fn phase_error(message: String) -> ExecutionError {
    ExecutionError {
        status: StatusCode::SERVICE_UNAVAILABLE,
        message: message.into(),
        body: Bytes::new(),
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
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn phase_retains_the_refreshed_snapshot_actually_used() {
        let attempt = ExecutionObservation::default();
        let phase = attempt
            .begin_phase("model".into(), "".into(), "generate".into())
            .await
            .unwrap();
        let mut credential = CredentialSnapshot {
            metadata: [("access_token".into(), json!("selected-old"))].into(),
            ..Default::default()
        };
        phase
            .observation
            .observe_access_token_fingerprint(&credential);
        credential
            .metadata
            .insert("access_token".into(), json!(" abc "));
        phase
            .observation
            .observe_access_token_fingerprint(&credential);
        credential
            .metadata
            .insert("access_token".into(), json!("later-unused"));

        let phase = attempt.take().phases.pop().unwrap();
        assert_eq!(
            phase.observation.take().access_token_sha256.as_deref(),
            Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        );
    }

    #[test]
    fn failure_headers_only_fill_missing_upstream_capture() {
        let mut error = phase_error("failed".into());
        error
            .headers
            .insert("x-request-id", "wrapped".parse().unwrap());
        let error = Arc::new(error);
        let observation = ExecutionObservation::default();
        let mut headers = HeaderMap::new();
        headers.insert("x-request-id", "upstream".parse().unwrap());
        observation.observe_response_headers(&headers);
        headers.clear();
        headers.insert("retry-after", "30".parse().unwrap());
        observation.merge_response_headers(headers);
        observation.record_failure(error.clone());
        let captured = observation.take().response_headers;
        assert_eq!(captured["x-request-id"], "upstream");
        assert_eq!(captured["retry-after"], "30");

        let empty = ExecutionObservation::default();
        empty.observe_response_headers(&HeaderMap::new());
        empty.record_failure(error.clone());
        assert!(empty.take().response_headers.is_empty());
        empty.merge_response_headers(HeaderMap::new());
        empty.record_failure(error.clone());
        assert!(empty.take().response_headers.is_empty());

        let missing = ExecutionObservation::default();
        missing.record_failure(error);
        let fallback = missing.take();
        assert!(!fallback.response_headers_observed);
        assert_eq!(fallback.response_headers["x-request-id"], "wrapped");
    }

    #[test]
    fn observed_missing_access_token_is_authoritative() {
        let observation = ExecutionObservation::default();
        assert!(observation.take().access_token_sha256.is_none());
        let mut credential = CredentialSnapshot {
            metadata: [("Token".into(), json!({"accessToken":"abc"}))].into(),
            ..Default::default()
        };
        observation.observe_access_token_fingerprint(&credential);
        credential.metadata.clear();
        observation.observe_access_token_fingerprint(&credential);
        assert_eq!(observation.take().access_token_sha256.as_deref(), Some(""));
    }
}
