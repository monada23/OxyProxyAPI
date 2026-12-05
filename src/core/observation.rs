use std::{
    fmt,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use bytes::Bytes;
use http::{HeaderMap, StatusCode};
use serde_json::Value;
use tokio::time::Instant;
use uuid::Uuid;

use super::ExecutionError;
use crate::store::{PhaseStart, Store};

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

#[derive(Debug, Default)]
pub struct ObservedUsage {
    pub accepted: bool,
    pub terminal: bool,
    pub failed: bool,
    pub primary_detail: Option<Value>,
    pub additional: Vec<AdditionalUsage>,
    pub phases: Vec<ExecutionPhase>,
    pub primary_phase: Option<Uuid>,
    pub first_byte: Option<Duration>,
    pub first_token_event: Option<Duration>,
}

struct PhaseAuthority {
    store: Arc<Store>,
    parent_attempt_id: Uuid,
}

struct ObservationState {
    usage: Mutex<ObservedUsage>,
    authority: OnceLock<PhaseAuthority>,
    started: Instant,
}

impl Default for ObservationState {
    fn default() -> Self {
        Self {
            usage: Mutex::new(ObservedUsage::default()),
            authority: OnceLock::new(),
            started: Instant::now(),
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
    pub(super) fn bind_phases(
        &self,
        store: Arc<Store>,
        parent_attempt_id: Uuid,
    ) -> Result<(), crate::store::StoreError> {
        self.0
            .authority
            .set(PhaseAuthority {
                store,
                parent_attempt_id,
            })
            .map_err(|_| crate::store::StoreError::Conflict("observation_already_started".into()))
    }

    pub async fn begin_phase(
        &self,
        model: Arc<str>,
        service_tier: Arc<str>,
        operation: Arc<str>,
    ) -> Result<ExecutionPhase, ExecutionError> {
        let execution_id = Uuid::new_v4();
        if let Some(authority) = self.0.authority.get() {
            authority
                .store
                .begin_phase(PhaseStart {
                    execution_id,
                    parent_attempt_id: authority.parent_attempt_id,
                    model: model.clone(),
                    service_tier: service_tier.clone(),
                    operation: operation.clone(),
                    now: chrono::Utc::now().timestamp(),
                })
                .await
                .map_err(|error| phase_error(error.to_string()))?;
        }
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
        if !usage.phases.iter().any(|candidate| {
            candidate.execution_id == phase.execution_id
                && Arc::ptr_eq(&candidate.observation.0, &phase.observation.0)
        }) {
            return Err(phase_error(
                "execution phase does not belong to this attempt".into(),
            ));
        }
        usage.primary_phase = Some(phase.execution_id);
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

    pub fn replace_primary_detail(&self, detail: Value) {
        self.0
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .primary_detail = Some(detail);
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
    }
}
