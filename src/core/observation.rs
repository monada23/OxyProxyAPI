use std::sync::{Arc, Mutex};

use serde_json::Value;
use uuid::Uuid;

#[derive(Debug)]
pub struct AdditionalUsage {
    pub execution_id: Uuid,
    pub model: Arc<str>,
    pub service_tier: Arc<str>,
    pub operation: Arc<str>,
    pub detail: Value,
}

#[derive(Debug, Default)]
pub struct ObservedUsage {
    pub accepted: bool,
    pub terminal: bool,
    pub primary_detail: Option<Value>,
    pub additional: Vec<AdditionalUsage>,
}

#[derive(Clone, Debug, Default)]
pub struct ExecutionObservation(Arc<Mutex<ObservedUsage>>);

impl ExecutionObservation {
    pub fn mark_accepted(&self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).accepted = true;
    }

    pub fn mark_terminal(&self) {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).terminal = true;
    }

    pub fn replace_primary_detail(&self, detail: Value) {
        self.0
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
        std::mem::take(&mut *self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }
}
