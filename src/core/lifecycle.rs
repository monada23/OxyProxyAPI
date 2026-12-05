use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::Notify;

use crate::{
    logging::{Logger, RequestCapture},
    plugin::{CompletionOutcome, RequestCompletion, RequestInterceptors},
};

#[derive(Clone)]
pub struct RequestLifecycle(Arc<LifecycleState>);

struct LifecycleState {
    interceptors: RequestInterceptors,
    completion: RequestCompletion,
    completed: AtomicBool,
    logging: Option<(Arc<Logger>, Arc<RequestCapture>)>,
    presentation: Option<PresentationCompletion>,
}

#[derive(Default)]
struct PresentationCompletion {
    pending: Mutex<Option<PendingCompletion>>,
    ready: Notify,
}

struct PendingCompletion {
    outcome: CompletionOutcome,
    status_code: u16,
    error: String,
}

impl RequestLifecycle {
    pub fn new(interceptors: RequestInterceptors, completion: RequestCompletion) -> Self {
        Self(Arc::new(LifecycleState {
            interceptors,
            completion,
            completed: AtomicBool::new(false),
            logging: None,
            presentation: None,
        }))
    }

    pub(crate) fn with_logging(
        mut self,
        logging: Option<(Arc<Logger>, Arc<RequestCapture>)>,
    ) -> Self {
        Arc::get_mut(&mut self.0)
            .expect("unshared lifecycle builder")
            .logging = logging;
        self
    }

    pub(crate) fn with_presentation(mut self, presented: bool) -> Self {
        if presented {
            Arc::get_mut(&mut self.0)
                .expect("unshared lifecycle builder")
                .presentation = Some(PresentationCompletion::default());
        }
        self
    }

    pub(crate) fn captures_execution_response(&self) -> bool {
        self.0.presentation.is_none()
    }

    pub(crate) fn error_response(&self, error: &super::ExecutionError) {
        if !self.captures_execution_response() {
            return;
        }
        if let Some((_, capture)) = &self.0.logging {
            capture.response_metadata(error.status.as_u16(), &error.headers);
            if let Err(error) = capture.append_response_chunk(&error.body) {
                tracing::warn!(%error, "error response log capture failed");
            }
        }
    }

    pub async fn complete(&self, outcome: CompletionOutcome, status_code: u16, error: &str) {
        if self.0.completed.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Some(presentation) = &self.0.presentation {
            *presentation
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner()) = Some(PendingCompletion {
                outcome,
                status_code,
                error: error.into(),
            });
            presentation.ready.notify_one();
            return;
        }
        self.finalize(outcome, status_code, error).await;
    }

    pub(crate) async fn finish_presentation(&self) {
        let Some(presentation) = &self.0.presentation else {
            return;
        };
        let completion = loop {
            let notified = presentation.ready.notified();
            let pending = presentation
                .pending
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            if let Some(completion) = pending {
                break completion;
            }
            notified.await;
        };
        self.finalize(
            completion.outcome,
            completion.status_code,
            &completion.error,
        )
        .await;
    }

    async fn finalize(&self, outcome: CompletionOutcome, status_code: u16, error: &str) {
        let mut completion = self.0.completion.clone();
        completion.outcome = outcome;
        completion.status_code = if matches!(outcome, CompletionOutcome::Canceled) {
            0
        } else {
            status_code
        };
        completion.error = error.into();
        completion.completed_at = chrono::Utc::now();
        self.0.interceptors.complete(completion).await;
        if let Some((logger, capture)) = &self.0.logging {
            if !matches!(
                outcome,
                CompletionOutcome::Succeeded | CompletionOutcome::Rejected
            ) {
                capture.record_api_error(
                    status_code,
                    error,
                    matches!(outcome, CompletionOutcome::Canceled),
                );
            }
            if let Err(error) = logger.finish(capture).await {
                tracing::warn!(%error, "request log finalization failed");
            }
        }
    }
}
