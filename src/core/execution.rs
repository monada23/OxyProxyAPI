use std::{
    io,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};

use axum::body::Body;
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use http::{HeaderMap, StatusCode};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    Admission, AttemptOutcome, AttemptStart, CredentialLease, ExecutionError, ExecutionObservation,
    ExecutionResponse, PreparedExecution, RequestContext, Settlement, UsageRecord,
};
use crate::{
    providers::ProviderExecutor,
    runtime::{RuntimeError, RuntimeTasks},
    scheduler::Scheduler,
    store::{PriceBook, Store, StoreError},
};

const BODY_CAPACITY: usize = 16;

struct Accounting {
    store: Arc<Store>,
    attempt: AttemptStart,
    prices: PriceBook,
    execution_id: Uuid,
}

pub struct ExecutionTask {
    scheduler: Arc<Scheduler>,
    lease: CredentialLease,
    context: Arc<RequestContext>,
    observation: ExecutionObservation,
    accounting: Option<Accounting>,
    count_tokens: bool,
}

impl ExecutionTask {
    /// Preparation is complete before this durable pre-send boundary.
    pub async fn start(
        scheduler: Arc<Scheduler>,
        lease: CredentialLease,
        context: Arc<RequestContext>,
        prepared: &mut PreparedExecution,
        ledger: Option<(Arc<Store>, Admission)>,
    ) -> Result<Self, StoreError> {
        let accounting = match ledger {
            Some((store, admission)) => {
                if context.key_id != Some(admission.key_id)
                    || context.request_id != admission.request_id
                {
                    return Err(StoreError::Conflict("admission_mismatch".into()));
                }
                let prices = store.price_book().await?;
                let pricing_revision = prices
                    .find(
                        &lease.credential.provider,
                        &prepared.upstream_model,
                        &prepared.service_tier,
                        &prepared.operation,
                    )
                    .map(|price| (price.id, price.revision));
                let attempt = AttemptStart {
                    attempt_id: Uuid::new_v4(),
                    admission,
                    credential_id: lease.credential.id.clone(),
                    provider: lease.credential.provider.clone(),
                    model: prepared.upstream_model.clone(),
                    requested_model: context.requested_model.clone(),
                    service_tier: prepared.service_tier.clone(),
                    operation: prepared.operation.clone(),
                    pricing_revision,
                    now: chrono::Utc::now().timestamp(),
                };
                store
                    .start_attempt_with_prices(attempt.clone(), prices.clone())
                    .await?;
                Some(Accounting {
                    store,
                    attempt,
                    prices,
                    execution_id: Uuid::new_v4(),
                })
            }
            None if context.key_id.is_some() => return Err(StoreError::Closed),
            None => None,
        };
        let observation = prepared.observation.get_or_insert_default().clone();
        Ok(Self {
            scheduler,
            lease,
            context,
            observation,
            accounting,
            count_tokens: prepared.operation.as_ref() == "count_tokens",
        })
    }

    pub async fn execute(
        self,
        provider: Arc<ProviderExecutor>,
        prepared: PreparedExecution,
        tasks: &RuntimeTasks,
        cancel: CancellationToken,
    ) -> Result<ExecutionResponse, ExecutionError> {
        let guard = cancel.clone().drop_guard();
        let shutdown = tasks.cancel.clone();
        let (reply, response) = oneshot::channel();
        tasks.spawn(self.run(provider, prepared, cancel, shutdown, reply));
        let result = response.await.unwrap_or_else(|_| {
            Err(task_error(
                "execution task stopped before returning response headers",
            ))
        });
        let _ = guard.disarm();
        result
    }

    async fn run(
        self,
        provider: Arc<ProviderExecutor>,
        prepared: PreparedExecution,
        cancel: CancellationToken,
        shutdown: CancellationToken,
        reply: oneshot::Sender<Result<ExecutionResponse, ExecutionError>>,
    ) -> crate::runtime::Result<()> {
        let execution = provider.execute(
            prepared,
            self.lease.credential.clone(),
            self.context.clone(),
            cancel.clone(),
        );
        tokio::pin!(execution);
        let response = tokio::select! {
            response = &mut execution => response,
            _ = shutdown.cancelled() => { cancel.cancel(); execution.await }
        };
        match response {
            Err(error) => {
                let outcome = AttemptOutcome {
                    success: false,
                    status: Some(error.status.as_u16()),
                    retry_after: error.retry_after,
                    request_scoped: error.request_scoped,
                    stream_truncated: error.stream_truncated,
                    transient_rate_limit: error.transient_rate_limit,
                    accepted: error.accepted,
                    error_message: Some(Arc::from(&*error.message)),
                    ..Default::default()
                };
                let settlement = self.finish(outcome).await;
                let _ = reply.send(Err(error));
                settlement
            }
            Ok(response) => {
                let mut input = response.body.into_data_stream();
                let (sender, receiver) = mpsc::channel(BODY_CAPACITY);
                let response_body = ForwardedBody {
                    receiver,
                    cancel: cancel.clone(),
                };
                let status = response.status;
                let _ = reply.send(Ok(ExecutionResponse {
                    status,
                    headers: response.headers,
                    body: Body::from_stream(response_body),
                    incomplete: response.incomplete,
                    metadata: response.metadata,
                }));
                let mut stream_error = false;
                loop {
                    let chunk = tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => { cancel.cancel(); break; }
                        _ = cancel.cancelled() => break,
                        chunk = input.next() => chunk,
                    };
                    let Some(chunk) = chunk else {
                        break;
                    };
                    let chunk = chunk.map_err(io::Error::other);
                    stream_error |= chunk.is_err();
                    let sent = tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => { cancel.cancel(); false }
                        _ = cancel.cancelled() => false,
                        sent = sender.send(chunk) => sent.is_ok(),
                    };
                    if !sent || stream_error {
                        break;
                    }
                }
                drop(input);
                let outcome = AttemptOutcome {
                    success: status.is_success() && !stream_error && !cancel.is_cancelled(),
                    status: Some(status.as_u16()),
                    request_scoped: cancel.is_cancelled(),
                    stream_truncated: stream_error,
                    ..Default::default()
                };
                // Keep the body channel open until settlement and capacity release finish.
                let result = self.finish(outcome).await;
                drop(sender);
                result
            }
        }
    }

    async fn finish(self, mut outcome: AttemptOutcome) -> crate::runtime::Result<()> {
        let observed = self.observation.take();
        outcome.accepted |= observed.accepted;
        outcome.count_tokens = self.count_tokens;
        if outcome.accepted && !observed.terminal {
            outcome.success = false;
            outcome.stream_truncated = true;
        }
        let result = if let Some(accounting) = self.accounting {
            let attempt = accounting.attempt;
            let completed_at = chrono::Utc::now().timestamp();
            let mut records = Vec::with_capacity(
                observed.additional.len()
                    + usize::from(observed.terminal && observed.primary_detail.is_some()),
            );
            if observed.terminal
                && let Some(detail) = observed.primary_detail
            {
                records.push(UsageRecord {
                    execution_id: accounting.execution_id,
                    parent_attempt_id: attempt.attempt_id,
                    request_id: attempt.admission.request_id,
                    key_id: attempt.admission.key_id,
                    provider: attempt.provider.clone(),
                    credential_id: attempt.credential_id.clone(),
                    model: attempt.model.clone(),
                    requested_model: attempt.requested_model.clone(),
                    service_tier: attempt.service_tier.clone(),
                    operation: attempt.operation.clone(),
                    pricing_revision: attempt.pricing_revision,
                    additional: false,
                    failed: !outcome.success,
                    completed_at,
                    detail,
                });
            }
            for usage in observed.additional {
                let pricing_revision = accounting
                    .prices
                    .find(
                        &attempt.provider,
                        &usage.model,
                        &usage.service_tier,
                        &usage.operation,
                    )
                    .map(|price| (price.id, price.revision));
                records.push(UsageRecord {
                    execution_id: usage.execution_id,
                    parent_attempt_id: attempt.attempt_id,
                    request_id: attempt.admission.request_id,
                    key_id: attempt.admission.key_id,
                    provider: attempt.provider.clone(),
                    credential_id: attempt.credential_id.clone(),
                    model: usage.model,
                    requested_model: attempt.requested_model.clone(),
                    service_tier: usage.service_tier,
                    operation: usage.operation,
                    pricing_revision,
                    additional: true,
                    failed: !outcome.success,
                    completed_at,
                    detail: usage.detail,
                });
            }
            accounting
                .store
                .settle(Settlement {
                    attempt_id: attempt.attempt_id,
                    key_id: attempt.admission.key_id,
                    records,
                    completed_at,
                    accepted: outcome.accepted,
                    failed: !outcome.success,
                })
                .await
                .map_err(|error| RuntimeError::Storage(error.to_string()))
        } else {
            Ok(())
        };
        self.scheduler
            .complete_at(self.lease, outcome, Instant::now());
        result
    }
}

struct ForwardedBody {
    receiver: mpsc::Receiver<Result<Bytes, io::Error>>,
    cancel: CancellationToken,
}
impl Stream for ForwardedBody {
    type Item = Result<Bytes, io::Error>;
    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.receiver.poll_recv(context)
    }
}
impl Drop for ForwardedBody {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn task_error(message: &str) -> ExecutionError {
    ExecutionError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        message: message.into(),
        body: Bytes::copy_from_slice(message.as_bytes()),
        headers: HeaderMap::new(),
        retry_after: None,
        request_scoped: true,
        stream_truncated: false,
        transient_rate_limit: false,
        accepted: false,
    }
}
