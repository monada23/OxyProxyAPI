use std::{
    collections::{BTreeMap, HashMap},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

use axum::body::{Body, BodyDataStream};
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures_util::Stream;
use uuid::Uuid;

#[derive(Default)]
pub(crate) struct InFlightTracker {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    executions: HashMap<Uuid, Execution>,
    providers: BTreeMap<String, i64>,
}

struct Execution {
    started_at: DateTime<Utc>,
    provider: Option<String>,
}

#[derive(Clone)]
pub(crate) struct InFlightExecution(Arc<ExecutionHandle>);

struct ExecutionHandle {
    tracker: Arc<InFlightTracker>,
    id: Uuid,
    ended: AtomicBool,
}

impl InFlightTracker {
    pub(crate) fn begin(self: &Arc<Self>, started_at: DateTime<Utc>) -> InFlightExecution {
        let id = Uuid::new_v4();
        self.state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .executions
            .insert(
                id,
                Execution {
                    started_at,
                    provider: None,
                },
            );
        InFlightExecution(Arc::new(ExecutionHandle {
            tracker: self.clone(),
            id,
            ended: AtomicBool::new(false),
        }))
    }

    pub(crate) fn snapshot(&self) -> (i64, Option<DateTime<Utc>>, BTreeMap<String, i64>) {
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let count = i64::try_from(state.executions.len()).expect("in-flight count exceeds i64");
        let oldest = state
            .executions
            .values()
            .map(|execution| execution.started_at)
            .min();
        (count, oldest, state.providers.clone())
    }
}

impl InFlightExecution {
    pub(crate) fn set_provider(&self, provider: &str) {
        if self.0.ended.load(Ordering::Acquire) {
            return;
        }
        let mut state = self
            .0
            .tracker
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let previous = {
            let Some(execution) = state.executions.get_mut(&self.0.id) else {
                return;
            };
            if execution.provider.as_deref() == Some(provider) {
                return;
            }
            execution.provider.replace(provider.to_owned())
        };
        if let Some(previous) = previous {
            decrement(&mut state.providers, &previous);
        }
        let count = state.providers.entry(provider.to_owned()).or_default();
        *count = count.checked_add(1).expect("provider count exceeds i64");
    }

    pub(crate) fn wrap_body(&self, body: Body) -> Body {
        Body::from_stream(ObservedBody {
            input: body.into_data_stream(),
            execution: Some(self.clone()),
        })
    }

    pub(crate) fn end(&self) {
        self.0.end();
    }
}

impl ExecutionHandle {
    fn end(&self) {
        if self.ended.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut state = self
            .tracker
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(execution) = state.executions.remove(&self.id)
            && let Some(provider) = execution.provider
        {
            decrement(&mut state.providers, &provider);
        }
    }
}

impl Drop for ExecutionHandle {
    fn drop(&mut self) {
        self.end();
    }
}

fn decrement(providers: &mut BTreeMap<String, i64>, provider: &str) {
    if let Some(count) = providers.get_mut(provider) {
        *count -= 1;
        if *count == 0 {
            providers.remove(provider);
        }
    }
}

struct ObservedBody {
    input: BodyDataStream,
    execution: Option<InFlightExecution>,
}

impl Stream for ObservedBody {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = Pin::new(&mut self.input).poll_next(context);
        if matches!(next, Poll::Ready(None))
            && let Some(execution) = self.execution.take()
        {
            execution.end();
        }
        next
    }
}

impl Drop for ObservedBody {
    fn drop(&mut self) {
        if let Some(execution) = self.execution.take() {
            execution.end();
        }
    }
}

