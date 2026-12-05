use bytes::Bytes;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc;
use tokio::time::Instant;

const SUBSCRIBER_CAPACITY: usize = 256;
const DEFAULT_RETENTION: Duration = Duration::from_secs(60);
const MAX_RETENTION: Duration = Duration::from_secs(3600);

#[derive(Clone)]
pub struct UsageOutput(Arc<Queue>, Arc<Queue>);

struct Queue {
    state: Mutex<State>,
}
struct State {
    items: VecDeque<(Instant, Bytes)>,
    subscribers: Vec<(u64, mpsc::Sender<Bytes>)>,
    next_id: u64,
}

impl Default for UsageOutput {
    fn default() -> Self {
        let queue = || {
            Arc::new(Queue {
                state: Mutex::new(State {
                    items: VecDeque::new(),
                    subscribers: Vec::new(),
                    next_id: 0,
                }),
            })
        };
        Self(queue(), queue())
    }
}
impl UsageOutput {
    pub fn publish(&self, payload: Bytes, retention: Duration) {
        if payload.is_empty() {
            return;
        }
        let now = Instant::now();
        let retention = if retention.is_zero() {
            DEFAULT_RETENTION
        } else {
            retention.min(MAX_RETENTION)
        };
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        while state
            .items
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) > retention)
        {
            state.items.pop_front();
        }
        if state.subscribers.is_empty() {
            state.items.push_back((now, payload));
        } else {
            state
                .subscribers
                .retain(|(_, subscriber)| subscriber.try_send(payload.clone()).is_ok());
        }
    }

    pub fn publish_error(&self, payload: Bytes) {
        if payload.is_empty() {
            return;
        }
        let mut state = self.1.state.lock().unwrap_or_else(|e| e.into_inner());
        state
            .subscribers
            .retain(|(_, subscriber)| subscriber.try_send(payload.clone()).is_ok());
    }

    pub fn pop_oldest(&self, count: usize, retention: Duration) -> Vec<Bytes> {
        let now = Instant::now();
        let retention = if retention.is_zero() {
            DEFAULT_RETENTION
        } else {
            retention.min(MAX_RETENTION)
        };
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        while state
            .items
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) > retention)
        {
            state.items.pop_front();
        }
        (0..count.min(state.items.len()))
            .filter_map(|_| state.items.pop_front().map(|(_, item)| item))
            .collect()
    }
    pub fn clear(&self) {
        for queue in [&self.0, &self.1] {
            let mut state = queue.state.lock().unwrap_or_else(|e| e.into_inner());
            state.items.clear();
            state.subscribers.clear();
        }
    }

    pub fn publish_refresh(&self, payload: Bytes) {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        state
            .subscribers
            .retain(|(_, subscriber)| subscriber.try_send(payload.clone()).is_ok());
    }

    pub fn subscribe(
        &self,
        initial: Option<Bytes>,
    ) -> (mpsc::Receiver<Bytes>, Box<dyn FnOnce() + Send>) {
        self.subscribe_on(&self.0, initial)
    }

    pub fn subscribe_errors(&self) -> (mpsc::Receiver<Bytes>, Box<dyn FnOnce() + Send>) {
        self.subscribe_on(&self.1, None)
    }

    fn subscribe_on(
        &self,
        queue: &Arc<Queue>,
        initial: Option<Bytes>,
    ) -> (mpsc::Receiver<Bytes>, Box<dyn FnOnce() + Send>) {
        let (sender, receiver) = mpsc::channel(SUBSCRIBER_CAPACITY);
        if let Some(initial) = initial {
            let _ = sender.try_send(initial);
        }
        let mut state = queue.state.lock().unwrap_or_else(|e| e.into_inner());
        state.next_id += 1;
        let id = state.next_id;
        state.subscribers.push((id, sender));
        drop(state);
        let queue = queue.clone();
        (
            receiver,
            Box::new(move || {
                queue
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .subscribers
                    .retain(|(candidate, _)| *candidate != id)
            }) as Box<dyn FnOnce() + Send>,
        )
    }
}
