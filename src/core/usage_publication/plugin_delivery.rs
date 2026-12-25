use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex, RwLock},
};

use tokio::sync::{Notify, oneshot};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::plugin::{HostServices, adapters::PluginAdapter, services::UsageRecord};

const MAX_PENDING: usize = 4096;
const MAX_REPLAY_ATTEMPTS: u8 = 2;

type Plugins = Arc<RwLock<Arc<[Arc<PluginAdapter>]>>>;

#[derive(Clone)]
pub(crate) struct PluginUsageDelivery {
    plugins: Plugins,
    states: Arc<Mutex<States>>,
    tasks: TaskTracker,
}

#[derive(Default)]
struct States {
    closed: bool,
    plugins: BTreeMap<Arc<str>, Arc<Delivery>>,
}

#[derive(Default)]
struct Delivery {
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Default)]
struct State {
    closed: bool,
    quiescing: bool,
    replaying: bool,
    in_flight: usize,
    waiting: usize,
    pending: VecDeque<Pending>,
}

struct Pending {
    record: Arc<UsageRecord>,
    attempts: u8,
}

impl PluginUsageDelivery {
    pub(crate) fn new(plugins: Plugins) -> Self {
        Self {
            plugins,
            states: Arc::default(),
            tasks: TaskTracker::new(),
        }
    }

    pub(crate) async fn publish(&self, record: &UsageRecord) {
        let deliveries: Vec<_> = {
            let mut states = self.states.lock().unwrap_or_else(|e| e.into_inner());
            if states.closed {
                return;
            }
            let plugins = self.plugins.read().unwrap_or_else(|e| e.into_inner());
            for plugin in plugins.iter().filter(|plugin| {
                plugin.is_active() && plugin.registration.capabilities["usage_plugin"] == true
            }) {
                let id = plugin.native.id();
                if !states.plugins.contains_key(id) {
                    states.plugins.insert(Arc::from(id), Arc::default());
                }
            }
            states
                .plugins
                .iter()
                .filter_map(|(id, delivery)| {
                    let state = delivery.state.lock().unwrap_or_else(|e| e.into_inner());
                    // Replacement removes the adapter, not its usage subscription.
                    (state.quiescing
                        || state.replaying
                        || plugins.iter().any(|plugin| {
                            plugin.native.id() == id.as_ref()
                                && plugin.is_active()
                                && plugin.registration.capabilities["usage_plugin"] == true
                        }))
                    .then(|| (id.clone(), delivery.clone()))
                })
                .collect()
        };
        if deliveries.is_empty() {
            return;
        }
        let record = Arc::new(record.clone());
        for (id, delivery) in deliveries {
            self.dispatch(id, delivery, record.clone()).await;
        }
    }

    fn current(&self, id: &str) -> Option<Arc<PluginAdapter>> {
        self.plugins
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .find(|plugin| {
                plugin.native.id() == id
                    && plugin.is_active()
                    && plugin.registration.capabilities["usage_plugin"] == true
            })
            .cloned()
    }

    async fn dispatch(&self, id: Arc<str>, delivery: Arc<Delivery>, record: Arc<UsageRecord>) {
        // The task owns admission until the native callback physically returns, even if
        // the publishing future is dropped or its caller has already been cancelled.
        let host = self.clone();
        let task = self.tasks.spawn(async move {
            let mut waiting = false;
            let adapter = loop {
                let changed = delivery.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                {
                    let mut state = delivery.state.lock().unwrap_or_else(|e| e.into_inner());
                    if state.closed {
                        if waiting {
                            state.waiting -= 1;
                            delivery.changed.notify_waiters();
                        }
                        return;
                    }
                    if (state.quiescing || state.replaying || !state.pending.is_empty())
                        && state.pending.len() >= MAX_PENDING
                    {
                        if !waiting {
                            state.waiting += 1;
                            waiting = true;
                        }
                    } else {
                        if waiting {
                            state.waiting -= 1;
                        }
                        if state.quiescing || state.replaying || !state.pending.is_empty() {
                            state.pending.push_back(Pending {
                                record,
                                attempts: 0,
                            });
                            delivery.changed.notify_waiters();
                            return;
                        }
                        let Some(adapter) = host.current(&id) else {
                            return;
                        };
                        state.in_flight += 1;
                        break adapter;
                    }
                }
                changed.await;
            };
            let result =
                HostServices::deliver_usage(&adapter, &record, CancellationToken::new()).await;
            if let Err(error) = &result {
                adapter.report_failure(error);
            }
            let mut state = delivery.state.lock().unwrap_or_else(|e| e.into_inner());
            if result.is_err() && !state.closed && (state.quiescing || state.replaying) {
                state.pending.push_front(Pending {
                    record,
                    attempts: 0,
                });
            }
            state.in_flight -= 1;
            delivery.changed.notify_waiters();
        });
        if let Err(error) = task.await {
            tracing::warn!(%error, "plugin usage delivery task failed");
        }
    }

    pub(crate) async fn begin(&self, id: &str, cancel: CancellationToken) -> bool {
        let delivery = {
            let mut states = self.states.lock().unwrap_or_else(|e| e.into_inner());
            if states.closed {
                return false;
            }
            if !states.plugins.contains_key(id) && self.current(id).is_none() {
                return !cancel.is_cancelled();
            }
            if let Some(delivery) = states.plugins.get(id) {
                delivery.clone()
            } else {
                let delivery = Arc::default();
                states.plugins.insert(Arc::from(id), Arc::clone(&delivery));
                delivery
            }
        };
        delivery
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .quiescing = true;
        delivery.changed.notify_waiters();
        loop {
            let changed = delivery.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = delivery.state.lock().unwrap_or_else(|e| e.into_inner());
                if state.closed || cancel.is_cancelled() {
                    return false;
                }
                if state.in_flight == 0 && !state.replaying {
                    return true;
                }
            }
            tokio::select! {
                _ = cancel.cancelled() => return false,
                _ = changed => {}
            }
        }
    }

    pub(crate) async fn finish(&self, id: &str) {
        let delivery = {
            let states = self.states.lock().unwrap_or_else(|e| e.into_inner());
            let Some(delivery) = states.plugins.get(id) else {
                return;
            };
            delivery.clone()
        };
        let remaining = {
            let mut state = delivery.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed || !state.quiescing || state.replaying {
                return;
            }
            state.quiescing = false;
            state.replaying = true;
            state.pending.len() + state.waiting
        };
        let host = self.clone();
        let id = Arc::from(id);
        let (finished, done) = oneshot::channel();
        self.tasks
            .spawn(async move { host.replay(id, delivery, remaining, finished).await });
        let _ = done.await;
    }

    async fn replay(
        self,
        id: Arc<str>,
        delivery: Arc<Delivery>,
        mut remaining: usize,
        finished: oneshot::Sender<()>,
    ) {
        let mut finished = Some(finished);
        loop {
            let changed = delivery.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let next = {
                let mut state = delivery.state.lock().unwrap_or_else(|e| e.into_inner());
                if state.closed || state.quiescing {
                    state.replaying = false;
                    delivery.changed.notify_waiters();
                    return;
                }
                if remaining == 0 {
                    if let Some(finished) = finished.take() {
                        let _ = finished.send(());
                    }
                }
                if state.pending.is_empty() {
                    if state.waiting == 0 {
                        state.replaying = false;
                        delivery.changed.notify_waiters();
                        return;
                    }
                    delivery.changed.notify_waiters();
                    None
                } else {
                    let Some(adapter) = self.current(&id) else {
                        state.pending.clear();
                        state.replaying = false;
                        delivery.changed.notify_waiters();
                        return;
                    };
                    let pending = state.pending.pop_front().expect("pending record");
                    state.in_flight += 1;
                    delivery.changed.notify_waiters();
                    Some((adapter, pending))
                }
            };
            let Some((adapter, mut pending)) = next else {
                changed.await;
                continue;
            };
            let result =
                HostServices::deliver_usage(&adapter, &pending.record, CancellationToken::new())
                    .await;
            if let Err(error) = &result {
                adapter.report_failure(error);
            }
            let mut state = delivery.state.lock().unwrap_or_else(|e| e.into_inner());
            state.in_flight -= 1;
            remaining = remaining.saturating_sub(1);
            if result.is_err() && !state.closed {
                if !state.quiescing {
                    pending.attempts += 1;
                }
                if state.quiescing
                    || (pending.attempts < MAX_REPLAY_ATTEMPTS && adapter.is_active())
                {
                    state.pending.push_front(pending);
                }
                // A retry must not indefinitely hold up configuration publication.
                remaining = 0;
            }
            delivery.changed.notify_waiters();
        }
    }

    pub(crate) fn clear(&self, id: Option<&str>) {
        let mut states = self.states.lock().unwrap_or_else(|e| e.into_inner());
        let removed = if let Some(id) = id {
            states.plugins.remove(id).into_iter().collect::<Vec<_>>()
        } else {
            states.closed = true;
            self.tasks.close();
            std::mem::take(&mut states.plugins).into_values().collect()
        };
        for delivery in removed {
            let mut state = delivery.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            state.pending.clear();
            state.quiescing = false;
            delivery.changed.notify_waiters();
        }
    }
}
