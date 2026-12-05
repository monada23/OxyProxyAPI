use super::{HomeClient, HomeError, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReleaseFrame {
    pub credential_id: String,
    pub model: String,
    pub release_seq: i64,
}
#[derive(Default)]
struct Group {
    latest: i64,
    acked: i64,
    waiters: BTreeMap<i64, Vec<oneshot::Sender<()>>>,
}
pub struct ReleaseFlusher {
    groups: Mutex<BTreeMap<(String, String), Group>>,
    notify: Notify,
    client: Mutex<Arc<HomeClient>>,
    pub interval: Duration,
    pub max_backoff: Duration,
}
impl ReleaseFlusher {
    pub fn new(client: Arc<HomeClient>, interval: Duration, max_backoff: Duration) -> Arc<Self> {
        Arc::new(Self {
            groups: Mutex::new(BTreeMap::new()),
            notify: Notify::new(),
            client: Mutex::new(client),
            interval,
            max_backoff,
        })
    }
    pub fn set_client(&self, client: Arc<HomeClient>) {
        *self
            .client
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = client;
        self.notify.notify_one();
    }
    pub(crate) fn record_release(&self, credential_id: String, model: String) -> Result<()> {
        let mut groups = self.groups.lock().unwrap_or_else(|poison| poison.into_inner());
        let group = groups.entry((credential_id, model)).or_default();
        group.latest = group.latest.checked_add(1)
            .ok_or_else(|| HomeError::Protocol("Home cumulative release sequence overflow".into()))?;
        drop(groups);
        self.notify.notify_one();
        Ok(())
    }
    pub fn mark_dirty(&self, frame: ReleaseFrame) -> Result<oneshot::Receiver<()>> {
        if frame.credential_id.is_empty() || frame.model.is_empty() || frame.release_seq <= 0 {
            return Err(HomeError::Protocol("invalid cumulative release".into()));
        }
        let (sender, receiver) = oneshot::channel();
        let mut groups = self
            .groups
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let group = groups
            .entry((frame.credential_id, frame.model))
            .or_default();
        group.latest = group.latest.max(frame.release_seq);
        if group.acked >= frame.release_seq {
            let _ = sender.send(());
        } else {
            group
                .waiters
                .entry(frame.release_seq)
                .or_default()
                .push(sender);
        }
        drop(groups);
        self.notify.notify_one();
        Ok(receiver)
    }
    pub fn idle(&self) -> bool {
        self.groups
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .values()
            .all(|group| group.latest <= group.acked)
    }
    pub(super) fn discard_acknowledged_lifetime(&self) -> Result<()> {
        self.groups
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clear();
        Ok(())
    }
    pub async fn flush_once(&self, cancel: &CancellationToken) -> bool {
        let pending: Vec<ReleaseFrame> = self
            .groups
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .iter()
            .filter(|(_, group)| group.latest > group.acked)
            .map(|((credential_id, model), group)| ReleaseFrame {
                credential_id: credential_id.clone(),
                model: model.clone(),
                release_seq: group.latest,
            })
            .collect();
        let client = self
            .client
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        let mut failed = false;
        for frame in pending {
            if client.push_release(&frame, cancel).await.is_err() {
                failed = true;
                continue;
            }
            let mut groups = self
                .groups
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if let Some(group) = groups.get_mut(&(frame.credential_id, frame.model)) {
                group.acked = group.acked.max(frame.release_seq);
                let waiting = group.waiters.split_off(&(group.acked + 1));
                for (_, senders) in std::mem::replace(&mut group.waiters, waiting) {
                    for sender in senders {
                        let _ = sender.send(());
                    }
                }
            }
        }
        failed
    }
    pub async fn run(self: Arc<Self>, cancel: CancellationToken) -> Result<()> {
        let mut delay = self.interval.max(Duration::from_millis(1));
        loop {
            tokio::select! {_=cancel.cancelled()=>return Ok(()),_=self.notify.notified()=>{},_=tokio::time::sleep(delay)=>{}};
            if self.flush_once(&cancel).await {
                delay = delay
                    .saturating_mul(2)
                    .min(self.max_backoff.max(self.interval));
            } else {
                delay = self.interval;
            }
        }
    }
    pub async fn flush(&self, cancel: &CancellationToken) -> Result<()> {
        while !self.idle() {
            if cancel.is_cancelled() {
                return Err(HomeError::Cancelled);
            }
            if self.flush_once(cancel).await {
                tokio::select! {_=cancel.cancelled()=>return Err(HomeError::Cancelled),_=tokio::time::sleep(self.interval)=>{}}
            }
        }
        Ok(())
    }
}
