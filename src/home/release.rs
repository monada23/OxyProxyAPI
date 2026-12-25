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
    fn timings(&self) -> (Duration, Duration) {
        let client = self.client.lock().unwrap_or_else(|e| e.into_inner());
        let configured = client.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
        let (interval, max_backoff) = match *configured {
            Some(settings) => (settings.release_interval, settings.release_max_backoff),
            None => (self.interval, self.max_backoff),
        };
        let interval = interval.max(Duration::from_millis(1));
        (interval, max_backoff.max(interval))
    }
    fn next_delay(&self, delay: Duration, failed: bool) -> Duration {
        let (interval, max_backoff) = self.timings();
        if failed {
            delay.saturating_mul(2).max(interval).min(max_backoff)
        } else {
            interval
        }
    }
    pub(crate) fn record_release(
        &self,
        credential_id: String,
        model: String,
    ) -> Result<oneshot::Receiver<()>> {
        let (sender, receiver) = oneshot::channel();
        let mut groups = self
            .groups
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let group = groups.entry((credential_id, model)).or_default();
        group.latest = group.latest.checked_add(1).ok_or_else(|| {
            HomeError::Protocol("Home cumulative release sequence overflow".into())
        })?;
        group.waiters.entry(group.latest).or_default().push(sender);
        drop(groups);
        self.notify.notify_one();
        Ok(receiver)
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
        let mut delay = self.timings().0;
        let mut backing_off = false;
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                _ = self.notify.notified(), if !backing_off => {},
                _ = tokio::time::sleep(delay) => {},
            };
            let failed = self.flush_once(&cancel).await;
            delay = self.next_delay(delay, failed);
            backing_off = failed;
        }
    }
    pub async fn flush(&self, cancel: &CancellationToken) -> Result<()> {
        while !self.idle() {
            if cancel.is_cancelled() {
                return Err(HomeError::Cancelled);
            }
            if self.flush_once(cancel).await {
                tokio::select! {_=cancel.cancelled()=>return Err(HomeError::Cancelled),_=tokio::time::sleep(self.timings().0)=>{}}
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        home::{
            HomeConfig,
            resp::{Connection, Frame},
        },
        transport::Transport,
    };
    use std::sync::atomic::Ordering;
    use tokio::{io::AsyncWriteExt, net::TcpListener, sync::mpsc};

    #[tokio::test]
    async fn release_retries_follow_current_config_and_ack_only_success() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = HomeClient::new(
            HomeConfig::new(listener.local_addr().unwrap().to_string()),
            Arc::new(Transport::new(Default::default()).unwrap()),
        );
        client.release_ready.store(true, Ordering::Release);
        client.update_capabilities(b"credential-concurrency: {release-flush-interval: 10ms, release-max-backoff: 40ms}\n").unwrap();
        let (attempted, mut attempts) = mpsc::unbounded_channel();
        let (respond, mut responses) = mpsc::unbounded_channel();
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut connection = Connection::new(socket);
            for attempt in 0..3 {
                let Frame::Array(Some(args)) = connection.receive().await.unwrap() else {
                    panic!()
                };
                assert_eq!(args[0].clone().bytes().unwrap().unwrap(), "LPUSH");
                assert_eq!(
                    args[1].clone().bytes().unwrap().unwrap(),
                    "concurrency-release"
                );
                attempted
                    .send((attempt, tokio::time::Instant::now()))
                    .unwrap();
                responses.recv().await.unwrap();
                connection
                    .stream
                    .write_all(if attempt < 2 {
                        b"-ERR unavailable\r\n"
                    } else {
                        b":1\r\n"
                    })
                    .await
                    .unwrap();
            }
        });
        let flusher = ReleaseFlusher::new(
            client.clone(),
            Duration::from_secs(1),
            Duration::from_secs(5),
        );
        let mut ticket = flusher
            .mark_dirty(ReleaseFrame {
                credential_id: "credential".into(),
                model: "model".into(),
                release_seq: 1,
            })
            .unwrap();
        let cancel = CancellationToken::new();
        let task = tokio::spawn(flusher.clone().run(cancel.clone()));
        let (attempt, started) = attempts.recv().await.unwrap();
        assert_eq!(attempt, 0);
        assert!(ticket.try_recv().is_err());
        client.update_capabilities(b"credential-concurrency: {release-flush-interval: 25ms, release-max-backoff: 30ms}\n").unwrap();
        assert_eq!(
            flusher.next_delay(Duration::from_millis(10), true),
            Duration::from_millis(25)
        );
        assert_eq!(
            flusher.next_delay(Duration::from_millis(25), true),
            Duration::from_millis(30)
        );
        respond.send(()).unwrap();
        let (attempt, retried) = attempts.recv().await.unwrap();
        assert_eq!(attempt, 1);
        assert!(retried.duration_since(started) >= Duration::from_millis(25));
        assert!(!flusher.idle());
        assert!(ticket.try_recv().is_err());
        respond.send(()).unwrap();
        let (attempt, capped) = attempts.recv().await.unwrap();
        assert_eq!(attempt, 2);
        assert!(capped.duration_since(retried) >= Duration::from_millis(30));
        respond.send(()).unwrap();
        ticket.await.unwrap();
        assert!(flusher.idle());
        cancel.cancel();
        task.await.unwrap().unwrap();
        peer.await.unwrap();
    }
}
