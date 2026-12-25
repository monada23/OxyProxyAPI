use super::{HomeClient, HomeError, Result, release::ReleaseFlusher};
use bytes::Bytes;
use std::{
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainMode {
    Pending,
    Executions,
}
#[derive(Default)]
pub struct RetryBackoff {
    delay: Duration,
}
impl RetryBackoff {
    pub fn next(&mut self, healthy: Duration, rebalance: bool, draw: f64) -> Duration {
        if healthy >= Duration::from_secs(30) {
            self.delay = Duration::ZERO;
        }
        if rebalance {
            return Duration::ZERO;
        }
        self.delay = if self.delay.is_zero() {
            Duration::from_secs(1)
        } else {
            self.delay.saturating_mul(2).min(Duration::from_secs(30))
        };
        self.delay / 2 + self.delay.div_f64(2.0).mul_f64(draw.clamp(0.0, 1.0))
    }
}
pub struct HomeRuntime {
    current: watch::Sender<Option<Arc<HomeClient>>>,
    pub releases: Arc<ReleaseFlusher>,
    initial: Arc<HomeClient>,
}
impl HomeRuntime {
    pub fn new(client: Arc<HomeClient>) -> Self {
        let (current, _) = watch::channel(None);
        let releases = ReleaseFlusher::new(
            client.clone(),
            Duration::from_millis(250),
            Duration::from_secs(2),
        );
        Self {
            current,
            releases,
            initial: client,
        }
    }
    pub fn subscribe(&self) -> watch::Receiver<Option<Arc<HomeClient>>> {
        self.current.subscribe()
    }
    pub fn current(&self) -> Option<Arc<HomeClient>> {
        self.current.borrow().clone()
    }
    pub async fn run<F, Fut, D, DFut>(
        &self,
        cancel: CancellationToken,
        apply: F,
        mut drain: D,
    ) -> Result<()>
    where
        F: FnMut(Arc<HomeClient>, Bytes) -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send,
        D: FnMut(Arc<HomeClient>, DrainMode) -> DFut,
        DFut: Future<Output = Result<()>>,
    {
        let seed = self.initial.config.authority.clone();
        let apply = Arc::new(tokio::sync::Mutex::new(apply));
        let mut client = self.initial.clone();
        let mut backoff = RetryBackoff::default();
        loop {
            self.releases.set_client(client.clone());
            let release_cancel = CancellationToken::new();
            let release_task = tokio::spawn(self.releases.clone().run(release_cancel.clone()));
            let ready_at = Arc::new(Mutex::new(None));
            let started = ready_at.clone();
            let current = self.current.clone();
            let published = client.clone();
            let applying = client.clone();
            let applying_current = self.current.clone();
            let apply = apply.clone();
            let result = client
                .clone()
                .run_subscription(
                    cancel.child_token(),
                    move |bytes| {
                        let apply = apply.clone();
                        let applying = applying.clone();
                        let current = applying_current.clone();
                        async move {
                            current.send_replace(None);
                            let mut callback = apply.lock().await;
                            callback(applying.clone(), bytes).await?;
                            if applying.heartbeat_ok() {
                                current.send_replace(Some(applying));
                            }
                            Ok(())
                        }
                    },
                    move || {
                        *started.lock().unwrap_or_else(|poison| poison.into_inner()) =
                            Some(tokio::time::Instant::now());
                        current.send_replace(Some(published));
                    },
                )
                .await;
            let healthy = ready_at
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .map(|started| started.elapsed())
                .unwrap_or_default();
            let rebalance = matches!(result, Err(HomeError::Rebalance));
            client.fence_dispatch();
            self.current.send_replace(None);
            let pending = if rebalance {
                tokio::time::timeout(
                    client.lifecycle_settings().cancel_bound,
                    drain(client.clone(), DrainMode::Pending),
                )
                .await
                .map_err(|_| HomeError::Timeout)
                .and_then(|result| result)
            } else {
                Ok(())
            };
            if pending.is_ok() && (cancel.is_cancelled() || result.is_ok()) {
                let drained =
                    tokio::time::timeout(client.lifecycle_settings().cancel_bound, async {
                        drain(client.clone(), DrainMode::Executions).await?;
                        self.releases.flush(&CancellationToken::new()).await
                    })
                    .await
                    .map_err(|_| HomeError::Timeout)
                    .and_then(|result| result);
                release_cancel.cancel();
                let _ = release_task.await;
                client.close();
                return drained;
            }
            release_cancel.cancel();
            let _ = release_task.await;
            client.close();
            pending?;
            if !rebalance {
                tokio::time::timeout(
                    client.lifecycle_settings().cancel_bound,
                    drain(client.clone(), DrainMode::Pending),
                )
                .await
                .map_err(|_| HomeError::Timeout)??;
            }
            let message = match &result {
                Err(HomeError::Server(message)) => message.to_ascii_lowercase(),
                _ => String::new(),
            };
            let legacy =
                message.contains("wrong number of arguments") && message.contains("subscribe");
            let unavailable = message.contains("takeover")
                && (message.contains("unavailable")
                    || message.contains("not found")
                    || message.contains("unsupported"));
            if legacy {
                client.legacy_membership.store(true, Ordering::Release);
            }
            if client.ambiguous.load(Ordering::Acquire)
                || unavailable
                || legacy
                || client.legacy_membership.load(Ordering::Acquire)
            {
                tokio::time::timeout(
                    client.lifecycle_settings().cancel_bound,
                    drain(client.clone(), DrainMode::Executions),
                )
                .await
                .map_err(|_| HomeError::Timeout)??;
                client.takeover.store(false, Ordering::Release);
                self.releases.discard_acknowledged_lifetime()?;
            }
            let mut entropy = [0; 8];
            getrandom::fill(&mut entropy)
                .map_err(|error| HomeError::Protocol(error.to_string()))?;
            let draw = (u64::from_ne_bytes(entropy) >> 11) as f64 / (1u64 << 53) as f64;
            let target = {
                let mut cluster = client
                    .cluster
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                if rebalance && cluster.moving {
                    cluster
                        .instruction
                        .as_ref()
                        .map(|instruction| instruction.target.authority())
                } else if client.config.cluster_discovery {
                    cluster.failures += 1;
                    if matches!(result, Err(HomeError::Timeout)) || cluster.failures >= 3 {
                        cluster.failures = 0;
                        drop(cluster);
                        client
                            .recovery_target(draw)
                            .or_else(|| (client.config.authority != seed).then(|| seed.clone()))
                    } else {
                        None
                    }
                } else {
                    cluster.failures = 0;
                    None
                }
            };
            let delay = backoff.next(healthy, rebalance, draw);
            if !delay.is_zero() {
                tokio::select! {_=cancel.cancelled()=>return Ok(()),_=tokio::time::sleep(delay)=>{}}
            }
            client = client.new_lifetime(target);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn short_lifetimes_do_not_reset_retry_backoff() {
        let mut retry = RetryBackoff::default();
        assert_eq!(
            retry.next(Duration::ZERO, false, 0.0),
            Duration::from_millis(500)
        );
        assert_eq!(
            retry.next(Duration::from_secs(29), false, 0.0),
            Duration::from_secs(1)
        );
        assert_eq!(retry.next(Duration::ZERO, true, 0.0), Duration::ZERO);
        assert_eq!(
            retry.next(Duration::ZERO, false, 0.0),
            Duration::from_secs(2)
        );
        assert_eq!(
            retry.next(Duration::from_secs(30), false, 0.0),
            Duration::from_millis(500)
        );
    }
}
