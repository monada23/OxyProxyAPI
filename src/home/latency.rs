use super::{HomeClient, HomeError, Result, cluster::ClusterNode};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
pub(crate) struct ProbeState {
    pub next_cycle: i64,
    pub next_at: Option<DateTime<Utc>>,
    pub backoff: Duration,
}
pub(crate) struct SubscriptionSampler {
    node: ClusterNode,
    pending: Option<(String, tokio::time::Instant)>,
}
impl SubscriptionSampler {
    pub fn new(authority: &str) -> Self {
        let (host, port) = authority.rsplit_once(':').unwrap_or((authority, "0"));
        Self {
            node: ClusterNode {
                ip: host.trim_matches(['[', ']']).into(),
                port: port.parse().unwrap_or_default(),
                ..Default::default()
            },
            pending: None,
        }
    }
    pub fn begin(&mut self, client: &HomeClient) -> String {
        self.expire(client, true);
        let token = format!("home-rtt/{}", uuid::Uuid::new_v4());
        self.pending = Some((token.clone(), tokio::time::Instant::now()));
        token
    }
    pub fn pong(&mut self, client: &HomeClient, token: &str) -> bool {
        if !self
            .pending
            .as_ref()
            .is_some_and(|(pending, _)| pending == token)
        {
            return false;
        }
        let (_, sent) = self.pending.take().unwrap();
        let rtt = sent.elapsed();
        client.observe_latency(
            &self.node,
            rtt.max(Duration::from_micros(1)),
            rtt <= Duration::from_secs(3),
            Utc::now(),
        );
        true
    }
    pub fn expire(&mut self, client: &HomeClient, force: bool) {
        if self
            .pending
            .as_ref()
            .is_some_and(|(_, sent)| force || sent.elapsed() > Duration::from_secs(3))
        {
            self.pending = None;
            client.observe_latency(&self.node, Duration::ZERO, false, Utc::now());
        }
    }
}
pub(crate) fn sample_delay() -> Duration {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).expect("OS random source unavailable");
    Duration::from_secs(27) + Duration::from_nanos(u64::from_ne_bytes(bytes) % 6_000_000_000)
}
pub(crate) fn initial_report_delay() -> Duration {
    let mut bytes = [0u8; 8];
    getrandom::fill(&mut bytes).expect("OS random source unavailable");
    Duration::from_secs(60) + Duration::from_nanos(1 + u64::from_ne_bytes(bytes) % 60_000_000_000)
}
impl HomeClient {
    pub async fn report_latency(
        &self,
        report_at: DateTime<Utc>,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let samples = {
            let state = self
                .cluster
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if !state.registered || !state.latency_supported || state.moving || !self.heartbeat_ok()
            {
                return Ok(());
            }
            let now = Utc::now();
            state
                .latency
                .values()
                .filter_map(|sample| {
                    let age = now - sample.observed_at;
                    if age < chrono::Duration::zero() || age > chrono::Duration::minutes(2) {
                        return None;
                    }
                    let mut sample = sample.clone();
                    sample.age_ms = age.num_milliseconds();
                    Some(sample)
                })
                .collect::<Vec<_>>()
        };
        let payload = serde_json::to_vec(
            &serde_json::json!({"process_id":self.instance_id,"samples":samples}),
        )?;
        let raw = self
            .pooled(
                &self.command_pool,
                &[b"CLUSTER", b"BALANCE", b"LATENCY", &payload],
                Duration::from_secs(3),
                cancel,
            )
            .await?
            .bytes()?
            .ok_or(HomeError::NotFound)?;
        let response: Value = serde_json::from_slice(&raw)?;
        if response["ok"] != true {
            return Err(HomeError::Protocol("Home latency report rejected".into()));
        }
        let Some(probe) = response.get("probe").filter(|value| !value.is_null()) else {
            return Ok(());
        };
        let target: ClusterNode = serde_json::from_value(probe.clone())?;
        let key = target.authority();
        let cycle = {
            let state = self
                .cluster
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if target.ip.is_empty()
                || target.port == 0
                || key == self.config.authority
                || !state
                    .nodes
                    .iter()
                    .any(|node| node.ip == target.ip && node.port == target.port)
            {
                return Ok(());
            }
            let cycle = state.probe_baseline.map_or(0, |baseline| {
                ((report_at - baseline).num_milliseconds() + 30_000) / 60_000
            });
            if state.probes.get(&key).is_some_and(|probe| {
                probe.next_at.is_some_and(|next| report_at < next) || cycle < probe.next_cycle
            }) {
                return Ok(());
            }
            cycle
        };
        let result = tokio::time::timeout(Duration::from_secs(3), async {
            let peer = self.new_lifetime(Some(key.clone()));
            let mut connection = peer.connect().await?;
            let warm = connection
                .command(&[b"PING"])
                .await?
                .bytes()?
                .ok_or(HomeError::NotFound)?;
            if warm.as_ref() != b"PONG" {
                return Err(HomeError::Protocol("invalid latency probe warmup".into()));
            }
            let token = format!("home-probe/{}", uuid::Uuid::new_v4());
            let started = tokio::time::Instant::now();
            let response = connection
                .command(&[b"PING", token.as_bytes()])
                .await?
                .bytes()?
                .ok_or(HomeError::NotFound)?;
            if response.as_ref() != token.as_bytes() {
                return Err(HomeError::Protocol("invalid latency probe echo".into()));
            }
            Ok::<_, HomeError>(started.elapsed().max(Duration::from_micros(1)))
        });
        let result = tokio::select! {_=cancel.cancelled()=>Err(HomeError::Cancelled),result=result=>result.map_err(|_|HomeError::Timeout).and_then(|result|result)};
        let now = Utc::now();
        self.observe_latency(
            &target,
            result.as_ref().copied().unwrap_or_default(),
            result.is_ok(),
            now,
        );
        {
            let mut state = self
                .cluster
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            state.probe_baseline.get_or_insert(report_at);
            let probe = state.probes.entry(key).or_default();
            probe.next_cycle = cycle + 1;
            probe.next_at = None;
            if result.is_err() {
                probe.backoff = probe
                    .backoff
                    .saturating_mul(2)
                    .max(Duration::from_secs(60))
                    .min(Duration::from_secs(600));
                probe.next_at = Some(
                    now + chrono::Duration::from_std(probe.backoff).expect("bounded probe backoff"),
                );
            } else {
                probe.backoff = Duration::ZERO;
            }
        }
        result.map(|_| ())
    }
}
