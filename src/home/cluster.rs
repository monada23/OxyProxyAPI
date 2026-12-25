use super::{HomeClient, HomeError, Result};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, time::Duration};
use tokio_util::sync::CancellationToken;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ClusterNode {
    pub ip: String,
    pub port: u16,
    #[serde(default)]
    pub client_count: i64,
    #[serde(default)]
    pub is_master: bool,
    #[serde(default)]
    pub last_seen_at: Option<chrono::DateTime<chrono::Utc>>,
}
impl ClusterNode {
    pub fn authority(&self) -> String {
        if self.ip.contains(':') {
            format!("[{}]:{}", self.ip, self.port)
        } else {
            format!("{}:{}", self.ip, self.port)
        }
    }
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RebalanceInstruction {
    pub id: String,
    pub term: i64,
    pub target: ClusterNode,
}
#[derive(Clone, Default)]
pub struct ClusterState {
    pub nodes: Vec<ClusterNode>,
    pub failures: usize,
    pub registered: bool,
    pub balance_unsupported: bool,
    pub latency_supported: bool,
    pub moving: bool,
    pub returning: bool,
    pub instruction: Option<RebalanceInstruction>,
    pub result: Option<String>,
    pub origin: Option<String>,
    pub latency: BTreeMap<String, LatencySample>,
    pub sequence: i64,
    pub(crate) probes: BTreeMap<String, super::latency::ProbeState>,
    pub(crate) probe_baseline: Option<chrono::DateTime<chrono::Utc>>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LatencySample {
    pub ip: String,
    pub port: u16,
    pub sequence: i64,
    pub observed_at: chrono::DateTime<chrono::Utc>,
    pub age_ms: i64,
    pub rtt_us: i64,
    pub valid: bool,
}
impl HomeClient {
    pub fn update_cluster(&self, raw: &[u8]) -> Result<()> {
        #[derive(Deserialize)]
        struct Envelope {
            ok: bool,
            nodes: Vec<ClusterNode>,
        }
        let nodes = if let Ok(envelope) = serde_json::from_slice::<Envelope>(raw) {
            if !envelope.ok {
                return Err(HomeError::Protocol("cluster nodes response not OK".into()));
            }
            envelope.nodes
        } else {
            serde_json::from_slice::<Vec<ClusterNode>>(raw)?
        };
        self.cluster
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .nodes = nodes
            .into_iter()
            .filter(|node| !node.ip.trim().is_empty() && node.port > 0)
            .collect();
        Ok(())
    }
    pub async fn discover_cluster(&self, cancel: &CancellationToken) -> Result<()> {
        if !self.config.cluster_discovery {
            return Ok(());
        }
        match self.command(&[b"CLUSTER", b"NODES"], cancel).await {
            Ok(frame) => {
                let bytes = frame.bytes()?.ok_or(HomeError::NotFound)?;
                self.update_cluster(&bytes)
            }
            Err(HomeError::Server(message))
                if message.to_lowercase().contains("unknown command")
                    || message.to_lowercase().contains("unsupported") =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
    pub fn recovery_target(&self, draw: f64) -> Option<String> {
        let state = self
            .cluster
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let minimum = state
            .nodes
            .iter()
            .filter(|node| node.authority() != self.config.authority)
            .map(|node| node.client_count)
            .min()?;
        let choices: Vec<_> = state
            .nodes
            .iter()
            .filter(|node| {
                node.authority() != self.config.authority && node.client_count == minimum
            })
            .collect();
        let index = ((draw.clamp(0.0, 1.0 - f64::EPSILON) * choices.len() as f64) as usize)
            .min(choices.len() - 1);
        Some(choices[index].authority())
    }
    pub async fn sync_balance(&self, cancel: &CancellationToken) -> Result<()> {
        use std::sync::atomic::Ordering;
        if !self.config.cluster_discovery
            || self.lifecycle_settings().revision <= 0
            || self.legacy_membership.load(Ordering::Acquire)
            || !self.heartbeat_ok()
            || self.ambiguous.load(Ordering::Acquire)
        {
            return Ok(());
        }
        let (registered, unsupported, result, instruction) = {
            let state = self
                .cluster
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            (
                state.registered,
                state.balance_unsupported,
                state.result.clone(),
                state.instruction.clone(),
            )
        };
        if unsupported {
            return Ok(());
        }
        if !registered {
            let frame = match self
                .command(&[b"CLUSTER", b"BALANCE", b"ENABLE"], cancel)
                .await
            {
                Ok(frame) => frame,
                Err(HomeError::Server(message))
                    if message.to_lowercase().contains("unsupported")
                        || message.to_lowercase().contains("unknown command") =>
                {
                    self.cluster
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .balance_unsupported = true;
                    return Ok(());
                }
                Err(error) => return Err(error),
            };
            let response: serde_json::Value =
                serde_json::from_slice(&frame.bytes()?.ok_or(HomeError::NotFound)?)?;
            if response["ok"] != true {
                return Ok(());
            }
            let mut state = self
                .cluster
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            state.registered = true;
            state.latency_supported = response["capabilities"]
                .as_array()
                .is_some_and(|values| values.iter().any(|value| value == "cpa_latency_swap_v1"));
        }
        if let (Some(result), Some(instruction)) = (result, instruction) {
            let raw = self
                .command(
                    &[
                        b"CLUSTER",
                        b"BALANCE",
                        b"RESULT",
                        instruction.id.as_bytes(),
                        result.as_bytes(),
                    ],
                    cancel,
                )
                .await?
                .bytes()?
                .ok_or(HomeError::NotFound)?;
            if serde_json::from_slice::<serde_json::Value>(&raw)?["ok"] == true {
                let mut state = self
                    .cluster
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner());
                if state
                    .instruction
                    .as_ref()
                    .is_some_and(|current| current.id == instruction.id)
                    && state.result.as_deref() == Some(&result)
                {
                    state.result = None;
                    state.instruction = None;
                }
            }
        }
        Ok(())
    }
    pub async fn execute_rebalance(
        &self,
        payload: &[u8],
        cancel: &CancellationToken,
    ) -> Result<()> {
        use std::sync::atomic::Ordering;
        let instruction: RebalanceInstruction = serde_json::from_slice(payload)?;
        if instruction.id.is_empty()
            || instruction.term <= 0
            || instruction.target.ip.is_empty()
            || instruction.target.port == 0
        {
            return Ok(());
        }
        let eligible = {
            let state = self
                .cluster
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            state.registered && !state.moving && state.result.is_none()
        };
        if !eligible
            || !self.heartbeat_ok()
            || self.dispatch_fenced.load(Ordering::Acquire)
            || instruction.target.authority() == self.config.authority
        {
            return Ok(());
        }
        let term = instruction.term.to_string();
        let port = instruction.target.port.to_string();
        let raw = self
            .command(
                &[
                    b"CLUSTER",
                    b"BALANCE",
                    b"CLAIM",
                    instruction.id.as_bytes(),
                    term.as_bytes(),
                    instruction.target.ip.as_bytes(),
                    port.as_bytes(),
                ],
                cancel,
            )
            .await?
            .bytes()?
            .ok_or(HomeError::NotFound)?;
        if serde_json::from_slice::<serde_json::Value>(&raw)?["ok"] != true {
            return Ok(());
        }
        {
            let mut state = self
                .cluster
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            state.instruction = Some(instruction.clone());
            state.result = Some("failed".into());
        }
        let target = self.new_lifetime(Some(instruction.target.authority()));
        if let Err(error) = target.ping(cancel).await {
            self.sync_balance(cancel).await?;
            if self.heartbeat_ok()
                && self
                    .cluster
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .result
                    .is_none()
            {
                return Ok(());
            }
            return Err(error);
        }
        if cancel.is_cancelled() {
            return Err(HomeError::Cancelled);
        }
        {
            let mut state = self
                .cluster
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            state.origin = Some(self.config.authority.clone());
            state.result = None;
            state.moving = true;
        }
        self.takeover.store(true, Ordering::Release);
        self.fence_dispatch();
        Err(HomeError::Rebalance)
    }
    pub async fn finish_rebalance(&self, cancel: &CancellationToken) -> Result<()> {
        {
            let mut state = self
                .cluster
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            if state.moving {
                state.moving = false;
                state.result = Some("success".into());
            }
            state.returning = false;
        }
        self.sync_balance(cancel).await
    }
    pub fn observe_latency(
        &self,
        node: &ClusterNode,
        rtt: Duration,
        valid: bool,
        now: chrono::DateTime<chrono::Utc>,
    ) {
        let mut state = self
            .cluster
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let key = node.authority();
        let previous = state.latency.get(&key);
        let mut micros = rtt.as_micros().min(i64::MAX as u128) as i64;
        if let Some(previous) = previous {
            if valid && previous.valid && (now - previous.observed_at).num_seconds() <= 120 {
                micros = (previous.rtt_us * 3 + micros) / 4;
            }
        }
        if state.latency.len() >= 64 && !state.latency.contains_key(&key) {
            if let Some(oldest) = state
                .latency
                .iter()
                .min_by_key(|(_, sample)| sample.observed_at)
                .map(|(key, _)| key.clone())
            {
                state.latency.remove(&oldest);
            }
        }
        state.sequence += 1;
        let sequence = state.sequence;
        state.latency.insert(
            key,
            LatencySample {
                ip: node.ip.clone(),
                port: node.port,
                sequence,
                observed_at: now,
                age_ms: 0,
                rtt_us: micros.max(1),
                valid: valid && !rtt.is_zero(),
            },
        );
    }
}
