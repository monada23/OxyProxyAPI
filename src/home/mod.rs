pub mod certificate;
pub mod cluster;
mod latency;
pub mod lifecycle;
mod operations;
pub mod release;
pub mod resp;

#[cfg(test)]
mod tests;
use crate::transport::{ProxyConfig, TlsConfig, Transport, TransportStream};
use bytes::Bytes;
use resp::{Connection, Frame};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, Semaphore};
use tokio_util::sync::CancellationToken;

#[derive(Debug, thiserror::Error)]
pub enum HomeError {
    #[error("Home I/O: {0}")]
    Io(#[from] std::io::Error),
    #[error("Home transport: {0}")]
    Transport(#[from] crate::transport::TransportError),
    #[error("Home protocol: {0}")]
    Protocol(String),
    #[error("Home rejected command: {0}")]
    Server(String),
    #[error("Home rejected scheduler continuity")]
    SchedulerContinuity(Value),
    #[error("Home JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Home dispatch fenced")]
    Fenced,
    #[error("Home dispatch result unknown; abort this client lifetime")]
    AmbiguousDispatch,
    #[error("Home operation timed out")]
    Timeout,
    #[error("Home returned no result")]
    NotFound,
    #[error("Home compare-and-swap unsupported")]
    CasUnsupported,
    #[error("Home requested cluster rebalance")]
    Rebalance,
    #[error("Home operation cancelled")]
    Cancelled,
}
pub type Result<T, E = HomeError> = std::result::Result<T, E>;
#[derive(Clone)]
pub struct HomeConfig {
    pub authority: String,
    pub tls: Option<TlsConfig>,
    pub use_target_server_name: bool,
    pub operation_timeout: Duration,
    pub heartbeat_timeout: Duration,
    pub lifecycle_revision: i64,
    pub cluster_discovery: bool,
    pub pool_size: usize,
}
impl HomeConfig {
    pub fn new(authority: String) -> Self {
        Self {
            authority,
            tls: None,
            use_target_server_name: false,
            operation_timeout: Duration::from_secs(3),
            heartbeat_timeout: Duration::from_secs(3),
            lifecycle_revision: 0,
            cluster_discovery: true,
            pool_size: 10,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct LifecycleSettings {
    revision: i64,
    heartbeat_timeout: Duration,
    cancel_bound: Duration,
    release_interval: Duration,
    release_max_backoff: Duration,
}

struct Pool {
    idle: Mutex<Vec<Connection<TransportStream>>>,
    permits: Arc<Semaphore>,
}
impl Pool {
    fn new(size: usize) -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
            permits: Arc::new(Semaphore::new(size.max(1))),
        }
    }
    fn clear(&self) {
        self.idle
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clear();
    }
}
pub struct HomeClient {
    pub config: HomeConfig,
    pub instance_id: String,
    transport: Arc<Transport>,
    command_pool: Pool,
    release_pool: Pool,
    dispatch_fenced: AtomicBool,
    pending_dispatches: Mutex<usize>,
    pending_changed: Notify,
    release_fenced: AtomicBool,
    heartbeat_ok: AtomicBool,
    ambiguous: AtomicBool,
    release_ready: AtomicBool,
    takeover: AtomicBool,
    legacy_membership: AtomicBool,
    cas_unsupported: AtomicBool,
    scheduler_protocol: AtomicI64,
    copilot_decisions: AtomicBool,
    lifecycle: Mutex<Option<LifecycleSettings>>,
    lifecycle_changed: Notify,
    executions: Arc<ExecutionLifetime>,
    close: CancellationToken,
    pub cluster: Mutex<cluster::ClusterState>,
}
impl HomeClient {
    pub fn new(config: HomeConfig, transport: Arc<Transport>) -> Arc<Self> {
        Arc::new(Self {
            command_pool: Pool::new(config.pool_size),
            release_pool: Pool::new(2),
            config,
            transport,
            instance_id: uuid::Uuid::new_v4().to_string(),
            dispatch_fenced: AtomicBool::new(false),
            pending_dispatches: Mutex::new(0),
            pending_changed: Notify::new(),
            release_fenced: AtomicBool::new(false),
            heartbeat_ok: AtomicBool::new(false),
            ambiguous: AtomicBool::new(false),
            release_ready: AtomicBool::new(false),
            takeover: AtomicBool::new(false),
            legacy_membership: AtomicBool::new(false),
            cas_unsupported: AtomicBool::new(false),
            scheduler_protocol: AtomicI64::new(0),
            copilot_decisions: AtomicBool::new(false),
            lifecycle: Mutex::new(None),
            lifecycle_changed: Notify::new(),
            executions: Arc::new(ExecutionLifetime::default()),
            close: CancellationToken::new(),
            cluster: Mutex::new(cluster::ClusterState::default()),
        })
    }
    pub fn new_lifetime(&self, authority: Option<String>) -> Arc<Self> {
        let mut config = self.config.clone();
        if let Some(authority) = authority {
            config.authority = authority;
        }
        let mut next = Self::new(config, self.transport.clone());
        let mutable = Arc::get_mut(&mut next).expect("new client is uniquely owned");
        mutable.instance_id = self.instance_id.clone();
        *mutable
            .lifecycle
            .get_mut()
            .unwrap_or_else(|e| e.into_inner()) =
            *self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
        // Safe takeovers retain execution ownership and cumulative release state.
        if !self.executions.cancel.is_cancelled() {
            mutable.executions = self.executions.clone();
        }
        mutable
            .takeover
            .store(self.takeover.load(Ordering::Acquire), Ordering::Release);
        mutable.legacy_membership.store(
            self.legacy_membership.load(Ordering::Acquire),
            Ordering::Release,
        );
        *mutable
            .cluster
            .get_mut()
            .unwrap_or_else(|poison| poison.into_inner()) = self
            .cluster
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone();
        next
    }
    pub(crate) fn shares_execution_lifetime(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.executions, &other.executions)
    }
    pub(super) fn lifecycle_settings(&self) -> LifecycleSettings {
        self.lifecycle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .unwrap_or(LifecycleSettings {
                revision: self.config.lifecycle_revision,
                heartbeat_timeout: self.config.heartbeat_timeout,
                cancel_bound: Duration::from_secs(5),
                release_interval: Duration::from_millis(250),
                release_max_backoff: Duration::from_secs(2),
            })
    }
    pub fn heartbeat_ok(&self) -> bool {
        self.heartbeat_ok.load(Ordering::Acquire)
    }
    pub fn scheduler_protocol(&self) -> i64 {
        self.scheduler_protocol.load(Ordering::Acquire)
    }
    pub fn supports_copilot_decisions(&self) -> bool {
        self.copilot_decisions.load(Ordering::Acquire)
    }
    pub fn fence_dispatch(&self) {
        let _pending = self
            .pending_dispatches
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.dispatch_fenced.store(true, Ordering::Release);
    }
    pub(crate) fn pending_dispatch(&self) -> PendingDispatch<'_> {
        *self
            .pending_dispatches
            .lock()
            .unwrap_or_else(|e| e.into_inner()) += 1;
        PendingDispatch(self)
    }
    pub(crate) async fn wait_pending(&self) {
        loop {
            let changed = self.pending_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if *self
                .pending_dispatches
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                == 0
            {
                return;
            }
            changed.await;
        }
    }
    pub(crate) fn execution_cancel(&self) -> CancellationToken {
        self.executions.cancel.child_token()
    }
    pub(crate) fn track_execution(&self, cancel: &CancellationToken) -> Result<HomeExecutionGuard> {
        let mut state = self
            .executions
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if self.executions.cancel.is_cancelled() {
            return Err(HomeError::Cancelled);
        }
        state.next = state
            .next
            .checked_add(1)
            .ok_or_else(|| HomeError::Protocol("Home execution sequence overflow".into()))?;
        let id = state.next;
        state.active.insert(id, cancel.clone());
        Ok(HomeExecutionGuard {
            lifetime: self.executions.clone(),
            id,
        })
    }
    pub(crate) async fn cancel_executions(&self) {
        {
            let state = self
                .executions
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            self.executions.cancel.cancel();
            for cancel in state.active.values() {
                cancel.cancel();
            }
        }
        loop {
            let changed = self.executions.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self
                .executions
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .active
                .is_empty()
            {
                return;
            }
            changed.await;
        }
    }
    pub fn close(&self) {
        self.fence_dispatch();
        self.release_fenced.store(true, Ordering::Release);
        self.heartbeat_ok.store(false, Ordering::Release);
        self.close.cancel();
        self.command_pool.clear();
        self.release_pool.clear();
    }
    pub fn abort_ambiguous(&self) {
        self.ambiguous.store(true, Ordering::Release);
        self.takeover.store(false, Ordering::Release);
        self.close();
    }
    async fn connect(&self) -> Result<Connection<TransportStream>> {
        let stream = self
            .transport
            .connect(&self.config.authority, ProxyConfig::Direct)
            .await?;
        let stream = if let Some(tls) = &self.config.tls {
            let mut tls = tls.clone();
            if self.config.use_target_server_name {
                let authority: http::uri::Authority = self
                    .config
                    .authority
                    .parse()
                    .map_err(|_| HomeError::Protocol("invalid Home authority".into()))?;
                tls.server_name = Some(Arc::from(authority.host().trim_matches(['[', ']'])));
            }
            self.transport.upgrade_tls(stream, tls).await?
        } else {
            stream
        };
        Ok(Connection::new(stream))
    }
    async fn pooled(
        &self,
        pool: &Pool,
        args: &[&[u8]],
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<Frame> {
        let operation = async {
            let _permit = pool
                .permits
                .acquire()
                .await
                .map_err(|_| HomeError::Fenced)?;
            let cached = pool
                .idle
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .pop();
            let mut connection = match cached {
                Some(connection) => connection,
                None => self.connect().await?,
            };
            let response = connection.command(args).await?;
            pool.idle
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(connection);
            match response {
                Frame::Error(bytes) => Err(HomeError::Server(
                    String::from_utf8_lossy(&bytes).into_owned(),
                )),
                frame => Ok(frame),
            }
        };
        tokio::select! { _ = cancel.cancelled() => Err(HomeError::Cancelled),_ = self.close.cancelled() => Err(HomeError::Fenced),result = tokio::time::timeout(timeout,operation) => result.map_err(|_| HomeError::Timeout)? }
    }
    pub async fn command(&self, args: &[&[u8]], cancel: &CancellationToken) -> Result<Frame> {
        if self.dispatch_fenced.load(Ordering::Acquire) {
            return Err(HomeError::Fenced);
        }
        self.pooled(
            &self.command_pool,
            args,
            self.config.operation_timeout,
            cancel,
        )
        .await
    }
    pub async fn ping(&self, cancel: &CancellationToken) -> Result<()> {
        self.command(&[b"PING"], cancel)
            .await?
            .bytes()?
            .filter(|bytes| bytes.as_ref() == b"PONG")
            .ok_or_else(|| HomeError::Protocol("invalid PING reply".into()))?;
        Ok(())
    }
    fn update_capabilities(&self, raw: &[u8]) -> Result<()> {
        let config = crate::config::Config::parse_yaml(raw)
            .map_err(|error| HomeError::Protocol(error.to_string()))?;
        let document = crate::config::Config::document_value(raw)
            .map_err(|error| HomeError::Protocol(error.to_string()))?;
        let present = document
            .pointer("/credentials/concurrency")
            .or_else(|| document.get("credential-concurrency"));
        let concurrency = &config.value["credential-concurrency"];
        let invalid =
            || HomeError::Protocol("invalid credential concurrency lifecycle config".into());
        let revision = concurrency["lifecycle-config-revision"]
            .as_i64()
            .ok_or_else(invalid)?;
        let revision_present = present
            .and_then(|value| value.get("lifecycle-config-revision"))
            .is_some();
        if revision < 0
            || (revision_present && revision == 0)
            || concurrency["observation-barrier-revision"]
                .as_i64()
                .is_none_or(|value| value < 0)
        {
            return Err(invalid());
        }
        let duration = |field: &str| -> Result<Duration> {
            concurrency[field]
                .as_i64()
                .filter(|value| *value > 0)
                .map(|value| Duration::from_nanos(value as u64))
                .ok_or_else(invalid)
        };
        let mut settings = LifecycleSettings {
            revision: if revision_present {
                revision
            } else {
                self.config.lifecycle_revision
            },
            heartbeat_timeout: duration("cpa-heartbeat-timeout")?,
            cancel_bound: duration("cpa-cancel-bound")?,
            release_interval: duration("release-flush-interval")?,
            release_max_backoff: duration("release-max-backoff")?,
        };
        duration("reclaim-grace")?;
        duration("cleanup-interval")?;
        let retry_min = duration("busy-retry-min")?;
        let retry_max = duration("busy-retry-max")?;
        if settings.release_max_backoff < settings.release_interval
            || retry_max < retry_min
            || retry_min.as_nanos() % 1_000_000 != 0
            || retry_max.as_nanos() % 1_000_000 != 0
            || concurrency["max-limit"]
                .as_i64()
                .is_none_or(|value| !(1..=1_000_000).contains(&value))
        {
            return Err(invalid());
        }
        if present
            .and_then(|value| value.get("cpa-heartbeat-timeout"))
            .is_none()
        {
            settings.heartbeat_timeout = self.config.heartbeat_timeout;
        }
        *self.lifecycle.lock().unwrap_or_else(|e| e.into_inner()) = Some(settings);
        self.lifecycle_changed.notify_one();
        self.scheduler_protocol.store(
            config.value["home-scheduler-protocol"]
                .as_i64()
                .unwrap_or_default(),
            Ordering::Release,
        );
        self.copilot_decisions.store(
            config.value["home-copilot-decisions"]
                .as_bool()
                .unwrap_or(false),
            Ordering::Release,
        );
        Ok(())
    }
    pub async fn get_config(&self, cancel: &CancellationToken) -> Result<Bytes> {
        let bytes = self
            .command(&[b"GET", b"config"], cancel)
            .await?
            .bytes()?
            .filter(|bytes| !bytes.is_empty())
            .ok_or(HomeError::NotFound)?;
        self.update_capabilities(&bytes)?;
        Ok(bytes)
    }
    pub async fn get_models(
        &self,
        headers: BTreeMap<String, String>,
        query: BTreeMap<String, String>,
        cancel: &CancellationToken,
    ) -> Result<Bytes> {
        #[derive(Serialize)]
        struct Request {
            r#type: &'static str,
            #[serde(skip_serializing_if = "BTreeMap::is_empty")]
            headers: BTreeMap<String, String>,
            #[serde(skip_serializing_if = "BTreeMap::is_empty")]
            query: BTreeMap<String, String>,
        }
        let request = serde_json::to_vec(&Request {
            r#type: "models",
            headers,
            query,
        })?;
        self.command(&[b"GET", &request], cancel)
            .await?
            .bytes()?
            .ok_or(HomeError::NotFound)
    }
    pub async fn dispatch(
        &self,
        request: &DispatchRequest,
        cancel: &CancellationToken,
    ) -> Result<Bytes> {
        if self.dispatch_fenced.load(Ordering::Acquire) {
            return Err(HomeError::Fenced);
        }
        let request = serde_json::to_vec(request)?;
        let preflight = async {
            let mut connection =
                tokio::time::timeout(self.config.operation_timeout, self.connect())
                    .await
                    .map_err(|_| HomeError::Timeout)??;
            tokio::time::timeout(
                self.config.operation_timeout,
                connection.command(&[b"PING"]),
            )
            .await
            .map_err(|_| HomeError::Timeout)??
            .bytes()?;
            Ok::<_, HomeError>(connection)
        };
        let mut connection = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(HomeError::Cancelled),
            _ = self.close.cancelled() => return Err(HomeError::Fenced),
            result = preflight => result?,
        };
        if self.dispatch_fenced.load(Ordering::Acquire) {
            return Err(HomeError::Fenced);
        }
        let operation = async {
            connection.send(&[b"RPOP", &request]).await?;
            connection.receive().await
        };
        let response = tokio::select! { _ = cancel.cancelled() => Err(HomeError::Cancelled),_ = self.close.cancelled() => Err(HomeError::Fenced),result = tokio::time::timeout(self.config.operation_timeout,operation) => result.map_err(|_| HomeError::Timeout).and_then(|result| result) };
        match response {
            Ok(Frame::Error(bytes)) => Err(HomeError::Server(
                String::from_utf8_lossy(&bytes).into_owned(),
            )),
            Ok(frame) => frame
                .bytes()?
                .filter(|bytes| !bytes.is_empty())
                .ok_or(HomeError::NotFound),
            Err(_) => {
                self.abort_ambiguous();
                Err(HomeError::AmbiguousDispatch)
            }
        }
    }
    pub async fn dynamic_get(
        &self,
        kind: &str,
        mut request: Value,
        cancel: &CancellationToken,
    ) -> Result<Bytes> {
        request["type"] = Value::String(kind.into());
        let request = serde_json::to_vec(&request)?;
        let timeout = if kind == "refresh" {
            Duration::from_secs(35)
        } else {
            self.config.operation_timeout
        };
        self.pooled(&self.command_pool, &[b"GET", &request], timeout, cancel)
            .await?
            .bytes()?
            .ok_or(HomeError::NotFound)
    }
    pub async fn push(
        &self,
        queue: &str,
        payload: &[u8],
        cancel: &CancellationToken,
    ) -> Result<()> {
        let direction = match queue {
            "usage" | "in-flight-snapshot" => b"LPUSH".as_slice(),
            "request-log" | "app-log" | "plugin-status" => b"RPUSH".as_slice(),
            _ => return Err(HomeError::Protocol("invalid Home queue".into())),
        };
        self.command(&[direction, queue.as_bytes(), payload], cancel)
            .await?
            .integer()?;
        Ok(())
    }
    pub(crate) async fn push_final_usage(
        &self,
        payload: &[u8],
        cancel: &CancellationToken,
    ) -> Result<()> {
        self.pooled(
            &self.command_pool,
            &[b"LPUSH", b"usage", payload],
            self.config.operation_timeout,
            cancel,
        )
        .await?
        .integer()?;
        Ok(())
    }
    pub async fn push_release(
        &self,
        frame: &release::ReleaseFrame,
        cancel: &CancellationToken,
    ) -> Result<()> {
        if self.release_fenced.load(Ordering::Acquire)
            || !self.release_ready.load(Ordering::Acquire)
        {
            return Err(HomeError::Fenced);
        }
        if frame.credential_id.is_empty() || frame.model.is_empty() || frame.release_seq <= 0 {
            return Err(HomeError::Protocol("invalid release frame".into()));
        }
        let bytes = serde_json::to_vec(frame)?;
        self.pooled(
            &self.release_pool,
            &[b"LPUSH", b"concurrency-release", &bytes],
            self.config.operation_timeout,
            cancel,
        )
        .await?
        .integer()?;
        Ok(())
    }
    pub async fn kv_get(&self, key: &str, cancel: &CancellationToken) -> Result<Option<Bytes>> {
        self.command(&[b"GET", key.trim().as_bytes()], cancel)
            .await?
            .bytes()
    }
    pub async fn kv_set(
        &self,
        key: &str,
        value: &[u8],
        options: crate::runtime::kv::SetOptions,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        let ttl = options
            .ttl()
            .map_err(|error| HomeError::Protocol(error.to_string()))?;
        if key.trim().is_empty() {
            return Err(HomeError::Protocol("home kv: key is empty".into()));
        }
        let mut args = vec![
            b"SET".to_vec(),
            key.trim().as_bytes().to_vec(),
            value.to_vec(),
        ];
        if !ttl.is_zero() {
            args.push(if !options.ex.is_zero() {
                b"EX".to_vec()
            } else {
                b"PX".to_vec()
            });
            args.push(
                if !options.ex.is_zero() {
                    ttl.as_secs().to_string()
                } else {
                    ttl.as_millis().to_string()
                }
                .into_bytes(),
            );
        }
        if options.nx {
            args.push(b"NX".to_vec());
        }
        if options.xx {
            args.push(b"XX".to_vec());
        }
        Ok(self
            .command(&args.iter().map(Vec::as_slice).collect::<Vec<_>>(), cancel)
            .await?
            .bytes()?
            .is_some())
    }
    pub async fn kv_cas(
        &self,
        key: &str,
        expected: Option<&[u8]>,
        value: &[u8],
        ttl: Duration,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        if self.cas_unsupported.load(Ordering::Acquire) {
            return Err(HomeError::CasUnsupported);
        }
        let ttl = ttl.as_nanos().div_ceil(1_000_000).to_string();
        let mut args = vec![
            b"CAS".as_slice(),
            key.trim().as_bytes(),
            if expected.is_some() { b"1" } else { b"0" },
            expected.unwrap_or_default(),
            value,
        ];
        if ttl != "0" {
            args.extend([b"PX".as_slice(), ttl.as_bytes()]);
        }
        match self.command(&args, cancel).await {
            Ok(frame) => Ok(frame.integer()? == 1),
            Err(HomeError::Server(message))
                if message.to_lowercase().contains("unknown command")
                    || message.to_lowercase().contains("unsupported command") =>
            {
                self.cas_unsupported.store(true, Ordering::Release);
                Err(HomeError::CasUnsupported)
            }
            Err(error) => Err(error),
        }
    }
    pub async fn run_subscription<F, Fut>(
        self: Arc<Self>,
        cancel: CancellationToken,
        mut apply: F,
        ready: impl FnOnce(),
    ) -> Result<()>
    where
        F: FnMut(Bytes) -> Fut + Send + 'static,
        Fut: Future<Output = Result<()>> + Send,
    {
        let config = self.get_config(&cancel).await?;
        apply(config).await?;
        let mut subscription = self.connect().await?;
        let settings = self.lifecycle_settings();
        let revision = settings.revision.to_string();
        let mut args = vec![b"SUBSCRIBE".as_slice(), b"config".as_slice()];
        if settings.revision > 0 {
            args.push(revision.as_bytes());
            if !self.legacy_membership.load(Ordering::Acquire) {
                if self.takeover.load(Ordering::Acquire) {
                    args.push(b"takeover");
                }
                args.push(self.instance_id.as_bytes());
            }
        }
        subscription.send(&args).await?;
        let ack = tokio::time::timeout(settings.heartbeat_timeout, subscription.receive())
            .await
            .map_err(|_| HomeError::Timeout)??;
        if let Frame::Error(bytes) = &ack {
            return Err(HomeError::Server(
                String::from_utf8_lossy(bytes).into_owned(),
            ));
        }
        if !matches!(&ack,Frame::Array(Some(values)) if values.len() == 3 && values[0].clone().bytes()?.is_some_and(|bytes| bytes.as_ref()==b"subscribe") && values[1].clone().bytes()?.is_some_and(|bytes| bytes.as_ref()==b"config") && values[2] == Frame::Integer(1))
        {
            return Err(HomeError::Protocol(
                "invalid config subscription ACK".into(),
            ));
        }
        let heartbeat_started = tokio::time::Instant::now();
        if settings.revision > 0 {
            self.takeover.store(true, Ordering::Release);
        }
        self.command_pool.clear();
        self.ping(&cancel).await?;
        self.release_ready.store(true, Ordering::Release);
        self.heartbeat_ok.store(true, Ordering::Release);
        self.dispatch_fenced.store(false, Ordering::Release);
        let (sender, mut receiver) = tokio::sync::mpsc::channel(16);
        let receive_cancel = cancel.child_token();
        let receive_stop = receive_cancel.clone();
        let client = self.clone();
        let lifetime = SubscriptionLifetime {
            client: self.clone(),
            receive: receive_cancel.clone(),
        };
        let mut report_at = tokio::time::Instant::now() + latency::initial_report_delay();
        let applying_stop = CancellationToken::new();
        let disconnected = applying_stop.clone();
        let reader = tokio::spawn(async move {
            let mut last_heartbeat = heartbeat_started;
            let mut sampler = latency::SubscriptionSampler::new(&client.config.authority);
            let mut sample_at = tokio::time::Instant::now() + latency::sample_delay();
            let receiving = async {
                loop {
                    let deadline = last_heartbeat + client.lifecycle_settings().heartbeat_timeout;
                    let frame = tokio::select! {
                        _ = receive_stop.cancelled() => return Ok(()),
                        _ = client.close.cancelled() => return Err(HomeError::Fenced),
                        _ = client.lifecycle_changed.notified() => continue,
                        result = tokio::time::timeout_at(deadline,subscription.receive()) => result.map_err(|_| HomeError::Timeout)??,
                        _ = tokio::time::sleep_until(sample_at) => {let token=sampler.begin(&client);subscription.send(&[b"PING",token.as_bytes()]).await?;sample_at=tokio::time::Instant::now()+latency::sample_delay();continue;},
                    };
                    if tokio::time::Instant::now() >= deadline {
                        return Err(HomeError::Timeout);
                    }
                    if let Frame::Array(Some(values)) = &frame {
                        let kind = values
                            .first()
                            .cloned()
                            .map(Frame::bytes)
                            .transpose()?
                            .flatten();
                        if kind.as_deref() == Some(b"subscribe".as_slice()) {
                            return Err(HomeError::Protocol(
                                "unexpected Home subscription ACK".into(),
                            ));
                        }
                        if kind.as_deref() == Some(b"pong".as_slice()) && values.len() == 2 {
                            let payload = values[1].clone().bytes()?.unwrap_or_default();
                            if payload.is_empty() {
                                last_heartbeat = tokio::time::Instant::now();
                            } else if payload.starts_with(b"home-rtt/") {
                                sampler.pong(&client, &String::from_utf8_lossy(&payload));
                                continue;
                            }
                        }
                    }
                    sender.try_send(frame).map_err(|_| {
                        HomeError::Protocol("Home subscription consumer backlog exceeded".into())
                    })?;
                }
            };
            let result = receiving.await;
            client.fence_dispatch();
            client.heartbeat_ok.store(false, Ordering::Release);
            if result.is_err() {
                client.release_fenced.store(true, Ordering::Release);
            }
            disconnected.cancel();
            result
        });
        let processing = async {
            self.finish_rebalance(&cancel).await?;
            ready();
            loop { tokio::select! {
                biased;
                _ = cancel.cancelled() => return Ok(()),
                _ = tokio::time::sleep_until(report_at) => {if let Err(error)=self.report_latency(chrono::Utc::now(),&cancel).await{tracing::debug!(%error,"Home latency report failed");}report_at=tokio::time::Instant::now()+Duration::from_secs(60);},
                frame = receiver.recv() => {
                    let Some(frame) = frame else { return Err(HomeError::Fenced) };
                    if let Frame::Array(Some(values)) = frame {
                        if values.len() == 3 && values[0].clone().bytes()?.is_some_and(|bytes| bytes.as_ref() == b"message") {
                            let channel = values[1].clone().bytes()?.ok_or_else(|| HomeError::Protocol("missing subscription channel".into()))?;
                            let payload = values[2].clone().bytes()?.ok_or_else(|| HomeError::Protocol("missing subscription payload".into()))?;
                            if channel.as_ref() == b"config" {
                                if let Err(error) = self.update_capabilities(&payload) { tracing::warn!(%error,"ignored invalid Home config"); continue; }
                                let applied = tokio::select! {
                                    biased;
                                    _ = cancel.cancelled() => return Ok(()),
                                    _ = applying_stop.cancelled() => return Err(HomeError::Fenced),
                                    result = apply(payload) => result,
                                };
                                if let Err(error) = applied { tracing::warn!(%error,"ignored failed Home config update"); }
                            } else if channel.as_ref() == b"cluster" { self.update_cluster(&payload)?; self.sync_balance(&cancel).await?; }
                            else if channel.as_ref() == b"rebalance" { self.execute_rebalance(&payload,&cancel).await?; }
                        }
                    }
                }
            } }
        }.await;
        receive_cancel.cancel();
        let received = reader
            .await
            .map_err(|error| HomeError::Protocol(error.to_string()))?;
        drop(lifetime);
        processing.and(received)
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct SchedulerContext {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub entry_protocol: String,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub stream: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub request_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub trace_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub execution_session_id: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub requested_model: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DispatchRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scheduler_context: Option<SchedulerContext>,
    pub r#type: String,
    pub model: String,
    pub count: i32,
    #[serde(skip_serializing_if = "is_zero")]
    pub concurrency_protocol: i32,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub executor_plugins: BTreeMap<String, Vec<String>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub session_id: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub parent_session_id: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub session_aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub node_kind: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub credential_policy: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub retry_round: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub excluded_auth_ids: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub pinned_auth_id: String,
}
fn is_zero(value: &i32) -> bool {
    *value == 0
}
impl DispatchRequest {
    pub fn new(model: String) -> Self {
        Self {
            scheduler_context: None,
            r#type: "auth".into(),
            model,
            count: 1,
            concurrency_protocol: 1,
            executor_plugins: BTreeMap::new(),
            session_id: String::new(),
            parent_session_id: String::new(),
            session_aliases: Vec::new(),
            node_kind: String::new(),
            headers: BTreeMap::new(),
            credential_policy: String::new(),
            retry_round: None,
            excluded_auth_ids: None,
            pinned_auth_id: String::new(),
        }
    }
    pub fn normalize(&mut self) {
        self.model = self.model.trim().into();
        self.count = if self.excluded_auth_ids.is_some() {
            1
        } else {
            self.count.max(1)
        };
        self.session_id = self.session_id.trim().into();
        self.parent_session_id = self.parent_session_id.trim().into();
        self.node_kind = self
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("x-node-kind"))
            .map(|(_, value)| value.trim().to_owned())
            .unwrap_or_default();
        self.retry_round = self.retry_round.map(|round| round.max(0));
        let mut seen = HashSet::new();
        self.session_aliases = self
            .session_aliases
            .iter()
            .map(|alias| alias.trim())
            .filter(|alias| {
                !alias.is_empty()
                    && *alias != self.session_id
                    && *alias != self.parent_session_id
                    && seen.insert(*alias)
            })
            .take(8)
            .map(str::to_owned)
            .collect();
    }
}

pub fn force_home_runtime_config(config: &mut Value) {
    config["api-keys"] = serde_json::json!([]);
    config["usage-statistics-enabled"] = Value::Bool(true);
    config["disable-cooling"] = Value::Bool(true);
    config["save-cooldown-status"] = Value::Bool(false);
    config["ws-auth"] = Value::Bool(true);
    config["remote-management"]["allow-remote"] = Value::Bool(false);
    config["remote-management"]["disable-control-panel"] = Value::Bool(true);
    config["plugins"]["store-auth"] = Value::Null;
    config["kvstore"]["disabled"] = Value::Bool(true);
}

#[derive(Default)]
struct ExecutionState {
    next: u64,
    active: BTreeMap<u64, CancellationToken>,
}
#[derive(Default)]
struct ExecutionLifetime {
    cancel: CancellationToken,
    state: Mutex<ExecutionState>,
    changed: Notify,
}
pub(crate) struct HomeExecutionGuard {
    lifetime: Arc<ExecutionLifetime>,
    id: u64,
}
impl Drop for HomeExecutionGuard {
    fn drop(&mut self) {
        self.lifetime
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active
            .remove(&self.id);
        self.lifetime.changed.notify_waiters();
    }
}

pub(crate) struct PendingDispatch<'a>(&'a HomeClient);
impl Drop for PendingDispatch<'_> {
    fn drop(&mut self) {
        *self
            .0
            .pending_dispatches
            .lock()
            .unwrap_or_else(|e| e.into_inner()) -= 1;
        self.0.pending_changed.notify_waiters();
    }
}

struct SubscriptionLifetime {
    client: Arc<HomeClient>,
    receive: CancellationToken,
}
impl Drop for SubscriptionLifetime {
    fn drop(&mut self) {
        self.receive.cancel();
        self.client.fence_dispatch();
        self.client.heartbeat_ok.store(false, Ordering::Release);
    }
}
