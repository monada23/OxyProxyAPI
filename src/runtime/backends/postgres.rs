use super::Mirror;
use crate::runtime::{Result, RuntimeError};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    path::PathBuf,
    sync::Arc,
};
use tokio::sync::Mutex;
use tokio_postgres::Client;

pub struct PostgresStore {
    pub mirror: Mirror,
    client: Mutex<Client>,
    schema: String,
    claims: Mutex<HashSet<String>>,
    config_gate: Mutex<()>,
    cooldown_versions: Mutex<BTreeMap<(String, String), String>>,
    config_baseline: Mutex<Option<Vec<u8>>>,
}
fn error(error: tokio_postgres::Error) -> RuntimeError {
    RuntimeError::Storage(error.to_string())
}
fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}
impl PostgresStore {
    pub async fn connect(
        dsn: &str,
        schema: String,
        local_path: PathBuf,
        tls: crate::transport::TlsConfig,
        transport: Arc<crate::transport::Transport>,
    ) -> Result<Arc<Self>> {
        let config: tokio_postgres::Config = dsn.parse().map_err(error)?;
        let connector = tls::Connector {
            transport,
            config: tls,
        };
        let (client, connection) = config.connect(connector).await.map_err(error)?;
        tokio::spawn(async move {
            if let Err(error) = connection.await {
                tracing::error!(%error, "PostgreSQL connection ended");
            }
        });
        let store = Arc::new(Self {
            mirror: Mirror::open(local_path)?,
            client: Mutex::new(client),
            schema,
            claims: Mutex::new(HashSet::new()),
            config_gate: Mutex::new(()),
            cooldown_versions: Mutex::new(BTreeMap::new()),
            config_baseline: Mutex::new(None),
        });
        store.ensure_schema().await?;
        Ok(store)
    }
    pub async fn from_plain_client(
        client: Client,
        schema: String,
        local_path: PathBuf,
    ) -> Result<Arc<Self>> {
        let store = Arc::new(Self {
            mirror: Mirror::open(local_path)?,
            client: Mutex::new(client),
            schema,
            claims: Mutex::new(HashSet::new()),
            config_gate: Mutex::new(()),
            cooldown_versions: Mutex::new(BTreeMap::new()),
            config_baseline: Mutex::new(None),
        });
        store.ensure_schema().await?;
        Ok(store)
    }
    pub fn table(&self, name: &str) -> String {
        if self.schema.trim().is_empty() {
            quote(name)
        } else {
            format!("{}.{}", quote(&self.schema), quote(name))
        }
    }
    pub async fn ensure_schema(&self) -> Result<()> {
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(error)?;
        tx.batch_execute(
            "SELECT pg_advisory_xact_lock(hashtext('cliproxyapi:store-schema')::bigint)",
        )
        .await
        .map_err(error)?;
        if !self.schema.is_empty() {
            tx.batch_execute(&format!(
                "CREATE SCHEMA IF NOT EXISTS {}",
                quote(&self.schema)
            ))
            .await
            .map_err(error)?;
        }
        tx.batch_execute(&format!("CREATE TABLE IF NOT EXISTS {} (id TEXT PRIMARY KEY,content TEXT NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()); CREATE TABLE IF NOT EXISTS {} (id TEXT PRIMARY KEY,content JSONB NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()); CREATE TABLE IF NOT EXISTS {} (auth_id TEXT NOT NULL,model TEXT NOT NULL DEFAULT '',content JSONB NOT NULL,deleted BOOLEAN NOT NULL DEFAULT FALSE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(auth_id,model));", self.table("config_store"), self.table("auth_store"), self.table("cooldown_store"))).await.map_err(error)?;
        tx.batch_execute(
            "SELECT pg_advisory_xact_lock(hashtext('cliproxyapi:codex-refresh-schema')::bigint)",
        )
        .await
        .map_err(error)?;
        tx.batch_execute(&format!(
            "CREATE TABLE IF NOT EXISTS {} (id TEXT PRIMARY KEY,receipt BYTEA)",
            self.table("auth_store_refresh_journal")
        ))
        .await
        .map_err(error)?;
        tx.commit().await.map_err(error)
    }
    pub async fn bootstrap(&self, seed: Option<&[u8]>) -> Result<()> {
        self.bootstrap_optional(seed, false).await
    }
    pub async fn bootstrap_optional(&self, seed: Option<&[u8]>, optional: bool) -> Result<()> {
        let _gate = self.config_gate.lock().await;
        let local = match self.mirror.config_snapshot() {
            Err(RuntimeError::Io(error))
                if optional && error.kind() == std::io::ErrorKind::IsADirectory =>
            {
                return Ok(());
            }
            value => value?,
        };
        let client = self.client.lock().await;
        let query = format!(
            "SELECT content FROM {} WHERE id='config'",
            self.table("config_store")
        );
        let mut winner = None;
        let mut synchronized = false;
        for _ in 0..5 {
            let remote = client
                .query_opt(&query, &[])
                .await
                .map_err(error)?
                .map(|row| row.get::<_, String>(0).into_bytes());
            let input = remote
                .as_deref()
                .or(local.as_deref())
                .or(seed)
                .unwrap_or_default();
            let prepared = crate::config::Config::prepare_upload_optional(input, optional)
                .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
            let Some(prepared) = prepared else {
                winner = remote;
                synchronized = true;
                break;
            };
            let text = std::str::from_utf8(&prepared)
                .map_err(|_| RuntimeError::Invalid("configuration is not UTF-8".into()))?;
            let count = if let Some(before) = remote.as_deref() {
                if before == prepared {
                    winner = Some(prepared);
                    synchronized = true;
                    break;
                }
                let before = std::str::from_utf8(before)
                    .map_err(|_| RuntimeError::Invalid("configuration is not UTF-8".into()))?;
                client.execute(&format!("UPDATE {} SET content=$1,updated_at=NOW() WHERE id='config' AND content COLLATE \"C\"=$2", self.table("config_store")), &[&text,&before]).await.map_err(error)?
            } else {
                client.execute(&format!("INSERT INTO {} (id,content) VALUES ('config',$1) ON CONFLICT(id) DO NOTHING", self.table("config_store")), &[&text]).await.map_err(error)?
            };
            if count == 1 {
                winner = Some(prepared);
                synchronized = true;
                break;
            }
        }
        if !synchronized {
            return Err(RuntimeError::Storage(
                "remote configuration changed during synchronization".into(),
            ));
        }
        let mut baseline = self.config_baseline.lock().await;
        *baseline = winner;
        let mut auths = BTreeMap::new();
        for row in client
            .query(
                &format!(
                    "SELECT id,content FROM {} ORDER BY id",
                    self.table("auth_store")
                ),
                &[],
            )
            .await
            .map_err(error)?
        {
            auths.insert(row.get::<_, String>(0), row.get::<_, Value>(1));
        }
        if let Some(bytes) = baseline.as_deref() {
            self.mirror
                .install_snapshot_if_unchanged(bytes, local.as_deref(), optional)?;
        }
        self.mirror.install_auths(auths)
    }
    pub async fn save_config(&self, bytes: &[u8]) -> Result<()> {
        self.persist_config(bytes, false).await
    }
    pub(super) async fn persist_config_file(&self, bytes: &[u8]) -> Result<()> {
        self.persist_config(bytes, true).await
    }
    async fn persist_config(&self, bytes: &[u8], watched: bool) -> Result<()> {
        let supplied = bytes;
        let bytes = crate::config::Config::prepare_upload(supplied)
            .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        let _gate = self.config_gate.lock().await;
        let local = self.mirror.config_snapshot()?;
        if watched
            && (local.as_deref() != Some(supplied)
                || self.mirror.observed_config().as_deref() == Some(supplied))
        {
            return Ok(());
        }
        let mut baseline = self.config_baseline.lock().await;
        let text = std::str::from_utf8(&bytes)
            .map_err(|_| RuntimeError::Invalid("configuration is not UTF-8".into()))?;
        let client = self.client.lock().await;
        let count = if let Some(observed) = baseline.as_deref() {
            let observed = std::str::from_utf8(&observed)
                .map_err(|_| RuntimeError::Invalid("configuration is not UTF-8".into()))?;
            client.execute(
                &format!("UPDATE {} SET content=$1,updated_at=NOW() WHERE id='config' AND content COLLATE \"C\"=$2", self.table("config_store")),
                &[&text, &observed],
            ).await.map_err(error)?
        } else {
            client.execute(
                &format!("INSERT INTO {} (id,content) VALUES ('config',$1) ON CONFLICT(id) DO NOTHING", self.table("config_store")),
                &[&text],
            ).await.map_err(error)?
        };
        if count != 1 {
            return Err(RuntimeError::Storage("remote configuration changed".into()));
        }
        let published = baseline.insert(bytes);
        self.mirror
            .install_config_if_unchanged(published, local.as_deref())
    }
    pub async fn save_auth(&self, name: &str, value: &Value) -> Result<()> {
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
        self.save_auth_value(name, value, &serde_json::to_vec(value)?)
            .await
    }
    pub async fn save_auth_bytes(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let value: Value = serde_json::from_slice(bytes)?;
        self.save_auth_value(name, &value, bytes).await
    }
    async fn save_auth_value(&self, name: &str, value: &Value, bytes: &[u8]) -> Result<()> {
        let _gate = self.mirror.auth_gate.lock().await;
        let local = self.mirror.auth_file_snapshot(name)?;
        self.publish_auth(name, Some(value)).await?;
        self.mirror.record_auth(name, bytes);
        self.mirror
            .install_auth_if_unchanged(name, Some(bytes), local.as_deref())
    }
    pub async fn delete_auth(&self, name: &str) -> Result<()> {
        let _gate = self.mirror.auth_gate.lock().await;
        let local = self.mirror.auth_file_snapshot(name)?;
        self.publish_auth(name, None).await?;
        self.mirror
            .install_auth_if_unchanged(name, None, local.as_deref())
    }
    pub(super) async fn persist_auth_file(
        &self,
        name: &str,
        expected: Option<&[u8]>,
        bytes: Option<&[u8]>,
    ) -> Result<()> {
        let _gate = self.mirror.auth_gate.lock().await;
        if self.mirror.auth_file_snapshot(name)?.as_deref() != bytes
            || !self.mirror.auth_is_observed(name, expected)
        {
            return Err(RuntimeError::Storage(
                "local credential changed during synchronization".into(),
            ));
        }
        let value = bytes.map(serde_json::from_slice::<Value>).transpose()?;
        self.publish_auth(name, value.as_ref()).await?;
        if let Some(bytes) = bytes {
            self.mirror.record_auth(name, bytes);
        }
        Ok(())
    }
    async fn publish_auth(&self, name: &str, value: Option<&Value>) -> Result<()> {
        self.mirror.auth_path(name)?;
        if let Some(value) = value {
            if !value.is_object() {
                return Err(RuntimeError::Invalid("credential must be an object".into()));
            }
            self.client.lock().await.execute(&format!("INSERT INTO {} (id,content) VALUES ($1,$2) ON CONFLICT(id) DO UPDATE SET content=EXCLUDED.content,updated_at=NOW()", self.table("auth_store")), &[&name, value]).await.map_err(error)?;
        } else {
            self.client
                .lock()
                .await
                .execute(
                    &format!("DELETE FROM {} WHERE id=$1", self.table("auth_store")),
                    &[&name],
                )
                .await
                .map_err(error)?;
            self.mirror.forget_auth(name);
        }
        Ok(())
    }
    pub async fn cooldowns(&self) -> Result<Vec<(String, String, Value, bool)>> {
        Ok(self
            .client
            .lock()
            .await
            .query(
                &format!(
                    "SELECT auth_id,model,content,deleted FROM {} ORDER BY auth_id,model",
                    self.table("cooldown_store")
                ),
                &[],
            )
            .await
            .map_err(error)?
            .into_iter()
            .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
            .collect())
    }
    pub async fn save_cooldown(
        &self,
        id: &str,
        model: &str,
        content: &Value,
        deleted: bool,
    ) -> Result<()> {
        let updated = content
            .get("updated_at")
            .and_then(Value::as_str)
            .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
            .filter(|value| value.timestamp() > -62135596800)
            .map(|value| value.to_rfc3339())
            .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
        self.client.lock().await.execute(&format!("INSERT INTO {} AS target (auth_id,model,content,deleted,updated_at) VALUES ($1,$2,$3,$4,$5::text::timestamptz) ON CONFLICT(auth_id,model) DO UPDATE SET content=EXCLUDED.content,deleted=EXCLUDED.deleted,updated_at=EXCLUDED.updated_at WHERE target.updated_at <= EXCLUDED.updated_at", self.table("cooldown_store")), &[&id,&model,content,&deleted,&updated]).await.map_err(error)?;
        Ok(())
    }
    pub async fn load_cooldown_state(&self) -> Result<Vec<Value>> {
        let mut previous = self.cooldown_versions.lock().await;
        let client = self.client.lock().await;
        let rows = client.query(&format!("SELECT auth_id,model,content,updated_at::text FROM {} WHERE deleted=FALSE ORDER BY auth_id,model", self.table("cooldown_store")), &[]).await.map_err(error)?;
        let mut next = BTreeMap::new();
        let mut records = Vec::with_capacity(rows.len());
        for row in rows {
            let id: String = row.get(0);
            let model: String = row.get(1);
            let content: Value = row.get(2);
            if id.trim().is_empty()
                || content["auth_id"].as_str() != Some(id.as_str())
                || content.get("model").and_then(Value::as_str).unwrap_or("") != model
            {
                return Err(RuntimeError::Invalid(
                    "invalid persisted cooldown identity".into(),
                ));
            }
            next.insert((id, model), row.get::<_, String>(3));
            records.push(content);
        }
        *previous = next;
        Ok(records)
    }
    /// Replace this instance's observed snapshot without deleting a peer's newer state.
    pub async fn save_cooldown_state(&self, records: &[Value]) -> Result<()> {
        let mut previous = self.cooldown_versions.lock().await;
        let mut client = self.client.lock().await;
        let tx = client.transaction().await.map_err(error)?;
        let mut current = BTreeMap::new();
        for record in records {
            let id = record
                .get("auth_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .ok_or_else(|| RuntimeError::Invalid("cooldown auth ID is empty".into()))?;
            let model = record
                .get("model")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            let updated = record
                .get("updated_at")
                .and_then(Value::as_str)
                .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
                .filter(|value| value.timestamp() > -62135596800)
                .map(|value| value.to_rfc3339())
                .unwrap_or_else(|| chrono::Utc::now().to_rfc3339());
            let mut content = record.clone();
            content["updated_at"] = Value::String(updated.clone());
            tx.execute(&format!("INSERT INTO {} AS target (auth_id,model,content,deleted,updated_at) VALUES ($1,$2,$3,FALSE,$4::text::timestamptz) ON CONFLICT(auth_id,model) DO UPDATE SET content=EXCLUDED.content,deleted=FALSE,updated_at=EXCLUDED.updated_at WHERE target.updated_at <= EXCLUDED.updated_at", self.table("cooldown_store")), &[&id,&model,&content,&updated]).await.map_err(error)?;
            current.insert((id.to_owned(), model.to_owned()), updated);
        }
        for ((id, model), version) in previous.iter() {
            if current.contains_key(&(id.clone(), model.clone())) {
                continue;
            }
            tx.execute(&format!("UPDATE {} SET content='{{}}'::jsonb,deleted=TRUE,updated_at=GREATEST(NOW(),updated_at+INTERVAL '1 microsecond') WHERE auth_id=$1 AND model=$2 AND NOT deleted AND updated_at <= $3::text::timestamptz", self.table("cooldown_store")), &[&id,&model,&version]).await.map_err(error)?;
        }
        tx.commit().await.map_err(error)?;
        *previous = current;
        Ok(())
    }
    pub async fn refresh_claim(&self, key: &str) -> Result<bool> {
        let count = self
            .client
            .lock()
            .await
            .execute(
                &format!(
                    "INSERT INTO {} (id) VALUES ($1) ON CONFLICT(id) DO NOTHING",
                    self.table("auth_store_refresh_journal")
                ),
                &[&key],
            )
            .await
            .map_err(error)?;
        if count == 1 {
            self.claims.lock().await.insert(key.into());
        }
        Ok(count == 1)
    }
    pub async fn refresh_read(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(self
            .client
            .lock()
            .await
            .query_opt(
                &format!(
                    "SELECT receipt FROM {} WHERE id=$1",
                    self.table("auth_store_refresh_journal")
                ),
                &[&key],
            )
            .await
            .map_err(error)?
            .map(|row| {
                row.get::<_, Option<Vec<u8>>>(0)
                    .unwrap_or_else(|| b"{\"stage\":\"pending\"}".to_vec())
            }))
    }
    pub async fn refresh_mark_dispatched(&self, key: &str) -> Result<()> {
        let claims = self.claims.lock().await;
        if !claims.contains(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
        let count = self
            .client
            .lock()
            .await
            .execute(
                &format!(
                    "UPDATE {} SET receipt=$2 WHERE id=$1 AND receipt IS NULL",
                    self.table("auth_store_refresh_journal")
                ),
                &[&key, &b"{\"stage\":\"dispatched\"}".as_slice()],
            )
            .await
            .map_err(error)?;
        if count != 1 {
            return Err(RuntimeError::Storage(
                "refresh claim missing or already dispatched".into(),
            ));
        }
        Ok(())
    }
    pub async fn refresh_complete(&self, key: &str, receipt: &[u8]) -> Result<()> {
        let mut claims = self.claims.lock().await;
        if !claims.contains(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
        let count = self
            .client
            .lock()
            .await
            .execute(
                &format!(
                    "UPDATE {} SET receipt=$2 WHERE id=$1 AND receipt=$3",
                    self.table("auth_store_refresh_journal")
                ),
                &[&key, &receipt, &b"{\"stage\":\"dispatched\"}".as_slice()],
            )
            .await
            .map_err(error)?;
        if count != 1 {
            return Err(RuntimeError::Storage(
                "refresh receipt already completed or claim missing".into(),
            ));
        }
        claims.remove(key);
        Ok(())
    }
    pub async fn refresh_release_before_send(&self, key: &str) -> Result<()> {
        let mut claims = self.claims.lock().await;
        if !claims.contains(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
        let count = self
            .client
            .lock()
            .await
            .execute(
                &format!(
                    "DELETE FROM {} WHERE id=$1 AND (receipt IS NULL OR receipt=$2)",
                    self.table("auth_store_refresh_journal")
                ),
                &[&key, &b"{\"stage\":\"dispatched\"}".as_slice()],
            )
            .await
            .map_err(error)?;
        if count != 1 {
            return Err(RuntimeError::Storage(
                "refresh claim completed or missing".into(),
            ));
        }
        claims.remove(key);
        Ok(())
    }
}

pub mod tls {
    use crate::transport::{TlsConfig, Transport, TransportError};
    use std::{marker::PhantomData, pin::Pin, sync::Arc};
    use tokio::io::{AsyncRead, AsyncWrite};
    use tokio_postgres::tls::{ChannelBinding, MakeTlsConnect, TlsConnect};

    pub struct Connector {
        pub transport: Arc<Transport>,
        pub config: TlsConfig,
    }
    pub struct Connection<S> {
        transport: Arc<Transport>,
        config: TlsConfig,
        marker: PhantomData<S>,
    }
    impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> MakeTlsConnect<S> for Connector {
        type Stream = Stream<S>;
        type TlsConnect = Connection<S>;
        type Error = TransportError;
        fn make_tls_connect(
            &mut self,
            domain: &str,
        ) -> std::result::Result<Self::TlsConnect, Self::Error> {
            let mut config = self.config.clone();
            config.alpn = Some(Arc::from([]));
            if config.server_name.is_none() {
                config.server_name = Some(Arc::from(domain));
            }
            Ok(Connection {
                transport: self.transport.clone(),
                config,
                marker: PhantomData,
            })
        }
    }
    impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> TlsConnect<S> for Connection<S> {
        type Stream = Stream<S>;
        type Error = TransportError;
        type Future =
            Pin<Box<dyn Future<Output = std::result::Result<Stream<S>, Self::Error>> + Send>>;
        fn connect(self, stream: S) -> Self::Future {
            Box::pin(async move {
                let stream = self.transport.upgrade_tls_io(stream, self.config).await?;
                let binding = if let Some(cert) = stream.ssl().peer_certificate() {
                    let nid = cert
                        .signature_algorithm()
                        .object()
                        .nid()
                        .signature_algorithms()
                        .map(|alg| alg.digest);
                    let digest = match nid {
                        Some(btls::nid::Nid::MD5 | btls::nid::Nid::SHA1) | None => {
                            Some(btls::hash::MessageDigest::sha256())
                        }
                        Some(nid) => btls::hash::MessageDigest::from_nid(nid),
                    };
                    digest
                        .map(|digest| cert.digest(digest).map(|bytes| bytes.to_vec()))
                        .transpose()?
                } else {
                    None
                };
                Ok(Stream { stream, binding })
            })
        }
    }
    pub struct Stream<S> {
        stream: tokio_btls::SslStream<S>,
        binding: Option<Vec<u8>>,
    }
    impl<S: AsyncRead + AsyncWrite + Unpin> tokio_postgres::tls::TlsStream for Stream<S> {
        fn channel_binding(&self) -> ChannelBinding {
            self.binding
                .as_ref()
                .map_or_else(ChannelBinding::none, |bytes| {
                    ChannelBinding::tls_server_end_point(bytes.clone())
                })
        }
    }
    impl<S: AsyncRead + AsyncWrite + Unpin> AsyncRead for Stream<S> {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            Pin::new(&mut self.stream).poll_read(cx, buf)
        }
    }
    impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Stream<S> {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            Pin::new(&mut self.stream).poll_write(cx, buf)
        }
        fn poll_flush(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            Pin::new(&mut self.stream).poll_flush(cx)
        }
        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            Pin::new(&mut self.stream).poll_shutdown(cx)
        }
    }
}
