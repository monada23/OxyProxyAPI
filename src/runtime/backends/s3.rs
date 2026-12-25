use super::Mirror;
use crate::{
    runtime::{Result, RuntimeError},
    transport::{ProxyConfig, Transport, TransportProfile, TransportRequest},
};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use rusty_s3::{Bucket, Credentials, S3Action, UrlStyle};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::sync::Mutex;

pub struct S3Config {
    pub endpoint: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    pub region: String,
    pub prefix: String,
    pub path_style: bool,
    pub local_path: PathBuf,
}
pub struct S3Store {
    pub mirror: Mirror,
    bucket: Bucket,
    credentials: Credentials,
    prefix: String,
    transport: Arc<Transport>,
    config_etag: Mutex<Option<HeaderValue>>,
    claims: Mutex<HashSet<String>>,
    conditional_ready: Mutex<bool>,
    config_gate: Mutex<()>,
}
impl S3Store {
    pub fn new(config: S3Config, transport: Arc<Transport>) -> Result<Self> {
        if config.access_key.is_empty() || config.secret_key.is_empty() || config.bucket.is_empty()
        {
            return Err(RuntimeError::Invalid(
                "S3 bucket and credentials required".into(),
            ));
        }
        let endpoint = if config.endpoint.contains("://") {
            config.endpoint
        } else {
            format!("https://{}", config.endpoint)
        };
        let endpoint = endpoint
            .parse()
            .map_err(|error: url::ParseError| RuntimeError::Invalid(error.to_string()))?;
        let bucket = Bucket::new(
            endpoint,
            if config.path_style {
                UrlStyle::Path
            } else {
                UrlStyle::VirtualHost
            },
            config.bucket,
            if config.region.is_empty() {
                "us-east-1".into()
            } else {
                config.region
            },
        )
        .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
        Ok(Self {
            mirror: Mirror::open(config.local_path)?,
            bucket,
            credentials: Credentials::new(config.access_key, config.secret_key),
            prefix: config.prefix.trim_matches('/').into(),
            transport,
            config_etag: Mutex::new(None),
            claims: Mutex::new(HashSet::new()),
            conditional_ready: Mutex::new(false),
            config_gate: Mutex::new(()),
        })
    }
    fn key(&self, suffix: &str) -> String {
        if self.prefix.is_empty() {
            suffix.into()
        } else {
            format!("{}/{suffix}", self.prefix)
        }
    }
    async fn send(
        &self,
        method: Method,
        key: &str,
        headers: HeaderMap,
        body: Bytes,
    ) -> Result<(StatusCode, HeaderMap, Bytes)> {
        let lifetime = Duration::from_secs(60);
        let url = match method {
            Method::GET => {
                let mut action = self.bucket.get_object(Some(&self.credentials), key);
                for (name, value) in &headers {
                    action.headers_mut().insert(
                        name.as_str(),
                        value
                            .to_str()
                            .map_err(|_| RuntimeError::Invalid("invalid S3 header".into()))?,
                    );
                }
                action.sign(lifetime)
            }
            Method::PUT => {
                let mut action = self.bucket.put_object(Some(&self.credentials), key);
                for (name, value) in &headers {
                    action.headers_mut().insert(
                        name.as_str(),
                        value
                            .to_str()
                            .map_err(|_| RuntimeError::Invalid("invalid S3 header".into()))?,
                    );
                }
                action.sign(lifetime)
            }
            Method::HEAD => self
                .bucket
                .head_object(Some(&self.credentials), key)
                .sign(lifetime),
            Method::DELETE => self
                .bucket
                .delete_object(Some(&self.credentials), key)
                .sign(lifetime),
            _ => return Err(RuntimeError::Invalid("unsupported S3 operation".into())),
        };
        let response = self
            .transport
            .send(TransportRequest {
                method,
                uri: url
                    .as_str()
                    .parse()
                    .map_err(|_| RuntimeError::Invalid("invalid S3 URL".into()))?,
                headers,
                body,
                ordered_headers: Vec::new(),
                profile: TransportProfile::Standard,
                proxy: ProxyConfig::Inherit,
                tls: None,
                pool: crate::transport::ConnectionPool::Shared,
                timeout: Some(Duration::from_secs(60)),
            })
            .await
            .map_err(|error| RuntimeError::Storage(error.to_string()))?;
        let bytes = axum::body::to_bytes(response.body, 64 * 1024 * 1024)
            .await
            .map_err(|error| RuntimeError::Storage(error.to_string()))?;
        Ok((response.status, response.headers, Bytes::from(bytes)))
    }
    pub async fn ensure_bucket(&self) -> Result<()> {
        let url = self
            .bucket
            .head_bucket(Some(&self.credentials))
            .sign(Duration::from_secs(60));
        let response = self
            .transport
            .send(TransportRequest {
                method: Method::HEAD,
                uri: url
                    .as_str()
                    .parse()
                    .map_err(|_| RuntimeError::Invalid("invalid S3 URL".into()))?,
                headers: HeaderMap::new(),
                body: Bytes::new(),
                ordered_headers: Vec::new(),
                profile: TransportProfile::Standard,
                proxy: ProxyConfig::Inherit,
                tls: None,
                pool: crate::transport::ConnectionPool::Shared,
                timeout: Some(Duration::from_secs(60)),
            })
            .await
            .map_err(|error| RuntimeError::Storage(error.to_string()))?;
        if response.status.is_success() {
            return Ok(());
        }
        if response.status != StatusCode::NOT_FOUND {
            return Err(RuntimeError::Storage(format!(
                "S3 bucket HEAD returned {}",
                response.status
            )));
        }
        let url = self
            .bucket
            .create_bucket(&self.credentials)
            .sign(Duration::from_secs(60));
        let response = self
            .transport
            .send(TransportRequest {
                method: Method::PUT,
                uri: url
                    .as_str()
                    .parse()
                    .map_err(|_| RuntimeError::Invalid("invalid S3 URL".into()))?,
                headers: HeaderMap::new(),
                body: Bytes::new(),
                ordered_headers: Vec::new(),
                profile: TransportProfile::Standard,
                proxy: ProxyConfig::Inherit,
                tls: None,
                pool: crate::transport::ConnectionPool::Shared,
                timeout: Some(Duration::from_secs(60)),
            })
            .await
            .map_err(|error| RuntimeError::Storage(error.to_string()))?;
        if !response.status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "S3 bucket creation returned {}",
                response.status
            )));
        }
        Ok(())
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
        self.ensure_bucket().await?;
        let key = self.key("config/config.yaml");
        let mut winner = None;
        let mut synchronized = false;
        for _ in 0..5 {
            let (status, headers, bytes) = self
                .send(Method::GET, &key, HeaderMap::new(), Bytes::new())
                .await?;
            let missing = status == StatusCode::NOT_FOUND;
            if !missing && !status.is_success() {
                return Err(RuntimeError::Storage(format!(
                    "S3 config GET returned {status}"
                )));
            }
            let input = if missing {
                local.as_deref().or(seed).unwrap_or_default()
            } else {
                &bytes
            };
            let prepared = crate::config::Config::prepare_upload_optional(input, optional)
                .map_err(|error| RuntimeError::Invalid(error.to_string()))?;
            let Some(prepared) = prepared else {
                if !missing {
                    winner = Some((bytes.to_vec(), headers.get(http::header::ETAG).cloned()));
                }
                synchronized = true;
                break;
            };
            let etag = headers.get(http::header::ETAG).cloned();
            if !missing && prepared.as_slice() == bytes.as_ref() {
                winner = Some((prepared, etag));
                synchronized = true;
                break;
            }
            let mut condition = HeaderMap::new();
            if missing {
                condition.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("*"));
            } else {
                condition.insert(
                    http::header::IF_MATCH,
                    etag.ok_or_else(|| RuntimeError::Storage("remote ETag missing".into()))?,
                );
            }
            let (status, headers, _) = self
                .send(
                    Method::PUT,
                    &key,
                    condition,
                    Bytes::copy_from_slice(&prepared),
                )
                .await?;
            if status == StatusCode::PRECONDITION_FAILED || status == StatusCode::CONFLICT {
                continue;
            }
            if !status.is_success() {
                return Err(RuntimeError::Storage(format!(
                    "S3 config write returned {status}"
                )));
            }
            if let Some(etag) = headers.get(http::header::ETAG).cloned() {
                winner = Some((prepared, Some(etag)));
                synchronized = true;
                break;
            }
        }
        if !synchronized {
            return Err(RuntimeError::Storage(
                "remote configuration changed during synchronization".into(),
            ));
        }
        if let Some((bytes, etag)) = winner {
            self.mirror
                .install_snapshot_if_unchanged(&bytes, local.as_deref(), optional)?;
            *self.config_etag.lock().await = etag;
        }
        let prefix = self.key("auths/");
        let mut token = None;
        let mut auths = BTreeMap::new();
        loop {
            let mut action = self.bucket.list_objects_v2(Some(&self.credentials));
            action.with_prefix(prefix.as_str());
            if let Some(token) = token.as_deref() {
                action.with_continuation_token(token);
            }
            let url = action.sign(Duration::from_secs(60));
            let response = self
                .transport
                .send(TransportRequest {
                    method: Method::GET,
                    uri: url
                        .as_str()
                        .parse()
                        .map_err(|_| RuntimeError::Invalid("invalid S3 URL".into()))?,
                    headers: HeaderMap::new(),
                    body: Bytes::new(),
                    ordered_headers: Vec::new(),
                    profile: TransportProfile::Standard,
                    proxy: ProxyConfig::Inherit,
                    tls: None,
                    pool: crate::transport::ConnectionPool::Shared,
                    timeout: Some(Duration::from_secs(60)),
                })
                .await
                .map_err(|error| RuntimeError::Storage(error.to_string()))?;
            if !response.status.is_success() {
                return Err(RuntimeError::Storage(format!(
                    "S3 listing returned {}",
                    response.status
                )));
            }
            let bytes = axum::body::to_bytes(response.body, 64 * 1024 * 1024)
                .await
                .map_err(|error| RuntimeError::Storage(error.to_string()))?;
            let listing = rusty_s3::actions::ListObjectsV2::parse_response(
                std::str::from_utf8(&bytes)
                    .map_err(|_| RuntimeError::Storage("S3 listing not UTF-8".into()))?,
            )
            .map_err(|error| RuntimeError::Storage(error.to_string()))?;
            for object in listing.contents {
                let Some(name) = object.key.strip_prefix(&prefix) else {
                    continue;
                };
                if !name.to_ascii_lowercase().ends_with(".json") {
                    continue;
                }
                self.mirror.auth_path(name)?;
                let (status, _, bytes) = self
                    .send(Method::GET, &object.key, HeaderMap::new(), Bytes::new())
                    .await?;
                if !status.is_success() {
                    return Err(RuntimeError::Storage(format!(
                        "S3 credential GET returned {status}"
                    )));
                }
                auths.insert(name.into(), bytes.to_vec());
            }
            token = listing.next_continuation_token;
            if token.is_none() {
                break;
            }
        }
        self.mirror.install_auth_bytes(auths)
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
        let mut baseline = self.config_etag.lock().await;
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::IF_MATCH,
            baseline
                .clone()
                .ok_or_else(|| RuntimeError::Storage("remote ETag missing".into()))?,
        );
        let (status, response, _) = self
            .send(
                Method::PUT,
                &self.key("config/config.yaml"),
                headers,
                Bytes::copy_from_slice(&bytes),
            )
            .await?;
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "S3 conditional config write returned {status}"
            )));
        }
        // A later GET could observe a peer's version rather than this PUT's.
        let etag = object_config_etag(response.get(http::header::ETAG)).map_err(|error| {
            RuntimeError::Storage(format!(
                "config upload succeeded but the version is unknown: {error}"
            ))
        })?;
        *baseline = Some(etag);
        self.mirror
            .install_config_if_unchanged(&bytes, local.as_deref())
    }
    pub async fn save_auth(&self, name: &str, value: &Value) -> Result<()> {
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
        self.save_auth_payload(name, &serde_json::to_vec(value)?)
            .await
    }
    pub async fn save_auth_bytes(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let value: Value = serde_json::from_slice(bytes)?;
        if !value.is_object() {
            return Err(RuntimeError::Invalid("credential must be an object".into()));
        }
        self.save_auth_payload(name, bytes).await
    }
    async fn save_auth_payload(&self, name: &str, bytes: &[u8]) -> Result<()> {
        let _gate = self.mirror.auth_gate.lock().await;
        let local = self.mirror.auth_file_snapshot(name)?;
        self.publish_auth(name, Some(bytes)).await?;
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
        if let Some(bytes) = bytes {
            let value: Value = serde_json::from_slice(bytes)?;
            if !value.is_object() {
                return Err(RuntimeError::Invalid("credential must be an object".into()));
            }
        }
        self.publish_auth(name, bytes).await
    }
    async fn publish_auth(&self, name: &str, bytes: Option<&[u8]>) -> Result<()> {
        self.mirror.auth_path(name)?;
        let (status, _, _) = self
            .send(
                if bytes.is_some() {
                    Method::PUT
                } else {
                    Method::DELETE
                },
                &self.key(&format!("auths/{name}")),
                HeaderMap::new(),
                bytes.map(Bytes::copy_from_slice).unwrap_or_default(),
            )
            .await?;
        if !status.is_success() && !(bytes.is_none() && status == StatusCode::NOT_FOUND) {
            return Err(RuntimeError::Storage(format!(
                "S3 credential publication returned {status}"
            )));
        }
        if let Some(bytes) = bytes {
            self.mirror.record_auth(name, bytes);
        } else {
            self.mirror.forget_auth(name);
        }
        Ok(())
    }
    async fn create_once(&self, key: &str, bytes: &[u8]) -> Result<bool> {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("*"));
        let (status, _, _) = self
            .send(Method::PUT, key, headers, Bytes::copy_from_slice(bytes))
            .await?;
        if status == StatusCode::PRECONDITION_FAILED {
            return Ok(false);
        }
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "conditional refresh journal write returned {status}"
            )));
        }
        Ok(true)
    }
    async fn probe_conditional(&self) -> Result<()> {
        let mut ready = self.conditional_ready.lock().await;
        if *ready {
            return Ok(());
        }
        let key = self.key(&format!("codex-refresh/probe-{}", uuid::Uuid::new_v4()));
        if !self.create_once(&key, b"first").await? {
            return Err(RuntimeError::Storage(
                "conditional create probe collision".into(),
            ));
        }
        let second = self.create_once(&key, b"second").await;
        let cleanup = self
            .send(Method::DELETE, &key, HeaderMap::new(), Bytes::new())
            .await;
        if second? {
            return Err(RuntimeError::Storage(
                "S3 server ignores conditional create".into(),
            ));
        }
        cleanup?;
        *ready = true;
        Ok(())
    }
    fn refresh_key(&self, key: &str, kind: &str) -> Result<String> {
        if key.len() != 64 || !key.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(RuntimeError::Invalid("invalid refresh journal key".into()));
        }
        Ok(self.key(&format!("codex-refresh/{key}/{kind}")))
    }
    pub async fn refresh_claim(&self, key: &str) -> Result<bool> {
        self.probe_conditional().await?;
        let claimed = self
            .create_once(&self.refresh_key(key, "claim")?, b"{\"stage\":\"pending\"}")
            .await?;
        if claimed {
            self.claims.lock().await.insert(key.into());
        }
        Ok(claimed)
    }
    pub async fn refresh_read(&self, key: &str) -> Result<Option<Vec<u8>>> {
        for kind in ["receipt", "dispatch"] {
            let (status, _, bytes) = self
                .send(
                    Method::GET,
                    &self.refresh_key(key, kind)?,
                    HeaderMap::new(),
                    Bytes::new(),
                )
                .await?;
            if status.is_success() {
                return Ok(Some(bytes.to_vec()));
            }
            if status != StatusCode::NOT_FOUND {
                return Err(RuntimeError::Storage(format!(
                    "S3 refresh read returned {status}"
                )));
            }
        }
        let (status, _, _) = self
            .send(
                Method::HEAD,
                &self.refresh_key(key, "claim")?,
                HeaderMap::new(),
                Bytes::new(),
            )
            .await?;
        if status.is_success() {
            return Ok(Some(b"{\"stage\":\"pending\"}".to_vec()));
        }
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        Err(RuntimeError::Storage(format!(
            "S3 refresh claim read returned {status}"
        )))
    }
    pub async fn refresh_mark_dispatched(&self, key: &str) -> Result<()> {
        if !self.claims.lock().await.contains(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
        if !self
            .create_once(
                &self.refresh_key(key, "dispatch")?,
                b"{\"stage\":\"dispatched\"}",
            )
            .await?
        {
            return Err(RuntimeError::Storage(
                "refresh dispatch marker already exists".into(),
            ));
        }
        Ok(())
    }
    pub async fn refresh_complete(&self, key: &str, bytes: &[u8]) -> Result<()> {
        let mut claims = self.claims.lock().await;
        if !claims.contains(key) {
            return Err(RuntimeError::Invalid("refresh claim is not owned".into()));
        }
        let (status, _, _) = self
            .send(
                Method::HEAD,
                &self.refresh_key(key, "dispatch")?,
                HeaderMap::new(),
                Bytes::new(),
            )
            .await?;
        if !status.is_success() {
            return Err(RuntimeError::Storage(
                "refresh claim was not dispatched".into(),
            ));
        }
        if !self
            .create_once(&self.refresh_key(key, "receipt")?, bytes)
            .await?
        {
            return Err(RuntimeError::Storage(
                "refresh receipt already exists".into(),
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
        let (status, _, _) = self
            .send(
                Method::HEAD,
                &self.refresh_key(key, "receipt")?,
                HeaderMap::new(),
                Bytes::new(),
            )
            .await?;
        if status != StatusCode::NOT_FOUND {
            return Err(RuntimeError::Storage(
                "refresh receipt exists or status unknown".into(),
            ));
        }
        let (status, _, _) = self
            .send(
                Method::HEAD,
                &self.refresh_key(key, "dispatch")?,
                HeaderMap::new(),
                Bytes::new(),
            )
            .await?;
        if status.is_success() {
            let (status, _, _) = self
                .send(
                    Method::DELETE,
                    &self.refresh_key(key, "dispatch")?,
                    HeaderMap::new(),
                    Bytes::new(),
                )
                .await?;
            if !status.is_success() {
                return Err(RuntimeError::Storage(format!(
                    "refresh dispatch delete returned {status}"
                )));
            }
        } else if status != StatusCode::NOT_FOUND {
            return Err(RuntimeError::Storage(
                "refresh dispatch marker status unknown".into(),
            ));
        }
        let (status, _, _) = self
            .send(
                Method::DELETE,
                &self.refresh_key(key, "claim")?,
                HeaderMap::new(),
                Bytes::new(),
            )
            .await?;
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "refresh claim delete returned {status}"
            )));
        }
        claims.remove(key);
        Ok(())
    }
}

fn object_config_etag(header: Option<&HeaderValue>) -> Result<HeaderValue> {
    let original = header
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let value = original.trim();
    let quoted = value.len() >= 2 && value.starts_with('"') && value.ends_with('"');
    let etag = if quoted {
        &value[1..value.len() - 1]
    } else if value.starts_with("W/") {
        ""
    } else {
        value
    };
    if etag.is_empty() || etag.contains(['"', ' ', '\t']) {
        return Err(RuntimeError::Storage(
            "config response requires a nonempty strong ETag".into(),
        ));
    }
    // Quote bare values so If-Match never treats a literal ETag as a wildcard.
    if quoted {
        if let Some(header) = header.filter(|_| value == original) {
            return Ok(header.clone());
        }
        HeaderValue::from_str(value)
    } else {
        HeaderValue::from_str(&format!("\"{etag}\""))
    }
    .map_err(|error| RuntimeError::Storage(error.to_string()))
}
