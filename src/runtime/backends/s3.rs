use super::Mirror;
use crate::{
    runtime::{Result, RuntimeError, atomic_write},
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
        self.ensure_bucket().await?;
        let key = self.key("config/config.yaml");
        let (mut status, mut headers, mut bytes) = self
            .send(Method::GET, &key, HeaderMap::new(), Bytes::new())
            .await?;
        if status == StatusCode::NOT_FOUND {
            let seed =
                seed.ok_or_else(|| RuntimeError::Storage("remote configuration missing".into()))?;
            let mut condition = HeaderMap::new();
            condition.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("*"));
            let (created, _, _) = self
                .send(Method::PUT, &key, condition, Bytes::copy_from_slice(seed))
                .await?;
            if !created.is_success() && created != StatusCode::PRECONDITION_FAILED {
                return Err(RuntimeError::Storage(format!(
                    "S3 config creation returned {created}"
                )));
            }
            (status, headers, bytes) = self
                .send(Method::GET, &key, HeaderMap::new(), Bytes::new())
                .await?;
        }
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "S3 config GET returned {status}"
            )));
        }
        self.mirror.install_config(&bytes)?;
        *self.config_etag.lock().await = headers.get(http::header::ETAG).cloned();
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
                auths.insert(name.into(), serde_json::from_slice(&bytes)?);
            }
            token = listing.next_continuation_token;
            if token.is_none() {
                break;
            }
        }
        self.mirror.install_auths(auths)
    }
    pub async fn save_config(&self, bytes: &[u8]) -> Result<()> {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::IF_MATCH,
            self.config_etag
                .lock()
                .await
                .clone()
                .ok_or_else(|| RuntimeError::Storage("remote ETag missing".into()))?,
        );
        let (status, response, _) = self
            .send(
                Method::PUT,
                &self.key("config/config.yaml"),
                headers,
                Bytes::copy_from_slice(bytes),
            )
            .await?;
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "S3 conditional config write returned {status}"
            )));
        }
        self.mirror.install_config(bytes)?;
        *self.config_etag.lock().await = response.get(http::header::ETAG).cloned();
        Ok(())
    }
    pub async fn save_auth(&self, name: &str, value: &Value) -> Result<()> {
        let path = self.mirror.auth_path(name)?;
        let bytes = serde_json::to_vec(value)?;
        let (status, _, _) = self
            .send(
                Method::PUT,
                &self.key(&format!("auths/{name}")),
                HeaderMap::new(),
                Bytes::copy_from_slice(&bytes),
            )
            .await?;
        if !status.is_success() {
            return Err(RuntimeError::Storage(format!(
                "S3 credential write returned {status}"
            )));
        }
        atomic_write(&path, &bytes)
    }
    pub async fn delete_auth(&self, name: &str) -> Result<()> {
        let path = self.mirror.auth_path(name)?;
        let (status, _, _) = self
            .send(
                Method::DELETE,
                &self.key(&format!("auths/{name}")),
                HeaderMap::new(),
                Bytes::new(),
            )
            .await?;
        if !status.is_success() && status != StatusCode::NOT_FOUND {
            return Err(RuntimeError::Storage(format!(
                "S3 credential delete returned {status}"
            )));
        }
        match std::fs::remove_file(path) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
        }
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
