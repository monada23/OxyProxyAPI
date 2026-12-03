use super::{HomeConfig, HomeError, Result, resp::Connection};
use crate::{
    runtime::{self, RuntimeError},
    transport::{ClientIdentity, ProxyConfig, RootStore, TlsConfig, Transport},
};
use base64::Engine;
use btls::{
    hash::MessageDigest,
    pkey::PKey,
    rsa::Rsa,
    x509::{X509, X509NameBuilder, X509ReqBuilder},
};
use bytes::Bytes;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{path::Path, sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

#[derive(Debug, Deserialize)]
pub struct EnrollmentClaims {
    pub certificate_id: String,
    pub cluster_id: String,
    pub ca_fingerprint: String,
    pub enrollment_secret: String,
    pub ip: String,
    pub port: u16,
    #[serde(default)]
    pub iat: i64,
}
impl EnrollmentClaims {
    pub fn parse(jwt: &str) -> Result<Self> {
        let parts: Vec<_> = jwt.trim().split('.').collect();
        if parts.len() != 3 {
            return Err(HomeError::Protocol("home jwt is invalid".into()));
        }
        let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(parts[1])
            .or_else(|_| base64::engine::general_purpose::URL_SAFE.decode(parts[1]))
            .map_err(|_| HomeError::Protocol("home jwt is invalid".into()))?;
        let claims: Self = serde_json::from_slice(&raw)?;
        if claims.certificate_id.trim().is_empty()
            || claims.cluster_id.trim().is_empty()
            || claims.enrollment_secret.trim().is_empty()
            || claims.ip.trim().is_empty()
            || claims.port == 0
            || normalize(&claims.ca_fingerprint).is_empty()
        {
            return Err(HomeError::Protocol(
                "home jwt enrollment fields are incomplete".into(),
            ));
        }
        Ok(claims)
    }
}
fn normalize(value: &str) -> String {
    value
        .chars()
        .filter(|character| !character.is_whitespace() && *character != ':')
        .flat_map(char::to_lowercase)
        .collect()
}
fn crypto(error: btls::error::ErrorStack) -> HomeError {
    HomeError::Protocol(format!("Home certificate crypto: {error}"))
}
fn runtime(error: RuntimeError) -> HomeError {
    HomeError::Protocol(error.to_string())
}
fn verify_ca(raw: &[u8], expected: &str) -> Result<()> {
    let cert = X509::from_pem(raw).map_err(crypto)?;
    let der = cert.to_der().map_err(crypto)?;
    let actual = format!("{:x}", Sha256::digest(der));
    if actual != normalize(expected) {
        return Err(HomeError::Protocol("home ca fingerprint mismatch".into()));
    }
    Ok(())
}

pub async fn config_from_jwt(
    jwt: &str,
    directory: &Path,
    transport: Arc<Transport>,
    cancel: &CancellationToken,
) -> Result<HomeConfig> {
    let claims = EnrollmentClaims::parse(jwt)?;
    runtime::private_directory(directory).map_err(runtime)?;
    let certificate_path = directory.join("client-crt.pem");
    let key_path = directory.join("client-key.pem");
    let ca_path = directory.join("home-ca-crt.pem");
    let mut config = HomeConfig::new(if claims.ip.contains(':') {
        format!("[{}]:{}", claims.ip.trim(), claims.port)
    } else {
        format!("{}:{}", claims.ip.trim(), claims.port)
    });
    config.use_target_server_name = true;
    if !certificate_path.is_file() || !key_path.is_file() {
        let key = if key_path.exists() {
            PKey::private_key_from_pem(&std::fs::read(&key_path)?).map_err(crypto)?
        } else {
            let rsa = tokio::task::spawn_blocking(|| Rsa::generate(2048))
                .await
                .map_err(|error| HomeError::Protocol(error.to_string()))?
                .map_err(crypto)?;
            let bytes = rsa.private_key_to_pem().map_err(crypto)?;
            runtime::atomic_write(&key_path, &bytes).map_err(runtime)?;
            PKey::from_rsa(rsa).map_err(crypto)?
        };
        key.rsa().map_err(crypto)?;
        let mut subject = X509NameBuilder::new().map_err(crypto)?;
        subject
            .append_entry_by_text("CN", claims.certificate_id.trim())
            .map_err(crypto)?;
        let mut csr = X509ReqBuilder::new().map_err(crypto)?;
        csr.set_version(0).map_err(crypto)?;
        csr.set_subject_name(&subject.build()).map_err(crypto)?;
        csr.set_pubkey(&key).map_err(crypto)?;
        csr.sign(&key, MessageDigest::sha256()).map_err(crypto)?;
        let pem = csr.build().to_pem().map_err(crypto)?;
        #[derive(Deserialize)]
        struct Response {
            ok: bool,
            certificate: String,
            ca: String,
        }
        let operation = async {
            let stream = transport
                .connect(&config.authority, ProxyConfig::Direct)
                .await?;
            let mut connection = Connection::new(stream);
            connection
                .send(&[
                    b"CERTIFICATE",
                    b"REQUEST",
                    claims.certificate_id.as_bytes(),
                    claims.enrollment_secret.as_bytes(),
                    &pem,
                ])
                .await?;
            let raw = connection
                .receive_limited(1 << 20, 64 << 10)
                .await?
                .bytes()?
                .ok_or(HomeError::NotFound)?;
            let response: Response = serde_json::from_slice(&raw)?;
            if !response.ok
                || response.certificate.trim().is_empty()
                || response.ca.trim().is_empty()
            {
                return Err(HomeError::Protocol(
                    "home certificate request failed".into(),
                ));
            }
            Ok::<_, HomeError>(response)
        };
        let response = tokio::select! {_=cancel.cancelled()=>return Err(HomeError::Cancelled),result=tokio::time::timeout(Duration::from_secs(30),operation)=>result.map_err(|_|HomeError::Timeout)??};
        verify_ca(response.ca.as_bytes(), &claims.ca_fingerprint)?;
        let leaf = X509::from_pem(response.certificate.as_bytes()).map_err(crypto)?;
        if !leaf.public_key().map_err(crypto)?.public_eq(&key) {
            return Err(HomeError::Protocol(
                "Home certificate does not match client key".into(),
            ));
        }
        runtime::atomic_write(&ca_path, response.ca.as_bytes()).map_err(runtime)?;
        runtime::atomic_write(&certificate_path, response.certificate.as_bytes())
            .map_err(runtime)?;
    }
    let ca = std::fs::read(&ca_path)?;
    verify_ca(&ca, &claims.ca_fingerprint)?;
    let roots = X509::stack_from_pem(&ca)
        .map_err(crypto)?
        .iter()
        .map(|certificate| certificate.to_der().map(Bytes::from))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(crypto)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        for path in [&certificate_path, &key_path, &ca_path] {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
        }
    }
    config.tls = Some(TlsConfig {
        server_name: Some(Arc::from(claims.ip.trim())),
        roots: RootStore::Explicit(roots.into()),
        identity: Some(ClientIdentity {
            certificate_chain_pem: Bytes::from(std::fs::read(certificate_path)?),
            private_key_pem: Bytes::from(std::fs::read(key_path)?),
        }),
        ..Default::default()
    });
    Ok(config)
}
