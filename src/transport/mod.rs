mod ws;
pub use ws::WebSocketUpgrade;

use std::{
    collections::HashMap,
    io,
    pin::Pin,
    sync::{Arc, LazyLock, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use axum::body::Body;
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode, Uri};
use thiserror::Error;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader, ReadBuf},
    net::TcpStream,
};
use tokio_btls::SslStream;
use wreq::tls::compress::{CertificateCompressor, Codec};
use wreq::{
    Client, Proxy,
    header::OrigHeaderMap,
    tls::{
        AlpnProtocol, ExtensionType, KeyShare, TlsOptions,
        session::LruTlsSessionCache,
        trust::{CertStore, Identity},
    },
};

#[derive(Debug)]
struct BrotliCertificates;
impl btls::ssl::CertificateCompressor for BrotliCertificates {
    const ALGORITHM: btls::ssl::CertificateCompressionAlgorithm =
        btls::ssl::CertificateCompressionAlgorithm::BROTLI;
    const CAN_COMPRESS: bool = true;
    const CAN_DECOMPRESS: bool = true;
    fn compress<W: io::Write>(&self, input: &[u8], output: &mut W) -> io::Result<()> {
        let mut reader = input;
        brotli::BrotliCompress(
            &mut reader,
            output,
            &brotli::enc::BrotliEncoderParams::default(),
        )
        .map(|_| ())
    }
    fn decompress<W: io::Write>(&self, input: &[u8], output: &mut W) -> io::Result<()> {
        let mut reader = input;
        brotli::BrotliDecompress(&mut reader, output)
    }
}
impl CertificateCompressor for BrotliCertificates {
    fn algorithm(&self) -> btls::ssl::CertificateCompressionAlgorithm {
        btls::ssl::CertificateCompressionAlgorithm::BROTLI
    }
    fn compress(&self) -> Codec {
        Codec::Pointer(|input, output| {
            let mut input = input;
            brotli::BrotliCompress(
                &mut input,
                &mut { output },
                &brotli::enc::BrotliEncoderParams::default(),
            )
            .map(|_| ())
        })
    }
    fn decompress(&self) -> Codec {
        Codec::Pointer(|input, output| {
            let mut input = input;
            brotli::BrotliDecompress(&mut input, &mut { output })
        })
    }
}
static CHROME_COMPRESSORS: [&'static dyn CertificateCompressor; 1] = [&BrotliCertificates];

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TransportProfile {
    Standard,
    Chrome133,
    ClaudeInference,
    ClaudeOAuth,
}

#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
pub enum ProxyConfig {
    #[default]
    Inherit,
    Direct,
    Explicit(Arc<str>),
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum ConnectionPool {
    Shared,
    Credential(Arc<str>),
    Disabled,
}

#[derive(Clone, Debug, Default, Eq, Hash, PartialEq)]
pub enum RootStore {
    #[default]
    System,
    Explicit(Arc<[Bytes]>),
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ClientIdentity {
    pub certificate_chain_pem: Bytes,
    pub private_key_pem: Bytes,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct TlsConfig {
    pub profile: TransportProfile,
    pub server_name: Option<Arc<str>>,
    pub roots: RootStore,
    pub identity: Option<ClientIdentity>,
    pub verify_hostname: bool,
    pub alpn: Option<Arc<[Bytes]>>,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            profile: TransportProfile::Standard,
            server_name: None,
            roots: RootStore::System,
            identity: None,
            verify_hostname: true,
            alpn: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct TransportConfig {
    pub request_timeout: Option<Duration>,
    pub connect_timeout: Option<Duration>,
    pub read_timeout: Option<Duration>,
    pub max_proxy_clients: usize,
}
impl Default for TransportConfig {
    fn default() -> Self {
        Self {
            request_timeout: None,
            connect_timeout: Some(Duration::from_secs(30)),
            read_timeout: None,
            max_proxy_clients: 64,
        }
    }
}

#[derive(Debug, Error)]
pub enum TransportError {
    #[error("invalid transport configuration: {0}")]
    Invalid(String),
    #[error("transport lock is poisoned")]
    Poisoned,
    #[error("transport request failed: {0}")]
    Request(#[from] wreq::Error),
    #[error("TLS setup failed: {0}")]
    Tls(#[from] btls::error::ErrorStack),
    #[error("TLS handshake failed: {0}")]
    Handshake(#[from] btls::ssl::Error),
    #[error("certificate loading failed: {0}")]
    Certificates(String),
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
}

pub struct TransportRequest {
    pub method: Method,
    pub uri: Uri,
    pub headers: HeaderMap,
    pub ordered_headers: Vec<String>,
    pub body: Bytes,
    pub profile: TransportProfile,
    pub proxy: ProxyConfig,
    pub tls: Option<TlsConfig>,
    pub pool: ConnectionPool,
    pub timeout: Option<Duration>,
}
pub struct TransportResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Body,
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct ClientKey {
    profile: TransportProfile,
    proxy: ProxyConfig,
    tls: Option<TlsConfig>,
    pool: ConnectionPool,
}
struct ClientEntry {
    client: Client,
    touched: u64,
}
pub struct Transport {
    config: TransportConfig,
    clients: Mutex<HashMap<ClientKey, ClientEntry>>,
    clock: Mutex<u64>,
}

impl Transport {
    pub fn new(config: TransportConfig) -> Result<Self, TransportError> {
        if config.max_proxy_clients == 0 {
            return Err(TransportError::Invalid(
                "max_proxy_clients must be positive".into(),
            ));
        }
        Ok(Self {
            config,
            clients: Mutex::new(HashMap::new()),
            clock: Mutex::new(0),
        })
    }

    pub async fn send(
        &self,
        request: TransportRequest,
    ) -> Result<TransportResponse, TransportError> {
        let profile = request
            .tls
            .as_ref()
            .map_or(request.profile, |tls| tls.profile);
        let key = ClientKey {
            profile,
            proxy: request.proxy,
            tls: request.tls,
            pool: request.pool,
        };
        let client = self.client(key)?;
        let mut ordered = OrigHeaderMap::new();
        for name in request.ordered_headers {
            ordered.insert(name);
        }
        let mut builder = client
            .request(request.method, request.uri)
            .headers(request.headers)
            .body(request.body);
        if !ordered.is_empty() {
            builder = builder.orig_headers(ordered);
        }
        let builder = if let Some(timeout) = request.timeout.or(self.config.request_timeout) {
            builder.timeout(timeout)
        } else {
            builder
        };
        let response = builder.send().await?;
        Ok(TransportResponse {
            status: response.status(),
            headers: response.headers().clone(),
            body: Body::from_stream(response.bytes_stream()),
        })
    }

    pub async fn connect(
        &self,
        authority: &str,
        proxy: ProxyConfig,
    ) -> Result<TransportStream, TransportError> {
        self.connect_stream(authority, &proxy).await
    }

    pub async fn connect_tls(
        &self,
        authority: &str,
        tls: TlsConfig,
        proxy: ProxyConfig,
    ) -> Result<TransportStream, TransportError> {
        let stream = self.connect_stream(authority, &proxy).await?;
        self.upgrade_tls(stream, tls).await
    }

    pub async fn upgrade_tls(
        &self,
        stream: TransportStream,
        tls: TlsConfig,
    ) -> Result<TransportStream, TransportError> {
        Ok(TransportStream::Tls(Box::new(
            self.upgrade_tls_io(stream, tls).await?,
        )))
    }

    pub async fn upgrade_tls_io<S>(
        &self,
        stream: S,
        tls: TlsConfig,
    ) -> Result<SslStream<S>, TransportError>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let server_name = tls
            .server_name
            .as_deref()
            .ok_or_else(|| TransportError::Invalid("TLS server_name is required".into()))?;
        let mut builder = btls::ssl::SslConnector::bare_builder(btls::ssl::SslMethod::tls())?;
        configure_raw_tls(&mut builder, &tls)?;
        let connector = builder.build();
        let mut configuration = connector.configure()?.verify_hostname(tls.verify_hostname);
        configuration.set_use_server_name_indication(true);
        configure_raw_ssl(&mut configuration, &tls)?;
        let ssl = configuration.into_ssl(server_name)?;
        let mut ssl_stream = SslStream::new(ssl, stream)?;
        Pin::new(&mut ssl_stream).connect().await?;
        Ok(ssl_stream)
    }

    async fn connect_stream(
        &self,
        authority: &str,
        proxy: &ProxyConfig,
    ) -> Result<TransportStream, TransportError> {
        match proxy {
            ProxyConfig::Direct => Ok(TransportStream::Tcp(self.connect_socket(authority).await?)),
            ProxyConfig::Inherit => match inherited_proxy() {
                Some(proxy) => self.connect_explicit(authority, &proxy).await,
                None => Ok(TransportStream::Tcp(self.connect_socket(authority).await?)),
            },
            ProxyConfig::Explicit(proxy) => self.connect_explicit(authority, proxy).await,
        }
    }

    async fn connect_socket(&self, address: &str) -> Result<TcpStream, TransportError> {
        let timeout = self.config.connect_timeout.unwrap_or(Duration::MAX);
        Ok(tokio::time::timeout(timeout, TcpStream::connect(address))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "connect timed out"))??)
    }

    async fn connect_explicit(
        &self,
        authority: &str,
        proxy: &str,
    ) -> Result<TransportStream, TransportError> {
        let proxy =
            url::Url::parse(proxy).map_err(|err| TransportError::Invalid(err.to_string()))?;
        match proxy.scheme() {
            "socks5" | "socks5h" => Ok(TransportStream::Tcp(
                self.connect_socks(authority, &proxy).await?,
            )),
            "http" | "https" => self.connect_http_tunnel(authority, proxy).await,
            scheme => Err(TransportError::Invalid(format!(
                "unsupported proxy scheme {scheme}"
            ))),
        }
    }

    async fn connect_http_tunnel(
        &self,
        authority: &str,
        proxy: url::Url,
    ) -> Result<TransportStream, TransportError> {
        let host = proxy
            .host_str()
            .ok_or_else(|| TransportError::Invalid("proxy URL has no host".into()))?;
        let port = proxy
            .port_or_known_default()
            .ok_or_else(|| TransportError::Invalid("proxy URL has no port".into()))?;
        let mut stream =
            TransportStream::Tcp(self.connect_socket(&format_authority(host, port)).await?);
        if proxy.scheme() == "https" {
            stream = self
                .upgrade_tls(
                    stream,
                    TlsConfig {
                        server_name: Some(Arc::from(host)),
                        alpn: Some(Arc::from([Bytes::from_static(b"http/1.1")])),
                        ..TlsConfig::default()
                    },
                )
                .await?;
        }
        let mut request = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
        if !proxy.username().is_empty() {
            use base64::{Engine, engine::general_purpose::STANDARD};
            request.push_str(&format!(
                "Proxy-Authorization: Basic {}\r\n",
                STANDARD.encode(format!(
                    "{}:{}",
                    proxy.username(),
                    proxy.password().unwrap_or_default()
                ))
            ));
        }
        request.push_str("\r\n");
        stream.write_all(request.as_bytes()).await?;
        // Read only through the header delimiter: BufReader::into_inner loses
        // already-buffered tunnel bytes when the proxy coalesces its response.
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            if header.len() >= 64 * 1024 {
                return Err(TransportError::Invalid(
                    "proxy CONNECT response headers exceed 64 KiB".into(),
                ));
            }
            header.push(stream.read_u8().await?);
        }
        let status = std::str::from_utf8(&header)
            .ok()
            .and_then(|header| header.lines().next())
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|value| value.parse::<u16>().ok());
        if !status.is_some_and(|status| (200..300).contains(&status)) {
            return Err(TransportError::Invalid(format!(
                "proxy CONNECT failed with status {status:?}"
            )));
        }
        Ok(stream)
    }

    async fn connect_socks(
        &self,
        authority: &str,
        proxy: &url::Url,
    ) -> Result<TcpStream, TransportError> {
        let host = proxy
            .host_str()
            .ok_or_else(|| TransportError::Invalid("proxy URL has no host".into()))?;
        let port = proxy
            .port_or_known_default()
            .ok_or_else(|| TransportError::Invalid("proxy URL has no port".into()))?;
        let mut stream = self.connect_socket(&format_authority(host, port)).await?;
        let auth = !proxy.username().is_empty();
        stream
            .write_all(if auth { &[5, 2, 0, 2] } else { &[5, 1, 0] })
            .await?;
        let mut selected = [0; 2];
        stream.read_exact(&mut selected).await?;
        match selected {
            [5, 0] => (),
            [5, 2] if auth => {
                let user = proxy.username().as_bytes();
                let pass = proxy.password().unwrap_or_default().as_bytes();
                if user.len() > 255 || pass.len() > 255 {
                    return Err(TransportError::Invalid(
                        "SOCKS credentials exceed 255 bytes".into(),
                    ));
                }
                let mut request = vec![1, user.len() as u8];
                request.extend_from_slice(user);
                request.push(pass.len() as u8);
                request.extend_from_slice(pass);
                stream.write_all(&request).await?;
                let mut reply = [0; 2];
                stream.read_exact(&mut reply).await?;
                if reply != [1, 0] {
                    return Err(TransportError::Invalid(
                        "SOCKS authentication failed".into(),
                    ));
                }
            }
            _ => {
                return Err(TransportError::Invalid(
                    "SOCKS proxy rejected authentication methods".into(),
                ));
            }
        }
        let target = authority
            .parse::<http::uri::Authority>()
            .map_err(|err| TransportError::Invalid(err.to_string()))?;
        let host = target.host();
        let port = target.port_u16().ok_or_else(|| {
            TransportError::Invalid("SOCKS target authority requires a port".into())
        })?;
        let mut request = vec![5, 1, 0];
        if let Ok(ip) = host.parse::<std::net::IpAddr>() {
            match ip {
                std::net::IpAddr::V4(ip) => {
                    request.push(1);
                    request.extend_from_slice(&ip.octets());
                }
                std::net::IpAddr::V6(ip) => {
                    request.push(4);
                    request.extend_from_slice(&ip.octets());
                }
            }
        } else if proxy.scheme() == "socks5h" {
            if host.len() > 255 {
                return Err(TransportError::Invalid(
                    "SOCKS target hostname exceeds 255 bytes".into(),
                ));
            }
            request.extend_from_slice(&[3, host.len() as u8]);
            request.extend_from_slice(host.as_bytes());
        } else {
            let ip = tokio::net::lookup_host(format_authority(host, port))
                .await?
                .next()
                .ok_or_else(|| TransportError::Invalid("SOCKS target did not resolve".into()))?
                .ip();
            match ip {
                std::net::IpAddr::V4(ip) => {
                    request.push(1);
                    request.extend_from_slice(&ip.octets());
                }
                std::net::IpAddr::V6(ip) => {
                    request.push(4);
                    request.extend_from_slice(&ip.octets());
                }
            }
        }
        request.extend_from_slice(&port.to_be_bytes());
        stream.write_all(&request).await?;
        let mut reply = [0; 4];
        stream.read_exact(&mut reply).await?;
        if reply[0] != 5 || reply[1] != 0 {
            return Err(TransportError::Invalid(format!(
                "SOCKS connect failed with code {}",
                reply[1]
            )));
        }
        let len = match reply[3] {
            1 => 4,
            4 => 16,
            3 => {
                let mut n = [0];
                stream.read_exact(&mut n).await?;
                n[0] as usize
            }
            _ => {
                return Err(TransportError::Invalid(
                    "SOCKS proxy returned invalid address type".into(),
                ));
            }
        };
        let mut discard = vec![0; len + 2];
        stream.read_exact(&mut discard).await?;
        Ok(stream)
    }

    fn client(&self, key: ClientKey) -> Result<Client, TransportError> {
        let mut clients = self.clients.lock().map_err(|_| TransportError::Poisoned)?;
        let mut clock = self.clock.lock().map_err(|_| TransportError::Poisoned)?;
        *clock = clock.wrapping_add(1);
        let touched = *clock;
        if let Some(entry) = clients.get_mut(&key) {
            entry.touched = touched;
            return Ok(entry.client.clone());
        }
        let client = make_client(&self.config, &key)?;
        if clients.len() >= self.config.max_proxy_clients
            && let Some(oldest) = clients
                .iter()
                .min_by_key(|(_, entry)| entry.touched)
                .map(|(key, _)| key.clone())
        {
            clients.remove(&oldest);
        }
        clients.insert(
            key,
            ClientEntry {
                client: client.clone(),
                touched,
            },
        );
        Ok(client)
    }
}

fn make_client(config: &TransportConfig, key: &ClientKey) -> Result<Client, TransportError> {
    let mut builder = Client::builder()
        .redirect(wreq::redirect::Policy::none())
        .retry(wreq::retry::Policy::never())
        .tls_cert_store(cert_store(
            &key.tls
                .as_ref()
                .map_or(RootStore::System, |tls| tls.roots.clone()),
        )?);
    if let Some(timeout) = config.connect_timeout {
        builder = builder.connect_timeout(timeout);
    }
    if let Some(timeout) = config.read_timeout {
        builder = builder.read_timeout(timeout);
    }
    match &key.proxy {
        ProxyConfig::Inherit => (),
        ProxyConfig::Direct => builder = builder.no_proxy(),
        ProxyConfig::Explicit(proxy) => {
            builder = builder.proxy(
                Proxy::all(proxy.as_ref())
                    .map_err(|err| TransportError::Invalid(err.to_string()))?,
            )
        }
    }
    if let Some(tls) = &key.tls {
        builder = builder.tls_cert_store(cert_store(&tls.roots)?);
        if let Some(identity) = &tls.identity {
            builder = builder.tls_identity(Identity::from_pkcs8_pem(
                &identity.certificate_chain_pem,
                &identity.private_key_pem,
            )?);
        }
        builder = builder
            .tls_cert_verification(true)
            .tls_verify_hostname(tls.verify_hostname);
    }
    let mut options = profile_options(key.profile);
    if matches!(key.pool, ConnectionPool::Disabled)
        || matches!(
            key.profile,
            TransportProfile::Chrome133
                | TransportProfile::ClaudeInference
                | TransportProfile::ClaudeOAuth
        )
    {
        builder = builder.pool_max_idle_per_host(0);
    }
    if matches!(
        key.profile,
        TransportProfile::ClaudeInference | TransportProfile::ClaudeOAuth
    ) {
        options = options.pre_shared_key(true);
        builder = builder.tls_session_cache(Arc::new(LruTlsSessionCache::new(
            if key.profile == TransportProfile::ClaudeInference {
                32
            } else {
                8
            },
        )));
    }
    if matches!(key.pool, ConnectionPool::Credential(_)) {
        builder = builder.pool_max_idle_per_host(8);
    }
    builder
        .tls_options(options.build())
        .build()
        .map_err(TransportError::Request)
}

fn profile_options(profile: TransportProfile) -> wreq::tls::TlsOptionsBuilder {
    use wreq::tls::{AlpsProtocol, TlsOptions, TlsVersion};
    let options = TlsOptions::builder();
    match profile {
        TransportProfile::Standard => options,
        TransportProfile::ClaudeInference => options
            .alpn_protocols([AlpnProtocol::HTTP1])
            .min_tls_version(TlsVersion::TLS_1_2)
            .max_tls_version(TlsVersion::TLS_1_3)
            .cipher_list(CLAUDE_CIPHERS)
            .preserve_tls13_cipher_list(true)
            .curves_list("X25519:P-256:P-384")
            .sigalgs_list(CLAUDE_SIGALGS)
            .session_ticket(true)
            .psk_dhe_ke(true)
            .enable_ocsp_stapling(true)
            .enable_signed_cert_timestamps(true)
            .extension_permutation(claude_extension_order()),
        TransportProfile::ClaudeOAuth => options
            .alpn_protocols(std::iter::empty::<AlpnProtocol>())
            .min_tls_version(TlsVersion::TLS_1_2)
            .max_tls_version(TlsVersion::TLS_1_3)
            .cipher_list(CLAUDE_CIPHERS)
            .preserve_tls13_cipher_list(true)
            .curves_list("X25519:P-256:P-384")
            .sigalgs_list(CLAUDE_SIGALGS)
            .session_ticket(true)
            .psk_dhe_ke(true)
            .extension_permutation(claude_oauth_extension_order()),
        TransportProfile::Chrome133 => options
            .alpn_protocols([AlpnProtocol::HTTP2, AlpnProtocol::HTTP1])
            .min_tls_version(TlsVersion::TLS_1_2)
            .max_tls_version(TlsVersion::TLS_1_3)
            .grease_enabled(true)
            .permute_extensions(true)
            .enable_ech_grease(true)
            .alps_protocols([AlpsProtocol::HTTP2])
            .alps_use_new_codepoint(true)
            .key_shares(&CHROME_KEY_SHARES[..])
            .curves_list("X25519MLKEM768:X25519:P-256:P-384")
            .cipher_list(CHROME_CIPHERS)
            .preserve_tls13_cipher_list(true)
            .certificate_compressors(&CHROME_COMPRESSORS[..])
            .enable_ocsp_stapling(true)
            .enable_signed_cert_timestamps(true),
    }
}

const CLAUDE_CIPHERS: &str = "TLS_AES_128_GCM_SHA256:TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256:ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256:ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:ECDHE-ECDSA-CHACHA20-POLY1305:ECDHE-RSA-CHACHA20-POLY1305:ECDHE-ECDSA-AES128-SHA:ECDHE-RSA-AES128-SHA:ECDHE-ECDSA-AES256-SHA:ECDHE-RSA-AES256-SHA:AES128-GCM-SHA256:AES256-GCM-SHA384:AES128-SHA:AES256-SHA";
static CHROME_KEY_SHARES: [KeyShare; 2] = [KeyShare::X25519_MLKEM768, KeyShare::X25519];
const CHROME_CIPHERS: &str = "TLS_AES_128_GCM_SHA256:TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256:ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256:ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:ECDHE-ECDSA-CHACHA20-POLY1305:ECDHE-RSA-CHACHA20-POLY1305:ECDHE-RSA-AES128-SHA:ECDHE-RSA-AES256-SHA:AES128-GCM-SHA256:AES256-GCM-SHA384:AES128-SHA:AES256-SHA";
const CLAUDE_SIGALGS: &str = "ecdsa_secp256r1_sha256:rsa_pss_rsae_sha256:rsa_pkcs1_sha256:ecdsa_secp384r1_sha384:rsa_pss_rsae_sha384:rsa_pkcs1_sha384:rsa_pss_rsae_sha512:rsa_pkcs1_sha512:rsa_pkcs1_sha1";
fn claude_extension_order() -> Vec<ExtensionType> {
    Vec::from(
        [0, 23, 65281, 10, 11, 35, 16, 5, 13, 18, 51, 45, 43, 21, 41].map(ExtensionType::from),
    )
}
fn claude_oauth_extension_order() -> Vec<ExtensionType> {
    Vec::from([0, 23, 65281, 10, 11, 35, 13, 51, 45, 43, 41].map(ExtensionType::from))
}

fn cert_store(roots: &RootStore) -> Result<CertStore, TransportError> {
    let roots = match roots {
        RootStore::System => system_roots()?,
        RootStore::Explicit(roots) => roots.to_vec(),
    };
    CertStore::from_der_certs(roots.iter().map(Bytes::as_ref)).map_err(TransportError::Request)
}
static NATIVE_ROOTS: LazyLock<Result<Vec<Bytes>, String>> = LazyLock::new(|| {
    let loaded = rustls_native_certs::load_native_certs();
    if loaded.certs.is_empty() {
        return Err(format!(
            "no platform certificates loaded: {}",
            loaded
                .errors
                .into_iter()
                .map(|err| err.to_string())
                .collect::<Vec<_>>()
                .join("; ")
        ));
    }
    Ok(loaded
        .certs
        .into_iter()
        .map(|cert| Bytes::copy_from_slice(cert.as_ref()))
        .collect())
});
fn system_roots() -> Result<Vec<Bytes>, TransportError> {
    NATIVE_ROOTS
        .as_ref()
        .map(Clone::clone)
        .map_err(|err| TransportError::Certificates(err.clone()))
}

fn configure_raw_tls(
    builder: &mut btls::ssl::SslConnectorBuilder,
    tls: &TlsConfig,
) -> Result<(), TransportError> {
    use btls::{pkey::PKey, ssl::SslVerifyMode, x509::X509};
    let roots = match &tls.roots {
        RootStore::System => system_roots()?,
        RootStore::Explicit(roots) => roots.to_vec(),
    };
    for root in roots {
        builder.cert_store_mut().add_cert(X509::from_der(&root)?)?;
    }
    builder.set_verify(SslVerifyMode::PEER);
    let options = profile_options(tls.profile).build();
    if tls.profile != TransportProfile::Standard {
        builder.set_min_proto_version(Some(btls::ssl::SslVersion::TLS1_2))?;
        builder.set_max_proto_version(Some(btls::ssl::SslVersion::TLS1_3))?;
    }
    if tls.profile == TransportProfile::Chrome133 {
        builder.add_certificate_compression_algorithm(BrotliCertificates)?;
    }
    if let Some(ciphers) = options.cipher_list.as_deref() {
        builder.set_preserve_tls13_cipher_list(options.preserve_tls13_cipher_list.unwrap_or(false));
        builder.set_cipher_list(ciphers)?;
    }
    if let Some(curves) = options.curves_list.as_deref() {
        builder.set_curves_list(curves)?;
    }
    if let Some(sigalgs) = options.sigalgs_list.as_deref() {
        builder.set_sigalgs_list(sigalgs)?;
    }
    if let Some(order) = options.extension_permutation.as_deref() {
        builder.set_extension_permutation(order)?;
    }
    if let Some(enabled) = options.grease_enabled {
        builder.set_grease_enabled(enabled);
    }
    if let Some(enabled) = options.permute_extensions {
        builder.set_permute_extensions(enabled);
    }
    if options.enable_ocsp_stapling {
        builder.enable_ocsp_stapling();
    }
    if options.enable_signed_cert_timestamps {
        builder.enable_signed_cert_timestamps();
    }
    if let Some(identity) = &tls.identity {
        let chain = X509::stack_from_pem(&identity.certificate_chain_pem)?;
        let leaf = chain
            .first()
            .ok_or_else(|| TransportError::Invalid("client certificate chain is empty".into()))?;
        builder.set_certificate(leaf)?;
        for cert in chain.iter().skip(1) {
            builder.add_extra_chain_cert(cert.clone())?;
        }
        let key = PKey::private_key_from_pem(&identity.private_key_pem)?;
        builder.set_private_key(&key)?;
        builder.check_private_key()?;
    }
    Ok(())
}
fn configure_raw_ssl(
    ssl: &mut btls::ssl::ConnectConfiguration,
    tls: &TlsConfig,
) -> Result<(), TransportError> {
    let options = profile_options(tls.profile).build();
    ssl.set_enable_ech_grease(options.enable_ech_grease);
    let shares = options.key_shares.as_deref().unwrap_or(&[]);
    if !shares.is_empty() {
        ssl.set_client_key_shares(shares)?;
    }
    let protocols: Vec<Bytes> = tls
        .alpn
        .as_ref()
        .map(|alpn| alpn.to_vec())
        .unwrap_or_else(|| match tls.profile {
            TransportProfile::ClaudeOAuth | TransportProfile::Standard => vec![],
            TransportProfile::ClaudeInference => vec![Bytes::from_static(b"http/1.1")],
            TransportProfile::Chrome133 => {
                vec![Bytes::from_static(b"h2"), Bytes::from_static(b"http/1.1")]
            }
        });
    if !protocols.is_empty() {
        let mut encoded = Vec::new();
        for protocol in protocols {
            if protocol.len() > 255 {
                return Err(TransportError::Invalid(
                    "ALPN identifier exceeds 255 bytes".into(),
                ));
            }
            encoded.push(protocol.len() as u8);
            encoded.extend_from_slice(&protocol);
        }
        ssl.set_alpn_protos(&encoded)?;
    }
    if tls.profile == TransportProfile::Chrome133 {
        ssl.set_alps_use_new_codepoint(true);
        ssl.add_application_settings(b"h2")?;
    }
    Ok(())
}

pub enum TransportStream {
    Tcp(TcpStream),
    Tls(Box<SslStream<TransportStream>>),
}
impl TransportStream {
    pub fn is_tls(&self) -> bool {
        matches!(self, Self::Tls(_))
    }
    pub fn into_tcp(self) -> Result<TcpStream, Self> {
        if let Self::Tcp(stream) = self {
            Ok(stream)
        } else {
            Err(self)
        }
    }
}
impl AsyncRead for TransportStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Tcp(stream) => Pin::new(stream).poll_read(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_read(cx, buf),
        }
    }
}
impl AsyncWrite for TransportStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            Self::Tcp(stream) => Pin::new(stream).poll_write(cx, buf),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_write(cx, buf),
        }
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Tcp(stream) => Pin::new(stream).poll_flush(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_flush(cx),
        }
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            Self::Tcp(stream) => Pin::new(stream).poll_shutdown(cx),
            Self::Tls(stream) => Pin::new(stream.as_mut()).poll_shutdown(cx),
        }
    }
}

fn inherited_proxy() -> Option<String> {
    [
        "https_proxy",
        "HTTPS_PROXY",
        "all_proxy",
        "ALL_PROXY",
        "http_proxy",
        "HTTP_PROXY",
    ]
    .into_iter()
    .find_map(|key| std::env::var(key).ok().filter(|value| !value.is_empty()))
}
fn format_authority(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

pub fn request_from_prepared(
    request: &crate::core::PreparedRequest,
    profile: TransportProfile,
    proxy: ProxyConfig,
    pool: ConnectionPool,
    ordered_headers: Vec<String>,
) -> TransportRequest {
    TransportRequest {
        method: request.method.clone(),
        uri: request
            .url
            .as_str()
            .parse()
            .expect("prepared URL is a valid URI"),
        headers: request.headers.clone(),
        ordered_headers,
        body: request.body.clone(),
        profile,
        proxy,
        tls: None,
        pool,
        timeout: None,
    }
}
