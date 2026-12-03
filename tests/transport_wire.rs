use bytes::Bytes;
use oxyproxy_api::transport::{
    ConnectionPool, ProxyConfig, RootStore, TlsConfig, Transport, TransportConfig,
    TransportProfile, TransportRequest,
};
use std::{collections::BTreeMap, pin::Pin, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn hello(record: &[u8]) -> (Vec<u16>, Vec<(u16, Vec<u8>)>) {
    assert_eq!(&record[..3], &[22, 3, 1]);
    assert_eq!(record[5], 1);
    let mut pos = 43;
    pos += 1 + usize::from(record[pos]);
    let count = usize::from(u16::from_be_bytes([record[pos], record[pos + 1]]));
    pos += 2;
    let ciphers = record[pos..pos + count]
        .chunks_exact(2)
        .map(|p| u16::from_be_bytes([p[0], p[1]]))
        .collect();
    pos += count;
    pos += 1 + usize::from(record[pos]);
    let length = usize::from(u16::from_be_bytes([record[pos], record[pos + 1]]));
    pos += 2;
    let end = pos + length;
    assert_eq!(end, record.len());
    let mut extensions = Vec::new();
    while pos < end {
        let id = u16::from_be_bytes([record[pos], record[pos + 1]]);
        let len = usize::from(u16::from_be_bytes([record[pos + 2], record[pos + 3]]));
        pos += 4;
        let mut value = record[pos..pos + len].to_vec();
        // Public keys are entropy, not a fingerprint; retain group IDs and lengths.
        if id == 51 {
            let mut k = 2;
            while k < value.len() {
                let len = usize::from(u16::from_be_bytes([value[k + 2], value[k + 3]]));
                value[k + 4..k + 4 + len].fill(0);
                k += 4 + len;
            }
        }
        extensions.push((id, value));
        pos += len;
    }
    (ciphers, extensions)
}

async fn capture(profile: TransportProfile) -> Vec<u8> {
    let (client, mut peer) = tokio::io::duplex(16 * 1024);
    let task = tokio::spawn(async move {
        Transport::new(TransportConfig::default())
            .unwrap()
            .upgrade_tls_io(
                client,
                TlsConfig {
                    profile,
                    roots: RootStore::Explicit(Arc::from([])),
                    verify_hostname: false,
                    server_name: Some(Arc::from("api.anthropic.com")),
                    ..TlsConfig::default()
                },
            )
            .await
    });
    let mut record = vec![0; 5];
    peer.read_exact(&mut record).await.unwrap();
    let len = usize::from(u16::from_be_bytes([record[3], record[4]]));
    record.resize(5 + len, 0);
    peer.read_exact(&mut record[5..]).await.unwrap();
    drop(peer);
    assert!(task.await.unwrap().is_err());
    record
}

#[tokio::test]
async fn claude_client_hello_matches_actual_go_capture() {
    for (profile, oracle) in [
        (
            TransportProfile::ClaudeInference,
            include_bytes!("fixtures/transport/claude-inference.hello").as_slice(),
        ),
        (
            TransportProfile::ClaudeOAuth,
            include_bytes!("fixtures/transport/claude-oauth.hello").as_slice(),
        ),
    ] {
        let record = capture(profile).await;
        assert_eq!(record.len(), oracle.len(), "{profile:?} ClientHello length");
        assert_eq!(
            hello(&record),
            hello(oracle),
            "{profile:?} cipher/extension payload/order"
        );
    }
}

#[tokio::test]
async fn chrome_advertises_brotli_hybrid_key_share_and_alpn() {
    let (_, extensions) = hello(&capture(TransportProfile::Chrome133).await);
    let map: BTreeMap<_, _> = extensions.into_iter().collect();
    assert_eq!(map.get(&27).unwrap(), &[2, 0, 2]);
    assert_eq!(map.get(&16).unwrap(), b"\0\x0c\x02h2\x08http/1.1");
    assert!(map.contains_key(&17613));
    assert!(map.contains_key(&65037));
    let shares = map.get(&51).unwrap();
    let mut position = 2;
    let mut hybrid = false;
    while position < shares.len() {
        let group = u16::from_be_bytes([shares[position], shares[position + 1]]);
        hybrid |= group == 0x11ec;
        position += 4 + usize::from(u16::from_be_bytes([
            shares[position + 2],
            shares[position + 3],
        ]));
    }
    assert!(hybrid);
}

#[tokio::test]
async fn h1_preserves_explicit_case_order_duplicate_values_and_body() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut raw = Vec::new();
        loop {
            let byte = socket.read_u8().await.unwrap();
            raw.push(byte);
            if raw.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        let mut body = [0; 4];
        socket.read_exact(&mut body).await.unwrap();
        assert_eq!(&body, b"body");
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
        String::from_utf8(raw).unwrap()
    });
    let mut headers = http::HeaderMap::new();
    headers.insert("x-last", "last".parse().unwrap());
    headers.append("x-first", "one".parse().unwrap());
    headers.append("x-first", "two".parse().unwrap());
    let response = Transport::new(TransportConfig::default())
        .unwrap()
        .send(TransportRequest {
            method: http::Method::POST,
            uri: format!("http://{addr}/wire").parse().unwrap(),
            headers,
            ordered_headers: vec![
                "X-First".into(),
                "Host".into(),
                "Content-Length".into(),
                "X-Last".into(),
            ],
            body: Bytes::from_static(b"body"),
            profile: TransportProfile::Standard,
            proxy: ProxyConfig::Direct,
            tls: None,
            pool: ConnectionPool::Disabled,
            timeout: None,
        })
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    let raw = peer.await.unwrap();
    let first = raw.find("X-First: one").unwrap();
    assert!(first < raw.find("X-First: two").unwrap());
    assert!(first < raw.find("Host:").unwrap());
    assert!(raw.find("Host:").unwrap() < raw.find("Content-Length:").unwrap());
    assert!(raw.find("Content-Length:").unwrap() < raw.find("X-Last:").unwrap());
}

#[tokio::test]
async fn connect_proxy_preserves_tunnel_bytes() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
        }
        assert!(
            request.starts_with(b"CONNECT example.com:443 HTTP/1.1\r\nHost: example.com:443\r\n")
        );
        stream
            .write_all(b"HTTP/1.1 200 Connection established\r\n\r\nhello")
            .await
            .unwrap();
    });
    let transport = Transport::new(TransportConfig::default()).unwrap();
    let mut stream = transport
        .connect(
            "example.com:443",
            ProxyConfig::Explicit(Arc::from(format!("http://{addr}"))),
        )
        .await
        .unwrap();
    let mut bytes = [0; 5];
    stream.read_exact(&mut bytes).await.unwrap();
    assert_eq!(&bytes, b"hello");
    peer.await.unwrap();
}

#[tokio::test]
async fn real_tls_finished_and_session_resumption() {
    use btls::{
        asn1::Asn1Time,
        bn::BigNum,
        hash::MessageDigest,
        pkey::PKey,
        rsa::Rsa,
        ssl::{Ssl, SslAcceptor, SslMethod, SslVersion},
        x509::{
            X509, X509NameBuilder,
            extension::{BasicConstraints, SubjectAlternativeName},
        },
    };
    use http_body_util::BodyExt;
    let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_text("CN", "localhost").unwrap();
    let name = name.build();
    let mut cert = X509::builder().unwrap();
    cert.set_version(2).unwrap();
    cert.set_serial_number(&BigNum::from_u32(1).unwrap().to_asn1_integer().unwrap())
        .unwrap();
    cert.set_subject_name(&name).unwrap();
    cert.set_issuer_name(&name).unwrap();
    cert.set_pubkey(&key).unwrap();
    cert.set_not_before(&Asn1Time::days_from_now(0).unwrap())
        .unwrap();
    cert.set_not_after(&Asn1Time::days_from_now(1).unwrap())
        .unwrap();
    cert.append_extension(&BasicConstraints::new().critical().ca().build().unwrap())
        .unwrap();
    let san = SubjectAlternativeName::new()
        .dns("localhost")
        .build(&cert.x509v3_context(None, None))
        .unwrap();
    cert.append_extension(&san).unwrap();
    cert.sign(&key, MessageDigest::sha256()).unwrap();
    let cert = cert.build();
    let mut acceptor = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls()).unwrap();
    acceptor.set_private_key(&key).unwrap();
    acceptor.set_certificate(&cert).unwrap();
    acceptor
        .set_min_proto_version(Some(SslVersion::TLS1_3))
        .unwrap();
    acceptor
        .set_max_proto_version(Some(SslVersion::TLS1_3))
        .unwrap();
    let acceptor = acceptor.build();
    for profile in [
        TransportProfile::Standard,
        TransportProfile::ClaudeInference,
        TransportProfile::ClaudeOAuth,
        TransportProfile::Chrome133,
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let acceptor = acceptor.clone();
        let peer = tokio::spawn(async move {
            let mut resumed = Vec::new();
            for _ in 0..2 {
                let (socket, _) = listener.accept().await.unwrap();
                let ssl = Ssl::new(acceptor.context()).unwrap();
                let mut socket = tokio_btls::SslStream::new(ssl, socket).unwrap();
                Pin::new(&mut socket).accept().await.unwrap();
                resumed.push(socket.ssl().session_reused());
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                    )
                    .await
                    .unwrap();
                socket.shutdown().await.unwrap();
            }
            resumed
        });
        let transport = Transport::new(TransportConfig::default()).unwrap();
        for _ in 0..2 {
            let response = transport
                .send(TransportRequest {
                    method: http::Method::GET,
                    uri: format!("https://localhost:{port}/").parse().unwrap(),
                    headers: http::HeaderMap::new(),
                    ordered_headers: vec![],
                    body: Bytes::new(),
                    profile,
                    proxy: ProxyConfig::Direct,
                    tls: Some(TlsConfig {
                        profile,
                        roots: RootStore::Explicit(Arc::from([Bytes::from(
                            cert.to_der().unwrap(),
                        )])),
                        ..TlsConfig::default()
                    }),
                    pool: ConnectionPool::Disabled,
                    timeout: None,
                })
                .await
                .unwrap();
            assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok");
        }
        let resumed = peer.await.unwrap();
        assert!(!resumed[0]);
        if matches!(
            profile,
            TransportProfile::ClaudeInference | TransportProfile::ClaudeOAuth
        ) {
            assert!(resumed[1], "{profile:?} did not resume");
        }
        if profile == TransportProfile::Chrome133 {
            assert!(!resumed[1], "Chrome must not cache sessions");
        }
    }
}
