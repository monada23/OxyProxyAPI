use bytes::Bytes;
use oxyproxy_api::transport::{
    ConnectionPool, ProxyConfig, RootStore, TlsConfig, Transport, TransportConfig,
    TransportProfile, TransportRequest,
};
use std::{collections::BTreeMap, pin::Pin, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[tokio::test]
async fn explicit_direct_keywords_bypass_proxy_parsing_for_http_and_raw_connections() {
    let transport = Transport::new(TransportConfig::default()).unwrap();
    for keyword in ["direct", " NoNe "] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            assert!(request.starts_with(b"GET /direct HTTP/1.1\r\n"));
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
        });
        let response = transport
            .send(TransportRequest {
                method: http::Method::GET,
                uri: format!("http://{address}/direct").parse().unwrap(),
                headers: http::HeaderMap::new(),
                ordered_headers: vec![],
                body: Bytes::new(),
                profile: TransportProfile::Standard,
                proxy: ProxyConfig::Explicit(Arc::from(keyword)),
                tls: None,
                pool: ConnectionPool::Disabled,
                timeout: None,
            })
            .await
            .unwrap();
        assert_eq!(response.status, http::StatusCode::OK);
        server.await.unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let authority = listener.local_addr().unwrap().to_string();
        let (connection, accepted) = tokio::join!(
            transport.connect(&authority, ProxyConfig::Explicit(Arc::from(keyword))),
            listener.accept(),
        );
        connection.unwrap();
        accepted.unwrap();
    }
}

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

async fn capture_wreq(profile: TransportProfile, tls: Option<TlsConfig>) -> Vec<u8> {
    let transport = Transport::new(TransportConfig::default()).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut connect = Vec::new();
        while !connect.ends_with(b"\r\n\r\n") {
            connect.push(socket.read_u8().await.unwrap());
        }
        socket
            .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
            .await
            .unwrap();
        let mut record = vec![0; 5];
        socket.read_exact(&mut record).await.unwrap();
        let len = usize::from(u16::from_be_bytes([record[3], record[4]]));
        record.resize(5 + len, 0);
        socket.read_exact(&mut record[5..]).await.unwrap();
        record
    });
    let request = transport.send(TransportRequest {
        method: http::Method::GET,
        uri: "https://api.anthropic.com/".parse().unwrap(),
        headers: http::HeaderMap::new(),
        ordered_headers: vec![],
        body: Bytes::new(),
        profile,
        proxy: ProxyConfig::Explicit(Arc::from(format!("http://127.0.0.1:{port}"))),
        tls,
        pool: ConnectionPool::Disabled,
        timeout: None,
    });
    let (result, record) = tokio::join!(request, peer);
    assert!(result.is_err());
    record.unwrap()
}

fn chrome_fingerprint(record: &[u8]) -> (Vec<u16>, Vec<(u16, Vec<u8>)>) {
    fn grease(id: u16) -> bool {
        id & 0x0f0f == 0x0a0a && id >> 8 == id & 0xff
    }
    let (mut ciphers, mut extensions) = hello(record);
    ciphers.retain(|id| !grease(*id));
    extensions.retain(|(id, _)| !grease(*id));
    for (id, value) in &mut extensions {
        if matches!(*id, 10 | 43 | 51) {
            let mut pos = if *id == 43 { 1 } else { 2 };
            while pos + 1 < value.len() {
                let group = u16::from_be_bytes([value[pos], value[pos + 1]]);
                if grease(group) {
                    value[pos..pos + 2].copy_from_slice(&0x0a0au16.to_be_bytes());
                }
                if *id == 51 {
                    pos += 4 + usize::from(u16::from_be_bytes([value[pos + 2], value[pos + 3]]));
                } else {
                    pos += 2;
                }
            }
        }
        if *id == 65037 {
            // Go's BoringGREASEECH chooses these four ciphertext lengths randomly.
            assert_eq!(value[0], 0);
            let enc_len = usize::from(u16::from_be_bytes([value[6], value[7]]));
            assert_eq!(enc_len, 32);
            let payload_start = 10 + enc_len;
            let payload_len = usize::from(u16::from_be_bytes([
                value[payload_start - 2],
                value[payload_start - 1],
            ]));
            assert!(matches!(payload_len, 144 | 176 | 208 | 240));
            assert_eq!(value.len(), payload_start + payload_len);
            value[5] = 0;
            value[8..payload_start - 2].fill(0);
            value.truncate(payload_start);
            value[payload_start - 2..].fill(0);
        }
    }
    extensions.sort_by_key(|(id, _)| *id);
    (ciphers, extensions)
}

#[tokio::test]
async fn chrome_complete_raw_and_wreq_client_hello_matches_go() {
    let oracle = chrome_fingerprint(include_bytes!("fixtures/transport/chrome133.hello"));
    assert_eq!(
        chrome_fingerprint(&capture(TransportProfile::Chrome133).await),
        oracle
    );
    assert_eq!(
        chrome_fingerprint(&capture_wreq(TransportProfile::Chrome133, None).await),
        oracle
    );
}

#[tokio::test]
async fn claude_client_hello_matches_actual_go_capture() {
    for (profile, oracle) in [
        (
            TransportProfile::Standard,
            include_bytes!("fixtures/transport/standard.hello").as_slice(),
        ),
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
        let request_record = capture_wreq(profile, None).await;
        assert_eq!(
            hello(&request_record),
            hello(oracle),
            "{profile:?} actual wreq cipher/extension payload/order"
        );
    }
}

#[tokio::test]
async fn explicit_alpn_override_matches_requested_wire_protocols() {
    let cases: &[(&[&[u8]], Option<&[u8]>)] = &[
        (&[], None),
        (&[b"http/1.1"], Some(b"\0\x09\x08http/1.1")),
        (&[b"h2"], Some(b"\0\x03\x02h2")),
        (&[b"http/1.1", b"h2"], Some(b"\0\x0c\x08http/1.1\x02h2")),
        (&[b"h3", b"h2"], Some(b"\0\x06\x02h3\x02h2")),
        (&[b"h2", b"h2"], Some(b"\0\x06\x02h2\x02h2")),
        (
            &[b"\xff\0", b"http/1.1"],
            Some(b"\0\x0c\x02\xff\0\x08http/1.1"),
        ),
        (&[b"h2", b"custom"], Some(b"\0\x0a\x02h2\x06custom")),
    ];
    for profile in [
        TransportProfile::Standard,
        TransportProfile::Chrome133,
        TransportProfile::ClaudeInference,
        TransportProfile::ClaudeOAuth,
    ] {
        for &(protocols, expected) in cases {
            let record = capture_wreq(
                profile,
                Some(TlsConfig {
                    profile,
                    alpn: Some(
                        protocols
                            .iter()
                            .map(|p| Bytes::copy_from_slice(p))
                            .collect(),
                    ),
                    ..TlsConfig::default()
                }),
            )
            .await;
            let (_, extensions) = hello(&record);
            assert_eq!(
                extensions
                    .iter()
                    .find(|(id, _)| *id == 16)
                    .map(|(_, value)| value.as_slice()),
                expected,
                "{profile:?} explicit ALPN {protocols:?}"
            );
            if !protocols.contains(&b"h2".as_slice()) {
                assert!(!extensions.iter().any(|(id, _)| *id == 17613));
            }
        }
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
        use base64::{Engine, engine::general_purpose::STANDARD};
        assert!(String::from_utf8(request).unwrap().contains(&format!(
            "Proxy-Authorization: Basic {}\r\n",
            STANDARD.encode("ali+ce:p@ss:word/密")
        )));
        stream
            .write_all(b"HTTP/1.1 200 Connection established\r\n\r\nhello")
            .await
            .unwrap();
    });
    let transport = Transport::new(TransportConfig::default()).unwrap();
    let mut stream = transport
        .connect(
            "example.com:443",
            ProxyConfig::Explicit(Arc::from(format!(
                "http://ali+ce:p%40ss%3Aword%2F%E5%AF%86@{addr}"
            ))),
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
    let (hello_tx, mut hello_rx) = tokio::sync::mpsc::unbounded_channel();
    acceptor.set_select_certificate_callback(move |hello| {
        hello_tx
            .send(hello.get_extension(16.into()).map(<[u8]>::to_vec))
            .unwrap();
        Ok(())
    });
    let acceptor = acceptor.build();
    for (profile, no_alpn) in [
        TransportProfile::Standard,
        TransportProfile::ClaudeInference,
        TransportProfile::ClaudeOAuth,
        TransportProfile::Chrome133,
    ]
    .into_iter()
    .flat_map(|profile| [(profile, false), (profile, true)])
    {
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
                assert!(socket.ssl().selected_alpn_protocol().is_none());
                resumed.push(socket.ssl().session_reused());
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                }
                assert!(request.starts_with(b"GET / HTTP/1.1\r\n"));
                socket
                    .write_all(if no_alpn {
                        b"HTTP/1.1 302 Found\r\nLocation: /must-not-follow\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                    } else {
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                    })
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
                        alpn: no_alpn.then(|| Arc::from([])),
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
            assert_eq!(response.status, if no_alpn { 302 } else { 200 });
            assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok");
            let advertised = hello_rx.recv().await.unwrap();
            let expected: Option<&[u8]> = match (no_alpn, profile) {
                (true, _) | (_, TransportProfile::ClaudeOAuth) => None,
                (_, TransportProfile::ClaudeInference) => Some(b"\0\x09\x08http/1.1"),
                _ => Some(b"\0\x0c\x02h2\x08http/1.1"),
            };
            assert_eq!(
                advertised.as_deref(),
                expected,
                "{profile:?}, no_alpn={no_alpn}"
            );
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

#[tokio::test]
async fn tls12_session_retention_for_http_and_raw_transports() {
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
    cert.set_serial_number(&BigNum::from_u32(2).unwrap().to_asn1_integer().unwrap())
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
        .set_min_proto_version(Some(SslVersion::TLS1_2))
        .unwrap();
    acceptor
        .set_max_proto_version(Some(SslVersion::TLS1_2))
        .unwrap();
    let acceptor = acceptor.build();
    let roots = RootStore::Explicit(Arc::from([Bytes::from(cert.to_der().unwrap())]));
    let tls = |profile| TlsConfig {
        profile,
        roots: roots.clone(),
        server_name: Some(Arc::from("localhost")),
        ..TlsConfig::default()
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server_acceptor = acceptor.clone();
    let http_peer = tokio::spawn(async move {
        let mut resumed = Vec::new();
        for _ in 0..3 {
            let (socket, _) = listener.accept().await.unwrap();
            let ssl = Ssl::new(server_acceptor.context()).unwrap();
            let mut socket = tokio_btls::SslStream::new(ssl, socket).unwrap();
            Pin::new(&mut socket).accept().await.unwrap();
            resumed.push(socket.ssl().session_reused());
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            assert!(request.starts_with(b"GET / HTTP/1.1\r\n"));
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
        }
        resumed
    });
    let transport = Transport::new(TransportConfig::default()).unwrap();
    for _ in 0..3 {
        let response = transport
            .send(TransportRequest {
                method: http::Method::GET,
                uri: format!("https://localhost:{port}/").parse().unwrap(),
                headers: http::HeaderMap::new(),
                ordered_headers: vec![],
                body: Bytes::new(),
                profile: TransportProfile::ClaudeInference,
                proxy: ProxyConfig::Direct,
                tls: Some(tls(TransportProfile::ClaudeInference)),
                pool: ConnectionPool::Disabled,
                timeout: None,
            })
            .await
            .unwrap();
        assert_eq!(response.status, 200);
        assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok");
    }
    assert_eq!(http_peer.await.unwrap(), vec![false, true, true]);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server_acceptor = acceptor.clone();
    let credential_peer = tokio::spawn(async move {
        let mut resumed = Vec::new();
        for _ in 0..12 {
            let (socket, _) = listener.accept().await.unwrap();
            let ssl = Ssl::new(server_acceptor.context()).unwrap();
            let mut socket = tokio_btls::SslStream::new(ssl, socket).unwrap();
            Pin::new(&mut socket).accept().await.unwrap();
            resumed.push(socket.ssl().session_reused());
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            // Force a new TLS handshake, not another request on the pooled socket.
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
            socket.shutdown().await.unwrap();
        }
        resumed
    });
    let original_generation = transport.advance_pool_generation();
    let mut credential = oxyproxy_api::core::CredentialSnapshot {
        id: Arc::from("credential-a"),
        pool_generation: original_generation,
        proxy_connection_pool: Some(Default::default()),
        ..Default::default()
    };
    for turn in 0..12 {
        match turn {
            2 => credential.id = Arc::from("credential-b"),
            4 => {
                credential.id = Arc::from("credential-a");
                credential.pool_generation = transport.advance_pool_generation();
            }
            6 => credential.pool_generation = original_generation,
            8 => {
                credential.pool_generation = transport.advance_pool_generation();
                credential.proxy_connection_pool = Some(
                    serde_json::from_value(serde_json::json!({"max-idle-conns-per-host":0}))
                        .unwrap(),
                );
            }
            10 => {
                credential.proxy_connection_pool = Some(
                    serde_json::from_value(serde_json::json!({"idle-conn-timeout":"0"})).unwrap(),
                );
            }
            _ => (),
        }
        let response = transport
            .send(TransportRequest {
                method: http::Method::GET,
                uri: format!("https://localhost:{port}/").parse().unwrap(),
                headers: http::HeaderMap::new(),
                ordered_headers: vec![],
                body: Bytes::new(),
                profile: TransportProfile::ClaudeInference,
                proxy: ProxyConfig::Direct,
                tls: Some(tls(TransportProfile::ClaudeInference)),
                pool: ConnectionPool::for_credential(&credential),
                timeout: None,
            })
            .await
            .unwrap();
        assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok");
    }
    assert_eq!(
        credential_peer.await.unwrap(),
        vec![
            false, true, false, true, false, true, false, false, false, false, false, false
        ],
        "credential identity, generation, and stale snapshots isolate TLS sessions"
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let authority = listener.local_addr().unwrap().to_string();
    let server_acceptor = acceptor;
    let raw_peer = tokio::spawn(async move {
        let mut resumed = Vec::new();
        for _ in 0..3 {
            let (socket, _) = listener.accept().await.unwrap();
            let ssl = Ssl::new(server_acceptor.context()).unwrap();
            let mut socket = tokio_btls::SslStream::new(ssl, socket).unwrap();
            Pin::new(&mut socket).accept().await.unwrap();
            resumed.push(socket.ssl().session_reused());
            let mut payload = [0; 4];
            socket.read_exact(&mut payload).await.unwrap();
            assert_eq!(&payload, b"ping");
            socket.write_all(b"pong").await.unwrap();
            socket.shutdown().await.unwrap();
        }
        resumed
    });
    let transport = Transport::new(TransportConfig::default()).unwrap();
    for _ in 0..3 {
        let mut socket = transport
            .connect_tls(
                &authority,
                tls(TransportProfile::ClaudeInference),
                ProxyConfig::Direct,
            )
            .await
            .unwrap();
        socket.write_all(b"ping").await.unwrap();
        let mut response = [0; 4];
        socket.read_exact(&mut response).await.unwrap();
        assert_eq!(&response, b"pong");
        socket.shutdown().await.unwrap();
    }
    assert_eq!(raw_peer.await.unwrap(), vec![false, true, true]);
}

#[tokio::test]
async fn native_hybrids_and_four_profiles_finish_against_go126() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use http_body_util::BodyExt;
    use oxyproxy_api::transport::TransportStream;
    use std::{
        io::{BufRead, BufReader},
        process::{Command, Stdio},
    };
    let directory = tempfile::tempdir().unwrap();
    let binary = directory.path().join("tls-oracle");
    let build = Command::new("go")
        .env("GOTOOLCHAIN", "go1.26.10")
        .args(["build", "-o"])
        .arg(&binary)
        .arg("tests/fixtures/transport/oracle.go")
        .output()
        .unwrap();
    assert!(
        build.status.success(),
        "Go oracle build: {}",
        String::from_utf8_lossy(&build.stderr)
    );
    for (profile, group) in [
        (TransportProfile::Standard, 0x11ebu16),
        (TransportProfile::Standard, 0x11ed),
        (TransportProfile::Standard, 0x11ec),
        (TransportProfile::Standard, 29),
        (TransportProfile::Chrome133, 29),
        (TransportProfile::ClaudeInference, 29),
        (TransportProfile::ClaudeOAuth, 29),
    ] {
        for raw in [true, false] {
            let mut child = Command::new(&binary)
                .args([group.to_string(), "2".into()])
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap();
            let mut output = BufReader::new(child.stdout.take().unwrap());
            let mut line = String::new();
            output.read_line(&mut line).unwrap();
            let setup: serde_json::Value = serde_json::from_str(&line).unwrap();
            let address = setup["address"].as_str().unwrap();
            let certificate = Bytes::from(
                STANDARD
                    .decode(setup["certificate"].as_str().unwrap())
                    .unwrap(),
            );
            let roots = RootStore::Explicit(Arc::from([certificate]));
            let transport = Transport::new(TransportConfig::default()).unwrap();
            let mut exported = Vec::new();
            for turn in 0..2 {
                let tls = TlsConfig {
                    profile,
                    roots: roots.clone(),
                    server_name: Some(Arc::from("localhost")),
                    ..TlsConfig::default()
                };
                if raw {
                    let mut socket = transport
                        .connect_tls(address, tls, ProxyConfig::Direct)
                        .await
                        .unwrap();
                    let mut exporter = [0; 32];
                    let TransportStream::Tls(stream) = &socket else {
                        panic!("missing TLS");
                    };
                    stream
                        .ssl()
                        .export_keying_material(&mut exporter, "oxyproxy-test", None)
                        .unwrap();
                    exported.push(STANDARD.encode(exporter));
                    socket
                        .write_all(
                            b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                        )
                        .await
                        .unwrap();
                    let mut response = Vec::new();
                    socket.read_to_end(&mut response).await.unwrap();
                    assert!(response.ends_with(b"\r\n\r\nok"));
                } else {
                    let port = address.rsplit(':').next().unwrap();
                    let response = transport
                        .send(TransportRequest {
                            method: http::Method::GET,
                            uri: format!("https://localhost:{port}/").parse().unwrap(),
                            headers: http::HeaderMap::new(),
                            ordered_headers: vec![],
                            body: Bytes::new(),
                            profile,
                            proxy: ProxyConfig::Direct,
                            tls: Some(tls),
                            // Inference credential pools isolate sessions; OAuth keeps its shared cache.
                            pool: if turn == 0 {
                                ConnectionPool::Disabled
                            } else {
                                ConnectionPool::for_credential(
                                    &oxyproxy_api::core::CredentialSnapshot {
                                        id: Arc::from("credential"),
                                        proxy_connection_pool: Some(Default::default()),
                                        ..Default::default()
                                    },
                                )
                            },
                            timeout: None,
                        })
                        .await
                        .unwrap();
                    assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok");
                }
            }
            line.clear();
            output.read_line(&mut line).unwrap();
            let states: Vec<serde_json::Value> = serde_json::from_str(&line).unwrap();
            assert!(child.wait().unwrap().success());
            assert_eq!(states.len(), 2);
            for (index, state) in states.iter().enumerate() {
                assert_eq!(state["finished"], true);
                // Go reports the original negotiated group on resumption, too.
                assert_eq!(state["group"], group);
                if raw {
                    assert_eq!(state["exporter"], exported[index]);
                }
            }
            assert_eq!(states[0]["resumed"], false);
            assert_eq!(
                states[1]["resumed"],
                matches!(
                    profile,
                    TransportProfile::ClaudeInference | TransportProfile::ClaudeOAuth
                ) && (raw || profile == TransportProfile::ClaudeOAuth),
                "{profile:?} raw={raw} session policy"
            );
        }
    }
}

#[tokio::test]
async fn dispatch_certainty_does_not_replay_an_uncertain_token_exchange() {
    use oxyproxy_api::transport::DispatchStatus;
    let transport = Transport::new(TransportConfig::default()).unwrap();
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = closed.local_addr().unwrap();
    drop(closed);
    let request = |address| TransportRequest {
        method: http::Method::POST,
        uri: format!("http://{address}/token").parse().unwrap(),
        headers: http::HeaderMap::new(),
        ordered_headers: vec![],
        body: Bytes::from_static(b"single-use-token"),
        profile: TransportProfile::Standard,
        proxy: ProxyConfig::Direct,
        tls: None,
        pool: ConnectionPool::Disabled,
        timeout: None,
    };
    let error = transport
        .send_with_dispatch(request(address))
        .await
        .err()
        .unwrap();
    assert_eq!(error.dispatch, DispatchStatus::NotDispatched);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"single-use-token") {
            bytes.push(socket.read_u8().await.unwrap());
        }
        drop(socket);
        listener
    });
    let error = transport
        .send_with_dispatch(request(address))
        .await
        .err()
        .unwrap();
    assert_eq!(error.dispatch, DispatchStatus::MayHaveDispatched);
    let listener = peer.await.unwrap();
    assert!(futures_util::FutureExt::now_or_never(listener.accept()).is_none());
}

#[path = "fixtures/transport/hpack.rs"]
mod hpack;

#[tokio::test]
async fn chrome_actual_h2_settings_and_header_order_match_go() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use http_body_util::BodyExt;
    use std::{
        io::{BufRead, BufReader},
        process::{Command, Stdio},
    };
    let directory = tempfile::tempdir().unwrap();
    let binary = directory.path().join("h2-oracle");
    let build = Command::new("go")
        .env("GOTOOLCHAIN", "go1.26.10")
        .args(["build", "-o"])
        .arg(&binary)
        .arg("tests/fixtures/transport/oracle.go")
        .output()
        .unwrap();
    assert!(
        build.status.success(),
        "{}",
        String::from_utf8_lossy(&build.stderr)
    );
    let mut child = Command::new(&binary)
        .args(["29", "1", "h2"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    output.read_line(&mut line).unwrap();
    let setup: serde_json::Value = serde_json::from_str(&line).unwrap();
    let port = setup["address"]
        .as_str()
        .unwrap()
        .rsplit(':')
        .next()
        .unwrap();
    let cert = Bytes::from(
        STANDARD
            .decode(setup["certificate"].as_str().unwrap())
            .unwrap(),
    );
    let transport = Transport::new(TransportConfig::default()).unwrap();
    let mut headers = http::HeaderMap::new();
    for (name, value) in [
        ("x-first", "x"),
        ("content-type", "application/json"),
        ("z-last", "z"),
    ] {
        headers.insert(http::HeaderName::from_static(name), value.parse().unwrap());
    }
    let response = transport
        .send(TransportRequest {
            method: http::Method::POST,
            uri: format!("https://localhost:{port}/v1/messages?trace=1")
                .parse()
                .unwrap(),
            headers,
            ordered_headers: vec![
                "x-first".into(),
                "content-type".into(),
                "z-last".into(),
                "content-length".into(),
                "accept-encoding".into(),
                "user-agent".into(),
            ],
            body: Bytes::from_static(b"null"),
            profile: TransportProfile::Chrome133,
            proxy: ProxyConfig::Direct,
            tls: Some(TlsConfig {
                profile: TransportProfile::Chrome133,
                roots: RootStore::Explicit(Arc::from([cert])),
                ..TlsConfig::default()
            }),
            pool: ConnectionPool::for_credential(&oxyproxy_api::core::CredentialSnapshot {
                id: Arc::from("cannot-enable-chrome-idle"),
                proxy_connection_pool: Some(Default::default()),
                ..Default::default()
            }),
            timeout: None,
        })
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    response.body.collect().await.unwrap();
    line.clear();
    output.read_line(&mut line).unwrap();
    let actual: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert!(child.wait().unwrap().success());
    let settings = STANDARD
        .decode(actual["settings"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        settings,
        [
            0, 0, 24, 4, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 4, 0, 64, 0, 0, 0, 5, 0, 0, 64, 0, 0,
            6, 0, 160, 0, 0
        ]
    );
    let block = STANDARD.decode(actual["block"].as_str().unwrap()).unwrap();
    let headers = hpack::decode(&block);
    let oracle: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/transport/h2-go.json")).unwrap();
    let expected: Vec<String> = oracle["headers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|header| header[0].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        headers
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        headers
            .iter()
            .find(|(name, _)| name == "accept-encoding")
            .unwrap()
            .1,
        "gzip"
    );
    assert_eq!(
        headers
            .iter()
            .find(|(name, _)| name == "user-agent")
            .unwrap()
            .1,
        "Go-http-client/2.0"
    );
}

#[tokio::test]
async fn socks5h_keeps_dns_at_proxy_and_cancels_without_forwarding() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (ready, observed) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut greeting = [0; 4];
        socket.read_exact(&mut greeting).await.unwrap();
        assert_eq!(greeting, [5, 2, 0, 2]);
        socket.write_all(&[5, 2]).await.unwrap();
        assert_eq!(socket.read_u8().await.unwrap(), 1);
        let length = socket.read_u8().await.unwrap();
        let mut username = vec![0; usize::from(length)];
        socket.read_exact(&mut username).await.unwrap();
        let length = socket.read_u8().await.unwrap();
        let mut password = vec![0; usize::from(length)];
        socket.read_exact(&mut password).await.unwrap();
        assert_eq!(username, b"u+ser");
        assert_eq!(password, "p@ss/密".as_bytes());
        socket.write_all(&[1, 0]).await.unwrap();
        let mut prefix = [0; 4];
        socket.read_exact(&mut prefix).await.unwrap();
        assert_eq!(prefix, [5, 1, 0, 3]);
        let length = socket.read_u8().await.unwrap();
        let mut hostname = vec![0; usize::from(length)];
        socket.read_exact(&mut hostname).await.unwrap();
        assert_eq!(hostname, b"unresolvable.invalid");
        assert_eq!(socket.read_u16().await.unwrap(), 443);
        ready.send(()).unwrap();
        // The client is canceled before CONNECT succeeds; there must be no payload.
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await.unwrap(), 0);
    });
    let transport = Transport::new(TransportConfig::default()).unwrap();
    let proxy = ProxyConfig::Explicit(Arc::from(format!(
        "socks5h://u+ser:p%40ss%2F%E5%AF%86@{address}"
    )));
    let mut connect = Box::pin(transport.connect("unresolvable.invalid:443", proxy));
    tokio::select! { result=&mut connect=>panic!("proxy must not complete: {}",result.is_ok()), result=observed=>result.unwrap() }
    drop(connect);
    peer.await.unwrap();
}

#[tokio::test]
async fn chrome_credential_pool_cannot_reenable_idle_connections() {
    use http_body_util::BodyExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(first.read_u8().await.unwrap());
        }
        first
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
            .await
            .unwrap();
        let mut byte = [0];
        let (mut second, _) = tokio::select! {
            accepted=listener.accept()=>accepted.unwrap(),
            reused=first.read(&mut byte)=>match reused {
                Ok(0)=>listener.accept().await.unwrap(),
                Ok(_)=>panic!("Chrome reused the credential idle connection"),
                Err(error)=>panic!("unexpected first socket error: {error}"),
            }
        };
        request.clear();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(second.read_u8().await.unwrap());
        }
        second
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
            .await
            .unwrap();
    });
    let transport = Transport::new(TransportConfig::default()).unwrap();
    for _ in 0..2 {
        let response = transport
            .send(TransportRequest {
                method: http::Method::GET,
                uri: format!("http://{address}/").parse().unwrap(),
                headers: http::HeaderMap::new(),
                ordered_headers: vec![],
                body: Bytes::new(),
                profile: TransportProfile::Chrome133,
                proxy: ProxyConfig::Direct,
                tls: None,
                pool: ConnectionPool::for_credential(&oxyproxy_api::core::CredentialSnapshot {
                    id: Arc::from("credential"),
                    proxy_connection_pool: Some(Default::default()),
                    ..Default::default()
                }),
                timeout: None,
            })
            .await
            .unwrap();
        assert_eq!(response.body.collect().await.unwrap().to_bytes(), "ok");
    }
    peer.await.unwrap();
}

#[tokio::test]
async fn explicit_compression_opt_out_preserves_wire_bytes_and_headers() {
    use std::io::Write;
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(b"native compressed response").unwrap();
    let encoded = encoder.finish().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let wire = encoded.clone();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(socket.read_u8().await.unwrap());
            }
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", wire.len()).as_bytes()).await.unwrap();
            socket.write_all(&wire).await.unwrap();
        }
    });
    let transport = Transport::new(TransportConfig::default()).unwrap();
    let request = || TransportRequest {
        method: http::Method::GET,
        uri: format!("http://{address}/").parse().unwrap(),
        headers: http::HeaderMap::from_iter([(
            http::header::ACCEPT_ENCODING,
            http::HeaderValue::from_static("identity"),
        )]),
        ordered_headers: vec![],
        body: Bytes::new(),
        profile: TransportProfile::Standard,
        proxy: ProxyConfig::Direct,
        tls: None,
        pool: ConnectionPool::Shared,
        timeout: None,
    };
    let response = transport
        .send_without_decompression(request())
        .await
        .unwrap();
    assert_eq!(response.headers[http::header::CONTENT_ENCODING], "gzip");
    assert_eq!(
        axum::body::to_bytes(response.body, 1024).await.unwrap(),
        encoded
    );
    let decoded = transport.send(request()).await.unwrap();
    assert_eq!(
        axum::body::to_bytes(decoded.body, 1024).await.unwrap(),
        "native compressed response"
    );
    server.await.unwrap();
}

struct PoolPeer {
    address: std::net::SocketAddr,
    task: tokio::task::JoinHandle<()>,
}

impl PoolPeer {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            let mut next = 0usize;
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                next += 1;
                let id = format!("{address}:{next}");
                connections.spawn(async move {
                    loop {
                        let mut request = Vec::new();
                        while !request.ends_with(b"\r\n\r\n") {
                            match socket.read_u8().await {
                                Ok(byte) => request.push(byte),
                                Err(_) => return,
                            }
                        }
                        if socket
                            .write_all(
                                format!(
                                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{id}",
                                    id.len()
                                )
                                .as_bytes(),
                            )
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                });
            }
        });
        Self { address, task }
    }
}

impl Drop for PoolPeer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn pool_exchange(
    transport: &Transport,
    peer: &PoolPeer,
    credential: &oxyproxy_api::core::CredentialSnapshot,
    proxy: ProxyConfig,
) -> Bytes {
    let response = transport
        .send(TransportRequest {
            method: http::Method::GET,
            uri: format!("http://{}/pool", peer.address).parse().unwrap(),
            headers: http::HeaderMap::new(),
            ordered_headers: vec![],
            body: Bytes::new(),
            profile: TransportProfile::Standard,
            proxy,
            tls: None,
            pool: ConnectionPool::for_credential(credential),
            timeout: None,
        })
        .await
        .unwrap();
    axum::body::to_bytes(response.body, 1024).await.unwrap()
}

#[tokio::test]
async fn connection_pool_policy_reuses_disables_and_isolates_real_connections() {
    use oxyproxy_api::core::CredentialSnapshot;
    use serde_json::json;
    let peer = PoolPeer::start().await;
    let transport = Transport::new(TransportConfig::default()).unwrap();
    for proxied in [false, true] {
        let proxy = if proxied {
            ProxyConfig::Explicit(Arc::from(format!("http://{}", peer.address)))
        } else {
            ProxyConfig::Direct
        };
        for (settings, reuses) in [
            (None, false),
            (Some(json!({"enabled":false})), false),
            (Some(json!({})), true),
            (Some(json!({"enabled":true})), true),
            (Some(json!({"idle-conn-timeout":"invalid"})), true),
            (Some(json!({"idle-conn-timeout":"0"})), false),
            (Some(json!({"idle-conn-timeout":"-1s"})), false),
            (Some(json!({"max-idle-conns-per-host":0})), false),
            (Some(json!({"max-idle-conns-per-host":-1})), false),
        ] {
            let credential = CredentialSnapshot {
                id: Arc::from("policy"),
                proxy_connection_pool: settings
                    .map(|settings| serde_json::from_value(settings).unwrap()),
                ..Default::default()
            };
            let first = pool_exchange(&transport, &peer, &credential, proxy.clone()).await;
            let second = pool_exchange(&transport, &peer, &credential, proxy.clone()).await;
            assert_eq!(
                first == second,
                reuses,
                "{proxied}: {:?}",
                credential.proxy_connection_pool
            );
        }
    }
    let mut credential = CredentialSnapshot {
        id: Arc::from("isolation"),
        proxy_connection_pool: Some(Default::default()),
        attributes: BTreeMap::from([("api_key".into(), "secret-one".into())]),
        ..Default::default()
    };
    let original = pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await;
    assert_eq!(
        original,
        pool_exchange(
            &transport,
            &peer,
            &credential,
            ProxyConfig::Explicit(Arc::from(" NoNe "))
        )
        .await
    );
    credential.id = Arc::from("other-key");
    assert_ne!(
        original,
        pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await
    );
    credential.id = Arc::from("isolation");
    credential
        .attributes
        .insert("api_key".into(), "secret-two".into());
    assert_ne!(
        original,
        pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await
    );
    credential
        .attributes
        .insert("api_key".into(), "secret-one".into());
    credential.proxy_connection_pool =
        Some(serde_json::from_value(json!({"max-idle-conns-per-host":4})).unwrap());
    assert_ne!(
        original,
        pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await
    );
    let other_runtime = Transport::new(TransportConfig::default()).unwrap();
    assert_ne!(
        original,
        pool_exchange(&other_runtime, &peer, &credential, ProxyConfig::Direct).await
    );
}

#[tokio::test]
async fn connection_pool_idle_expiry_uses_configured_and_default_timeouts() {
    use oxyproxy_api::core::CredentialSnapshot;
    use serde_json::json;
    let peer = PoolPeer::start().await;
    let transport = Transport::new(TransportConfig::default()).unwrap();
    for (index, settings, seconds) in [
        (0, json!({}), 300),
        (1, json!({"idle-conn-timeout":"bad"}), 300),
        (
            2,
            json!({"idle-conn-timeout":"5m","max-idle-conns-per-host":4}),
            300,
        ),
        (3, json!({"idle-conn-timeout":"2s"}), 2),
    ] {
        let credential = CredentialSnapshot {
            id: Arc::from(format!("expiry-{index}")),
            proxy_connection_pool: Some(serde_json::from_value(settings).unwrap()),
            ..Default::default()
        };
        let first = pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await;
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(seconds - 1)).await;
        tokio::time::resume();
        assert_eq!(
            first,
            pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await
        );
        tokio::time::pause();
        tokio::time::advance(std::time::Duration::from_secs(seconds + 1)).await;
        tokio::time::resume();
        assert_ne!(
            first,
            pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await
        );
    }
}

#[tokio::test]
async fn connection_pool_reload_retires_old_snapshot_without_interrupting_body() {
    use oxyproxy_api::core::CredentialSnapshot;
    let peer = PoolPeer::start().await;
    let transport = Transport::new(TransportConfig::default()).unwrap();
    let mut credential = CredentialSnapshot {
        id: Arc::from("reload"),
        pool_generation: transport.advance_pool_generation(),
        proxy_connection_pool: Some(Default::default()),
        ..Default::default()
    };
    let first = pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await;
    let active = transport
        .send(TransportRequest {
            method: http::Method::GET,
            uri: format!("http://{}/pool", peer.address).parse().unwrap(),
            headers: http::HeaderMap::new(),
            ordered_headers: vec![],
            body: Bytes::new(),
            profile: TransportProfile::Standard,
            proxy: ProxyConfig::Direct,
            tls: None,
            pool: ConnectionPool::for_credential(&credential),
            timeout: None,
        })
        .await
        .unwrap();
    let generation = transport.advance_pool_generation();
    assert_eq!(
        first,
        axum::body::to_bytes(active.body, 1024).await.unwrap()
    );
    let stale_one = pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await;
    let stale_two = pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await;
    assert_ne!(first, stale_one);
    assert_ne!(stale_one, stale_two);
    credential.pool_generation = generation;
    let current = pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await;
    assert_ne!(current, first);
    assert_eq!(
        current,
        pool_exchange(&transport, &peer, &credential, ProxyConfig::Direct).await
    );
}

#[tokio::test]
async fn claude_config_and_home_pool_settings_reach_actual_transport() {
    use oxyproxy_api::{
        core::{CredentialSnapshot, PreparedRequest},
        providers::claude::{ClaudeProvider, ClaudeState},
        runtime::{credentials::synthesize_config, kv::BoltStore},
    };
    use serde_json::json;
    let peer = PoolPeer::start().await;
    let config = oxyproxy_api::config::Config::parse_yaml(
        br#"api-keys:
  claude:
    - name: team
      connection-pool: {idle-conn-timeout: 5m, max-idle-conns-per-host: 8}
      keys:
        - api-key: one
          connection-pool: {max-idle-conns-per-host: 4}
        - api-key: two
          connection-pool: {enabled: false}
        - api-key: three
"#,
    )
    .unwrap();
    let credentials = synthesize_config(&config.value).unwrap();
    let directory = tempfile::tempdir().unwrap();
    let provider = ClaudeProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(json!({})),
        Arc::new(oxyproxy_api::registry::catalog::Catalogs::embedded().unwrap()),
        ClaudeState::Local(Arc::new(
            BoltStore::open(&directory.path().join("kv.db")).unwrap(),
        )),
    );
    let mut seen = Vec::new();
    let mut inputs: Vec<(CredentialSnapshot, bool)> =
        credentials.into_iter().zip([true, false, true]).collect();
    for (id, settings, reuses) in [
        ("home-default", json!({}), true),
        (
            "home-enabled",
            json!({"enabled":true,"max-idle-conns-per-host":4}),
            true,
        ),
        ("home-disabled", json!({"enabled":false}), false),
    ] {
        inputs.push((
            serde_json::from_value(json!({
                "id": id,
                "provider": "claude",
                "proxy_connection_pool": settings,
                "attributes": {"api_key": "home-secret"}
            }))
            .unwrap(),
            reuses,
        ));
    }
    for (credential, reuses) in inputs {
        let credential = Arc::new(credential);
        let mut pair = Vec::new();
        for _ in 0..2 {
            let response = provider
                .http_request(
                    PreparedRequest {
                        method: http::Method::GET,
                        url: format!("http://{}/pool", peer.address).parse().unwrap(),
                        headers: http::HeaderMap::new(),
                        body: Bytes::new(),
                        proxy_override: Some(Arc::from("direct")),
                    },
                    credential.clone(),
                    tokio_util::sync::CancellationToken::new(),
                )
                .await
                .unwrap();
            pair.push(axum::body::to_bytes(response.body, 1024).await.unwrap());
        }
        assert_eq!(pair[0] == pair[1], reuses);
        assert!(!seen.contains(&pair[0]));
        seen.push(pair.remove(0));
    }
}

#[tokio::test]
async fn connection_pool_total_idle_limit_applies_across_upstream_hosts() {
    let first_peer = PoolPeer::start().await;
    let second_peer = PoolPeer::start().await;
    let transport = Transport::new(TransportConfig::default()).unwrap();
    let credential = oxyproxy_api::core::CredentialSnapshot {
        id: Arc::from("total-bound"),
        proxy_connection_pool: Some(
            serde_json::from_value(serde_json::json!({"max-idle-conns-per-host":1})).unwrap(),
        ),
        ..Default::default()
    };
    let first = pool_exchange(&transport, &first_peer, &credential, ProxyConfig::Direct).await;
    pool_exchange(&transport, &second_peer, &credential, ProxyConfig::Direct).await;
    assert_ne!(
        first,
        pool_exchange(&transport, &first_peer, &credential, ProxyConfig::Direct).await
    );
}

#[tokio::test]
async fn claude_pool_proxy_priority_is_request_then_credential_then_global() {
    use oxyproxy_api::{
        core::{CredentialSnapshot, PreparedRequest},
        providers::claude::{ClaudeProvider, ClaudeState},
        runtime::kv::BoltStore,
    };
    let direct = PoolPeer::start().await;
    let global = PoolPeer::start().await;
    let account = PoolPeer::start().await;
    let directory = tempfile::tempdir().unwrap();
    let provider = ClaudeProvider::new(
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        None,
        Arc::new(serde_json::json!({"proxy-url":format!("http://{}", global.address)})),
        Arc::new(oxyproxy_api::registry::catalog::Catalogs::embedded().unwrap()),
        ClaudeState::Local(Arc::new(
            BoltStore::open(&directory.path().join("kv.db")).unwrap(),
        )),
    );
    for (account_proxy, request_proxy, expected) in [
        (String::new(), None, global.address),
        (format!("http://{}", account.address), None, account.address),
        (
            format!("http://{}", account.address),
            Some(" NoNe "),
            direct.address,
        ),
    ] {
        let credential = Arc::new(CredentialSnapshot {
            id: Arc::from("proxy-priority"),
            proxy_url: Arc::from(account_proxy),
            attributes: BTreeMap::from([("api_key".into(), "secret".into())]),
            proxy_connection_pool: Some(Default::default()),
            ..Default::default()
        });
        for _ in 0..2 {
            let response = provider
                .http_request(
                    PreparedRequest {
                        method: http::Method::GET,
                        url: format!("http://{}/pool", direct.address).parse().unwrap(),
                        headers: http::HeaderMap::new(),
                        body: Bytes::new(),
                        proxy_override: request_proxy.map(Arc::from),
                    },
                    credential.clone(),
                    tokio_util::sync::CancellationToken::new(),
                )
                .await
                .unwrap();
            let body = axum::body::to_bytes(response.body, 1024).await.unwrap();
            assert!(body.starts_with(expected.to_string().as_bytes()));
        }
    }
}

#[tokio::test]
async fn connection_pool_claude_profile_opt_in_overrides_short_lived_default() {
    let peer = PoolPeer::start().await;
    let transport = Transport::new(TransportConfig::default()).unwrap();
    for (settings, reuse) in [
        (None, false),
        (Some(serde_json::json!({})), true),
        (
            Some(serde_json::json!({"max-idle-conns-per-host":0})),
            false,
        ),
    ] {
        let credential = oxyproxy_api::core::CredentialSnapshot {
            id: Arc::from("claude-profile"),
            proxy_connection_pool: settings
                .map(|settings| serde_json::from_value(settings).unwrap()),
            ..Default::default()
        };
        let mut ids = Vec::new();
        for _ in 0..2 {
            let response = transport
                .send(TransportRequest {
                    method: http::Method::GET,
                    uri: format!("http://{}/pool", peer.address).parse().unwrap(),
                    headers: http::HeaderMap::new(),
                    ordered_headers: vec![],
                    body: Bytes::new(),
                    profile: TransportProfile::ClaudeInference,
                    proxy: ProxyConfig::Direct,
                    tls: None,
                    pool: ConnectionPool::for_credential(&credential),
                    timeout: None,
                })
                .await
                .unwrap();
            ids.push(axum::body::to_bytes(response.body, 1024).await.unwrap());
        }
        assert_eq!(ids[0] == ids[1], reuse);
    }
}

#[tokio::test]
async fn connection_pool_retains_only_the_requested_number_of_idle_sockets() {
    use oxyproxy_api::core::CredentialSnapshot;
    use serde_json::json;
    for (settings, retained) in [(json!({}), 2), (json!({"max-idle-conns-per-host":4}), 4)] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(5));
        let server = tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();
            let mut next = 0;
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                next += 1;
                let id = next.to_string();
                let barrier = barrier.clone();
                tasks.spawn(async move {
                    loop {
                        let mut request = Vec::new();
                        while !request.ends_with(b"\r\n\r\n") {
                            match socket.read_u8().await {
                                Ok(byte) => request.push(byte),
                                Err(_) => return,
                            }
                        }
                        barrier.wait().await;
                        socket
                            .write_all(
                                format!(
                                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{id}",
                                    id.len()
                                )
                                .as_bytes(),
                            )
                            .await
                            .unwrap();
                    }
                });
            }
        });
        let transport = Transport::new(TransportConfig::default()).unwrap();
        let credential = CredentialSnapshot {
            id: Arc::from("idle-capacity"),
            proxy_connection_pool: Some(serde_json::from_value(settings).unwrap()),
            ..Default::default()
        };
        let mut rounds = Vec::new();
        for _ in 0..2 {
            rounds.push(
                futures_util::future::join_all((0..5).map(|_| async {
                    let response = transport
                        .send(TransportRequest {
                            method: http::Method::GET,
                            uri: format!("http://{address}/pool").parse().unwrap(),
                            headers: http::HeaderMap::new(),
                            ordered_headers: vec![],
                            body: Bytes::new(),
                            profile: TransportProfile::Standard,
                            proxy: ProxyConfig::Direct,
                            tls: None,
                            pool: ConnectionPool::for_credential(&credential),
                            timeout: None,
                        })
                        .await
                        .unwrap();
                    axum::body::to_bytes(response.body, 1024).await.unwrap()
                }))
                .await,
            );
        }
        assert_eq!(
            rounds[1].iter().filter(|id| rounds[0].contains(id)).count(),
            retained
        );
        server.abort();
    }
}
