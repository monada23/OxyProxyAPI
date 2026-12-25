use axum::{
    body::{Body, to_bytes},
    extract::ConnectInfo,
};
use btls::{
    asn1::Asn1Time,
    bn::BigNum,
    hash::MessageDigest,
    pkey::PKey,
    rsa::Rsa,
    ssl::{Ssl, SslAcceptor, SslMethod},
    x509::{
        X509, X509NameBuilder,
        extension::{BasicConstraints, SubjectAlternativeName},
    },
};
use http::{HeaderMap, Request, StatusCode, header};
use oxyproxy_api::{
    config::Config,
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::{finish_router, router},
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
    transport::TransportConfig,
};
use serde_json::{Value, json};
use std::{net::SocketAddr, path::PathBuf, pin::Pin, process::Command, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinSet,
    time::timeout,
};
use tower::ServiceExt;

const PATHS: [&str; 2] = [
    "/v0/management/latest-version",
    "/v8/management/server/latest-version",
];
const RELEASES: [(&str, &str); 2] = [
    (
        r#"{"tag_name":" v8.2.1 ","name":"ignored release name"}"#,
        "v8.2.1",
    ),
    (r#"{"tag_name":"  ","name":" v8.2.2 "}"#, "v8.2.2"),
];

async fn read_headers(stream: &mut (impl AsyncRead + Unpin)) -> (String, HeaderMap) {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        assert!(bytes.len() < 16 * 1024);
        bytes.push(stream.read_u8().await.unwrap());
    }
    let text = String::from_utf8(bytes).unwrap();
    let mut lines = text.split("\r\n");
    let start = lines.next().unwrap().to_owned();
    let mut headers = HeaderMap::new();
    for line in lines.take_while(|line| !line.is_empty()) {
        let (name, value) = line.split_once(':').unwrap();
        headers.append(
            http::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.trim().parse().unwrap(),
        );
    }
    (start, headers)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn latest_version_aliases_decode_successful_releases_through_runtime_router() {
    let root = if let Some(root) = std::env::var_os("OXY_LATEST_VERSION_ROUTE_ROOT") {
        PathBuf::from(root)
    } else {
        let root = tempfile::tempdir().unwrap();
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let mut name = X509NameBuilder::new().unwrap();
        name.append_entry_by_text("CN", "api.github.com").unwrap();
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
        cert.append_extension(
            &SubjectAlternativeName::new()
                .dns("api.github.com")
                .build(&cert.x509v3_context(None, None))
                .unwrap(),
        )
        .unwrap();
        cert.sign(&key, MessageDigest::sha256()).unwrap();
        std::fs::write(root.path().join("ca.pem"), cert.build().to_pem().unwrap()).unwrap();
        std::fs::write(
            root.path().join("key.pem"),
            key.private_key_to_pem_pkcs8().unwrap(),
        )
        .unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "latest_version_aliases_decode_successful_releases_through_runtime_router",
                "--nocapture",
            ])
            .env("OXY_LATEST_VERSION_ROUTE_ROOT", root.path())
            .env("SSL_CERT_FILE", root.path().join("ca.pem"))
            .env_remove("SSL_CERT_DIR")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };

    timeout(Duration::from_secs(15), async move {
        let cert = X509::from_pem(&std::fs::read(root.join("ca.pem")).unwrap()).unwrap();
        let key = PKey::private_key_from_pem(&std::fs::read(root.join("key.pem")).unwrap())
            .unwrap();
        let mut acceptor = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls()).unwrap();
        acceptor.set_certificate(&cert).unwrap();
        acceptor.set_private_key(&key).unwrap();
        let acceptor = acceptor.build();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_url = format!("http://{}", listener.local_addr().unwrap());
        let mut proxy = JoinSet::new();
        proxy.spawn(async move {
            let mut observed = Vec::new();
            for _ in PATHS {
                for (release, _) in RELEASES {
                    let (mut socket, connect, headers) = loop {
                        let (mut socket, _) = listener.accept().await.unwrap();
                        let (connect, headers) = read_headers(&mut socket).await;
                        if connect.starts_with("CONNECT api.github.com:443 ") {
                            break (socket, connect, headers);
                        }
                        socket.write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                    };
                    assert_eq!(connect, "CONNECT api.github.com:443 HTTP/1.1");
                    assert_eq!(headers[header::HOST], "api.github.com:443");
                    socket
                        .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                        .await
                        .unwrap();
                    let mut tls = tokio_btls::SslStream::new(
                        Ssl::new(acceptor.context()).unwrap(),
                        socket,
                    )
                    .unwrap();
                    Pin::new(&mut tls).accept().await.unwrap();
                    let (request, headers) = read_headers(&mut tls).await;
                    assert_eq!(
                        request,
                        "GET /repos/router-for-me/CLIProxyAPI/releases/latest HTTP/1.1"
                    );
                    assert_eq!(headers[header::HOST], "api.github.com");
                    assert_eq!(headers[header::ACCEPT], "application/vnd.github+json");
                    assert_eq!(headers[header::USER_AGENT], "CLIProxyAPI");
                    assert_eq!(
                        headers[header::AUTHORIZATION],
                        "Bearer fixture-release-token"
                    );
                    observed.push((connect, request));
                    tls.write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{release}",
                            release.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
                    tls.shutdown().await.unwrap();
                }
            }
            observed
        });

        let auth_dir = root.join("auth");
        let config_path = root.join("config.yaml");
        let server_id = "11111111-1111-4111-8111-111111111111";
        let bytes = serde_json::to_vec(&json!({
            "port": 8317,
            "auth-dir": auth_dir,
            "proxy-url": proxy_url,
            "remote-management": {"secret-key": bcrypt::hash("management-secret", 4).unwrap()},
            "server": {
                "server-id": server_id,
                "github-token": " fixture-release-token "
            }
        }))
        .unwrap();
        std::fs::write(&config_path, &bytes).unwrap();
        let app = Application::open(
            Config::parse_yaml(&bytes).unwrap(),
            BackendConfig::Local {
                auth_dir,
                config_path,
            },
            ApplicationOptions {
                local_model: true,
                watch_interval: Duration::from_secs(3600),
                shutdown_timeout: Duration::from_secs(2),
                log_directory: Some(root.join("logs")),
                transport: TransportConfig {
                    request_timeout: Some(Duration::from_secs(3)),
                    connect_timeout: Some(Duration::from_secs(2)),
                    read_timeout: Some(Duration::from_secs(2)),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let output = Arc::new(RedisOutput::new(
            app.config.clone(),
            ManagementAuth::new(ManagementAuthConfig::default()),
            UsageOutput::default(),
        ));
        let routes = router(app.clone(), output, None, None).await.unwrap();
        let routes = finish_router(routes, app.config.clone(), false);
        for path in PATHS {
            for (_, version) in RELEASES {
                let mut request = Request::builder()
                    .method("GET")
                    .uri(path)
                    .header(header::AUTHORIZATION, "Bearer management-secret")
                    .body(Body::empty())
                    .unwrap();
                request.extensions_mut().insert(ConnectInfo(
                    "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
                ));
                let response = routes.clone().oneshot(request).await.unwrap();
                assert_eq!(response.status(), StatusCode::OK, "{path}");
                assert_eq!(
                    response.headers()[header::CONTENT_TYPE],
                    "application/json; charset=utf-8"
                );
                assert_eq!(response.headers()["x-cpa-server-id"], server_id);
                assert_eq!(response.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");
                let body = to_bytes(response.into_body(), 1024).await.unwrap();
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap(),
                    json!({"latest-version": version}),
                    "{path}"
                );
            }
        }
        let observed = proxy.join_next().await.unwrap().unwrap();
        assert_eq!(observed.len(), PATHS.len() * RELEASES.len());
        app.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}
