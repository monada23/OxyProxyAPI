use axum::{
    Router,
    body::{Body, to_bytes},
    extract::ConnectInfo,
    http::{HeaderMap, Request, StatusCode, header},
    response::Response,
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
use oxyproxy_api::{
    config::Config,
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::router,
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use std::{net::SocketAddr, path::Path, pin::Pin, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    process::Command,
    sync::oneshot,
    task::JoinSet,
    time::timeout,
};
use tower::ServiceExt;

const MANAGEMENT_KEY: &str = "oauth-route-management";
const V0_AUTH_ALIASES: [&str; 9] = [
    "/v0/management/anthropic-auth-url",
    "/v0/management/codex-auth-url",
    "/v0/management/antigravity-auth-url",
    "/v0/management/kimi-auth-url",
    "/v0/management/kimi-ai-auth-url",
    "/v0/management/xai-auth-url",
    "/v0/management/devin-auth-url",
    "/v0/management/meta-auth-url",
    "/v0/management/get-auth-status",
];

// Pinned Go: server_management.go:25-26,200-209;
// server_management_v8.go:16-17,67-73.
async fn setup(directory: &Path, management_password: Option<&str>) -> (Arc<Application>, Router) {
    let auth_dir = directory.join("auth");
    let config_path = directory.join("config.yaml");
    let config = format!("port: 8317\nauth-dir: {}\n", auth_dir.display());
    std::fs::write(&config_path, &config).unwrap();
    let app = Application::open(
        Config::parse_yaml(config.as_bytes()).unwrap(),
        BackendConfig::Local { auth_dir, config_path },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.join("logs")),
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
    let router = router(
        app.clone(),
        output,
        None,
        management_password.map(str::to_owned),
    )
    .await
    .unwrap();
    (app, router)
}

async fn request(
    router: &Router,
    method: &str,
    path: &str,
    body: &str,
    management_key: Option<&str>,
) -> Response {
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(key) = management_key {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {key}"));
    }
    if !body.is_empty() {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
    }
    let mut request = builder.body(Body::from(body.to_owned())).unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
    ));
    router.clone().oneshot(request).await.unwrap()
}

async fn json_response(response: Response) -> (StatusCode, HeaderMap, Value) {
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 1 << 20).await.unwrap();
    let value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (parts.status, parts.headers, value)
}

fn assert_management_response(headers: &HeaderMap) {
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    uuid::Uuid::parse_str(headers["x-cpa-server-id"].to_str().unwrap()).unwrap();
}

async fn assert_missing_management_key(router: &Router, method: &str, path: &str, body: &str) {
    let (status, headers, value) = json_response(request(router, method, path, body, None).await).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {path}");
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    assert!(!headers.contains_key("x-cpa-server-id"));
    assert_eq!(value, json!({"error":"missing management key"}));
    let (status, _, value) = json_response(
        request(router, "GET", "/v0/management/get-auth-status", "", Some(MANAGEMENT_KEY)).await,
    ).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value, json!({"status":"ok"}));
}

#[tokio::test]
async fn v0_oauth_aliases_use_local_sessions_and_require_management_auth() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path(), Some(MANAGEMENT_KEY)).await;

    for path in V0_AUTH_ALIASES {
        assert_missing_management_key(&router, "GET", path, "").await;
    }

    let (status, headers, value) = json_response(
        request(
            &router,
            "GET",
            "/v0/management/codex-auth-url",
            "",
            Some("wrong-management-key"),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    assert!(!headers.contains_key("x-cpa-server-id"));
    assert_eq!(value, json!({"error":"invalid management key"}));
    assert_missing_management_key(
        &router,
        "DELETE",
        "/v0/management/oauth-session?state=unknown",
        "",
    )
    .await;

    for (alias, provider) in [
        ("anthropic-auth-url", "claude"),
        ("codex-auth-url", "codex"),
        ("antigravity-auth-url", "antigravity"),
        ("devin-auth-url", "devin"),
    ] {
        let path = format!("/v0/management/{alias}");
        let (status, headers, value) =
            json_response(request(&router, "GET", &path, "", Some(MANAGEMENT_KEY)).await).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_management_response(&headers);
        assert_eq!(value["status"], "ok");
        assert!(value["url"].as_str().is_some_and(|url| !url.is_empty()));
        let state = value["state"].as_str().unwrap().to_owned();

        let (status, headers, value) = json_response(
            request(
                &router,
                "GET",
                &format!("/v0/management/get-auth-status?state={state}"),
                "",
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_management_response(&headers);
        assert_eq!(value, json!({"status":"wait"}), "{provider}");

        let (status, headers, value) = json_response(
            request(
                &router,
                "DELETE",
                &format!("/v0/management/oauth-session?state={state}"),
                "",
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_management_response(&headers);
        assert_eq!(value, json!({"status":"ok","cancelled":true}));

        let (status, _, value) = json_response(
            request(
                &router,
                "GET",
                &format!("/v0/management/get-auth-status?state={state}"),
                "",
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(value, json!({"status":"error","error":"unknown or expired state"}));
        let (status, _, value) = json_response(
            request(
                &router,
                "DELETE",
                &format!("/v0/management/oauth-session?state={state}"),
                "",
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(value, json!({"status":"ok","cancelled":false}));
    }

    for alias in ["kimi-auth-url", "kimi-ai-auth-url", "xai-auth-url"] {
        let path = format!("/v0/management/{alias}?verify=not-a-boolean");
        let (status, headers, value) =
            json_response(request(&router, "GET", &path, "", Some(MANAGEMENT_KEY)).await).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert_management_response(&headers);
        assert_eq!(value, json!({"error":"invalid verify"}));
    }

    let (status, headers, value) = json_response(
        request(
            &router,
            "GET",
            "/v0/management/get-auth-status",
            "",
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_management_response(&headers);
    assert_eq!(value, json!({"status":"ok"}));

    app.shutdown().await.unwrap();
}

async fn read_proxy_headers(stream: &mut (impl AsyncRead + Unpin)) -> (String, HeaderMap) {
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
            header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.trim().parse().unwrap(),
        );
    }
    (start, headers)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v0_meta_device_authorization_uses_trusted_loopback_proxy_and_cancels_session() {
    if let Some(root) = std::env::var_os("OXY_META_DEVICE_ROUTE_ROOT") {
        timeout(Duration::from_secs(15), async {
            let (app, router) = setup(Path::new(&root), Some(MANAGEMENT_KEY)).await;
            let (status, headers, value) = json_response(
                request(&router, "GET", "/v0/management/meta-auth-url", "", Some(MANAGEMENT_KEY))
                    .await,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{value}");
            assert_management_response(&headers);
            let state = value["state"].as_str().unwrap().to_owned();
            assert!(!state.is_empty());
            assert_eq!(value, json!({
                "status": "ok",
                "state": state,
                "flow": "device",
                "url": "https://auth.meta.com/device?user_code=META-LOCAL",
                "user_code": "META-LOCAL",
                "expires_in": 900,
            }));
            let (status, headers, value) = json_response(
                request(
                    &router,
                    "GET",
                    &format!("/v0/management/get-auth-status?state={state}"),
                    "",
                    Some(MANAGEMENT_KEY),
                )
                .await,
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_management_response(&headers);
            assert_eq!(value, json!({"status":"wait"}));
            let (status, headers, value) = json_response(
                request(
                    &router,
                    "DELETE",
                    &format!("/v0/management/oauth-session?state={state}"),
                    "",
                    Some(MANAGEMENT_KEY),
                )
                .await,
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            assert_management_response(&headers);
            assert_eq!(value, json!({"status":"ok","cancelled":true}));
            app.shutdown().await.unwrap();
        })
        .await
        .unwrap();
        return;
    }

    timeout(Duration::from_secs(20), async {
        let root = tempfile::tempdir().unwrap();
        let key = PKey::from_rsa(Rsa::generate(2048).unwrap()).unwrap();
        let mut name = X509NameBuilder::new().unwrap();
        name.append_entry_by_text("CN", "auth.meta.com").unwrap();
        let name = name.build();
        let mut cert = X509::builder().unwrap();
        cert.set_version(2).unwrap();
        cert.set_serial_number(&BigNum::from_u32(1).unwrap().to_asn1_integer().unwrap())
            .unwrap();
        cert.set_subject_name(&name).unwrap();
        cert.set_issuer_name(&name).unwrap();
        cert.set_pubkey(&key).unwrap();
        cert.set_not_before(&Asn1Time::days_from_now(0).unwrap()).unwrap();
        cert.set_not_after(&Asn1Time::days_from_now(1).unwrap()).unwrap();
        cert.append_extension(&BasicConstraints::new().critical().ca().build().unwrap())
            .unwrap();
        cert.append_extension(
            &SubjectAlternativeName::new()
                .dns("auth.meta.com")
                .build(&cert.x509v3_context(None, None))
                .unwrap(),
        )
        .unwrap();
        cert.sign(&key, MessageDigest::sha256()).unwrap();
        let cert = cert.build();
        std::fs::write(root.path().join("ca.pem"), cert.to_pem().unwrap()).unwrap();
        let mut acceptor = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls()).unwrap();
        acceptor.set_certificate(&cert).unwrap();
        acceptor.set_private_key(&key).unwrap();
        let acceptor = acceptor.build();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_url = format!("http://{}", listener.local_addr().unwrap());
        let (stop, mut stopped) = oneshot::channel();
        let mut proxy = JoinSet::new();
        proxy.spawn(async move {
            let mut observed = Vec::new();
            loop {
                let (mut socket, _) = tokio::select! {
                    biased;
                    _ = &mut stopped => break,
                    accepted = listener.accept() => accepted.unwrap(),
                };
                let (connect, headers) = read_proxy_headers(&mut socket).await;
                assert_eq!(connect, "CONNECT auth.meta.com:443 HTTP/1.1");
                assert_eq!(headers[header::HOST], "auth.meta.com:443");
                socket.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                    .await.unwrap();
                let mut tls = tokio_btls::SslStream::new(
                    Ssl::new(acceptor.context()).unwrap(), socket,
                ).unwrap();
                Pin::new(&mut tls).accept().await.unwrap();
                let (outbound, headers) = read_proxy_headers(&mut tls).await;
                assert_eq!(outbound, "POST /oidc/device/authorization/ HTTP/1.1");
                assert_eq!(headers[header::HOST], "auth.meta.com");
                assert_eq!(headers[header::CONTENT_TYPE], "application/x-www-form-urlencoded");
                assert_eq!(headers[header::ACCEPT], "application/json");
                assert_eq!(headers[header::USER_AGENT], "muse-code/1.0.2");
                let length = headers[header::CONTENT_LENGTH].to_str().unwrap()
                    .parse::<usize>().unwrap();
                assert_eq!(length, b"client_id=1031625952748946".len());
                let mut form = vec![0; length];
                tls.read_exact(&mut form).await.unwrap();
                assert_eq!(form, b"client_id=1031625952748946");
                observed.push((connect, outbound, form));
                let response = serde_json::to_vec(&json!({
                    "device_code": "meta-local-device-code",
                    "user_code": "META-LOCAL",
                    "verification_uri": "https://auth.meta.com/device",
                    "verification_uri_complete": "https://auth.meta.com/device?user_code=META-LOCAL",
                    "expires_in": 900,
                    "interval": 900,
                })).unwrap();
                tls.write_all(format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    response.len(),
                ).as_bytes()).await.unwrap();
                tls.write_all(&response).await.unwrap();
                tls.shutdown().await.unwrap();
            }
            observed
        });
        let mut child = Command::new(std::env::current_exe().unwrap());
        child.args([
            "--exact",
            "v0_meta_device_authorization_uses_trusted_loopback_proxy_and_cancels_session",
            "--nocapture",
        ])
        .kill_on_drop(true)
        .env("OXY_META_DEVICE_ROUTE_ROOT", root.path())
        .env("SSL_CERT_FILE", root.path().join("ca.pem"))
        .env_remove("SSL_CERT_DIR")
        .env_remove("NO_PROXY")
        .env_remove("no_proxy");
        for name in ["HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"] {
            child.env(name, &proxy_url);
        }
        let output = child.output().await.unwrap();
        let _ = stop.send(());
        let observed = proxy.join_next().await.unwrap().unwrap();
        assert!(output.status.success(), "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
        assert_eq!(observed.len(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn management_oauth_callbacks_reject_bad_states_without_password_or_exchange() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path(), Some(MANAGEMENT_KEY)).await;

    for (method, path, body, expected_status, expected_error) in [
        (
            "POST",
            "/v0/management/oauth-callback",
            r#"{"state":"unknown","code":"unused"}"#,
            StatusCode::NOT_FOUND,
            "unknown or expired state",
        ),
        (
            "GET",
            "/v8/management/oauth/callback?code=unused",
            "",
            StatusCode::BAD_REQUEST,
            "state is required",
        ),
        (
            "POST",
            "/v8/management/oauth/callback",
            r#"{"state":"unknown","code":"unused"}"#,
            StatusCode::NOT_FOUND,
            "unknown or expired state",
        ),
    ] {
        let (status, headers, value) =
            json_response(request(&router, method, path, body, None).await).await;
        assert_eq!(status, expected_status, "{method} {path}");
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        assert!(!headers.contains_key("x-cpa-server-id"));
        assert!(!headers.contains_key(header::CACHE_CONTROL));
        assert_eq!(
            value,
            json!({"status":"error","error":expected_error}),
            "{method} {path}"
        );
    }

    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn v8_siwc_status_aliases_and_session_cancellation_use_runtime_auth_state() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path(), Some(MANAGEMENT_KEY)).await;

    let credential = json!({
        "type":"codex",
        "email":"fixture@example.invalid",
        "account_id":"local-account",
        "access_token":"local-access",
        "refresh_token":"local-refresh",
        "use_siwc":true
    });
    let (status, headers, value) = json_response(
        request(
            &router,
            "POST",
            "/v8/management/credentials?name=siwc.json",
            &credential.to_string(),
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_management_response(&headers);
    assert_eq!(value, json!({"status":"ok"}));

    for path in [
        "/v8/management/oauth/siwc/status",
        "/v8/management/credentials/siwc/status",
    ] {
        assert_missing_management_key(&router, "GET", path, "").await;
        let (status, headers, value) =
            json_response(request(&router, "GET", &format!("{path}?name=siwc.json"), "", Some(MANAGEMENT_KEY)).await)
                .await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_management_response(&headers);
        assert_eq!(value, json!({"status":"invalid"}), "{path}");

        let (status, _, value) = json_response(
            request(&router, "GET", path, "", Some(MANAGEMENT_KEY)).await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        assert_eq!(value, json!({"error":"name or auth_index is required"}));
    }

    let (status, headers, value) = json_response(
        request(
            &router,
            "POST",
            "/v8/management/oauth/siwc/bind",
            r#"{"name":"siwc.json"}"#,
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_management_response(&headers);
    let siwc_state = value["state"].as_str().unwrap();
    let (status, headers, value) = json_response(
        request(
            &router,
            "POST",
            "/v0/management/oauth-callback",
            &json!({"state":siwc_state,"code":"unused","client_id":"local-client"}).to_string(),
            None,
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    assert!(!headers.contains_key("x-cpa-server-id"));
    assert_eq!(value, json!({"status":"error","error":"SIWC callbacks require /v8/management/oauth/callback"}));

    let (status, headers, value) = json_response(
        request(
            &router,
            "GET",
            &format!("/v8/management/oauth/callback?state={siwc_state}&error=access_denied"),
            "",
            None,
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    assert!(!headers.contains_key(header::CACHE_CONTROL));
    assert_eq!(value, json!({"status":"ok"}));
    assert!(!headers.contains_key("x-cpa-server-id"));
    let (status, _, value) = json_response(
        request(
            &router,
            "GET",
            &format!("/v8/management/oauth/status?state={siwc_state}"),
            "",
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value, json!({"status":"error","error":"SIWC authorization was denied or failed"}));

    let (status, _, value) = json_response(
        request(
            &router,
            "GET",
            "/v0/management/codex-auth-url",
            "",
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let state = value["state"].as_str().unwrap();

    assert_missing_management_key(
        &router,
        "DELETE",
        &format!("/v8/management/oauth/session?state={state}"),
        "",
    )
    .await;
    let (status, headers, value) = json_response(
        request(
            &router,
            "DELETE",
            &format!("/v8/management/oauth/session?state={state}"),
            "",
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_management_response(&headers);
    assert_eq!(value, json!({"status":"ok","cancelled":true}));

    let (status, _, value) = json_response(
        request(
            &router,
            "GET",
            &format!("/v0/management/get-auth-status?state={state}"),
            "",
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value, json!({"status":"error","error":"unknown or expired state"}));

    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn management_oauth_availability_gates_auth_aliases_callbacks_and_sessions() {
    let directory = tempfile::tempdir().unwrap();
    let (_app, router) = setup(directory.path(), None).await;

    for (method, path, body, key) in [
        ("GET", "/v0/management/codex-auth-url", "", Some(MANAGEMENT_KEY)),
        ("DELETE", "/v0/management/oauth-session?state=unknown", "", None),
        ("POST", "/v0/management/oauth-callback", r#"{"state":"unknown","error":"denied"}"#, None),
        ("GET", "/v8/management/oauth/callback?state=unknown&error=denied", "", None),
        ("POST", "/v8/management/oauth/callback", r#"{"state":"unknown","error":"denied"}"#, None),
        ("DELETE", "/v8/management/oauth/session?state=unknown", "", Some(MANAGEMENT_KEY)),
        ("GET", "/v8/management/oauth/siwc/status?name=missing.json", "", Some(MANAGEMENT_KEY)),
        ("GET", "/v8/management/credentials/siwc/status?name=missing.json", "", Some(MANAGEMENT_KEY)),
    ] {
        let response = request(&router, method, path, body, key).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {path}");
        assert!(!response.headers().contains_key(header::CONTENT_TYPE));
        assert!(!response.headers().contains_key("x-cpa-server-id"));
        assert!(to_bytes(response.into_body(), 1 << 20).await.unwrap().is_empty());
    }
}
