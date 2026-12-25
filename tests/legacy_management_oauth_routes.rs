use axum::{
    Router,
    body::{Body, to_bytes},
    extract::ConnectInfo,
    http::{HeaderMap, Request, StatusCode, header},
    response::Response,
};
use base64::{Engine, engine::general_purpose::STANDARD};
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
async fn setup(
    directory: &Path,
    management_password: Option<&str>,
    port: u16,
) -> (Arc<Application>, Router) {
    let auth_dir = directory.join("auth");
    let config_path = directory.join("config.yaml");
    let config = format!("port: {port}\nauth-dir: {}\n", auth_dir.display());
    std::fs::write(&config_path, &config).unwrap();
    let app = Application::open(
        Config::parse_yaml(config.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path,
        },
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

async fn setup_native_oauth(directory: &Path, source: &str) -> (Arc<Application>, Router) {
    let plugins = directory.join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    let source_path = directory.join("fixture.c");
    std::fs::write(&source_path, source).unwrap();
    let output = std::process::Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg(source_path)
        .arg("-o")
        .arg(plugins.join(format!("fixture.{}", std::env::consts::DLL_EXTENSION)))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (app, router) = setup(directory, Some(MANAGEMENT_KEY), 8317).await;
    let config = json!({
        "port":8317, "auth-dir":directory.join("auth"),
        "plugins":{"enabled":true,"dir":plugins,"configs":{"fixture":{"enabled":true}}}
    });
    std::fs::write(
        directory.join("config.yaml"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    app.reload().await.unwrap();
    (app, router)
}

fn native_auth_parser(identifiers: Value, expected_provider: &str, response: Value) -> String {
    let registration = json!({"ok":true,"result":{
        "schema_version":11,
        "metadata":{"Name":"fixture","Version":"fixture","Author":"fixture","GitHubRepository":"https://example.invalid/fixture"},
        "capabilities":{"auth_provider":true}
    }});
    let mut source = String::from(
        "#define FAIL_FIRST 0\n#define AUTH_GATE -1\n#define EXECUTION_PAYLOAD \"\"\n#define STREAM_PAYLOAD \"\"\n",
    );
    for (name, value) in [
        ("REGISTRATION", registration),
        ("AUTH_IDENTIFIERS", json!({"ok":true,"result":identifiers})),
        (
            "IDENTIFIER",
            json!({"ok":true,"result":{"identifier":"fixture"}}),
        ),
        ("CATALOG", json!({"ok":true,"result":{}})),
        ("AUTH_MODELS", json!({"ok":true,"result":{}})),
        ("AUTH_MODELS_RETRY", json!({"ok":true,"result":{}})),
        ("ROUTE", json!({"ok":true,"result":{"Handled":false}})),
    ] {
        source.push_str(&format!(
            "#define {name} {}\n",
            serde_json::to_string(&value.to_string()).unwrap()
        ));
    }
    let expected =
        serde_json::to_string(&format!("\"Provider\":{}", json!(expected_provider))).unwrap();
    let response =
        serde_json::to_string(&json!({"ok":true,"result":response}).to_string()).unwrap();
    let failure = serde_json::to_string(&json!({"ok":false,"error":{"code":"fixture","message":"unexpected parse provider","http_status":400}}).to_string()).unwrap();
    source.push_str(&format!(
        "#define AUTH_PARSE (contains(request, len, {expected}) ? {response} : {failure})\n"
    ));
    source.push_str(include_str!("fixtures/compat/application_plugin_models.c"));
    source
}

#[tokio::test]
async fn plugin_auth_parse_defaults_portals_and_auth_data_reach_runtime_credentials() {
    // Pinned pluginhost/auth_provider.go:571-704,1334-1403 and watcher/synthesizer/file.go:100-248.
    for (source, identifiers, expected_provider, returned_provider, expected_portal) in [
        (
            json!({}),
            json!({"identifier":" Z-PRIMARY, Alias ","credential_providers":["credential"]}),
            "z-primary",
            "",
            "z-primary",
        ),
        (
            json!({"type":" CREDENTIAL ","oauth_provider":"  ","portal":" ALIAS "}),
            json!({"identifier":"z-primary","identifiers":["alias"],"credential_providers":["credential"]}),
            "credential",
            " Child ",
            "alias",
        ),
        (
            json!({"type":"unknown","portal":" ALIAS "}),
            json!({"identifier":"z-primary","identifiers":["alias"]}),
            "unknown",
            " Child ",
            "alias",
        ),
        (
            json!({"portal":" ALIAS "}),
            json!({"identifier":"z-primary","identifiers":["alias"]}),
            "alias",
            " Child ",
            "alias",
        ),
        (
            json!({"type":" GEMINI "}),
            json!({"identifier":"gemini-cli"}),
            "gemini-cli",
            "",
            "",
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let response = json!({"Handled":true,"Auth":{
            "ID":" parsed ","Provider":returned_provider,"FileName":" renamed.json ",
            "Label":" account ","Prefix":" prefix ","ProxyURL":" http://127.0.0.1:4311 ",
            "Disabled":true,"StorageJSON":STANDARD.encode("null"),
            "Metadata":{"access_token":"fixture"},"NextRefreshAfter":"2099-01-01T00:00:00Z"
        }});
        let fixture = native_auth_parser(identifiers, expected_provider, response);
        let bytes = serde_json::to_vec(&source).unwrap();
        let path = root.path().join("auth/source.json");
        std::fs::create_dir(root.path().join("auth")).unwrap();
        std::fs::write(&path, &bytes).unwrap();
        let (app, _) = setup_native_oauth(root.path(), &fixture).await;
        app.validate_management_auth_file("source.json", &bytes, true)
            .await
            .unwrap();
        let auth = app.scheduler.credential("parsed").unwrap();
        let expected_provider = if returned_provider.trim().is_empty() {
            expected_provider
        } else {
            "child"
        };
        assert_eq!(auth.provider.as_ref(), expected_provider);
        assert_eq!(auth.file_name.as_ref(), "renamed.json");
        assert_eq!(auth.label.as_ref(), "account");
        assert_eq!(auth.prefix.as_ref(), "prefix");
        assert_eq!(auth.proxy_url.as_ref(), "http://127.0.0.1:4311");
        assert!(auth.disabled);
        assert_eq!(auth.status.as_ref(), "disabled");
        assert_eq!(auth.attributes["path"], path.to_string_lossy());
        assert_eq!(auth.attributes["source_backend"], "file");
        assert_eq!(
            auth.attributes["next_refresh_after"],
            "2099-01-01T00:00:00+00:00"
        );
        assert_eq!(auth.metadata["access_token"], "fixture");
        if expected_portal.is_empty() {
            assert!(!auth.metadata.contains_key("oauth_provider"));
            assert!(!auth.attributes.contains_key("oauth_provider"));
        } else {
            assert_eq!(auth.metadata["oauth_provider"], expected_portal);
            assert_eq!(auth.attributes["oauth_provider"], expected_portal);
        }
        app.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn plugin_auth_parse_auths_metadata_and_file_defaults_reach_runtime_credentials() {
    // Pinned pluginhost/auth_provider.go:767-786,1334-1403 and watcher/synthesizer/file.go:150-248.
    let root = tempfile::tempdir().unwrap();
    let response = json!({"Handled":true,
        "Auth":{"ID":"ignored","Provider":"ignored"},
        "Auths":[{
            "ID":" ","FileName":" ","StorageJSON":STANDARD.encode(json!({"access_token":"stored-token","shared":"storage","type":"storage"}).to_string()),
            "Metadata":{"shared":"metadata","oauth_provider":"metadata-portal"},
            "Attributes":{"oauth_provider":" Explicit-Portal ","path":"ignored"},
            "NextRefreshAfter":"0001-01-01T00:00:00Z"
        }]
    });
    let fixture = native_auth_parser(json!({"identifier":"fixture"}), "fixture", response);
    let (app, _) = setup_native_oauth(root.path(), &fixture).await;
    let source = br#"{"type":"fixture","disabled":true,"prefix":" /from-file/ ","proxy_url":" http://127.0.0.1:4312 "}"#;
    std::fs::write(root.path().join("auth/source.json"), source).unwrap();
    app.reload().await.unwrap();
    let auth = app.scheduler.credential("source.json").unwrap();
    assert!(app.scheduler.credential("ignored").is_none());
    assert_eq!(auth.file_name.as_ref(), "source.json");
    assert_eq!(auth.label.as_ref(), "");
    assert_eq!(auth.provider.as_ref(), "fixture");
    assert_eq!(auth.prefix.as_ref(), "from-file");
    assert_eq!(auth.proxy_url.as_ref(), "http://127.0.0.1:4312");
    assert!(auth.disabled);
    assert_eq!(auth.metadata["disabled"], true);
    assert_eq!(auth.metadata["access_token"], "stored-token");
    assert_eq!(auth.metadata["shared"], "metadata");
    assert_eq!(auth.metadata["type"], "fixture");
    assert_eq!(auth.metadata["oauth_provider"], "explicit-portal");
    assert_eq!(auth.attributes["oauth_provider"], "explicit-portal");
    assert_eq!(
        auth.attributes["path"],
        root.path().join("auth/source.json").to_string_lossy()
    );
    assert!(!auth.attributes.contains_key("next_refresh_after"));
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn plugin_auth_parse_empty_handled_and_error_decisions_reach_file_consumers() {
    // Pinned pluginhost/auth_provider.go:669-677,767-786 and watcher/synthesizer/file.go:128-147.
    for (response, expected_provider, claimed) in [
        (json!({"Handled":true}), "fixture", true),
        (
            json!({"Handled":true,"Auth":{"Provider":" ","ID":" ","Disabled":false,"StorageJSON":STANDARD.encode(" \n"),"Metadata":{},"Attributes":{},"NextRefreshAfter":"0001-01-01T00:00:00Z"}}),
            "fixture",
            true,
        ),
        (
            json!({"Handled":false,"Auth":{"ID":"ignored","Provider":"fixture"}}),
            "fixture",
            false,
        ),
        (
            json!({"Handled":true,"Auth":{"ID":"ignored","Provider":"fixture"}}),
            "unexpected",
            false,
        ),
    ] {
        let root = tempfile::tempdir().unwrap();
        let fixture =
            native_auth_parser(json!({"identifier":"fixture"}), expected_provider, response);
        let (app, _) = setup_native_oauth(root.path(), &fixture).await;
        let bytes = br#"{"type":"fixture","access_token":"file-token"}"#;
        let validation = app
            .validate_management_auth_file("source.json", bytes, true)
            .await;
        assert_eq!(validation.is_err(), expected_provider == "unexpected");
        std::fs::write(root.path().join("auth/source.json"), bytes).unwrap();
        app.reload().await.unwrap();
        assert!(app.scheduler.credential("ignored").is_none());
        assert_eq!(app.scheduler.credential("source.json").is_none(), claimed);
        app.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn plugin_oauth_completion_and_cancelled_states_stop_polling_and_expire() {
    // Pinned management/auth_files_provider_oauth.go:1465-1554 and oauth_sessions.go:142-170,269-304.
    let root = tempfile::tempdir().unwrap();
    let (app, router) = setup_native_oauth(
        root.path(),
        include_str!("fixtures/compat/legacy_auth_operations/native.c"),
    )
    .await;
    let start = async || {
        let response = request(
            &router,
            "POST",
            "/v8/management/oauth/auth-url",
            r#"{"provider":"fixture"}"#,
            Some(MANAGEMENT_KEY),
        )
        .await;
        let (status, _, value) = json_response(response).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(value["state"], "plugin-state");
    };
    let poll = async || {
        json_response(
            request(
                &router,
                "GET",
                "/v8/management/oauth/status?state=plugin-state",
                "",
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await
        .2
    };
    start().await;
    assert_eq!(poll().await, json!({"status":"ok"}));
    let first = app.scheduler.credential("login-a").unwrap();
    assert!(app.scheduler.credential("login-b").is_some());
    let saved = std::fs::read(root.path().join("auth/login-a.json")).unwrap();
    assert_eq!(poll().await, json!({"status":"ok"}));
    assert_eq!(
        app.scheduler
            .credential("login-a")
            .unwrap()
            .credential_version,
        first.credential_version
    );
    assert_eq!(
        std::fs::read(root.path().join("auth/login-a.json")).unwrap(),
        saved
    );
    tokio::time::advance(Duration::from_secs(61)).await;
    assert_eq!(
        poll().await,
        json!({"status":"error","error":"unknown or expired state"})
    );
    start().await;
    let (_, _, cancelled) = json_response(
        request(
            &router,
            "DELETE",
            "/v8/management/oauth/session?state=plugin-state",
            "",
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(cancelled, json!({"status":"ok","cancelled":true}));
    assert_eq!(
        poll().await,
        json!({"status":"error","error":"unknown or expired state"})
    );
    app.shutdown().await.unwrap();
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
    let (status, headers, value) =
        json_response(request(router, method, path, body, None).await).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {path}");
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    assert!(!headers.contains_key("x-cpa-server-id"));
    assert_eq!(value, json!({"error":"missing management key"}));
    let (status, _, value) = json_response(
        request(
            router,
            "GET",
            "/v0/management/get-auth-status",
            "",
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(value, json!({"status":"ok"}));
}

#[tokio::test]
async fn v0_oauth_aliases_use_local_sessions_and_require_management_auth() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path(), Some(MANAGEMENT_KEY), 8317).await;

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
        assert_eq!(
            value,
            json!({"status":"error","error":"unknown or expired state"})
        );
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
            let (app, router) = setup(Path::new(&root), Some(MANAGEMENT_KEY), 8317).await;
            let (status, headers, value) = json_response(
                request(
                    &router,
                    "GET",
                    "/v0/management/meta-auth-url",
                    "",
                    Some(MANAGEMENT_KEY),
                )
                .await,
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{value}");
            assert_management_response(&headers);
            let state = value["state"].as_str().unwrap().to_owned();
            assert!(!state.is_empty());
            assert_eq!(
                value,
                json!({
                    "status": "ok",
                    "state": state,
                    "flow": "device",
                    "url": "https://auth.meta.com/device?user_code=META-LOCAL",
                    "user_code": "META-LOCAL",
                    "expires_in": 900,
                })
            );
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
                if connect != "CONNECT auth.meta.com:443 HTTP/1.1" {
                    socket.write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await.unwrap();
                    continue;
                }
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
    let (app, router) = setup(directory.path(), Some(MANAGEMENT_KEY), 8317).await;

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
    let (app, router) = setup(directory.path(), Some(MANAGEMENT_KEY), 8317).await;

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
        let (status, headers, value) = json_response(
            request(
                &router,
                "GET",
                &format!("{path}?name=siwc.json"),
                "",
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_management_response(&headers);
        assert_eq!(value, json!({"status":"invalid"}), "{path}");

        let (status, _, value) =
            json_response(request(&router, "GET", path, "", Some(MANAGEMENT_KEY)).await).await;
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
    assert_eq!(
        value,
        json!({"status":"error","error":"SIWC callbacks require /v8/management/oauth/callback"})
    );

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
    assert_eq!(
        value,
        json!({"status":"error","error":"SIWC authorization was denied or failed"})
    );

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
    assert_eq!(
        value,
        json!({"status":"error","error":"unknown or expired state"})
    );

    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn management_oauth_availability_gates_auth_aliases_callbacks_and_sessions() {
    let directory = tempfile::tempdir().unwrap();
    let (_app, router) = setup(directory.path(), None, 8317).await;

    for (method, path, body, key) in [
        (
            "GET",
            "/v0/management/codex-auth-url",
            "",
            Some(MANAGEMENT_KEY),
        ),
        (
            "DELETE",
            "/v0/management/oauth-session?state=unknown",
            "",
            None,
        ),
        (
            "POST",
            "/v0/management/oauth-callback",
            r#"{"state":"unknown","error":"denied"}"#,
            None,
        ),
        (
            "GET",
            "/v8/management/oauth/callback?state=unknown&error=denied",
            "",
            None,
        ),
        (
            "POST",
            "/v8/management/oauth/callback",
            r#"{"state":"unknown","error":"denied"}"#,
            None,
        ),
        (
            "DELETE",
            "/v8/management/oauth/session?state=unknown",
            "",
            Some(MANAGEMENT_KEY),
        ),
        (
            "GET",
            "/v8/management/oauth/siwc/status?name=missing.json",
            "",
            Some(MANAGEMENT_KEY),
        ),
        (
            "GET",
            "/v8/management/credentials/siwc/status?name=missing.json",
            "",
            Some(MANAGEMENT_KEY),
        ),
    ] {
        let response = request(&router, method, path, body, key).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{method} {path}");
        assert!(!response.headers().contains_key(header::CONTENT_TYPE));
        assert!(!response.headers().contains_key("x-cpa-server-id"));
        assert!(
            to_bytes(response.into_body(), 1 << 20)
                .await
                .unwrap()
                .is_empty()
        );
    }
}

#[tokio::test]
async fn v8_builtin_case_and_body_validation_match_management_contract() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path(), Some(MANAGEMENT_KEY), 8317).await;
    for (field, invalid) in [
        ("is_webui", json!(123)),
        ("is_webui", json!("maybe")),
        ("domain", json!(123)),
        ("channel", json!(123)),
    ] {
        let body = json!({"provider":"nonexistent-fixture",(field):invalid}).to_string();
        let (status, _, value) = json_response(
            request(
                &router,
                "POST",
                "/v8/management/oauth/auth-url",
                &body,
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(value, json!({"error":format!("invalid {field}")}));
    }
    // A present domain takes precedence over channel validation, even when empty.
    let body = r#"{"provider":"nonexistent-fixture","domain":"","channel":123,"is_webui":null}"#;
    let (status, _, value) = json_response(
        request(
            &router,
            "POST",
            "/v8/management/oauth/auth-url",
            body,
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(value, json!({"error":"provider_not_found"}));
    for provider in ["CODEX", "cLaUdE", "AntiGravity", "DeViN"] {
        let (status, _, value) = json_response(
            request(
                &router,
                "GET",
                &format!("/v8/management/oauth/auth-url?provider={provider}"),
                "",
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{value}");
        assert_eq!(value["status"], "ok");
        assert!(url::Url::parse(value["url"].as_str().unwrap()).is_ok());
    }
    // Domain aliases are validated before any device authorization network request.
    for body in [
        r#"{"provider":"KIMI","domain":"not-kimi.invalid"}"#,
        r#"{"provider":"kimi-ai","channel":"com"}"#,
    ] {
        let (status, _, value) = json_response(
            request(
                &router,
                "POST",
                "/v8/management/oauth/auth-url",
                body,
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(value, json!({"error":"invalid domain"}));
    }
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn webui_callback_ports_redirect_to_main_router_and_release_on_replacement_or_cancel() {
    let directory = tempfile::tempdir().unwrap();
    let main_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let main_port = main_listener.local_addr().unwrap().port();
    let (app, router) = setup(directory.path(), Some(MANAGEMENT_KEY), main_port).await;
    let served = router.clone();
    let stop = tokio_util::sync::CancellationToken::new();
    let shutdown = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            main_listener,
            served.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await
        .unwrap();
    });
    for (provider, port, callback, target) in [
        ("CODEX", 1455, "/auth/callback", "/codex/callback"),
        ("cLaUdE", 54545, "/callback", "/anthropic/callback"),
        (
            "AntiGravity",
            51121,
            "/oauth-callback",
            "/antigravity/callback",
        ),
    ] {
        let body = json!({"provider":provider,"is_webui":"yes"}).to_string();
        let (status, _, value) = json_response(
            request(
                &router,
                "POST",
                "/v8/management/oauth/auth-url",
                &body,
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{value}");
        let state = value["state"].as_str().unwrap();
        let auth_url = url::Url::parse(value["url"].as_str().unwrap()).unwrap();
        assert_eq!(
            auth_url
                .query_pairs()
                .find(|(key, _)| key == "redirect_uri")
                .unwrap()
                .1,
            format!("http://localhost:{port}{callback}")
        );
        let query = format!("state={state}&error_description=access_denied&extra=a%2Bb&extra=x");
        let mut connection = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        connection.write_all(format!("GET {callback}?{query} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        let (status, headers) =
            timeout(Duration::from_secs(2), read_proxy_headers(&mut connection))
                .await
                .unwrap();
        assert!(status.starts_with("HTTP/1.1 302"), "{status}");
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(
            headers[header::LOCATION],
            format!("http://127.0.0.1:{main_port}{target}?{query}")
        );
        let location = url::Url::parse(headers[header::LOCATION].to_str().unwrap()).unwrap();
        let mut connection = tokio::net::TcpStream::connect(("127.0.0.1", main_port))
            .await
            .unwrap();
        connection
            .write_all(
                format!(
                    "GET {}?{} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                    location.path(),
                    location.query().unwrap()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = Vec::new();
        timeout(
            Duration::from_secs(2),
            connection.read_to_end(&mut response),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(String::from_utf8_lossy(&response).contains("Authentication successful!"));
        let (_, _, value) = json_response(
            request(
                &router,
                "GET",
                &format!("/v8/management/oauth/status?state={state}"),
                "",
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(
            value,
            json!({"status":"error","error":"OAuth authorization rejected"})
        );
        let released = TcpListener::bind(("127.0.0.1", port)).await.unwrap();
        drop(released);
    }
    let mut states = Vec::new();
    for _ in 0..2 {
        let (status, _, value) = json_response(
            request(
                &router,
                "GET",
                "/v0/management/codex-auth-url?is_webui=on",
                "",
                Some(MANAGEMENT_KEY),
            )
            .await,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        states.push(value["state"].as_str().unwrap().to_owned());
    }
    let (_, _, value) = json_response(
        request(
            &router,
            "DELETE",
            &format!("/v8/management/oauth/session?state={}", states[0]),
            "",
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(value["cancelled"], true);
    // Cancelling a replaced session must not stop the replacement listener.
    assert!(
        tokio::net::TcpStream::connect("127.0.0.1:1455")
            .await
            .is_ok()
    );
    let (_, _, value) = json_response(
        request(
            &router,
            "DELETE",
            &format!("/v8/management/oauth/session?state={}", states[1]),
            "",
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(value["cancelled"], true);
    let occupied = TcpListener::bind("0.0.0.0:1455").await.unwrap();
    let (status, _, value) = json_response(
        request(
            &router,
            "POST",
            "/v8/management/oauth/auth-url",
            r#"{"provider":"codex","is_webui":true}"#,
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(value, json!({"error":"failed to start callback server"}));
    // Nonempty query flag overrides the body flag and does not bind a listener.
    let (status, _, _) = json_response(
        request(
            &router,
            "POST",
            "/v8/management/oauth/auth-url?is_webui=false",
            r#"{"provider":"codex","is_webui":true}"#,
            Some(MANAGEMENT_KEY),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    drop(occupied);
    app.shutdown().await.unwrap();
    stop.cancel();
    server.await.unwrap();
}
