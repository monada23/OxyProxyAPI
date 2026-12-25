use axum::{
    body::{Body, to_bytes},
    extract::ConnectInfo,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use http::{Request, Response};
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
use std::{net::SocketAddr, path::Path, process::Command, sync::Arc, time::Duration};
use tower::ServiceExt;

fn compile(root: &Path, id: &str, schema: u32) {
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg(format!("-DID=\"{id}\""))
        .arg(format!("-DSCHEMA={schema}"))
        .arg("tests/fixtures/compat/plugin_http/native.c")
        .arg("-o")
        .arg(root.join(format!("{id}-v1.0.0.{}", std::env::consts::DLL_EXTENSION)))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
async fn request(
    router: &axum::Router,
    method: &str,
    path: &str,
    auth: bool,
    body: &[u8],
) -> Response<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("X-Example", "one")
        .header("X-Example", "two");
    if auth {
        builder = builder.header("Authorization", "Bearer secret");
    }
    let mut request = builder.body(Body::from(body.to_vec())).unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:12345".parse::<SocketAddr>().unwrap(),
    ));
    router.clone().oneshot(request).await.unwrap()
}
async fn bytes(response: Response<Body>) -> Vec<u8> {
    to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap()
        .to_vec()
}
async fn json(response: Response<Body>) -> Value {
    serde_json::from_slice(&bytes(response).await).unwrap()
}
fn output(app: &Arc<Application>) -> Arc<RedisOutput> {
    Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_routes_resources_authentication_priority_and_lifecycle() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    for (id, schema) in [("high", 11), ("low", 11), ("old", 5)] {
        compile(&plugins, id, schema);
    }
    let config = format!(
        "port: 8317\nauth-dir: {:?}\nplugins:\n  enabled: true\n  dir: {:?}\n  configs:\n    high: {{enabled: true, priority: 10}}\n    low: {{enabled: true, priority: 1}}\n    old: {{enabled: true, priority: 0}}\n",
        root.path().join("auth"),
        plugins
    );
    let path = root.path().join("config.yaml");
    std::fs::write(&path, &config).unwrap();
    let app = Application::open(
        Config::parse_yaml(config.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir: root.path().join("auth"),
            config_path: path,
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(root.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for plugin in app.management_plugins().await {
        let registration = plugin
            .adapter
            .native
            .rpc::<Value>(
                tokio_util::sync::CancellationToken::new(),
                "fixture.registrations",
                &json!({}),
            )
            .await
            .unwrap();
        assert_eq!(
            registration["registrations"],
            1,
            "{}",
            plugin.adapter.native.id()
        );
    }
    let router = router(app.clone(), output(&app), None, Some("secret".into()))
        .await
        .unwrap();
    let response = request(
        &router,
        "GET",
        "/v0/management/plugins/shared/details/config",
        true,
        b"",
    )
    .await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["x-plugin"], "high");
    assert_eq!(json(response).await, json!({"text":"<tag>&"}));
    assert_eq!(
        request(
            &router,
            "POST",
            "/v0/management/plugins/shared/run",
            false,
            b"private"
        )
        .await
        .status(),
        401
    );
    let response = request(
        &router,
        "POST",
        "/v0/management/plugins/shared/run?a=one&a=two&plus=a+b&bad=%gg&semi=a;b",
        true,
        &[0, 1, 255],
    )
    .await;
    assert_eq!(response.status(), 201);
    assert_eq!(response.headers()["x-plugin"], "high");
    assert_eq!(response.headers()["x-registers"], "1");
    assert_eq!(response.headers().get_all("set-cookie").iter().count(), 2);
    assert!(!response.headers().contains_key("x-unset"));
    let echo = json(response).await;
    assert_eq!(echo["Method"], "POST");
    assert_eq!(echo["Path"], "/v0/management/plugins/shared/run");
    assert_eq!(echo["Body"], STANDARD.encode([0, 1, 255]));
    assert_eq!(echo["Headers"]["X-Example"], json!(["one", "two"]));
    assert_eq!(echo["Query"], json!({"a":["one","two"],"plus":["a b"]}));
    assert!(echo["host_callback_id"].is_string());
    assert!(echo.get("RequestContext").is_none());
    let response = request(
        &router,
        "post",
        "/v0/management/plugins/shared/run",
        true,
        b"",
    )
    .await;
    assert_eq!(response.status(), 201);
    assert_eq!(json(response).await["Method"], "post");
    assert!(
        json(request(&router, "GET", "/v0/management/config", true, b"").await)
            .await
            .get("plugins")
            .is_some()
    );
    assert_eq!(
        request(
            &router,
            "GET",
            "/v0/management/plugins/fixture/config",
            true,
            b""
        )
        .await
        .status(),
        404
    );
    assert_eq!(
        request(&router, "GET", "/v0/management/legacy", true, b"")
            .await
            .status(),
        404
    );
    assert_eq!(
        request(&router, "GET", "/v0/management/status/", true, b"")
            .await
            .status(),
        404
    );
    assert_eq!(
        request(
            &router,
            "GET",
            "/v0/management/plugins/shared/:invalid",
            true,
            b""
        )
        .await
        .status(),
        404
    );
    let response = request(&router, "GET", "/v0/management/error", true, b"").await;
    assert_eq!(response.status(), 502);
    assert_eq!(response.headers()["x-content-type-options"], "nosniff");
    assert_eq!(bytes(response).await, b"plugin management handler failed\n");
    for path in ["dashboard", "legacy", "legacy-prefix"] {
        let response = request(
            &router,
            "GET",
            &format!("/v0/resource/plugins/high/{path}"),
            false,
            b"ignored",
        )
        .await;
        assert_eq!(response.status(), 200);
        assert_eq!(response.headers()["content-type"], "text/html");
        assert_eq!(response.headers()["x-registers"], "1");
        assert!(!response.headers().contains_key("x-unset"));
        assert_eq!(bytes(response).await, b"<h1>Resource</h1>");
    }
    let response = request(
        &router,
        "GET",
        "/v0/resource/plugins/high/binary",
        false,
        b"",
    )
    .await;
    assert_eq!(
        response.headers()["content-type"],
        "application/octet-stream"
    );
    assert_eq!(bytes(response).await, [0, 1, 2, 255]);
    for method in ["POST", "HEAD"] {
        assert_eq!(
            request(
                &router,
                method,
                "/v0/resource/plugins/high/dashboard",
                false,
                b""
            )
            .await
            .status(),
            404
        );
    }
    assert_eq!(
        request(
            &router,
            "GET",
            "/v0/resource/plugins/high/../escape",
            false,
            b""
        )
        .await
        .status(),
        404
    );
    let list = json(request(&router, "GET", "/v8/management/plugins", true, b"").await).await;
    let high = list["plugins"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["id"] == "high")
        .unwrap();
    assert_eq!(
        high["menus"],
        json!([{"path":"/v0/resource/plugins/high/dashboard","menu":"Dashboard","description":""},{"path":"/v0/resource/plugins/high/legacy","menu":"Legacy &lt;page&gt;","description":"old menu"}])
    );
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/plugin_http/oracle.json")).unwrap();
    for (name, method, path) in [
        ("status", "GET", "/v0/management/status"),
        (
            "run",
            "POST",
            "/v0/management/plugins/shared/run?a=one&a=two&plus=a+b&bad=%gg&semi=a;b",
        ),
        ("legacy_management", "GET", "/v0/management/legacy"),
        ("dashboard", "GET", "/v0/resource/plugins/high/dashboard"),
        ("binary", "GET", "/v0/resource/plugins/high/binary"),
        ("legacy", "GET", "/v0/resource/plugins/high/legacy"),
        (
            "legacy_prefix",
            "GET",
            "/v0/resource/plugins/high/legacy-prefix",
        ),
        ("head", "HEAD", "/v0/resource/plugins/high/dashboard"),
        ("error", "GET", "/v0/management/error"),
    ] {
        let response = request(&router, method, path, true, &[0, 1, 255]).await;
        let expected = &oracle["responses"][name];
        assert_eq!(
            response.status().as_u16(),
            expected["status"].as_u64().unwrap() as u16,
            "{name}"
        );
        for (key, values) in expected["headers"].as_object().unwrap() {
            let actual: Vec<_> = response
                .headers()
                .get_all(key)
                .iter()
                .map(|v| v.to_str().unwrap())
                .collect();
            assert_eq!(json!(actual), *values, "{name}: {key}");
        }
        let actual = bytes(response).await;
        let expected = STANDARD
            .decode(expected["body_base64"].as_str().unwrap())
            .unwrap();
        if name == "run" {
            let mut actual: Value = serde_json::from_slice(&actual).unwrap();
            actual.as_object_mut().unwrap().remove("host_callback_id");
            assert_eq!(actual, serde_json::from_slice::<Value>(&expected).unwrap());
        } else {
            assert_eq!(actual, expected, "{name}");
        }
    }
    // Reload while body collection is suspended must not invoke a stale native instance.
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let waiting = entered.notified();
    let stream = futures_util::stream::once({
        let entered = entered.clone();
        let release = release.clone();
        async move {
            entered.notify_one();
            release.notified().await;
            Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"old instance"))
        }
    });
    let mut stale_request = Request::builder()
        .method("POST")
        .uri("/v0/management/plugins/shared/run")
        .header("Authorization", "Bearer secret")
        .body(Body::from_stream(stream))
        .unwrap();
    stale_request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:12345".parse::<SocketAddr>().unwrap(),
    ));
    let stale = tokio::spawn(router.clone().oneshot(stale_request));
    waiting.await;
    app.management_save_plugin_config("high", Some(&json!({"enabled":false})), true)
        .await
        .unwrap();
    app.reload().await.unwrap();
    release.notify_one();
    let stale = stale.await.unwrap().unwrap();
    assert_eq!(stale.status(), 200);
    assert!(stale.headers().get("x-plugin").is_none());
    assert!(bytes(stale).await.is_empty());
    app.management_save_plugin_config("high", Some(&json!({"enabled":true})), true)
        .await
        .unwrap();
    app.reload().await.unwrap();
    let no_secret = oxyproxy_api::runtime::http::router(app.clone(), output(&app), None, None)
        .await
        .unwrap();
    assert_eq!(
        request(&no_secret, "GET", "/v0/management/status", true, b"")
            .await
            .status(),
        404
    );
    assert_eq!(
        request(
            &no_secret,
            "GET",
            "/v0/resource/plugins/high/dashboard",
            false,
            b""
        )
        .await
        .status(),
        200
    );
    for (id, winner) in [("high", "low"), ("low", "old")] {
        app.management_save_plugin_config(id, Some(&json!({"enabled":false})), true)
            .await
            .unwrap();
        app.reload().await.unwrap();
        let response = request(&router, "GET", "/v0/management/status", true, b"").await;
        assert_eq!(response.headers()["x-plugin"], winner);
        let expected = if winner == "old" {
            "&lt;tag&gt;&amp;"
        } else {
            "<tag>&"
        };
        assert_eq!(json(response).await, json!({"text":expected}));
        assert_eq!(
            request(
                &router,
                "GET",
                &format!("/v0/resource/plugins/{id}/dashboard"),
                false,
                b""
            )
            .await
            .status(),
            404
        );
    }
    assert_eq!(
        bytes(
            request(
                &router,
                "GET",
                "/v0/resource/plugins/old/dashboard",
                false,
                b""
            )
            .await
        )
        .await,
        b"<h1>Resource</h1>"
    );
    app.management_save_plugin_config("high", Some(&json!({"enabled":true})), true)
        .await
        .unwrap();
    app.reload().await.unwrap();
    assert_eq!(
        request(&router, "GET", "/v0/management/status", true, b"")
            .await
            .headers()["x-plugin"],
        "high"
    );
    assert_eq!(
        request(
            &router,
            "GET",
            "/v0/resource/plugins/high/dashboard",
            false,
            b""
        )
        .await
        .status(),
        200
    );
    for id in ["high", "old"] {
        app.management_save_plugin_config(id, Some(&json!({"enabled":false})), true)
            .await
            .unwrap();
        app.reload().await.unwrap();
    }
    assert_eq!(
        request(&router, "GET", "/v0/management/status", true, b"")
            .await
            .status(),
        404
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn reconfiguration_publishes_current_management_and_resource_routes() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    compile(&plugins, "fixture", 11);
    compile(&plugins, "fallback", 11);
    let config = json!({"port":8317,"auth-dir":root.path().join("auth"),
        "plugins":{"enabled":true,"dir":plugins,"configs":{"fixture":{"enabled":true,"priority":10},"fallback":{"enabled":true}}}});
    let config_bytes = serde_json::to_vec(&config).unwrap();
    let path = root.path().join("config.yaml");
    std::fs::write(&path, &config_bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&config_bytes).unwrap(),
        BackendConfig::Local {
            auth_dir: root.path().join("auth"),
            config_path: path,
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(root.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let routes = router(app.clone(), output(&app), None, Some("secret".into()))
        .await
        .unwrap();
    assert_eq!(
        request(&routes, "GET", "/v0/management/status", true, b"")
            .await
            .status(),
        200
    );
    assert_eq!(
        request(
            &routes,
            "GET",
            "/v0/resource/plugins/fixture/dashboard",
            false,
            b""
        )
        .await
        .status(),
        200
    );
    app.management_save_plugin_config("fixture", Some(&json!({"priority":20})), true)
        .await
        .unwrap();
    app.reload().await.unwrap();
    for plugin in app.management_plugins().await {
        let registration = plugin
            .adapter
            .native
            .rpc::<Value>(
                tokio_util::sync::CancellationToken::new(),
                "fixture.registrations",
                &json!({}),
            )
            .await
            .unwrap();
        assert_eq!(
            registration["registrations"],
            2,
            "{}",
            plugin.adapter.native.id()
        );
    }
    let response = request(&routes, "GET", "/v0/management/reconfigured", true, b"").await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["x-plugin"], "fixture");
    let previous = request(&routes, "GET", "/v0/management/status", true, b"").await;
    assert_eq!(previous.headers()["x-plugin"], "fallback");
    assert_eq!(
        bytes(
            request(
                &routes,
                "GET",
                "/v0/resource/plugins/fixture/updated-dashboard",
                false,
                b""
            )
            .await
        )
        .await,
        b"<h1>Resource</h1>"
    );
    let listing = json(request(&routes, "GET", "/v8/management/plugins", true, b"").await).await;
    let fixture = listing["plugins"]
        .as_array()
        .unwrap()
        .iter()
        .find(|plugin| plugin["id"] == "fixture")
        .unwrap();
    assert_eq!(
        fixture["menus"],
        json!([{"path":"/v0/resource/plugins/fixture/updated-dashboard","menu":"Updated dashboard","description":""}])
    );
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_provider_only_fallback_metadata_and_session_proxy_start_and_poll() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    for id in ["oauth-only", "oauth-peer", "oauth-low"] {
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg(format!("-DID=\"{id}\""))
            .arg("tests/fixtures/compat/plugin_http/oauth.c")
            .arg("-o")
            .arg(plugins.join(format!("{id}-v1.0.0.{}", std::env::consts::DLL_EXTENSION)))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    compile(&plugins, "management", 11);
    let config = format!(
        "port: 8317\nauth-dir: {:?}\noauth-model-alias:\n  claude:\n    - {{name: native-model, alias: public-model, fork: true}}\nplugins:\n  enabled: true\n  dir: {:?}\n  configs:\n    oauth-only: {{enabled: true, priority: 5}}\n    oauth-peer: {{enabled: true, priority: 5}}\n    oauth-low: {{enabled: true}}\n    management: {{enabled: true}}\n",
        root.path().join("auth"),
        plugins
    );
    let path = root.path().join("config.yaml");
    std::fs::write(&path, &config).unwrap();
    let app = Application::open(
        Config::parse_yaml(config.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir: root.path().join("auth"),
            config_path: path,
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(root.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let router = router(app.clone(), self::output(&app), None, Some("secret".into()))
        .await
        .unwrap();
    assert_eq!(
        app.management_auth_plugin("fixture-oauth")
            .await
            .unwrap()
            .native
            .id(),
        "oauth-only"
    );
    let dynamic = "/v0/management/fixture-oauth-auth-url?tenant=query&tenant=second&name=display-name&target_auth_id=opaque-target&auth_index=opaque-index&provider=opaque-provider&domain=opaque-domain&verify=opaque";
    assert_eq!(
        request(&router, "GET", dynamic, false, b"").await.status(),
        401
    );
    let response = request(&router, "GET", dynamic, true, b"").await;
    assert_eq!(response.status(), 200);
    let response = json(response).await;
    let echo: Value = serde_json::from_slice(
        &STANDARD
            .decode(
                response["url"]
                    .as_str()
                    .unwrap()
                    .strip_prefix("https://fixture.invalid/")
                    .unwrap(),
            )
            .unwrap(),
    )
    .unwrap();
    assert_eq!(echo["Provider"], "fixture-oauth");
    assert_eq!(
        echo["Metadata"],
        json!({
            "tenant": ["query", "second"],
            "name": "display-name",
            "target_auth_id": "opaque-target",
            "auth_index": "opaque-index",
            "provider": "opaque-provider",
            "domain": "opaque-domain",
            "verify": "opaque"
        })
    );
    assert_eq!(
        echo["BaseURL"],
        "http://127.0.0.1:8317/v0/management/oauth-callback"
    );
    // A plugin named like a builtin callback alias must retain its plugin identity.
    let response = json(
        request(
            &router,
            "GET",
            "/v8/management/oauth/auth-url?provider=OPENAI",
            true,
            b"",
        )
        .await,
    )
    .await;
    let echo: Value = serde_json::from_slice(
        &STANDARD
            .decode(
                response["url"]
                    .as_str()
                    .unwrap()
                    .strip_prefix("https://fixture.invalid/")
                    .unwrap(),
            )
            .unwrap(),
    )
    .unwrap();
    assert_eq!(echo["Provider"], "openai");
    let state = response["state"].as_str().unwrap();
    assert_eq!(
        request(
            &router,
            "POST",
            "/v8/management/oauth/callback",
            true,
            format!(r#"{{"provider":"codex","state":"{state}","error":"denied"}}"#).as_bytes()
        )
        .await
        .status(),
        400
    );
    // Fixed codex routes win even though the fixture also exports that identifier.
    for path in [
        "/v0/management/codex-auth-url",
        "/v8/management/oauth/auth-url?provider=CODEX",
    ] {
        let response = json(request(&router, "GET", path, true, b"").await).await;
        assert!(
            response["url"]
                .as_str()
                .unwrap()
                .starts_with("https://auth.openai.com/")
        );
    }
    // Only the fixed GET alias is builtin; other methods go directly to plugin login.
    for method in ["POST", "PATCH"] {
        let response = request(
            &router,
            method,
            "/v0/management/codex-auth-url?name=display-name&name=second&flow=device",
            true,
            b"not a JSON body",
        )
        .await;
        assert_eq!(response.status(), 200);
        let response = json(response).await;
        let echo: Value = serde_json::from_slice(
            &STANDARD
                .decode(
                    response["url"]
                        .as_str()
                        .unwrap()
                        .strip_prefix("https://fixture.invalid/")
                        .unwrap(),
                )
                .unwrap(),
        )
        .unwrap();
        assert_eq!(echo["Provider"], "codex");
        assert_eq!(
            echo["Metadata"],
            json!({"name": ["display-name", "second"], "flow": "device"})
        );
        assert_eq!(
            echo["BaseURL"],
            "http://127.0.0.1:8317/v0/management/oauth-callback"
        );
    }
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_url = format!("http://{}", proxy.local_addr().unwrap());
    let expected_proxy = proxy_url.clone();
    let proxy_task = tokio::spawn(async move {
        for stage in ["start", "poll"] {
            let (mut stream, _) = proxy.accept().await.unwrap();
            let mut data = Vec::new();
            let header_end = loop {
                let mut byte = [0];
                stream.read_exact(&mut byte).await.unwrap();
                data.push(byte[0]);
                if data.ends_with(b"\r\n\r\n") {
                    break data.len();
                }
            };
            let headers = String::from_utf8(data.clone()).unwrap();
            assert!(
                headers.starts_with(&format!(
                    "POST http://oauth.fixture.invalid/{stage} HTTP/1.1"
                )),
                "{headers}"
            );
            let length: usize = headers
                .lines()
                .find_map(|line| {
                    line.split_once(':')
                        .filter(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                        .map(|(_, value)| value.trim().parse().unwrap())
                })
                .unwrap();
            data.resize(header_end + length, 0);
            stream.read_exact(&mut data[header_end..]).await.unwrap();
            let request: Value = serde_json::from_slice(&data[header_end..]).unwrap();
            assert_eq!(request["Host"]["ProxyURL"], expected_proxy);
            assert_eq!(
                request["Host"]["OAuthModelAlias"],
                json!({"claude":[{"Name":"native-model","Alias":"public-model"}]})
            );
            if stage == "start" {
                assert_eq!(request["Metadata"]["tenant"], json!(["query", "second"]));
                assert_eq!(request["Metadata"]["body_only"], 7);
                assert_eq!(request["Metadata"]["domain"], "opaque-domain");
                assert!(request["Metadata"].get("provider").is_none());
                assert!(request["Metadata"].get("proxy_url").is_none());
                assert_eq!(
                    request["BaseURL"],
                    "http://127.0.0.1:8317/v8/management/oauth/callback"
                );
            } else {
                assert_eq!(
                    request["Metadata"],
                    json!({"probe":"oauth.fixture.invalid"})
                );
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                .await
                .unwrap();
        }
    });
    let body = json!({"provider":"fixture-oauth","proxy_url":proxy_url,"tenant":"body","body_only":7,"domain":"opaque-domain","probe":"oauth.fixture.invalid"}).to_string();
    let response = tokio::time::timeout(
        Duration::from_secs(3),
        request(
            &router,
            "POST",
            "/v8/management/oauth/auth-url?provider=fixture-oauth&tenant=query&tenant=second",
            true,
            body.as_bytes(),
        ),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), 200);
    let state = json(response).await["state"].as_str().unwrap().to_owned();
    let response = tokio::time::timeout(
        Duration::from_secs(3),
        request(
            &router,
            "GET",
            &format!("/v8/management/oauth/status?state={state}"),
            true,
            b"",
        ),
    )
    .await
    .unwrap();
    assert_eq!(json(response).await, json!({"status":"wait"}));
    tokio::time::timeout(Duration::from_secs(3), proxy_task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(app.management_host_summary()["ProxyURL"], "");
    for (disabled, owner) in [("oauth-only", "oauth-peer"), ("oauth-peer", "oauth-low")] {
        app.management_save_plugin_config(disabled, Some(&json!({"enabled":false})), true)
            .await
            .unwrap();
        app.reload().await.unwrap();
        assert_eq!(
            app.management_auth_plugin("fixture-oauth")
                .await
                .unwrap()
                .native
                .id(),
            owner
        );
    }
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn oauth_priority_owns_login_file_reload_and_refresh() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    for id in ["oauth-high", "oauth-low"] {
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg(format!("-DID=\"{id}\""))
            .arg("-DCOMPLETE_LOGIN")
            .arg("tests/fixtures/compat/plugin_http/oauth.c")
            .arg("-o")
            .arg(plugins.join(format!("{id}-v1.0.0.{}", std::env::consts::DLL_EXTENSION)))
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let auth_dir = root.path().join("auth");
    let config = format!(
        "port: 8317\nauth-dir: {auth_dir:?}\nforce-model-prefix: true\nplugins:\n  enabled: true\n  dir: {plugins:?}\n  configs:\n    oauth-high: {{enabled: true, priority: 5}}\n    oauth-low: {{enabled: true}}\n"
    );
    let path = root.path().join("config.yaml");
    std::fs::write(&path, &config).unwrap();
    let app = Application::open(
        Config::parse_yaml(config.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir: auth_dir.clone(),
            config_path: path,
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(root.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let router = router(app.clone(), self::output(&app), None, Some("secret".into()))
        .await
        .unwrap();
    let started = json(
        request(
            &router,
            "POST",
            "/v8/management/oauth/auth-url",
            true,
            br#"{"provider":"fixture-oauth","is_webui":true}"#,
        )
        .await,
    )
    .await;
    assert_eq!(started["url"], "https://fixture.invalid/oauth-high");
    let state = started["state"].as_str().unwrap();
    let status = json(
        request(
            &router,
            "GET",
            &format!("/v8/management/oauth/status?state={state}"),
            true,
            b"",
        )
        .await,
    )
    .await;
    assert_eq!(status, json!({"status":"ok"}));
    let saved: Value =
        serde_json::from_slice(&std::fs::read(auth_dir.join("priority-login.json")).unwrap())
            .unwrap();
    assert_eq!(saved["access_token"], "oauth-high-login");
    assert_eq!(saved["oauth_provider"], "fixture-oauth");
    app.reload().await.unwrap();
    let auth = app.scheduler.credential("priority-login.json").unwrap();
    assert_eq!(auth.attributes["parsed_by"], "oauth-high");
    assert_eq!(auth.attributes["oauth_provider"], "fixture-oauth");
    let refreshed = app
        .coordinator
        .management_refresh(&auth.id, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(refreshed.metadata["access_token"], "oauth-high-refreshed");
    assert_eq!(refreshed.metadata["user_id"], "owner");
    assert_eq!(
        refreshed.attributes["next_refresh_after"],
        "2099-01-01T00:00:00+00:00"
    );
    let target = auth_dir.join("priority-login.json");
    let persisted: Value = serde_json::from_slice(&std::fs::read(&target).unwrap()).unwrap();
    assert_eq!(persisted["access_token"], "oauth-high-refreshed");
    assert_eq!(persisted["oauth_provider"], "fixture-oauth");
    let before = json!({
        "type":"fixture-oauth", "portal":"fixture-oauth", "access_token":"old-access",
        "refresh_token":"old-refresh", "email":"user@example.invalid", "user_id":"owner",
        "disabled":true, "priority":7
    });
    std::fs::write(&target, before.to_string()).unwrap();
    app.reload().await.unwrap();
    let start = async |body: Value| {
        let response = request(
            &router,
            "POST",
            "/v8/management/oauth/auth-url",
            true,
            body.to_string().as_bytes(),
        )
        .await;
        assert_eq!(response.status(), 200);
        let payload = json(response).await;
        assert_eq!(payload["target_auth_id"], "priority-login.json");
        payload["state"].as_str().unwrap().to_owned()
    };
    let poll = async |state: &str| {
        let response = request(
            &router,
            "GET",
            &format!("/v8/management/oauth/status?state={state}"),
            true,
            b"",
        )
        .await;
        assert_eq!(response.status(), 200);
        json(response).await
    };
    let state = start(json!({
        "provider":"openai", "target_auth_id":"priority-login.json", "scenario":"recover",
        "verify":true, "verify_model":"fixture-model"
    }))
    .await;
    let completed = poll(&state).await;
    assert_eq!(
        completed,
        json!({
            "status":"ok", "auth_id":"priority-login.json", "saved":true, "adopted":true,
            "recovery_stage":"loaded", "renewal_state":"awaiting_first_renewal", "requires_sign_in":false,
            "inference_verified":false, "renewal_verified":false, "quota_blocked":false,
            "verification_error":"credential is disabled"
        })
    );
    assert_eq!(poll(&state).await, completed);
    let recovered = std::fs::read(&target).unwrap();
    let saved: Value = serde_json::from_slice(&recovered).unwrap();
    assert_eq!(saved["access_token"], "oauth-high-recover");
    assert_eq!(saved["oauth_provider"], "openai");
    assert_eq!(saved["priority"], 7);
    assert_eq!(saved["disabled"], true);
    assert!(saved.get("portal").is_none());
    assert!(saved.get("refresh_token").is_none());
    assert!(!auth_dir.join("new-login.json").exists());
    assert_eq!(
        app.scheduler
            .credential("priority-login.json")
            .unwrap()
            .metadata["access_token"],
        "oauth-high-recover"
    );

    let mismatch =
        start(json!({"target_auth_id":"priority-login.json","scenario":"wrong-account"})).await;
    assert_eq!(
        poll(&mismatch).await,
        json!({"status":"error","error":"Authenticated account does not match target credential"})
    );
    assert_eq!(std::fs::read(&target).unwrap(), recovered);

    let rejected = start(json!({
        "target_auth_id":"priority-login.json", "scenario":"poll-error",
        "proxy_url":"http://proxy-user:proxy-password@127.0.0.1:9999"
    }))
    .await;
    assert_eq!(
        poll(&rejected).await,
        json!({"status":"error","error":"Could not reach http://redacted@127.0.0.1:9999"})
    );
    assert_eq!(std::fs::read(&target).unwrap(), recovered);

    let save_failure =
        start(json!({"target_auth_id":"priority-login.json","scenario":"rollback"})).await;
    let config_path = root.path().join("config.yaml");
    std::fs::write(&config_path, "invalid: [").unwrap();
    assert_eq!(
        poll(&save_failure).await,
        json!({"status":"error","error":"Failed to save authentication tokens"})
    );
    std::fs::write(config_path, config).unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&std::fs::read(&target).unwrap()).unwrap(),
        saved
    );
    assert_eq!(
        app.scheduler
            .credential("priority-login.json")
            .unwrap()
            .metadata["access_token"],
        "oauth-high-recover"
    );

    std::fs::write(&target, before.to_string()).unwrap();
    app.reload().await.unwrap();
    assert_eq!(
        poll(&state).await,
        json!({
            "status":"ok", "auth_id":"priority-login.json", "saved":true, "adopted":false,
            "recovery_stage":"credential_saved", "adoption_error":"Credential was replaced in active runtime after login",
            "verification_error":"credential is disabled"
        })
    );
    app.shutdown().await.unwrap();
}
