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
    let router = router(app.clone(), output(&app), None, Some("secret".into()))
        .await
        .unwrap();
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
    let echo = json(response).await;
    assert_eq!(echo["Method"], "POST");
    assert_eq!(echo["Path"], "/v0/management/plugins/shared/run");
    assert_eq!(echo["Body"], STANDARD.encode([0, 1, 255]));
    assert_eq!(echo["Headers"]["X-Example"], json!(["one", "two"]));
    assert_eq!(echo["Query"], json!({"a":["one","two"],"plus":["a b"]}));
    assert!(echo["host_callback_id"].is_string());
    assert!(echo.get("RequestContext").is_none());
    let response = request(&router, "post", "/v0/management/plugins/shared/run", true, b"").await;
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
    release.notify_one();
    let stale = stale.await.unwrap().unwrap();
    assert_eq!(stale.status(), 200);
    assert!(stale.headers().get("x-plugin").is_none());
    assert!(bytes(stale).await.is_empty());
    app.management_save_plugin_config("high", Some(&json!({"enabled":true})), true)
        .await
        .unwrap();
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
    }
    assert_eq!(
        request(&router, "GET", "/v0/management/status", true, b"")
            .await
            .status(),
        404
    );
    app.shutdown().await.unwrap();
}
