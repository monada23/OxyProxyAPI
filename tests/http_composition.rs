use axum::{
    body::{Body, to_bytes},
    extract::ConnectInfo,
};
use bytes::Bytes;
use http::{Request, StatusCode};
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
};
use serde_json::{Value, json};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tower::ServiceExt;

async fn request(
    router: &axum::Router,
    method: &str,
    path: &str,
    body: Body,
) -> axum::response::Response {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("Authorization", "Bearer management-secret")
        .header("Content-Type", "application/json")
        .body(body)
        .unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
    ));
    router.clone().oneshot(request).await.unwrap()
}
async fn value(response: axum::response::Response) -> Value {
    assert!(response.status().is_success(), "{}", response.status());
    serde_json::from_slice(&to_bytes(response.into_body(), 1024 * 1024).await.unwrap()).unwrap()
}
#[tokio::test]
async fn composed_management_uses_application_authorities_and_one_destructive_usage_queue() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("config.yaml");
    let auth_dir = directory.path().join("auth");
    let bytes = format!("port: 8317\nauth-dir: {}\n", auth_dir.display());
    std::fs::write(&path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(bytes.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path: path.clone(),
        },
        ApplicationOptions {
            watch_interval: Duration::from_secs(3600),
            local_model: true,
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let redis = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let router = router(
        app.clone(),
        redis.clone(),
        None,
        Some("  management-secret\n".into()),
    )
    .await
    .unwrap();
    let router = finish_router(router, app.config.clone(), false);
    let response = request(&router, "GET", "/healthz", Body::empty()).await;
    assert_eq!(value(response).await, json!({"status":"ok"}));
    let response = request(
        &router,
        "PUT",
        "/v0/management/debug",
        Body::from(r#"{"value":true}"#),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    app.tasks.join().await.unwrap();
    assert_eq!(
        app.config.read().unwrap().get("debug"),
        Some(&Value::Bool(true))
    );
    assert_eq!(
        Config::parse_yaml(&std::fs::read(&path).unwrap())
            .unwrap()
            .get("debug"),
        Some(&Value::Bool(true))
    );
    let response = request(
        &router,
        "GET",
        "/v8/management/server/server-id",
        Body::empty(),
    )
    .await;
    let server_id = response
        .headers()
        .get("x-cpa-server-id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert_eq!(value(response).await, json!({"server-id":server_id}));
    let committed_id = "90c50b83-875e-405b-8615-eaa744fe823c";
    let response = request(
        &router,
        "PATCH",
        "/v8/management/config/server/server-id",
        Body::from(serde_json::to_vec(committed_id).unwrap()),
    )
    .await;
    assert_eq!(response.headers()["x-cpa-server-id"], committed_id);
    assert_eq!(value(response).await["server-id"], committed_id);
    let response = request(&router, "GET", "/v8/management/config.yaml", Body::empty()).await;
    assert_eq!(response.headers()["x-cpa-server-id"], committed_id);
    let bytes = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(
        Config::parse_yaml(&bytes)
            .unwrap()
            .get("server.server-id")
            .and_then(Value::as_str),
        Some(committed_id)
    );
    let response = request(
        &router,
        "GET",
        "/v8/management/server/server-id",
        Body::empty(),
    )
    .await;
    assert_eq!(response.headers()["x-cpa-server-id"], committed_id);
    assert_eq!(value(response).await["server-id"], committed_id);
    let response = request(
        &router,
        "POST",
        "/v8/management/oxyproxy/provider-groups",
        Body::from(r#"{"name":"team","provider_ids":[]}"#),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    for path in ["/v8/management/models", "/v1/usage"] {
        assert_eq!(
            request(&router, "GET", path, Body::empty()).await.status(),
            StatusCode::NOT_FOUND
        );
    }
    redis
        .publish_usage(Bytes::from_static(br#"{"request_id":"one"}"#))
        .await;
    redis.publish_usage(Bytes::from_static(b"two")).await;
    let response = request(
        &router,
        "GET",
        "/v8/management/observability/usage/queue?count=2",
        Body::empty(),
    )
    .await;
    assert_eq!(value(response).await, json!([{"request_id":"one"}, "two"]));
    assert!(redis.pop_oldest(1).await.is_empty());
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("OPTIONS")
                .uri("/v8/management/config")
                .header(
                    "Access-Control-Request-Headers",
                    "Authorization, X-Client-Feature",
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    let allowed = response.headers()["access-control-allow-headers"]
        .to_str()
        .unwrap();
    assert!(allowed.contains("Authorization"));
    assert!(allowed.contains("X-Client-Feature"));
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn pinned_public_inventory_reaches_composed_authentication_boundaries() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("config.yaml");
    let auth_dir = directory.path().join("auth");
    let bytes = format!(
        "port: 8317\nauth-dir: {}\napi-keys: [inventory-secret]\n",
        auth_dir.display()
    );
    std::fs::write(&path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(bytes.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path: path,
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let redis = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let router = router(app.clone(), redis, None, None).await.unwrap();
    let inventory: Value =
        serde_json::from_str(include_str!("fixtures/compat/routes.json")).unwrap();
    for route in inventory.as_array().unwrap() {
        let template = route["path"].as_str().unwrap();
        if template.starts_with("/v0/management/")
            || template.starts_with("/v8/management/")
            || template == "/management.html"
        {
            continue;
        }
        let method = route["method"].as_str().unwrap();
        let path = template
            .replace(":video_id", "fixture")
            .replace(":request_id", "fixture")
            .replace(":call_id", "fixture")
            .replace("*model", "fixture")
            .replace("*action", "fixture:generateContent");
        let expected = if template == "/"
            || template == "/healthz"
            || matches!(
                template,
                "/anthropic/callback" | "/antigravity/callback" | "/codex/callback"
            ) {
            StatusCode::OK
        } else if matches!(template, "/callback" | "/devin/callback") {
            StatusCode::BAD_REQUEST
        } else if template == "/v1/tunnel" && method != "GET" {
            StatusCode::METHOD_NOT_ALLOWED
        } else {
            StatusCode::UNAUTHORIZED
        };
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(&path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected, "{method} {template}");
        if method == "GET" && !matches!(template, "/healthz" | "/v1/tunnel") {
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("HEAD")
                        .uri(&path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "HEAD {template}");
            let response = router
                .clone()
                .oneshot(
                    Request::builder()
                        .method("TRACE")
                        .uri(&path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "TRACE {template}");
        }
    }
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn forwarded_client_identity_reaches_the_usage_queue_with_gin_text_and_hop_semantics() {
    let directory = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap();
    let stop = tokio_util::sync::CancellationToken::new();
    let upstream_stop = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            axum::Router::new().route(
                "/chat/completions",
                axum::routing::post(|| async {
                    axum::Json(
                        json!({"id":"synthetic","model":"model","choices":[{"index":0,
                "message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
                "usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}),
                    )
                }),
            ),
        )
        .with_graceful_shutdown(upstream_stop.cancelled_owned())
        .await
        .unwrap();
    });
    let auth_dir = directory.path().join("auth");
    let path = directory.path().join("config.yaml");
    let document = json!({"port":0, "auth-dir":auth_dir, "proxy-url":"direct",
        "api-keys":["synthetic-key"], "usage-statistics-enabled":true,
        "trusted-proxies":["10.0.0.0/8", "::ffff:192.0.2.0/120"],
        "openai-compatibility":[{"name":"synthetic", "base-url":format!("http://{upstream}"),
            "api-key-entries":[{"api-key":"synthetic-upstream"}],"models":[{"name":"model"}]}]});
    std::fs::write(&path, document.to_string()).unwrap();
    let app = Application::open(
        Config::parse_yaml(document.to_string().as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path: path,
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let redis = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let routes = router(app.clone(), redis.clone(), None, None)
        .await
        .unwrap();
    redis.set_enabled(true);
    for (peer, forwarded, real, expected) in [
        (
            "10.0.0.1:1234",
            "garbage, 203.0.113.7, 10.0.0.2",
            "127.0.0.1",
            "203.0.113.7",
        ),
        (
            "10.0.0.1:1234",
            "garbage, 10.0.0.2",
            "198.51.100.9, 10.0.0.2",
            "198.51.100.9",
        ),
        (
            "10.0.0.1:1234",
            " 2001:0DB8:0:0:0:0:0:1 ",
            "",
            "2001:0DB8:0:0:0:0:0:1",
        ),
        (
            "10.0.0.1:1234",
            " ::ffff:192.0.2.1 ",
            "",
            "::ffff:192.0.2.1",
        ),
        ("192.0.2.1:1234", "203.0.113.7", "", "203.0.113.7"),
    ] {
        let mut request = Request::post("/v1/chat/completions")
            .header("authorization", "Bearer synthetic-key")
            .header("content-type", "application/json")
            .header("x-forwarded-for", forwarded)
            .header("x-real-ip", real)
            .body(Body::from(
                r#"{"model":"model","messages":[{"role":"user","content":"hi"}]}"#,
            ))
            .unwrap();
        request
            .extensions_mut()
            .insert(ConnectInfo(peer.parse::<SocketAddr>().unwrap()));
        let response = routes.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["choices"][0]["message"]["content"],
            "ok"
        );
        app.coordinator.tasks.join().await.unwrap();
        let records = redis.pop_oldest(2).await;
        assert_eq!(records.len(), 1);
        let record: Value = serde_json::from_slice(&records[0]).unwrap();
        assert_eq!(record["resolved_client_ip"], expected);
        assert_eq!(
            record["client_ip"],
            peer.parse::<SocketAddr>().unwrap().ip().to_string()
        );
        assert_eq!(record["x_forwarded_for"], forwarded.trim());
    }
    app.shutdown().await.unwrap();
    stop.cancel();
    server.await.unwrap();
}
