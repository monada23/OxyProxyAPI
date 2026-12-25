use axum::{
    Router,
    body::{Body, to_bytes},
    extract::ConnectInfo,
    routing::post,
};
use http::{HeaderMap, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    http::legacy::ManagementAuth,
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::{finish_router, router},
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn request(
    router: &Router,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
    client: SocketAddr,
) -> http::Response<Body> {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json");
    if let Some(token) = token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    let mut request = request.body(Body::from(body.to_owned())).unwrap();
    request.extensions_mut().insert(ConnectInfo(client));
    router.clone().oneshot(request).await.unwrap()
}

async fn response_value(response: http::Response<Body>) -> (StatusCode, Value) {
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 2 << 20).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn cooldown_ids(app: &Application) -> BTreeSet<String> {
    app.scheduler
        .cooldown_state(Instant::now(), chrono::Utc::now())
        .iter()
        .filter_map(|record| record["auth_id"].as_str().map(str::to_owned))
        .collect()
}

fn usage_entry<'a>(usage: &'a Value, api_key: &str) -> &'a Value {
    let suffix = format!("|{api_key}");
    usage
        .as_object()
        .unwrap()
        .values()
        .filter_map(Value::as_object)
        .find_map(|provider| {
            provider
                .iter()
                .find(|(key, _)| key.ends_with(&suffix))
                .map(|(_, entry)| entry)
        })
        .unwrap_or_else(|| panic!("usage entry for {api_key:?} missing: {usage}"))
}

fn assert_usage(entry: &Value) {
    assert_eq!(entry["success"], 0);
    assert_eq!(entry["failed"], 1);
    let buckets = entry["recent_requests"].as_array().unwrap();
    assert_eq!(buckets.len(), 20);
    assert_eq!(
        buckets
            .iter()
            .map(|bucket| bucket["success"].as_i64().unwrap())
            .sum::<i64>(),
        0
    );
    assert_eq!(
        buckets
            .iter()
            .map(|bucket| bucket["failed"].as_i64().unwrap())
            .sum::<i64>(),
        1
    );
    assert!(buckets.iter().all(|bucket| {
        bucket.as_object().is_some_and(|bucket| {
            bucket.len() == 3
                && bucket.contains_key("time")
                && bucket.contains_key("success")
                && bucket.contains_key("failed")
        })
    }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_routes_expose_legacy_api_key_usage_and_reset_only_the_selected_cooldown() {
    let directory = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let observed = seen.clone();
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(
            move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
                let observed = observed.clone();
                async move {
                    observed.lock().unwrap().push((
                        headers["authorization"].to_str().unwrap().to_owned(),
                        body["model"].as_str().unwrap().to_owned(),
                    ));
                    http::Response::builder()
                        .status(StatusCode::TOO_MANY_REQUESTS)
                        .header("content-type", "application/json")
                        .header("retry-after", "3600")
                        .body(Body::from(
                            r#"{"error":{"message":"quota exhausted","type":"rate_limit_error"}}"#,
                        ))
                        .unwrap()
                }
            },
        ),
    );
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let upstream_task = tokio::spawn(async move {
        axum::serve(listener, upstream)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });

    let auth_dir = directory.path().join("auth");
    let config_path = directory.path().join("config.yaml");
    let bytes = serde_json::to_vec(&json!({
        "port": 8317,
        "auth-dir": auth_dir,
        "api-keys": ["downstream-secret"],
        "request-retry": 0,
        "save-cooldown-status": true,
        "openai-compatibility": [
            {
                "name": "LoopA",
                "base-url": endpoint,
                "api-key-entries": [{"api-key": "upstream-a"}],
                "models": [{"name": "native-a", "alias": "public-a"}]
            },
            {
                "name": "LoopB",
                "base-url": endpoint,
                "api-key-entries": [{"api-key": "upstream-b"}],
                "models": [{"name": "native-b", "alias": "public-b"}]
            }
        ]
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
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let redis = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(Default::default()),
        UsageOutput::default(),
    ));
    let router = router(app.clone(), redis, None, Some("management-secret".into()))
        .await
        .unwrap();
    let router = finish_router(router, app.config.clone(), false);
    let client = "127.0.0.1:33221".parse::<SocketAddr>().unwrap();

    for model in ["public-a", "public-b"] {
        let body = json!({
            "model": model,
            "messages": [{"role": "user", "content": "probe"}]
        })
        .to_string();
        let response = request(
            &router,
            "POST",
            "/v1/chat/completions",
            Some("downstream-secret"),
            &body,
            client,
        )
        .await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let _ = to_bytes(response.into_body(), 2 << 20).await.unwrap();
    }
    app.tasks.join().await.unwrap();

    let auth_a = app
        .scheduler
        .credentials()
        .into_iter()
        .find(|auth| {
            auth.attributes
                .get("api_key")
                .is_some_and(|key| key == "upstream-a")
        })
        .unwrap();
    let auth_b = app
        .scheduler
        .credentials()
        .into_iter()
        .find(|auth| {
            auth.attributes
                .get("api_key")
                .is_some_and(|key| key == "upstream-b")
        })
        .unwrap();
    assert_ne!(auth_a.id, auth_b.id);
    assert_eq!(
        cooldown_ids(&app),
        BTreeSet::from([auth_a.id.to_string(), auth_b.id.to_string()])
    );
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        [
            ("Bearer upstream-a".into(), "native-a".into()),
            ("Bearer upstream-b".into(), "native-b".into()),
        ]
    );

    let usage_v0 = request(
        &router,
        "GET",
        "/v0/management/api-key-usage",
        Some("management-secret"),
        "",
        client,
    )
    .await;
    let (status, usage_v0) = response_value(usage_v0).await;
    assert_eq!(status, StatusCode::OK);
    assert_usage(usage_entry(&usage_v0, "upstream-a"));
    assert_usage(usage_entry(&usage_v0, "upstream-b"));

    let usage_v8 = request(
        &router,
        "GET",
        "/v8/management/observability/usage/api-keys",
        Some("management-secret"),
        "",
        client,
    )
    .await;
    let (status, usage_v8) = response_value(usage_v8).await;
    assert_eq!(status, StatusCode::OK);
    assert_usage(usage_entry(&usage_v8, "upstream-a"));
    assert_usage(usage_entry(&usage_v8, "upstream-b"));

    for (method, path, body, ip) in [
        ("GET", "/v0/management/api-key-usage", "", "127.0.0.2:33221"),
        (
            "POST",
            "/v0/management/reset-quota",
            "{}",
            "127.0.0.3:33221",
        ),
        (
            "GET",
            "/v8/management/observability/usage/api-keys",
            "",
            "127.0.0.4:33221",
        ),
        (
            "POST",
            "/v8/management/routing/cooldown/reset",
            "{}",
            "127.0.0.5:33221",
        ),
    ] {
        let denied = request(&router, method, path, None, body, ip.parse().unwrap()).await;
        assert_eq!(denied.status(), StatusCode::UNAUTHORIZED, "{method} {path}");
    }

    let reset_a = request(
        &router,
        "POST",
        "/v0/management/reset-quota",
        Some("management-secret"),
        &json!({"auth_index": auth_a.auth_index}).to_string(),
        client,
    )
    .await;
    let (status, reset_a) = response_value(reset_a).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reset_a["status"], "ok");
    assert_eq!(reset_a["auth_index"], auth_a.auth_index.as_ref());
    assert!(reset_a["models"].is_array());
    assert_eq!(cooldown_ids(&app), BTreeSet::from([auth_b.id.to_string()]));
    let persisted = app
        .authority
        .as_ref()
        .unwrap()
        .load_cooldown_state()
        .await
        .unwrap();
    assert_eq!(
        persisted
            .iter()
            .filter_map(|record| record["auth_id"].as_str().map(str::to_owned))
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([auth_b.id.to_string()])
    );

    let reset_b = request(
        &router,
        "POST",
        "/v8/management/routing/cooldown/reset",
        Some("management-secret"),
        &json!({"auth_index": auth_b.auth_index}).to_string(),
        client,
    )
    .await;
    let (status, reset_b) = response_value(reset_b).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reset_b["status"], "ok");
    assert_eq!(reset_b["auth_index"], auth_b.auth_index.as_ref());
    assert!(reset_b["models"].is_array());
    assert!(cooldown_ids(&app).is_empty());
    assert!(
        app.authority
            .as_ref()
            .unwrap()
            .load_cooldown_state()
            .await
            .unwrap()
            .is_empty()
    );

    let usage_after_reset = request(
        &router,
        "GET",
        "/v8/management/observability/usage/api-keys",
        Some("management-secret"),
        "",
        client,
    )
    .await;
    let (status, usage_after_reset) = response_value(usage_after_reset).await;
    assert_eq!(status, StatusCode::OK);
    assert_usage(usage_entry(&usage_after_reset, "upstream-a"));
    assert_usage(usage_entry(&usage_after_reset, "upstream-b"));

    app.shutdown().await.unwrap();
    stop.cancel();
    upstream_task.await.unwrap();
}
