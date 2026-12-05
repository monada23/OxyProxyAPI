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
    let group = value(response).await;
    assert_eq!(group["name"], "team");
    let group_id = group["id"].as_i64().unwrap();
    assert_eq!(
        app.store
            .as_ref()
            .unwrap()
            .provider_groups(None, 10)
            .await
            .unwrap()[0]
            .id,
        group_id
    );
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
