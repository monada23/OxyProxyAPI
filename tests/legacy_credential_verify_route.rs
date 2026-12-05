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
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

#[tokio::test]
async fn runtime_credential_verify_route_probes_the_selected_local_account() {
    let directory = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let seen = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
    let observed = seen.clone();
    let upstream = Router::new().route(
        "/v1/chat/completions",
        post(move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| {
            let observed = observed.clone();
            async move {
                observed.lock().unwrap().push((
                    headers["authorization"].to_str().unwrap().to_owned(),
                    body,
                ));
                http::Response::builder()
                    .header("content-type", "text/event-stream")
                    .body(Body::from(concat!(
                        "data: {\"id\":\"probe\",\"object\":\"chat.completion.chunk\",\"model\":\"probe-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"pong\"},\"finish_reason\":null}]}\n\n",
                        "data: {\"id\":\"probe\",\"object\":\"chat.completion.chunk\",\"model\":\"probe-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n",
                        "data: [DONE]\n\n",
                    )))
                    .unwrap()
            }
        }),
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
    std::fs::create_dir(&auth_dir).unwrap();
    let config_path = directory.path().join("config.yaml");
    let config = serde_json::to_vec(&json!({
        "port": 8317,
        "auth-dir": auth_dir,
        "request-retry": 0,
        "openai-compatibility": [{
            "name": "probe-provider",
            "base-url": endpoint,
            "api-key-entries": [{"api-key": "selected-account"}],
            "models": [{"name": "probe-model"}]
        }]
    }))
    .unwrap();
    std::fs::write(&config_path, &config).unwrap();
    let app = Application::open(
        Config::parse_yaml(&config).unwrap(),
        BackendConfig::Local { auth_dir, config_path },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let credential = app.scheduler.credentials().pop().unwrap();
    let redis = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(Default::default()),
        UsageOutput::default(),
    ));
    let router = router(app.clone(), redis, None, Some("management-secret".into()))
        .await
        .unwrap();
    let router = finish_router(router, app.config.clone(), false);
    let mut request = Request::builder()
        .method("POST")
        .uri("/v8/management/credentials/verify")
        .header("authorization", "Bearer management-secret")
        .header("content-type", "application/json")
        .body(Body::from(
            json!({"auth_index": credential.auth_index, "model": "probe-model"}).to_string(),
        ))
        .unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
    ));
    let response = router.oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 2 << 20).await.unwrap();

    app.shutdown().await.unwrap();
    stop.cancel();
    upstream_task.await.unwrap();

    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "ok");
    assert_eq!(body["verified"], true);
    assert_eq!(body["inference_verified"], true);
    assert_eq!(body["credential"]["id"], credential.id.as_ref());
    assert_eq!(body["credential"]["auth_index"], credential.auth_index.as_ref());
    assert_eq!(body["credential"]["inference_verified"], true);
    assert_eq!(body["credential"]["recovery_stage"], "inference_verified");
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, "Bearer selected-account");
    assert_eq!(seen[0].1["model"], "probe-model");
    assert_eq!(seen[0].1["stream"], true);
    assert_eq!(
        seen[0].1["messages"],
        json!([{"role": "user", "content": [{"type": "text", "text": "ping"}]}])
    );
}
