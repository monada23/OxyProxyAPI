use axum::{
    Router,
    body::{Body, to_bytes},
    routing::post,
};
use http::{Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::ScopeSnapshot,
    http::legacy::{LegacyOperation, ManagementAuth, ManagementAuthConfig, ReadOperations},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::router,
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

#[tokio::test]
async fn saved_credential_regex_policy_survives_reload_and_overrides_global_cooling() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, Router::new().route("/v1/messages", post(|| async {
            (StatusCode::BAD_REQUEST, [("content-type", "application/json")],
                r#"{"type":"error","error":{"type":"invalid_request_error","message":"upstream 400 fixture"}}"#)
        }))).with_graceful_shutdown(stopped.cancelled_owned()).await.unwrap();
    });
    for (action, global_action, ready) in [
        ("stop", "stop-and-cooldown", true),
        ("stop-and-cooldown", "stop", false),
    ] {
        let root = tempfile::tempdir().unwrap();
        let auth_dir = root.path().join("auth");
        std::fs::create_dir(&auth_dir).unwrap();
        std::fs::write(
            auth_dir.join("policy.json"),
            json!({
                "type":"claude", "access_token":"local-fixture-token", "models":["policy-model"],
                "base_url":endpoint, "proxy_url":"direct"
            })
            .to_string(),
        )
        .unwrap();
        let catalog = root.path().join("models.json");
        std::fs::write(
            &catalog,
            json!({"claude":[{"id":"policy-model"}]}).to_string(),
        )
        .unwrap();
        let config = json!({
            "port":8317,"auth-dir":auth_dir,"api-keys":["policy-public"],
            "models":{"catalog":catalog},"request-retry":0,
            "oauth-request-scoped-errors":{"claude":[{
                "status":400,"match":["upstream 400 fixture"],"action":global_action
            }]}
        });
        let bytes = serde_json::to_vec(&config).unwrap();
        let config_path = root.path().join("config.yaml");
        std::fs::write(&config_path, &bytes).unwrap();
        let app = Application::open(
            Config::parse_yaml(&bytes).unwrap(),
            BackendConfig::Local {
                auth_dir: auth_dir.clone(),
                config_path,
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
        let refreshed = ReadOperations::new(app.clone())
            .handle(
                LegacyOperation::RefreshModelDefinitions,
                Request::post("/v8/management/models/refresh")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(refreshed.status(), StatusCode::OK);
        let output = Arc::new(RedisOutput::new(
            app.config.clone(),
            ManagementAuth::new(ManagementAuthConfig::default()),
            UsageOutput::default(),
        ));
        let routes = router(app.clone(), output, None, Some("policy-management".into()))
            .await
            .unwrap();
        let response = routes
            .clone()
            .oneshot(
                Request::patch("/v8/management/credentials/fields")
                    .header("authorization", "Bearer policy-management")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"name":"policy.json","request_scoped_errors":[{
                            "status":400,"match-regexr":["upstream [0-9]+ fixture"],"action":action
                        }]})
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        app.reload().await.unwrap();
        let response = routes
            .oneshot(
                Request::post("/v1/messages")
                    .header("authorization", "Bearer policy-public")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"model":"policy-model","max_tokens":16,
                            "messages":[{"role":"user","content":"policy transition"}]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{action}");
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap())
                .unwrap();
        assert_eq!(body["error"]["message"], "upstream 400 fixture");
        app.tasks.join().await.unwrap();
        assert_eq!(
            app.registry
                .available(&ScopeSnapshot::default(), Instant::now())
                .iter()
                .any(|model| model.id.as_ref() == "policy-model"),
            ready,
            "{action}"
        );
        app.shutdown().await.unwrap();
    }
    stop.cancel();
    server.await.unwrap();
}
