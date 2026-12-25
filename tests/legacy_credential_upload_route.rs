use axum::{
    body::{Body, to_bytes},
    extract::ConnectInfo,
    http::{Request, StatusCode, header},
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
use serde_json::Value;
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tower::ServiceExt;

#[tokio::test]
async fn v0_auth_file_multipart_upload_persists_and_publishes_credential() {
    let directory = tempfile::tempdir().unwrap();
    let auth_dir = directory.path().join("auth");
    std::fs::create_dir(&auth_dir).unwrap();
    let config_path = directory.path().join("config.yaml");
    let config = format!("port: 8317\nauth-dir: {}\n", auth_dir.display());
    std::fs::write(&config_path, &config).unwrap();
    let app = Application::open(
        Config::parse_yaml(config.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir: auth_dir.clone(),
            config_path,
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
    let output = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let management_key = "credential-upload-management";
    let router = router(app.clone(), output, None, Some(management_key.into()))
        .await
        .unwrap();

    let source: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_auth_operations/source.json"
    ))
    .unwrap();
    let mut credential: Value = serde_json::from_str(source[0]["input"].as_str().unwrap()).unwrap();
    credential.as_object_mut().unwrap().remove("refresh_token");
    let credential_json = serde_json::to_string_pretty(&credential).unwrap();
    let multipart = format!(
        "--credential-upload\r\nContent-Disposition: form-data; name=\"file\"; filename=\"fixture.json\"\r\nContent-Type: application/json\r\n\r\n{credential_json}\r\n--credential-upload--\r\n"
    );
    let mut request = Request::builder()
        .method("POST")
        .uri("/v0/management/auth-files")
        .header(
            header::CONTENT_TYPE,
            "multipart/form-data; boundary=credential-upload",
        )
        .header(header::AUTHORIZATION, format!("Bearer {management_key}"))
        .body(Body::from(multipart))
        .unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
    ));
    let response = router.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    assert!(!response.headers()["x-cpa-server-id"].is_empty());
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        source[0]["body"]
    );
    assert_eq!(
        std::fs::read(auth_dir.join("fixture.json")).unwrap(),
        credential_json.as_bytes()
    );
    let published = app.scheduler.credential("fixture.json").unwrap();
    assert_eq!(published.id.as_ref(), "fixture.json");
    assert_eq!(published.file_name.as_ref(), "fixture.json");
    assert_eq!(published.provider.as_ref(), "codex");
    assert_eq!(published.label.as_ref(), "fixture@example.invalid");
    assert!(!published.disabled);
    let mut expected: Vec<_> = app
        .catalogs
        .models("codex-pro")
        .iter()
        .map(|model| model.id.clone())
        .collect();
    expected.sort_unstable();
    assert_eq!(published.models.as_ref(), expected.as_slice());
    assert_eq!(
        published.metadata["access_token"],
        credential["access_token"]
    );
    assert_eq!(published.metadata["unknown"], credential["unknown"]);
    app.shutdown().await.unwrap();
}
