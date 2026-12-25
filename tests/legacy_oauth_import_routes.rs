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
use serde_json::{Value, json};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tower::ServiceExt;

#[tokio::test]
async fn legacy_vertex_import_routes_persist_and_publish_credentials() {
    let directory = tempfile::tempdir().unwrap();
    let auth_dir = directory.path().join("auth");
    std::fs::create_dir(&auth_dir).unwrap();
    let config_path = directory.path().join("config.yaml");
    let management_key = "oauth-import-route-management";
    let management_hash = bcrypt::hash(management_key, 4).unwrap();
    let config = format!(
        "port: 8317\nauth-dir: {}\nremote-management:\n  secret-key: {management_hash}\n",
        auth_dir.display()
    );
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
    let router = router(app.clone(), output, None, None).await.unwrap();
    let private_key = include_str!("fixtures/server-key.pem");
    let normalized_key = String::from_utf8(
        btls::pkey::PKey::private_key_from_pem(private_key.as_bytes())
            .unwrap()
            .rsa()
            .unwrap()
            .private_key_to_pem()
            .unwrap(),
    )
    .unwrap();
    let cases = [
        (
            "/v0/management/vertex/import",
            "legacy-v0-import",
            "v0-import@example.invalid",
            "europe-west4",
        ),
        (
            "/v8/management/oauth/import?provider=vertex",
            "legacy-v8-import",
            "v8-import@example.invalid",
            "asia-northeast1",
        ),
    ];

    for (route, project, email, location) in cases {
        let mut account = json!({
            "type": "service_account",
            "project_id": project,
            "private_key_id": format!("{project}-key"),
            "private_key": private_key,
            "client_email": email,
        });
        let multipart = format!(
            "--oauth-import\r\nContent-Disposition: form-data; name=\"location\"\r\n\r\n{location}\r\n--oauth-import\r\nContent-Disposition: form-data; name=\"file\"; filename=\"service-account.json\"\r\nContent-Type: application/json\r\n\r\n{account}\r\n--oauth-import--\r\n"
        );
        let mut request = Request::builder()
            .method("POST")
            .uri(route)
            .header(header::AUTHORIZATION, format!("Bearer {management_key}"))
            .header(
                header::CONTENT_TYPE,
                "multipart/form-data; boundary=oauth-import",
            )
            .body(Body::from(multipart))
            .unwrap();
        request.extensions_mut().insert(ConnectInfo(
            "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
        ));
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(status, StatusCode::OK, "{route}: {body}");
        let name = format!("vertex-{project}.json");
        let path = auth_dir.join(&name);
        assert_eq!(
            body,
            json!({
                "status": "ok",
                "auth-file": path.to_string_lossy(),
                "project_id": project,
                "email": email,
                "location": location,
            }),
            "{route}"
        );
        account["private_key"] = json!(normalized_key);
        let expected = json!({
            "type": "vertex",
            "project_id": project,
            "email": email,
            "location": location,
            "label": format!("{project} ({email})"),
            "service_account": account,
        });
        let persisted: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(persisted, expected, "{route}");
        let credential = app.scheduler.credential(&name).unwrap();
        assert_eq!(credential.provider.as_ref(), "vertex");
        assert_eq!(credential.file_name.as_ref(), name);
        assert!(!credential.disabled);
        for field in [
            "project_id",
            "email",
            "location",
            "label",
            "service_account",
        ] {
            assert_eq!(
                credential.metadata[field], persisted[field],
                "{route}: {field}"
            );
        }
    }

    app.reload().await.unwrap();
    assert_eq!(app.scheduler.credentials().len(), cases.len());
    for (_, project, email, location) in cases {
        let credential = app
            .scheduler
            .credential(&format!("vertex-{project}.json"))
            .unwrap();
        assert_eq!(credential.metadata["project_id"], project);
        assert_eq!(credential.metadata["email"], email);
        assert_eq!(credential.metadata["location"], location);
        assert_eq!(
            credential.metadata["service_account"]["private_key"],
            normalized_key
        );
    }
    app.shutdown().await.unwrap();
}
