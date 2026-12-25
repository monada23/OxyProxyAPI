use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    extract::ConnectInfo,
    http::{HeaderMap, Request, StatusCode, header},
};
use oxyproxy_api::{
    config::Config,
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    registry::ModelInfo,
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::router,
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use std::{net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tower::ServiceExt;

const SOURCE: &str = include_str!("fixtures/compat/legacy_auth_operations/source.json");
const ROOTS: [&str; 2] = ["/v0/management/auth-files", "/v8/management/credentials"];
const MANAGEMENT_KEY: &str = "credential-route-management";

async fn setup(directory: &Path) -> (Arc<Application>, Router) {
    let auth_dir = directory.join("auth");
    std::fs::create_dir(&auth_dir).unwrap();
    let source: Value = serde_json::from_str(SOURCE).unwrap();
    let mut credential: Value = serde_json::from_str(source[0]["input"].as_str().unwrap()).unwrap();
    // Keep the native oracle fixture, but remove its grant so no provider token exchange is possible.
    credential.as_object_mut().unwrap().remove("refresh_token");
    std::fs::write(
        auth_dir.join("fixture.json"),
        serde_json::to_vec_pretty(&credential).unwrap(),
    )
    .unwrap();
    let config_path = directory.join("config.yaml");
    let config = format!("port: 8317\nauth-dir: {}\n", auth_dir.display());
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
    let router = router(app.clone(), output, None, Some(MANAGEMENT_KEY.into()))
        .await
        .unwrap();
    (app, router)
}

async fn call(
    router: &Router,
    method: &str,
    path: &str,
    body: &str,
    key: Option<&str>,
) -> (StatusCode, HeaderMap, Bytes) {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(key) = key {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {key}"));
    }
    let mut request = builder.body(Body::from(body.to_owned())).unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
    ));
    let response = router.clone().oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    (
        parts.status,
        parts.headers,
        to_bytes(body, 1 << 20).await.unwrap(),
    )
}

#[tokio::test]
async fn credential_management_aliases_require_management_authentication() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path()).await;
    let path = directory.path().join("auth/fixture.json");
    let original = std::fs::read(&path).unwrap();
    for root in ROOTS {
        for (method, suffix) in [
            ("GET", ""),
            ("DELETE", ""),
            ("GET", "/download?name=fixture.json"),
            ("PATCH", "/status"),
            ("PATCH", "/fields"),
            ("GET", "/models?name=fixture.json"),
            ("POST", "/refresh"),
        ] {
            let target = format!("{root}{suffix}");
            for (key, message) in [
                (None, "missing management key"),
                (Some("wrong-key"), "invalid management key"),
            ] {
                let (status, headers, body) = call(&router, method, &target, "{}", key).await;
                assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {target}");
                assert_eq!(headers[header::CONTENT_TYPE], "application/json");
                assert!(!headers.contains_key("x-cpa-server-id"));
                assert_eq!(
                    serde_json::from_slice::<Value>(&body).unwrap(),
                    json!({"error":message})
                );
            }
            // Successful authentication resets the real shared failure counter between route checks.
            let (status, headers, _) = call(&router, "GET", root, "", Some(MANAGEMENT_KEY)).await;
            assert_eq!(status, StatusCode::OK);
            uuid::Uuid::parse_str(headers["x-cpa-server-id"].to_str().unwrap()).unwrap();
        }
    }
    assert_eq!(std::fs::read(path).unwrap(), original);
    assert!(!app.scheduler.credential("fixture.json").unwrap().disabled);
    app.shutdown().await.unwrap();
}

// Pinned Go: server_management{,_v8}.go; auth_files_crud.go; auth_files_fields.go.
#[tokio::test]
async fn credential_management_aliases_persist_fields_status_and_delete() {
    let source: Value = serde_json::from_str(SOURCE).unwrap();
    for root in ROOTS {
        let directory = tempfile::tempdir().unwrap();
        let (app, router) = setup(directory.path()).await;
        let path = directory.path().join("auth/fixture.json");
        let original = std::fs::read(&path).unwrap();
        let (status, headers, body) = call(
            &router,
            "GET",
            &format!("{root}?name=fixture.json&page=1&page_size=1"),
            "",
            Some(MANAGEMENT_KEY),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{root}");
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        let server_id = headers["x-cpa-server-id"].clone();
        let listing: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(listing["total"], 1);
        assert_eq!(listing["page"], 1);
        assert_eq!(listing["page_size"], 1);
        assert_eq!(listing["has_more"], false);
        assert_eq!(listing["files"].as_array().unwrap().len(), 1);
        let entry = &listing["files"][0];
        assert_eq!(entry["name"], "fixture.json");
        assert_eq!(entry["provider"], "codex");
        assert_eq!(entry["email"], "fixture@example.invalid");
        assert_eq!(entry["source"], "file");
        assert_eq!(entry["runtime_only"], false);
        assert_eq!(entry["disabled"], false);
        assert_eq!(entry["size"], original.len());
        let created =
            chrono::DateTime::parse_from_rfc3339(entry["created_at"].as_str().unwrap()).unwrap();
        assert_eq!(entry["updated_at"], entry["created_at"]);
        assert_eq!(entry["modtime"], entry["created_at"]);
        assert_eq!(
            entry["auth_index"],
            app.scheduler
                .credential("fixture.json")
                .unwrap()
                .auth_index
                .as_ref()
        );
        for secret in ["access_token", "refresh_token", "metadata"] {
            assert!(entry.get(secret).is_none(), "{root}: {secret}");
        }
        assert!(!String::from_utf8_lossy(&body).contains("private-token"));
        if root.starts_with("/v8/") {
            assert_eq!(entry["recovery_stage"], "loaded");
            assert_eq!(entry["adopted"], true);
            let adopted = app
                .scheduler
                .credential("fixture.json")
                .unwrap()
                .adopted_at
                .unwrap();
            assert_eq!(
                entry["adopted_at"],
                adopted.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            );
            assert_eq!(entry["requires_sign_in"], false);
            assert_eq!(entry["inference_verified"], false);
        }

        let download = format!("{root}/download?name=fixture.json");
        let (status, headers, body) =
            call(&router, "GET", &download, "", Some(MANAGEMENT_KEY)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(
            headers[header::CONTENT_DISPOSITION],
            "attachment; filename=\"fixture.json\""
        );
        assert_eq!(headers["x-cpa-server-id"], server_id);
        assert_eq!(body.as_ref(), original.as_slice());
        let (status, _, body) = call(
            &router,
            "GET",
            &format!("{root}/download?name=..%2Fconfig.yaml"),
            "",
            Some(MANAGEMENT_KEY),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"error":"invalid name"})
        );

        for (case, suffix) in [(2, "/fields"), (3, "/status")] {
            let (status, headers, body) = call(
                &router,
                "PATCH",
                &format!("{root}{suffix}"),
                source[case]["input"].as_str().unwrap(),
                Some(MANAGEMENT_KEY),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{root}{suffix}");
            assert_eq!(headers["x-cpa-server-id"], server_id);
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                source[case]["body"]
            );
            let persisted: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
            let auth = app.scheduler.credential("fixture.json").unwrap();
            assert_eq!(persisted["note"], "retained");
            assert_eq!(persisted["headers"]["X-Fixture"], "yes");
            assert_eq!(persisted["unknown"]["next"], true);
            assert_eq!(persisted["unknown"]["precise"].to_string(), "1.2300");
            assert_eq!(persisted["access_token"], "private-token");
            assert_eq!(auth.metadata["note"], "retained");
            assert_eq!(auth.attributes["header:X-Fixture"], "yes");
            if suffix == "/status" {
                assert_eq!(persisted["disabled"], true);
                assert!(auth.disabled);
            }
        }
        app.reload().await.unwrap();
        assert!(app.scheduler.credential("fixture.json").unwrap().disabled);
        let (status, _, body) = call(&router, "GET", root, "", Some(MANAGEMENT_KEY)).await;
        assert_eq!(status, StatusCode::OK);
        let listing: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(listing["files"][0]["disabled"], true);
        assert_eq!(listing["files"][0]["note"], "retained");
        let changed = &listing["files"][0];
        assert_eq!(changed["created_at"], entry["created_at"]);
        assert!(
            chrono::DateTime::parse_from_rfc3339(changed["updated_at"].as_str().unwrap()).unwrap()
                >= created
        );
        let modified = chrono::DateTime::<chrono::Local>::from(
            std::fs::metadata(&path).unwrap().modified().unwrap(),
        );
        assert_eq!(changed["modtime"], json!(modified));
        let (status, _, body) = call(&router, "GET", &download, "", Some(MANAGEMENT_KEY)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), std::fs::read(&path).unwrap().as_slice());

        let (status, _, body) = call(
            &router,
            "DELETE",
            &format!("{root}?name=fixture.json"),
            "",
            Some(MANAGEMENT_KEY),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            source[4]["body"]
        );
        assert!(!path.exists());
        assert!(app.scheduler.credential("fixture.json").is_none());
        let (status, _, body) = call(&router, "GET", root, "", Some(MANAGEMENT_KEY)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["files"],
            json!([])
        );
        let (status, _, body) = call(&router, "GET", &download, "", Some(MANAGEMENT_KEY)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"error":"file not found"})
        );
        app.shutdown().await.unwrap();
    }
}

// Pinned Go: auth_files.go::GetAuthFileModels; auth_files_refresh.go::RefreshAuthFiles.
#[tokio::test]
async fn credential_management_models_and_refresh_validation_use_exact_aliases() {
    let directory = tempfile::tempdir().unwrap();
    let (app, router) = setup(directory.path()).await;
    let path = directory.path().join("auth/fixture.json");
    let original = std::fs::read(&path).unwrap();
    let version = app
        .scheduler
        .credential("fixture.json")
        .unwrap()
        .credential_version;
    // The handler projects registry metadata, independently of credential catalog synthesis.
    app.registry.register(
        "fixture.json".into(),
        "codex".into(),
        vec![Arc::new(ModelInfo {
            id: "fixture-model".into(),
            kind: "codex".into(),
            owned_by: "codex".into(),
            metadata: std::collections::BTreeMap::from([(
                "display_name".into(),
                json!("Fixture Model"),
            )]),
            ..Default::default()
        })]
        .into(),
    );
    for root in ROOTS {
        for (query, expected_status, expected_body) in [
            (
                "",
                StatusCode::BAD_REQUEST,
                json!({"error":"name is required"}),
            ),
            (
                "?name=fixture.json",
                StatusCode::OK,
                json!({"models":[{"id":"fixture-model","display_name":"Fixture Model","type":"codex","owned_by":"codex"}]}),
            ),
            ("?name=missing.json", StatusCode::OK, json!({"models":[]})),
        ] {
            let (status, headers, body) = call(
                &router,
                "GET",
                &format!("{root}/models{query}"),
                "",
                Some(MANAGEMENT_KEY),
            )
            .await;
            assert_eq!(status, expected_status, "{root}/models{query}");
            assert!(headers.contains_key("x-cpa-server-id"));
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                expected_body
            );
        }
        // Resolve validation and pinned-identity errors before any OAuth provider can be called.
        for (query, input, expected_status, message) in [
            (
                "",
                "{}",
                StatusCode::BAD_REQUEST,
                "name or all=true is required",
            ),
            (
                "",
                r#"{"name":"missing.json"}"#,
                StatusCode::NOT_FOUND,
                "auth file not found",
            ),
            (
                "",
                r#"{"name":"fixture.json","auth_index":"wrong-account"}"#,
                StatusCode::NOT_FOUND,
                "auth file not found",
            ),
            (
                "?name=fixture.json&auth_index=wrong-account",
                "",
                StatusCode::NOT_FOUND,
                "auth file not found",
            ),
        ] {
            let (status, headers, body) = call(
                &router,
                "POST",
                &format!("{root}/refresh{query}"),
                input,
                Some(MANAGEMENT_KEY),
            )
            .await;
            assert_eq!(status, expected_status, "{root}/refresh{query}");
            assert_eq!(headers[header::CONTENT_TYPE], "application/json");
            assert!(headers.contains_key("x-cpa-server-id"));
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"error":message})
            );
        }
    }
    assert_eq!(std::fs::read(path).unwrap(), original);
    assert_eq!(
        app.scheduler
            .credential("fixture.json")
            .unwrap()
            .credential_version,
        version
    );
    app.shutdown().await.unwrap();
}
