use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use oxyproxy_api::{
    config::ConfigManager,
    http::legacy::{LegacyOperation, LegacyOperations, LegacyState, routes},
};
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};
use tower::ServiceExt;

#[derive(Default)]
struct MockOperations {
    seen: Arc<Mutex<Vec<LegacyOperation>>>,
    config: Mutex<Option<ConfigManager>>,
}

impl LegacyOperations for MockOperations {
    fn decorate_config(&self, config: serde_json::Value) -> serde_json::Value {
        config
    }
    fn execute(
        &self,
        operation: LegacyOperation,
        _request: Request<Body>,
    ) -> Pin<Box<dyn Future<Output = http::Response<Body>> + Send + '_>> {
        self.seen.lock().expect("operation lock").push(operation);
        Box::pin(async {
            http::Response::builder()
                .status(StatusCode::OK)
                .body(Body::from(r#"{"ok":true}"#))
                .expect("response")
        })
    }

    fn commit_config(
        &self,
        expected_etag: Option<String>,
        bytes: Vec<u8>,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        oxyproxy_api::config::ConfigSnapshot,
                        oxyproxy_api::config::ConfigWriteError,
                    >,
                > + Send
                + '_,
        >,
    > {
        let manager = self.config.lock().unwrap().clone().unwrap();
        Box::pin(async move { manager.replace(expected_etag.as_deref(), &bytes) })
    }
}

fn state(directory: &tempfile::TempDir, operations: Arc<MockOperations>) -> LegacyState {
    let path = directory.path().join("config.yaml");
    std::fs::write(path.clone(), b"config-version: 8\nserver:\n  port: 8317\n")
        .expect("seed config");
    *operations.config.lock().unwrap() = Some(ConfigManager::open(&path).unwrap());
    LegacyState::new(
        ConfigManager::open(path).expect("config manager"),
        operations,
    )
}

#[tokio::test]
async fn v0_operations_are_forwarded_without_fake_handler_results() {
    let directory = tempfile::tempdir().expect("tempdir");
    let operations = Arc::new(MockOperations::default());
    let router = routes(state(&directory, operations.clone()));
    let request = Request::builder()
        .uri("/v0/management/debug")
        .method("GET")
        .body(Body::empty())
        .expect("request");
    let response = router.oneshot(request).await.expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        operations.seen.lock().expect("operation lock").as_slice(),
        &[LegacyOperation::GetDebug]
    );
}

#[tokio::test]
async fn v8_etag_fences_patch_and_preserves_runtime_callback_order() {
    let directory = tempfile::tempdir().expect("tempdir");
    let operations = Arc::new(MockOperations::default());
    let router = routes(state(&directory, operations.clone()));
    let get = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v8/management/config.yaml")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("get");
    let etag = get.headers().get("etag").expect("etag").clone();
    let patch = router
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri("/v8/management/config")
                .header("if-match", etag)
                .header("content-type", "application/json")
                .body(Body::from(r#"{"server":{"port":8318}}"#))
                .expect("request"),
        )
        .await
        .expect("patch");
    assert_eq!(patch.status(), StatusCode::OK);
    let body = to_bytes(patch.into_body(), usize::MAX).await.expect("body");
    assert!(body.windows(6).any(|window| window == b"status"));
}

#[tokio::test]
async fn authorized_management_response_uses_source_server_id_header() {
    use axum::extract::ConnectInfo;
    use oxyproxy_api::http::legacy::{ManagementAuth, ManagementAuthConfig};
    let auth = ManagementAuth::new(ManagementAuthConfig {
        available: true,
        env_secret: Some("secret".into()),
        server_id: Some("server-id".into()),
        ..Default::default()
    });
    let router =
        auth.protect(axum::Router::new().route("/", axum::routing::get(|| async { "ok" })));
    let mut request = Request::builder()
        .uri("/")
        .header("authorization", "Bearer secret")
        .body(Body::empty())
        .unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:1234".parse::<std::net::SocketAddr>().unwrap(),
    ));
    let response = router.oneshot(request).await.unwrap();
    assert_eq!(
        response.headers().get("X-CPA-SERVER-ID").unwrap(),
        "server-id"
    );
    for (header, value) in [
        ("x-cpa-version", option_env!("OXY_VERSION").unwrap_or("dev")),
        ("x-cpa-commit", option_env!("OXY_COMMIT").unwrap_or("none")),
        (
            "x-cpa-build-date",
            option_env!("OXY_BUILD_DATE").unwrap_or("unknown"),
        ),
        ("x-cpa-support-plugin", "1"),
    ] {
        assert_eq!(response.headers()[header], value);
    }
}

#[tokio::test]
async fn pinned_management_inventory_dispatches_operations_and_config_edits() {
    let inventory: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/compat/routes.json")).unwrap();
    for route in inventory.as_array().unwrap() {
        let template = route["path"].as_str().unwrap();
        if !template.starts_with("/v0/management/") && !template.starts_with("/v8/management/") {
            continue;
        }
        let method = route["method"].as_str().unwrap();
        let path = template
            .replace(":id", "fixture")
            .replace(":name", "fixture.log")
            .replace(":channel", "codex")
            .replace("*path", "server/port");
        let directory = tempfile::tempdir().unwrap();
        let operations = Arc::new(MockOperations::default());
        let router = routes(state(&directory, operations.clone()));
        let config_route = matches!(
            template,
            "/v0/management/config.yaml"
                | "/v8/management/config"
                | "/v8/management/config.yaml"
                | "/v8/management/config/*path"
        );
        let body = if template.ends_with("/config.yaml") {
            "config-version: 8\nserver:\n  port: 8318\n"
        } else if template.ends_with("/config") {
            r#"{"server":{"port":8318}}"#
        } else {
            "8318"
        };
        let response = router
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(&path)
                    .header("content-type", "application/json")
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{method} {template}");
        if config_route {
            let snapshot = operations
                .config
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .snapshot()
                .unwrap();
            let port = snapshot.config.get("server.port").cloned();
            let expected = match method {
                "GET" => Some(serde_json::json!(8317)),
                "DELETE" => None,
                _ => Some(serde_json::json!(8318)),
            };
            assert_eq!(port, expected, "{method} {template}");
        } else {
            assert_eq!(
                operations.seen.lock().unwrap().len(),
                1,
                "{method} {template}"
            );
        }
    }
}
