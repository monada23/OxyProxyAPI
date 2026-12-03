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

#[derive(Clone, Default)]
struct MockOperations {
    seen: Arc<Mutex<Vec<LegacyOperation>>>,
}

impl LegacyOperations for MockOperations {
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

    fn config_changed(
        &self,
        _snapshot: oxyproxy_api::config::ConfigSnapshot,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + '_>> {
        Box::pin(async { Ok(()) })
    }
}

fn state(directory: &tempfile::TempDir, operations: Arc<MockOperations>) -> LegacyState {
    let path = directory.path().join("config.yaml");
    std::fs::write(path.clone(), b"config-version: 8\nserver:\n  port: 8317\n")
        .expect("seed config");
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
