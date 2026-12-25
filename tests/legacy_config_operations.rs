#![recursion_limit = "256"]

use axum::{
    Router,
    body::{Body, to_bytes},
    http::Request as AxumRequest,
};
use http::StatusCode;
use oxyproxy_api::{
    config::{Config, ConfigManager},
    http::legacy::{
        ConfigOperations, LegacyOperation, LegacyOperations, LegacyState, ManagementAuth,
        ManagementAuthConfig, routes,
    },
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use std::{future::Future, net::SocketAddr, pin::Pin, sync::Arc, time::Duration};

struct Adapter(ConfigOperations);
impl LegacyOperations for Adapter {
    fn decorate_config(&self, config: Value) -> Value {
        self.0.decorate_config(config)
    }
    fn execute(
        &self,
        operation: LegacyOperation,
        request: http::Request<Body>,
    ) -> Pin<Box<dyn Future<Output = http::Response<Body>> + Send + '_>> {
        Box::pin(async move {
            match self.0.handle(operation, request).await {
                Ok(response) => response,
                Err(request) => http::Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(request.into_body())
                    .unwrap(),
            }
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
        Box::pin(async move { self.0.commit_config(expected_etag.as_deref(), &bytes).await })
    }
}

async fn test_server() -> (Router, Arc<Application>, tempfile::TempDir) {
    let oracle: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_config_operations/source.json"
    ))
    .unwrap();
    test_server_with_yaml(oracle["initial_yaml"].as_str().unwrap().as_bytes()).await
}

async fn test_server_with_yaml(bytes: &[u8]) -> (Router, Arc<Application>, tempfile::TempDir) {
    let temp = tempfile::tempdir().unwrap();
    let auth_dir = temp.path().join("auth");
    let config_path = temp.path().join("config.yaml");
    std::fs::write(&config_path, &bytes).unwrap();
    let options = ApplicationOptions {
        watch_interval: Duration::from_secs(3600),
        log_directory: Some(temp.path().join("logs")),
        ..Default::default()
    };
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path: config_path.clone(),
        },
        options,
    )
    .await
    .unwrap();
    let adapter = Arc::new(Adapter(ConfigOperations::new(app.clone())));
    let state = LegacyState::new(ConfigManager::open(config_path).unwrap(), adapter);
    (routes(state), app, temp)
}

async fn json_request(
    router: &Router,
    method: &str,
    path: &str,
    body: Value,
) -> (StatusCode, Value, http::HeaderMap) {
    let request = AxumRequest::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let body = to_bytes(body, 1024 * 1024).await.unwrap();
    (
        parts.status,
        serde_json::from_slice(&body).unwrap_or(Value::Null),
        parts.headers,
    )
}

async fn authenticated_config_server(
    bytes: &[u8],
) -> (Router, Arc<Application>, tempfile::TempDir) {
    let (_, app, temp) = test_server_with_yaml(bytes).await;
    let redis = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    let router = oxyproxy_api::runtime::http::router(
        app.clone(),
        redis,
        None,
        Some("config-management-secret".into()),
    )
    .await
    .unwrap();
    (router, app, temp)
}

async fn management_config_request(
    router: &Router,
    method: &str,
    path: &str,
    body: &str,
    if_match: Option<&str>,
) -> (StatusCode, Vec<u8>, http::HeaderMap) {
    let mut request = AxumRequest::builder()
        .method(method)
        .uri(path)
        .header("authorization", "Bearer config-management-secret")
        .header("content-type", "application/json");
    if let Some(etag) = if_match {
        request = request.header("if-match", etag);
    }
    let mut request = request.body(Body::from(body.to_owned())).unwrap();
    request.extensions_mut().insert(axum::extract::ConnectInfo(
        "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
    ));
    let response = router.clone().oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let body = to_bytes(body, 1024 * 1024).await.unwrap();
    (parts.status, body.to_vec(), parts.headers)
}

use tower::ServiceExt;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn settings_and_config_lists_persist_through_real_management_routes() {
    let fixture: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_config_operations/basic.json"
    ))
    .unwrap();
    let (router, app, _temp) = test_server().await;
    let (status, body, _) = json_request(
        &router,
        fixture["settings"]["method"].as_str().unwrap(),
        fixture["settings"]["path"].as_str().unwrap(),
        fixture["settings"]["request"].clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, fixture["settings"]["response"]);
    let manager = app.config_manager.as_ref().unwrap();
    let saved = manager.file_snapshot().unwrap();
    let document = Config::document_value(&saved.bytes).unwrap();
    assert_eq!(document["debug"], true);
    assert_eq!(document["api-keys"], json!(["old-key"]));
    app.reload().await.unwrap();
    assert_eq!(manager.file_snapshot().unwrap().etag, saved.etag);
    assert_eq!(
        app.config
            .read()
            .unwrap()
            .get("debug")
            .and_then(Value::as_bool),
        Some(true)
    );
    let (status, body, _) = json_request(&router, "GET", "/v0/management/debug", Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, json!({"debug":true}));

    let (status, body, _) = json_request(
        &router,
        fixture["api_keys"]["method"].as_str().unwrap(),
        fixture["api_keys"]["path"].as_str().unwrap(),
        fixture["api_keys"]["request"].clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, fixture["api_keys"]["response"]);
    let saved = manager.file_snapshot().unwrap();
    assert_eq!(
        Config::document_value(&saved.bytes).unwrap()["api-keys"],
        fixture["api_keys"]["persisted"]
    );
    app.reload().await.unwrap();
    assert_eq!(manager.file_snapshot().unwrap().etag, saved.etag);
    assert_eq!(
        app.config
            .read()
            .unwrap()
            .get("api-keys")
            .and_then(Value::as_array),
        fixture["api_keys"]["persisted"].as_array()
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn non_owned_operation_returns_the_original_request() {
    let (_router, app, _temp) = test_server().await;
    let operations = ConfigOperations::new(app.clone());
    let request = http::Request::builder()
        .method("GET")
        .uri("/v0/management/logs")
        .header("x-original", "kept")
        .body(Body::from("original body"))
        .unwrap();
    let returned = operations
        .handle(LegacyOperation::GetLogs, request)
        .await
        .unwrap_err();
    assert_eq!(returned.uri().path(), "/v0/management/logs");
    assert_eq!(returned.headers()["x-original"], "kept");
    assert_eq!(
        to_bytes(returned.into_body(), usize::MAX).await.unwrap(),
        "original body"
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn real_management_routes_match_source_handler_observations() {
    let oracle: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_config_operations/source.json"
    ))
    .unwrap();
    let (router, app, _temp) = test_server().await;
    for (index, case) in oracle["cases"].as_array().unwrap().iter().enumerate() {
        let path = case["path"].as_str().unwrap();
        // The Go fixture registers the current provider credentials before reading their indexes.
        if case["method"] == "GET"
            && (path.ends_with("-api-key") || path.ends_with("/openai-compatibility"))
        {
            app.tasks.join().await.unwrap();
        }
        let (status, body, headers) = tokio::task::unconstrained(json_request(
            &router,
            case["method"].as_str().unwrap(),
            path,
            case["request"].clone(),
        ))
        .await;
        assert_eq!(
            status.as_u16(),
            case["status"].as_u64().unwrap() as u16,
            "case {index}: {} {} {body}",
            case["method"],
            case["path"]
        );
        assert_eq!(
            headers
                .get("content-type")
                .and_then(|value| value.to_str().ok()),
            case["content_type"].as_str(),
            "case {index}"
        );
        assert_eq!(
            body, case["response"],
            "case {index}: {} {}",
            case["method"], case["path"]
        );
    }
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn grouped_config_routes_match_source_and_preserve_persisted_stream() {
    let oracle: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_config_operations/source_v8.json"
    ))
    .unwrap();
    let (router, app, temp) =
        test_server_with_yaml(oracle["initial_yaml"].as_str().unwrap().as_bytes()).await;
    for (index, case) in oracle["cases"].as_array().unwrap().iter().enumerate() {
        let replaces_without_id = case["method"] == "PUT"
            && case["path"] == "/v0/management/config.yaml"
            && case["status"] == 200
            && Config::document_value(case["request_text"].as_str().unwrap().as_bytes())
                .unwrap()
                .get("server")
                .and_then(|server| server.get("server-id"))
                .is_none();
        let previous_id = if replaces_without_id {
            let snapshot = app.config_manager.as_ref().unwrap().snapshot().unwrap();
            Some(Config::document_value(&snapshot.bytes).unwrap()["server"]["server-id"].clone())
        } else {
            None
        };
        let mut request = AxumRequest::builder()
            .method(case["method"].as_str().unwrap())
            .uri(case["path"].as_str().unwrap())
            .header("content-type", "application/json");
        if let Some(current) = case["if_match_current"].as_bool() {
            let etag = if current {
                format!(
                    "\"{}\"",
                    app.config_manager
                        .as_ref()
                        .unwrap()
                        .snapshot()
                        .unwrap()
                        .etag
                )
            } else {
                "\"stale\"".to_owned()
            };
            request = request.header("if-match", etag);
        }
        let response = router
            .clone()
            .oneshot(
                request
                    .body(Body::from(
                        case["request_text"].as_str().unwrap().to_owned(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response.status().as_u16(),
            case["status"].as_u64().unwrap() as u16,
            "case {index}"
        );
        assert_eq!(
            response
                .headers()
                .get("content-type")
                .and_then(|value| value.to_str().ok()),
            case["content_type"].as_str(),
            "case {index}"
        );
        let body: Value =
            serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap())
                .unwrap();
        assert_eq!(body, case["response"], "case {index}");
        let persisted = std::fs::read(temp.path().join("config.yaml")).unwrap();
        let mut persisted_value = Config::document_value(&persisted).unwrap();
        if let Some(previous_id) = previous_id {
            let id =
                uuid::Uuid::parse_str(persisted_value["server"]["server-id"].as_str().unwrap())
                    .unwrap();
            assert!(!id.is_nil(), "persisted case {index}");
            assert_eq!(id.get_version_num(), 4, "persisted case {index}");
            assert_ne!(
                persisted_value["server"]["server-id"], previous_id,
                "persisted case {index}"
            );
            persisted_value["server"]["server-id"] =
                case["persisted"]["server"]["server-id"].clone();
        }
        assert_eq!(persisted_value, case["persisted"], "persisted case {index}");
        assert_eq!(
            persisted
                .ends_with("---\n# suffix stays byte-for-byte\nopaque: \"second Ω\"\n".as_bytes()),
            case["suffix_retained"].as_bool().unwrap()
        );
        assert_eq!(
            String::from_utf8(persisted)
                .unwrap()
                .contains("# retained Ω"),
            case["comment_retained"].as_bool().unwrap()
        );
    }
    app.reload().await.unwrap();
    let credentials = app.scheduler.credentials();
    assert_eq!(credentials.len(), 1);
    assert_eq!(credentials[0].attributes["api_key"], "new");
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scalar_patch_aliases_match_pinned_put_observations_and_presence_semantics() {
    let oracle: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_config_operations/source.json"
    ))
    .unwrap();
    let scalar_paths = [
        ("/v0/management/debug", json!(false)),
        ("/v0/management/logging-to-file", json!(false)),
        ("/v0/management/logs-max-total-size-mb", json!(0)),
        ("/v0/management/error-logs-max-files", json!(0)),
        ("/v0/management/usage-statistics-enabled", json!(false)),
        ("/v0/management/proxy-url", json!("")),
        ("/v0/management/quota-exceeded/switch-project", json!(false)),
        (
            "/v0/management/quota-exceeded/switch-preview-model",
            json!(false),
        ),
        ("/v0/management/request-log", json!(false)),
        ("/v0/management/ws-auth", json!(false)),
        ("/v0/management/request-retry", json!(0)),
        ("/v0/management/max-retry-credentials", json!(0)),
        ("/v0/management/max-retry-interval", json!(0)),
        ("/v0/management/force-model-prefix", json!(false)),
        ("/v0/management/routing/strategy", json!("")),
    ];
    let (router, app, temp) =
        authenticated_config_server(oracle["initial_yaml"].as_str().unwrap().as_bytes()).await;
    let file = temp.path().join("config.yaml");
    let initial = std::fs::read(&file).unwrap();
    let response = router
        .clone()
        .oneshot(
            AxumRequest::builder()
                .method("PATCH")
                .uri("/v0/management/debug")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"value":true}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(std::fs::read(&file).unwrap(), initial);

    let cases = oracle["cases"].as_array().unwrap();
    let mut exercised = std::collections::HashSet::new();
    for (index, case) in cases.iter().enumerate() {
        let path = case["path"].as_str().unwrap();
        if !scalar_paths.iter().any(|(candidate, _)| *candidate == path) {
            continue;
        }
        // These exact PATCH routes use the pinned PUT handlers, not merge-patch semantics.
        let method = match case["method"].as_str().unwrap() {
            "PUT" => "PATCH",
            method => method,
        };
        let before = std::fs::read(&file).unwrap();
        let (status, body, headers) =
            management_config_request(&router, method, path, &case["request"].to_string(), None)
                .await;
        assert_eq!(
            status.as_u16(),
            case["status"].as_u64().unwrap() as u16,
            "{method} {path}"
        );
        let mut expected = case["response"].clone();
        if expected["max-retry-credentials"]
            .as_i64()
            .is_some_and(|value| value < 0)
        {
            expected["max-retry-credentials"] = json!(0);
        }
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            expected,
            "{method} {path}"
        );
        assert_eq!(
            headers["content-type"],
            case["content_type"].as_str().unwrap()
        );
        assert!(!headers.contains_key("etag"), "{method} {path}");
        let persisted = std::fs::read(&file).unwrap();
        if !status.is_success() || method == "GET" {
            assert_eq!(persisted, before, "{method} {path}");
        } else {
            exercised.insert(path);
            let expected = cases
                .get(index + 1)
                .filter(|next| next["method"] == "GET" && next["path"] == case["path"])
                .and_then(|next| next["response"].as_object()?.values().next())
                .unwrap_or(&case["request"]["value"]);
            let key = path
                .strip_prefix("/v0/management/")
                .unwrap()
                .replace('/', ".");
            let persisted_config = Config::parse_yaml(&persisted).unwrap();
            let runtime_expected = if path.ends_with("/max-retry-credentials")
                && expected.as_i64().is_some_and(|value| value < 0)
            {
                json!(0)
            } else {
                expected.clone()
            };
            assert_eq!(
                persisted_config.get(&key),
                Some(&runtime_expected),
                "persisted PATCH {path}"
            );
            app.reload().await.unwrap();
            assert_eq!(
                app.config.read().unwrap().get(&key),
                Some(&runtime_expected),
                "runtime PATCH {path}"
            );
        }
    }
    assert_eq!(exercised.len(), scalar_paths.len());

    for (path, zero) in scalar_paths {
        for invalid in [
            json!({"ignored":true}),
            json!({"value":null}),
            json!({"value":{}}),
        ] {
            let before = app.config_manager.as_ref().unwrap().snapshot().unwrap();
            let (status, body, _) =
                management_config_request(&router, "PATCH", path, &invalid.to_string(), None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "PATCH {path}: {invalid}");
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"error":"invalid body"})
            );
            let after = app.config_manager.as_ref().unwrap().snapshot().unwrap();
            assert_eq!(after.bytes, before.bytes, "PATCH {path}: {invalid}");
            assert_eq!(after.etag, before.etag, "PATCH {path}: {invalid}");
        }
        let (status, body, _) = management_config_request(
            &router,
            "PATCH",
            path,
            &json!({"value":zero,"ignored":true}).to_string(),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "PATCH {path}");
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"status":"ok"})
        );
        let key = path
            .strip_prefix("/v0/management/")
            .unwrap()
            .replace('/', ".");
        let expected = if path.ends_with("/routing/strategy") {
            json!("round-robin")
        } else {
            zero
        };
        let snapshot = app.config_manager.as_ref().unwrap().snapshot().unwrap();
        assert_eq!(
            snapshot.config.get(&key),
            Some(&expected),
            "persisted PATCH {path}"
        );
        app.tasks.join().await.unwrap();
        assert_eq!(
            app.config.read().unwrap().get(&key),
            Some(&expected),
            "runtime PATCH {path}"
        );
        let (status, _, headers) =
            management_config_request(&router, "GET", "/v8/management/config", "", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers["etag"], format!("\"{}\"", snapshot.etag));
        assert_eq!(std::fs::read(&file).unwrap(), snapshot.bytes.as_ref());
    }
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v0_config_yaml_put_replaces_stream_and_get_returns_exact_persisted_bytes() {
    let initial = "# original Ω\nport: 8317\ndebug: false\napi-keys: [old-key]\n---\nopaque: old\n";
    let replacement = "# replacement Ω\nport: 8317\ndebug: yes\nlogs-max-total-size-mb: -1\nerror-logs-max-files: -1\nmax-retry-credentials: -1\nrequest-retry: 6\napi-keys: [new-key]\nserver: {server-id: \"11111111-1111-4111-8111-111111111111\"}\n---\n# replacement suffix\nopaque: 'new Ω'\n";
    let (router, app, temp) = authenticated_config_server(initial.as_bytes()).await;
    let manager = app.config_manager.as_ref().unwrap();
    let before = manager.snapshot().unwrap();
    let (status, body, headers) =
        management_config_request(&router, "GET", "/v0/management/config.yaml", "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, before.bytes.as_ref());
    assert_eq!(headers["content-type"], "application/yaml; charset=utf-8");
    assert_eq!(headers["cache-control"], "no-store");
    assert_eq!(headers["x-content-type-options"], "nosniff");
    assert!(!headers.contains_key("etag"));

    let invalid = b"port: 8317\nserver: {trusted-proxies: [not-an-ip]}\n";
    std::fs::write(temp.path().join("config.yaml"), invalid).unwrap();
    let damaged = manager.file_snapshot().unwrap();
    assert_eq!(damaged.bytes.as_ref(), invalid);
    assert!(manager.snapshot().is_err());
    let (status, body, _) =
        management_config_request(&router, "GET", "/v0/management/config.yaml", "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_slice(), invalid);
    assert_eq!(app.config.read().unwrap().get("debug"), Some(&json!(false)));

    // Unlike v8, the pinned v0 YAML endpoint does not apply If-Match fencing.
    let (status, body, headers) = management_config_request(
        &router,
        "PUT",
        "/v0/management/config.yaml",
        replacement,
        Some("\"stale\""),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"ok":true,"changed":["config"]})
    );
    assert!(!headers.contains_key("etag"));
    let after = manager.snapshot().unwrap();
    assert_ne!(after.etag, before.etag);
    assert_eq!(
        std::fs::read(temp.path().join("config.yaml")).unwrap(),
        replacement.as_bytes()
    );
    assert_eq!(after.bytes.as_ref(), replacement.as_bytes());
    app.tasks.join().await.unwrap();
    assert_eq!(app.config.read().unwrap().get("debug"), Some(&json!(true)));
    assert_eq!(
        app.config.read().unwrap().get("request-retry"),
        Some(&json!(6))
    );

    let (status, body, headers) =
        management_config_request(&router, "GET", "/v0/management/config.yaml", "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, replacement.as_bytes());
    assert_eq!(headers["cache-control"], "no-store");
    for (path, expected) in [
        ("debug", json!(true)),
        ("logs-max-total-size-mb", json!(0)),
        ("error-logs-max-files", json!(10)),
        ("max-retry-credentials", json!(0)),
    ] {
        let (status, body, headers) =
            management_config_request(&router, "GET", &format!("/v0/management/{path}"), "", None)
                .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({path:expected})
        );
        assert_eq!(app.config.read().unwrap().get(path), Some(&expected));
        assert!(!headers.contains_key("etag"));
    }
    assert_eq!(manager.snapshot().unwrap().bytes, after.bytes);
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v8_openai_compatibility_config_get_projection_can_be_put_back() {
    let initial = "config-version: 8\nserver: {port: 8317, server-id: 11111111-1111-4111-8111-111111111111}\naccess: {api-keys: [old-key]}\napi-keys:\n  openai-compatibility:\n    - name: Compat\n      base-url: https://compat.invalid/v1\n      keys:\n        - api-key: compat-key\n      models:\n        - name: compat-model\n          alias: public-model\n";
    let (router, app, _temp) = authenticated_config_server(initial.as_bytes()).await;
    let (status, body, headers) =
        management_config_request(&router, "GET", "/v8/management/config", "", None).await;
    assert_eq!(status, StatusCode::OK);
    let config: Value = serde_json::from_slice(&body).unwrap();
    let groups = config["api-keys"]["openai-compatibility"].clone();
    assert_eq!(groups[0]["keys"][0]["api-key"], "compat-key");

    let (status, body, _) = management_config_request(
        &router,
        "PUT",
        "/v8/management/config/api-keys/openai-compatibility",
        &groups.to_string(),
        Some(headers["etag"].to_str().unwrap()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["status"],
        "ok"
    );

    let snapshot = app.config_manager.as_ref().unwrap().snapshot().unwrap();
    assert_eq!(
        snapshot.config.value["openai-compatibility"][0]["api-key-entries"][0]["api-key"],
        "compat-key"
    );
    let persisted = Config::document_value(&snapshot.bytes).unwrap();
    assert_eq!(
        persisted["api-keys"]["openai-compatibility"][0]["keys"][0]["api-key"],
        "compat-key"
    );
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v8_config_wildcard_delete_preserves_siblings_stream_and_exact_byte_fencing() {
    let initial = "# retained Ω\nconfig-version: 8\nserver:\n  port: 8317\n  server-id: 11111111-1111-4111-8111-111111111111\naccess: {api-keys: [old-key]}\nobservability: {logs: {debug: false}}\nplugins:\n  configs:\n    fixture:\n      config:\n        obsolete:\n          only: remove\n        keep: {name: kept} # sibling Ω\n        empty: {}\n---\n# suffix stays byte-for-byte\nopaque: \"second Ω\"\n";
    let suffix = "---\n# suffix stays byte-for-byte\nopaque: \"second Ω\"\n";
    let (router, app, temp) = authenticated_config_server(initial.as_bytes()).await;
    let file = temp.path().join("config.yaml");
    let manager = app.config_manager.as_ref().unwrap();
    let before = manager.snapshot().unwrap();
    let old_etag = format!("\"{}\"", before.etag);
    let path = "/v8/management/config/plugins/configs/fixture/config/obsolete/only";
    let (status, body, headers) = management_config_request(
        &router,
        "DELETE",
        path,
        "ignored, not JSON",
        Some(&old_etag),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({
            "status":"ok", "config-version":8, "server-id":"11111111-1111-4111-8111-111111111111",
        })
    );
    let first = manager.snapshot().unwrap();
    let current_etag = format!("\"{}\"", first.etag);
    assert_ne!(current_etag, old_etag);
    assert_eq!(headers["etag"], current_etag);
    assert_eq!(
        headers["x-cpa-server-id"],
        "11111111-1111-4111-8111-111111111111"
    );
    assert_eq!(
        Config::document_value(&first.bytes).unwrap()["plugins"]["configs"]["fixture"]["config"],
        json!({
            "keep":{"name":"kept"}, "empty":{},
        })
    );
    assert!(first.bytes.ends_with(suffix.as_bytes()));
    let text = std::str::from_utf8(&first.bytes).unwrap();
    assert!(text.contains("# retained Ω"));
    assert!(text.contains("# sibling Ω"));
    app.tasks.join().await.unwrap();
    assert_eq!(
        app.config
            .read()
            .unwrap()
            .get("plugins.configs.fixture.config.obsolete"),
        None
    );

    for method in ["PUT", "PATCH"] {
        let (status, body, _) = management_config_request(
            &router,
            method,
            "/v8/management/config/access/api-keys/0",
            "\"replacement\"",
            Some(&current_etag),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"error":"invalid_path"})
        );
        assert_eq!(manager.file_snapshot().unwrap().etag, first.etag);
    }
    for (path, etag, expected_status, error) in [
        (
            path,
            Some(old_etag.as_str()),
            StatusCode::PRECONDITION_FAILED,
            "precondition_failed",
        ),
        (
            path,
            Some(current_etag.as_str()),
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            "/v8/management/config/plugins/configs/fixture/config/empty/missing",
            None,
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            "/v8/management/config/access/api-keys/0",
            None,
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            "/v8/management/config/",
            None,
            StatusCode::BAD_REQUEST,
            "cannot_delete_config",
        ),
    ] {
        let (status, body, headers) =
            management_config_request(&router, "DELETE", path, "", etag).await;
        assert_eq!(status, expected_status, "DELETE {path}");
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"error":error}),
            "DELETE {path}"
        );
        if expected_status == StatusCode::PRECONDITION_FAILED {
            assert_eq!(headers["etag"], current_etag);
        } else {
            assert!(!headers.contains_key("etag"), "DELETE {path}");
        }
        assert_eq!(
            std::fs::read(&file).unwrap(),
            first.bytes.as_ref(),
            "DELETE {path}"
        );
    }

    // A comment-only external save still fences a stale client with the exact-byte ETag.
    let externally_saved = text.replace("# retained Ω", "# externally saved Ω");
    std::fs::write(&file, externally_saved.as_bytes()).unwrap();
    let external = manager.snapshot().unwrap();
    let external_etag = format!("\"{}\"", external.etag);
    let keep_path = "/v8/management/config/plugins/configs/fixture/config/keep";
    let (status, body, headers) =
        management_config_request(&router, "DELETE", keep_path, "", Some(&current_etag)).await;
    assert_eq!(status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"error":"precondition_failed"})
    );
    assert_eq!(headers["etag"], external_etag);
    assert_eq!(std::fs::read(&file).unwrap(), externally_saved.as_bytes());

    let (status, body, headers) =
        management_config_request(&router, "DELETE", keep_path, "", Some(&external_etag)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["status"],
        "ok"
    );
    let final_snapshot = manager.snapshot().unwrap();
    assert_eq!(headers["etag"], format!("\"{}\"", final_snapshot.etag));
    assert_eq!(
        Config::document_value(&final_snapshot.bytes).unwrap()["plugins"]["configs"]["fixture"]["config"],
        json!({"empty":{}})
    );
    app.tasks.join().await.unwrap();
    assert_eq!(
        app.config
            .read()
            .unwrap()
            .get("plugins.configs.fixture.config"),
        Some(&json!({"empty":{}}))
    );
    assert!(final_snapshot.bytes.ends_with(suffix.as_bytes()));
    assert!(
        std::str::from_utf8(&final_snapshot.bytes)
            .unwrap()
            .contains("# externally saved Ω")
    );
    let (status, _, headers) =
        management_config_request(&router, "GET", "/v8/management/config", "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["etag"], format!("\"{}\"", final_snapshot.etag));
    assert_eq!(std::fs::read(&file).unwrap(), final_snapshot.bytes.as_ref());
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn legacy_port_is_projected_and_conditionally_deleted_through_authenticated_v8_routes() {
    let oracle: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_config_operations/source_v8.json"
    ))
    .unwrap();
    let source = "# retained Ω\nport: 8317\napi-keys: [old-key]\nopaque: \"left\\Lright\\Nnext\\Pdone\"\n\"opaque\\N\\L\\P\": \"kept Ω\"\nserver: {server-id: 11111111-1111-4111-8111-111111111111}\n---\n# suffix stays byte-for-byte\nopaque: \"second Ω\"\n";
    let parsed: Value = serde_saphyr::from_str(source.split_once("\n---\n").unwrap().0).unwrap();
    assert_eq!(
        parsed["opaque"],
        "left\u{2028}right\u{0085}next\u{2029}done"
    );
    assert_eq!(parsed["opaque\u{0085}\u{2028}\u{2029}"], "kept Ω");
    let suffix = "---\n# suffix stays byte-for-byte\nopaque: \"second Ω\"\n";
    let (router, app, temp) = authenticated_config_server(source.as_bytes()).await;
    let manager = app.config_manager.as_ref().unwrap();
    let before = manager.snapshot().unwrap();
    assert_eq!(before.bytes.as_ref(), source.as_bytes());
    let original_etag = format!("\"{}\"", before.etag);
    let path = "/v8/management/config/server/port";
    let (status, body, headers) = management_config_request(&router, "GET", path, "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        oracle["cases"][0]["persisted"]["server"]["port"]
    );
    assert_eq!(headers["etag"], original_etag);
    assert_eq!(
        std::fs::read(temp.path().join("config.yaml")).unwrap(),
        before.bytes.as_ref()
    );
    assert_eq!(
        Config::document_value(&before.bytes).unwrap()["port"],
        oracle["cases"][0]["persisted"]["server"]["port"]
    );

    let (status, body, headers) =
        management_config_request(&router, "DELETE", path, "", Some(&original_etag)).await;
    let deletion = oracle["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["method"] == "DELETE" && case["status"] == 200)
        .unwrap();
    assert_eq!(status.as_u16(), deletion["status"].as_u64().unwrap() as u16);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        deletion["response"]
    );
    let saved = manager.snapshot().unwrap();
    let saved_etag = format!("\"{}\"", saved.etag);
    assert_eq!(headers["etag"], saved_etag);
    assert_ne!(saved_etag, original_etag);
    let mut expected = json!({
        "server": oracle["cases"][0]["persisted"]["server"].clone(),
        "access": oracle["cases"][0]["persisted"]["access"].clone(),
        "config-version": oracle["cases"][0]["persisted"]["config-version"].clone(),
    });
    expected["server"].as_object_mut().unwrap().remove("port");
    assert_eq!(Config::document_value(&saved.bytes).unwrap(), expected);
    assert!(
        std::str::from_utf8(&saved.bytes)
            .unwrap()
            .contains("# retained Ω")
    );
    let saved_text = std::str::from_utf8(&saved.bytes).unwrap();
    assert!(saved_text.contains("# \"opaque\": \"left\\u2028right\\u0085next\\u2029done\"\n"));
    assert!(saved_text.contains("# \"opaque\\u0085\\u2028\\u2029\": \"kept Ω\"\n"));
    assert!(saved.bytes.ends_with(suffix.as_bytes()));
    assert_eq!(
        std::fs::read(temp.path().join("config.yaml")).unwrap(),
        saved.bytes.as_ref()
    );
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bootstrap_v8_yaml_round_trips_routing_through_authenticated_management() {
    for empty_sections in ["", "tls:\nplugins: {}\n"] {
        let initial = format!(
            "host: 127.0.0.1\nport: 8317\nauth-dir: auth\napi-keys:\n  - bootstrap-client\nremote-management:\n  allow-remote: false\n  secret-key: config-management-secret\n  disable-control-panel: false\n  disable-auto-update-panel: true\nrouting:\n  strategy: round-robin\n{empty_sections}"
        );
        let (router, app, temp) = authenticated_config_server(initial.as_bytes()).await;
        let file = temp.path().join("config.yaml");
        let manager = app.config_manager.as_ref().unwrap();
        let before = manager.snapshot().unwrap();
        let startup = Config::document_value(&before.bytes).unwrap();
        assert!(
            bcrypt::verify(
                "config-management-secret",
                startup["remote-management"]["secret-key"].as_str().unwrap()
            )
            .unwrap()
        );
        let mut etag = format!("\"{}\"", before.etag);
        let (status, body, headers) =
            management_config_request(&router, "GET", "/v8/management/config.yaml", "", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers["content-type"], "application/yaml; charset=utf-8");
        assert_eq!(headers["cache-control"], "no-store");
        assert_eq!(headers["etag"], etag);
        let server_id = headers["x-cpa-server-id"].to_str().unwrap().to_owned();
        assert!(!uuid::Uuid::parse_str(&server_id).unwrap().is_nil());
        let published_yaml = std::str::from_utf8(&body).unwrap().to_owned();
        let published: Value = serde_saphyr::from_str(&published_yaml).unwrap();
        let mut expected = json!({
            "config-version": 8,
            "server": {"host":"127.0.0.1", "port":8317, "server-id":server_id},
            "oauth": {"auth-dir":"auth"},
            "access": {"api-keys":["bootstrap-client"]},
            "management": {
                "allow-remote":false,
                "secret-key":startup["remote-management"]["secret-key"],
                "disable-control-panel":false,
                "disable-auto-update-panel":true,
            },
            "routing": {"strategy":"round-robin"},
        });
        if !empty_sections.is_empty() {
            expected["server"]["tls"] = json!({});
            expected["plugins"] = json!({});
        }
        assert_eq!(published, expected);
        assert_eq!(std::fs::read(&file).unwrap(), before.bytes.as_ref());
        assert_eq!(manager.snapshot().unwrap().etag, before.etag);

        for (method, path, strategy, retries) in [
            ("PUT", "/v8/management/config.yaml", "fill-first", 1),
            ("PATCH", "/v8/management/config/routing", "round-robin", 2),
            ("PATCH", "/v8/management/config", "weighted-round-robin", 3),
        ] {
            expected["routing"]["strategy"] = json!(strategy);
            expected["routing"]["retry"] = json!({"request-retry": retries});
            let update = if method == "PUT" {
                published_yaml.replacen(
                    "strategy: round-robin",
                    &format!("strategy: {strategy}\n  retry:\n    request-retry: {retries}"),
                    1,
                )
            } else if path.ends_with("/routing") {
                expected["routing"].to_string()
            } else {
                json!({"routing": expected["routing"]}).to_string()
            };
            let (status, body, headers) =
                management_config_request(&router, method, path, &update, Some(&etag)).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "{method} {path} with sections {empty_sections:?}: {}",
                String::from_utf8_lossy(&body)
            );
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({
                    "status":"ok", "config-version":8, "server-id":server_id,
                })
            );
            assert_eq!(headers["x-cpa-server-id"], server_id.as_str());
            let saved = manager.snapshot().unwrap();
            let saved_etag = format!("\"{}\"", saved.etag);
            assert_ne!(saved_etag, etag);
            assert_eq!(headers["etag"], saved_etag);
            assert_eq!(std::fs::read(&file).unwrap(), saved.bytes.as_ref());
            let persisted: Value =
                serde_saphyr::from_str(std::str::from_utf8(&saved.bytes).unwrap()).unwrap();
            assert_eq!(persisted, expected);
            app.tasks.join().await.unwrap();
            assert_eq!(
                app.config.read().unwrap().get("routing.strategy"),
                Some(&json!(strategy))
            );
            assert_eq!(
                app.config.read().unwrap().get("request-retry"),
                Some(&json!(retries))
            );
            assert_eq!(
                app.config.read().unwrap().get("host"),
                Some(&json!("127.0.0.1"))
            );
            assert_eq!(
                app.config.read().unwrap().get("auth-dir"),
                Some(&json!("auth"))
            );
            assert_eq!(
                app.config.read().unwrap().get("api-keys"),
                Some(&json!(["bootstrap-client"]))
            );

            let (status, body, headers) =
                management_config_request(&router, "GET", "/v8/management/config.yaml", "", None)
                    .await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(headers["etag"], saved_etag);
            assert_eq!(headers["x-cpa-server-id"], server_id.as_str());
            let published: Value =
                serde_saphyr::from_str(std::str::from_utf8(&body).unwrap()).unwrap();
            assert_eq!(published, expected);
            assert_eq!(manager.snapshot().unwrap().bytes, saved.bytes);
            assert_eq!(std::fs::read(&file).unwrap(), saved.bytes.as_ref());
            etag = saved_etag;
        }
        app.shutdown().await.unwrap();
    }
}

#[test]
fn v8_projection_preserves_positive_pinned_upload_values_and_encodings() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let oracle: Value =
        serde_json::from_str(include_str!("fixtures/compat/config/upload.json")).unwrap();
    for case in oracle["cases"].as_array().unwrap().iter().filter(|case| {
        let name = case["name"].as_str().unwrap();
        case["prepare_ok"] == true
            && [
                "legacy/",
                "different leaf conflict/",
                "suffix/",
                "alias ID keys/",
            ]
            .iter()
            .any(|prefix| name.starts_with(prefix))
    }) {
        let bytes = STANDARD.decode(case["prepared"].as_str().unwrap()).unwrap();
        let source = Config::document_value(&bytes).unwrap();
        let projected = Config::project_v8_layout(&bytes, &[])
            .unwrap_or_else(|error| panic!("{}: {error}", case["name"]));
        let view = Config::document_value(&projected).unwrap();
        if let Some(port) = source.get("port") {
            assert_eq!(&view["server"]["port"], port, "{}", case["name"]);
        }
        if source.get("remote-management").is_some() || source.get("management").is_some() {
            let mut expected = source["remote-management"]
                .as_object()
                .cloned()
                .unwrap_or_default();
            if let Some(canonical) = source["management"].as_object() {
                expected.extend(canonical.clone());
            }
            assert_eq!(
                view["management"],
                Value::Object(expected),
                "{}",
                case["name"]
            );
        }
        assert_eq!(
            view["server"]["server-id"], source["server"]["server-id"],
            "{}",
            case["name"]
        );
        assert_eq!(view["config-version"], 8);
        if bytes.starts_with(&[0xff, 0xfe]) || bytes.starts_with(&[0xfe, 0xff]) {
            assert_eq!(projected[..2], bytes[..2]);
        } else if bytes.starts_with(&[0xef, 0xbb, 0xbf]) {
            assert!(projected.starts_with(&[0xef, 0xbb, 0xbf]));
        }
    }
}

#[test]
fn legacy_provider_keys_project_from_the_pinned_v0_yaml_replacement() {
    let oracle: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_config_operations/source_v8.json"
    ))
    .unwrap();
    let case = oracle["cases"].as_array().unwrap().last().unwrap();
    let source = case["request_text"].as_str().unwrap().as_bytes();
    let projected = Config::project_v8_layout(source, &[]).unwrap();
    let view = Config::document_value(&projected).unwrap();
    assert_eq!(view["access"]["api-keys"], case["persisted"]["api-keys"]);
    assert_eq!(
        view["api-keys"]["claude"][0]["base-url"],
        case["persisted"]["claude-api-key"][0]["base-url"]
    );
    assert_eq!(
        view["api-keys"]["claude"][0]["keys"][0]["api-key"],
        case["persisted"]["claude-api-key"][0]["api-key"]
    );
    assert_eq!(
        Config::parse_yaml(&projected)
            .unwrap()
            .get("claude-api-key"),
        Config::parse_yaml(source).unwrap().get("claude-api-key"),
    );
    assert!(
        projected.ends_with("---\n# suffix stays byte-for-byte\nopaque: \"second Ω\"\n".as_bytes())
    );
    assert!(
        std::str::from_utf8(&projected)
            .unwrap()
            .contains("# retained Ω")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn config_key_reload_replaces_public_authentication_without_history() {
    let (router, app, _temp) = test_server().await;
    let (status, body, _) = json_request(
        &router,
        "PUT",
        "/v0/management/api-keys",
        json!(["new-key"]),
    )
    .await;
    assert_eq!((status, body), (StatusCode::OK, json!({"status":"ok"})));
    app.reload().await.unwrap();
    let redis = Arc::new(oxyproxy_api::runtime::redis_output::RedisOutput::new(
        app.config.clone(),
        oxyproxy_api::http::legacy::ManagementAuth::new(Default::default()),
        oxyproxy_api::runtime::usage_output::UsageOutput::default(),
    ));
    let public = oxyproxy_api::runtime::http::router(app.clone(), redis, None, None)
        .await
        .unwrap();
    for (key, expected) in [
        (Some("old-key"), StatusCode::UNAUTHORIZED),
        (Some("new-key"), StatusCode::OK),
        (None, StatusCode::UNAUTHORIZED),
    ] {
        let mut request = AxumRequest::get("/v1/models");
        if let Some(key) = key {
            request = request.header("authorization", format!("Bearer {key}"));
        }
        assert_eq!(
            public
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status(),
            expected
        );
    }
    let (status, _, _) = json_request(&router, "PUT", "/v0/management/api-keys", json!([])).await;
    assert_eq!(status, StatusCode::OK);
    app.reload().await.unwrap();
    for key in [None, Some("old-key")] {
        let mut request = AxumRequest::get("/v1/models");
        if let Some(key) = key {
            request = request.header("authorization", format!("Bearer {key}"));
        }
        assert_eq!(
            public
                .clone()
                .oneshot(request.body(Body::empty()).unwrap())
                .await
                .unwrap()
                .status(),
            StatusCode::OK
        );
    }
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v0_config_projects_running_settings_and_grouped_credentials_without_raw_fields() {
    let initial = json!({
        "config-version":8,
        "server":{"host":"127.0.0.1","port":8317,"github-token":"private","response-compression":{"enabled":false}},
        "management":{"disable-control-panel":true},
        "access":{"api-keys":["client"]},
        "routing":{"session-affinity-subagents":false,"retry":{"request-retry":2}},
        "api-keys":{
            "openai-compatibility":[{
                "name":"pair-local", "base-url":"http://127.0.0.1:1/v1",
                "keys":[{"api-key":"synthetic","auth_index":"internal"}],
                "models":[{"name":"pair-native","alias":"pair-chat"}]
            }],
            "codex":[{
                "name":"group", "base-url":"http://127.0.0.1:1", "disable-cooling":false,
                "connection-pool":{"enabled":true},
                "keys":[{"api-key":"example", "request-retry":0, "connection-pool":{"idle-conn-timeout":"2s"}}],
                "models":[{"name":"model", "thinking":{"zero-allowed":true}}]
            }]
        },
        "plugins":{
            "store-auth":[{"match":"https://example.com", "type":"bearer", "token-env":"TOKEN", "apply-to":["Registry"]}],
            "configs":{"fixture":{"priority":0,"config":{"secret":"hidden"}}}
        },
        "unknown":"hidden"
    });
    let (router, app, temp) = authenticated_config_server(initial.to_string().as_bytes()).await;
    std::fs::write(temp.path().join("config.yaml"), b"config-version: 9\n").unwrap();
    let (status, body, _) =
        management_config_request(&router, "GET", "/v0/management/config", "", None).await;
    assert_eq!(status, StatusCode::OK);
    let config: Value = serde_json::from_slice(&body).unwrap();
    for key in [
        "host",
        "port",
        "github-token",
        "auth-dir",
        "remote-management",
        "server",
        "management",
        "access",
        "config-version",
        "unknown",
        "oauth-settings",
        "nonstream-keepalive-interval",
    ] {
        assert!(config.get(key).is_none(), "{key}");
    }
    assert_eq!(config["api-keys"], json!(["client"]));
    assert_eq!(config["request-retry"], 2);
    assert_eq!(
        config["routing"],
        json!({"session-affinity-subagents":false})
    );
    assert_eq!(
        config["response-compression"],
        json!({"enabled":false,"min-bytes":0})
    );
    assert_eq!(config["antigravity"], json!({"connection-pool":{}}));
    assert_eq!(config["claude"]["cloak"], json!({}));
    assert_eq!(config["streaming"], json!({}));
    assert_eq!(config.get("gemini-api-key"), Some(&Value::Null));
    assert_eq!(
        config["openai-compatibility"],
        json!([{
            "name":"pair-local", "base-url":"http://127.0.0.1:1/v1",
            "api-key-entries":[{"api-key":"synthetic"}],
            "models":[{"name":"pair-native","alias":"pair-chat"}]
        }])
    );
    assert_eq!(
        config["codex-api-key"],
        json!([{
            "api-key":"example", "base-url":"http://127.0.0.1:1", "proxy-url":"", "disable-cooling":false,
            "request-retry":0, "connection-pool":{"enabled":true,"idle-conn-timeout":"2s"},
            "models":[{"name":"model","alias":"","thinking":{"zero_allowed":true}}]
        }])
    );
    assert_eq!(
        config["plugins"]["configs"],
        json!({"fixture":{"enabled":false}})
    );
    assert_eq!(
        config["plugins"]["store-auth"],
        json!([{"match":"https://example.com", "type":"bearer", "token_env":"TOKEN", "apply_to":["registry"]}])
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn v0_save_normalizes_mixed_settings_when_routing_uses_v8_retry() {
    let (router, app, _temp) = test_server_with_yaml(
        b"port: 8317\ndebug: false\napi-keys: [client]\nrouting: {retry: {request-retry: 2}}\n",
    )
    .await;
    let (status, body, _) = json_request(
        &router,
        "PUT",
        "/v0/management/debug",
        json!({"value":true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let manager = app.config_manager.as_ref().unwrap();
    let saved = manager.file_snapshot().unwrap();
    let doc = Config::document_value(&saved.bytes).unwrap();
    assert_eq!(doc["config-version"], 8);
    assert_eq!(doc["server"]["port"], 8317);
    assert_eq!(doc["observability"]["logs"]["debug"], true);
    assert_eq!(doc["access"]["api-keys"], json!(["client"]));
    assert_eq!(doc["routing"]["retry"]["request-retry"], 2);
    assert_eq!(doc["routing"]["cooldown"]["disable-cooling"], false);
    assert_eq!(
        doc["observability"]["usage"]["redis-usage-queue-retention-seconds"],
        60
    );
    assert_eq!(
        doc["credentials"]["concurrency"]["release-flush-interval"],
        "250ms"
    );
    assert_eq!(doc["credentials"]["in-flight"]["max-part-count"], 64);
    assert_eq!(doc["oauth"]["providers"]["aistudio"]["ws-auth"], true);
    app.reload().await.unwrap();
    assert_eq!(manager.file_snapshot().unwrap().etag, saved.etag);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn webui_provider_save_uses_block_yaml_and_keeps_the_stream() {
    let initial = b"config-version: 8\nserver: {port: 8317}\naccess: {api-keys: [client]} # client access\n---\nopaque: [1, 2]\n";
    let (router, app, temp) = authenticated_config_server(initial).await;
    let path = "/v8/management/config/api-keys/openai-compatibility";
    let groups = json!([{"name":"compat-provider","base-url":"https://api.example.com","headers":{"User-Agent":"$User-Agent"},"models":[{"alias":"coding","name":"gpt-4o"}],"keys":[{"api-key":"synthetic-key"}]}]);
    let (status, body, _) =
        management_config_request(&router, "PUT", path, &groups.to_string(), None).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let saved = std::fs::read_to_string(temp.path().join("config.yaml")).unwrap();
    assert!(
        saved.contains("openai-compatibility:\n    - name:"),
        "{saved}"
    );
    assert!(saved.contains("headers:\n        User-Agent:"));
    assert!(saved.contains("models:\n        - alias:"));
    assert!(saved.contains("# client access"));
    assert!(saved.ends_with("---\nopaque: [1, 2]\n"));
    assert_eq!(
        Config::document_value(saved.as_bytes()).unwrap()["api-keys"]["openai-compatibility"],
        groups
    );
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v0_model_thinking_json_names_roundtrip_through_grouped_yaml() {
    let (router, app, temp) =
        test_server_with_yaml(b"config-version: 8\nserver: {port: 8317}\napi-keys: {codex: []}\n")
            .await;
    let path = "/v0/management/codex-api-key";
    let models = json!([{"name":"native","alias":"chat","thinking":{"dynamic_allowed":true,"zero_allowed":true}}]);
    let (status, _, _) = json_request(
        &router,
        "PUT",
        path,
        json!([{
            "api-key":"example", "base-url":"http://127.0.0.1:1", "models":models
        }]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let yaml =
        Config::document_value(&std::fs::read(temp.path().join("config.yaml")).unwrap()).unwrap();
    assert_eq!(
        yaml["api-keys"]["codex"][0]["models"][0]["thinking"],
        json!({"dynamic-allowed":true,"zero-allowed":true})
    );
    let (status, body, _) = json_request(&router, "GET", path, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["codex-api-key"][0]["models"], models);
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v8_json_turn_roundtrips_match_exact_endpoints_and_yaml_replaces_secrets() {
    let initial = "# relay comment\nconfig-version: 8\nserver: {port: 8317, server-id: 11111111-1111-4111-8111-111111111111}\noauth:\n  providers:\n    codex:\n      live-media-relay:\n        ice-servers:\n          - {urls: ['turn:a', 'turns:backup'], username: first, credential: first-secret}\n          - {urls: ['turn:b'], username: second, credential: second-secret}\n          - {urls: ['turn:a', 'turns:backup'], username: duplicate, credential: duplicate-secret}\n---\n# untouched suffix\nopaque: retained\n";
    let (router, app, temp) = authenticated_config_server(initial.as_bytes()).await;
    let file = temp.path().join("config.yaml");
    let seed = Config::document_value(initial.as_bytes()).unwrap();
    let pointer = "/oauth/providers/codex/live-media-relay/ice-servers";
    let path = format!("/v8/management/config{pointer}");
    let (status, body, _) =
        management_config_request(&router, "GET", "/v0/management/config", "", None).await;
    assert_eq!(status, StatusCode::OK);
    let legacy: Value = serde_json::from_slice(&body).unwrap();
    let expected = json!([
        {"urls":["turn:a","turns:backup"]}, {"urls":["turn:b"]},
        {"urls":["turn:a","turns:backup"]},
    ]);
    assert_eq!(
        legacy.pointer("/codex/live-media-relay/ice-servers"),
        Some(&expected)
    );
    assert!(legacy.get("oauth").is_none());
    let (status, body, _) =
        management_config_request(&router, "GET", "/v0/management/config.yaml", "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        Config::document_value(&body).unwrap().pointer(pointer),
        seed.pointer(pointer)
    );
    let (status, body, headers) =
        management_config_request(&router, "GET", "/v8/management/config", "", None).await;
    assert_eq!(status, StatusCode::OK);
    let redacted: Value = serde_json::from_slice(&body).unwrap();
    assert!(redacted.get("api-keys").is_none());
    assert_eq!(
        redacted.pointer(pointer).unwrap(),
        &json!([
            {"urls":["turn:a","turns:backup"]}, {"urls":["turn:b"]},
            {"urls":["turn:a","turns:backup"]},
        ])
    );
    let (status, body, headers) = management_config_request(
        &router,
        "PUT",
        "/v8/management/config",
        &redacted.to_string(),
        Some(headers["etag"].to_str().unwrap()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let saved = app.config_manager.as_ref().unwrap().snapshot().unwrap();
    assert_eq!(headers["etag"], format!("\"{}\"", saved.etag));
    assert_eq!(
        Config::document_value(&saved.bytes)
            .unwrap()
            .pointer(pointer),
        seed.pointer(pointer)
    );
    assert!(
        saved
            .bytes
            .ends_with(b"---\n# untouched suffix\nopaque: retained\n")
    );

    for (update, expected) in [
        (
            json!([{"urls":["turn:b"]}, {"urls":["turn:a","turns:backup"]}, {"urls":["turn:a","turns:backup"]}]),
            json!([{"urls":["turn:b"],"username":"second","credential":"second-secret"}, {"urls":["turn:a","turns:backup"],"username":"first","credential":"first-secret"}, {"urls":["turn:a","turns:backup"],"username":"duplicate","credential":"duplicate-secret"}]),
        ),
        (
            json!([{"urls":["turn:changed"]}, {"urls":["turns:backup","turn:a"]}]),
            json!([{"urls":["turn:changed"]}, {"urls":["turns:backup","turn:a"]}]),
        ),
        (
            json!([{"urls":["turn:a","turns:backup"],"username":null,"credential":""}, {"urls":["turn:b"],"username":"","credential":null}]),
            json!([{"urls":["turn:a","turns:backup"],"username":null,"credential":""}, {"urls":["turn:b"],"username":"","credential":null}]),
        ),
        (
            json!([{"urls":["turn:b"],"username":"replacement"}]),
            json!([{"urls":["turn:b"],"username":"replacement","credential":"second-secret"}]),
        ),
    ] {
        for method in ["PUT", "PATCH"] {
            std::fs::write(&file, initial).unwrap();
            let (status, body, _) =
                management_config_request(&router, method, &path, &update.to_string(), None).await;
            assert_eq!(
                status,
                StatusCode::OK,
                "{method}: {update}: {}",
                String::from_utf8_lossy(&body)
            );
            let saved = std::fs::read(&file).unwrap();
            assert_eq!(
                Config::document_value(&saved).unwrap().pointer(pointer),
                Some(&expected)
            );
            assert!(
                std::str::from_utf8(&saved)
                    .unwrap()
                    .contains("# relay comment")
            );
            assert!(saved.ends_with(b"---\n# untouched suffix\nopaque: retained\n"));
        }
    }
    let (status, body, _) = management_config_request(
        &router,
        "PUT",
        "/v8/management/config.yaml",
        &redacted.to_string(),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let saved = Config::document_value(&std::fs::read(&file).unwrap()).unwrap();
    assert_eq!(saved.pointer(pointer), redacted.pointer(pointer));
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v8_opaque_plugin_keys_survive_subtree_and_root_json_roundtrips() {
    let initial = json!({
        "config-version":8,
        "server":{"port":8317,"server-id":"11111111-1111-4111-8111-111111111111"},
        "api-keys":{"gemini":[{"keys":[{"api-key":"synthetic-key","headers":{"auth_index":"opaque-header"}}]}]},
        "plugins":{"configs":{"fixture":{"config":{
            "secret-key":"opaque-secret", "auth_index":"opaque-index", "auth-index":"opaque-hyphen",
            "nested":{"ice-servers":[{"username":"opaque-user","credential":"opaque-value"}]},
            "api-keys":{"fixture":[{"auth_index":"opaque-nested"}]},
        }}}},
    });
    let (router, app, temp) = authenticated_config_server(initial.to_string().as_bytes()).await;
    let pointer = "/plugins/configs/fixture/config";
    for path in [
        format!("/v8/management/config{pointer}"),
        "/v8/management/config".into(),
    ] {
        let (status, body, headers) =
            management_config_request(&router, "GET", &path, "", None).await;
        assert_eq!(status, StatusCode::OK);
        let view: Value = serde_json::from_slice(&body).unwrap();
        if path.ends_with(pointer) {
            assert_eq!(Some(&view), initial.pointer(pointer));
        } else {
            assert_eq!(view.pointer(pointer), initial.pointer(pointer));
            assert!(view["api-keys"]["gemini"][0]["keys"][0]["auth_index"].is_string());
        }
        let (status, _, _) = management_config_request(
            &router,
            "PUT",
            &path,
            &view.to_string(),
            Some(headers["etag"].to_str().unwrap()),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let saved =
            Config::document_value(&std::fs::read(temp.path().join("config.yaml")).unwrap())
                .unwrap();
        assert_eq!(saved.pointer(pointer), initial.pointer(pointer));
        let key = &saved["api-keys"]["gemini"][0]["keys"][0];
        assert!(key.get("auth_index").is_none());
        assert_eq!(key["headers"]["auth_index"], "opaque-header");
    }
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v8_home_revisions_are_read_only_at_every_management_write_boundary() {
    let base = json!({"config-version":8,"server":{"port":8317,"server-id":"11111111-1111-4111-8111-111111111111"}});
    let mut initial = base.clone();
    initial["credentials"] =
        json!({"concurrency":{"lifecycle-config-revision":1,"observation-barrier-revision":1}});
    initial["plugins"] = json!({"auth-revision":1});
    let (router, app, temp) = authenticated_config_server(initial.to_string().as_bytes()).await;
    let file = temp.path().join("config.yaml");
    for field in [
        "credentials/concurrency/lifecycle-config-revision",
        "credentials/concurrency/observation-barrier-revision",
        "plugins/auth-revision",
    ] {
        let pointer = format!("/{field}");
        let path = format!("/v8/management/config/{field}");
        let mut changed = initial.clone();
        *changed.pointer_mut(&pointer).unwrap() = json!(2);
        let mut removed = initial.clone();
        let (parent, leaf) = pointer.rsplit_once('/').unwrap();
        let parent_route = format!("/v8/management/config{parent}");
        removed
            .pointer_mut(parent)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove(leaf);
        for (method, route, body) in [
            ("PUT", path.as_str(), "2".into()),
            ("PATCH", path.as_str(), "null".into()),
            ("DELETE", path.as_str(), String::new()),
            (
                "PUT",
                parent_route.as_str(),
                changed.pointer(parent).unwrap().to_string(),
            ),
            ("PUT", "/v8/management/config", removed.to_string()),
            ("PATCH", "/v8/management/config", changed.to_string()),
            ("PUT", "/v8/management/config.yaml", changed.to_string()),
            ("PUT", "/v8/management/config.yaml", removed.to_string()),
            ("DELETE", parent_route.as_str(), String::new()),
        ] {
            let before = std::fs::read(&file).unwrap();
            let (status, body, _) =
                management_config_request(&router, method, route, &body, None).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {route}");
            let expected_field = if method == "DELETE"
                && route == parent_route
                && parent == "/credentials/concurrency"
            {
                "credentials/concurrency/lifecycle-config-revision"
            } else {
                field
            };
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"error":"read_only_field","field":expected_field})
            );
            assert_eq!(std::fs::read(&file).unwrap(), before);
        }
        std::fs::write(&file, base.to_string()).unwrap();
        let (status, body, _) = management_config_request(&router, "PUT", &path, "1", None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"error":"read_only_field","field":field})
        );
        std::fs::write(&file, initial.to_string()).unwrap();
        let (status, _, _) = management_config_request(&router, "PUT", &path, "1", None).await;
        assert_eq!(status, StatusCode::OK);
    }
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v8_yaml_roundtrip_preserves_legacy_home_revisions() {
    let initial = "# legacy revisions\nport: 8317\nserver: {server-id: 11111111-1111-4111-8111-111111111111}\ncredential-concurrency: {lifecycle-config-revision: 7, observation-barrier-revision: 9}\nplugins: {auth-revision: 11}\n---\n# untouched suffix\nopaque: retained\n";
    let (router, app, temp) = authenticated_config_server(initial.as_bytes()).await;
    let file = temp.path().join("config.yaml");
    let (status, body, headers) =
        management_config_request(&router, "GET", "/v8/management/config.yaml", "", None).await;
    assert_eq!(status, StatusCode::OK);
    let view = Config::document_value(&body).unwrap();
    assert_eq!(
        view["credentials"]["concurrency"]["lifecycle-config-revision"],
        7
    );
    assert_eq!(
        view["credentials"]["concurrency"]["observation-barrier-revision"],
        9
    );
    assert_eq!(view["plugins"]["auth-revision"], 11);
    let (status, response, _) = management_config_request(
        &router,
        "PUT",
        "/v8/management/config.yaml",
        std::str::from_utf8(&body).unwrap(),
        Some(headers["etag"].to_str().unwrap()),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&response)
    );
    let saved = std::fs::read(&file).unwrap();
    assert_eq!(Config::document_value(&saved).unwrap(), view);
    assert!(saved.ends_with(b"---\n# untouched suffix\nopaque: retained\n"));
    for field in [
        "credentials/concurrency/lifecycle-config-revision",
        "credentials/concurrency/observation-barrier-revision",
        "plugins/auth-revision",
    ] {
        std::fs::write(&file, initial).unwrap();
        let mut changed = view.clone();
        *changed.pointer_mut(&format!("/{field}")).unwrap() = json!(12);
        let (status, response, _) = management_config_request(
            &router,
            "PUT",
            "/v8/management/config.yaml",
            &changed.to_string(),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            serde_json::from_slice::<Value>(&response).unwrap(),
            json!({"error":"read_only_field","field":field})
        );
        assert_eq!(std::fs::read(&file).unwrap(), initial.as_bytes());
    }
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v8_runtime_yaml_remains_a_lossless_projected_view_for_repair() {
    let initial = "config-version: 8\nserver: {port: 8317, server-id: 11111111-1111-4111-8111-111111111111}\n";
    let (router, app, temp) = authenticated_config_server(initial.as_bytes()).await;
    let file = temp.path().join("config.yaml");
    let manager = app.config_manager.as_ref().unwrap();
    for (port, proxies, field, repair) in [
        (
            "8317",
            "not-an-ip",
            "trusted-proxies",
            json!(["127.0.0.0/8"]),
        ),
        ("not-a-port", "127.0.0.0/8", "port", json!(8318)),
    ] {
        let damaged = format!(
            "# repairable settings\nport: {port} # listener comment\ntrusted-proxies: [{proxies}]\ncredential-concurrency: {{lifecycle-config-revision: 7, observation-barrier-revision: 9}}\ncodex:\n  live-media-relay:\n    ice-servers:\n      - {{urls: ['turn:relay.invalid'], username: synthetic-user, credential: synthetic-secret}}\n---\n# untouched suffix\nopaque: retained\n"
        );
        std::fs::write(&file, &damaged).unwrap();
        let disk = manager.file_snapshot().unwrap();
        let (status, body, headers) =
            management_config_request(&router, "GET", "/v8/management/config.yaml", "", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers["etag"], format!("\"{}\"", disk.etag));
        let yaml = std::str::from_utf8(&body).unwrap();
        assert!(yaml.contains("# repairable settings"));
        assert!(yaml.contains("# listener comment"));
        assert!(body.ends_with(b"---\n# untouched suffix\nopaque: retained\n"));
        let view = Config::document_value(&body).unwrap();
        assert_eq!(
            view["server"]["server-id"],
            "11111111-1111-4111-8111-111111111111"
        );
        assert_eq!(
            headers["x-cpa-server-id"],
            "11111111-1111-4111-8111-111111111111"
        );
        let pointer = "/oauth/providers/codex/live-media-relay/ice-servers";
        assert_eq!(
            view.pointer(pointer).unwrap()[0]["credential"],
            "synthetic-secret"
        );
        let (status, json_body, json_headers) =
            management_config_request(&router, "GET", "/v8/management/config", "", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(json_headers["etag"], headers["etag"]);
        let redacted: Value = serde_json::from_slice(&json_body).unwrap();
        assert_eq!(redacted["server"], view["server"]);
        assert_eq!(
            redacted.pointer(pointer).unwrap(),
            &json!([{"urls":["turn:relay.invalid"]}])
        );
        let repaired = Config::edit_management(
            &body,
            &["server".to_owned(), field.to_owned()],
            Some(&repair),
            false,
        )
        .unwrap();
        let (status, response, _) = management_config_request(
            &router,
            "PUT",
            "/v8/management/config.yaml",
            std::str::from_utf8(&repaired).unwrap(),
            Some(headers["etag"].to_str().unwrap()),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{}",
            String::from_utf8_lossy(&response)
        );
        let saved = manager.snapshot().unwrap();
        assert!(
            saved
                .bytes
                .ends_with(b"---\n# untouched suffix\nopaque: retained\n")
        );
        let saved_text = std::str::from_utf8(&saved.bytes).unwrap();
        assert!(saved_text.contains("# repairable settings"));
        assert!(saved_text.contains("# listener comment"));
        let saved = Config::document_value(&saved.bytes).unwrap();
        assert_eq!(saved.pointer(pointer), view.pointer(pointer));
        assert_eq!(saved["credentials"], view["credentials"]);
    }
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v8_config_errors_distinguish_layout_from_runtime_and_canonicalize_invalid_ids() {
    let initial = json!({"config-version":8,"server":{"port":8317,"server-id":"11111111-1111-4111-8111-111111111111"}});
    let (router, app, temp) = authenticated_config_server(initial.to_string().as_bytes()).await;
    let file = temp.path().join("config.yaml");
    for (path, body, expected_status, error) in [
        (
            "/v8/management/config/server/port/child",
            "1",
            StatusCode::BAD_REQUEST,
            "invalid_path",
        ),
        (
            "/v8/management/config/server/unknown",
            "1",
            StatusCode::BAD_REQUEST,
            "invalid_config",
        ),
        (
            "/v8/management/config.yaml",
            "config-version: 8\nserver: {unknown: 1}\n",
            StatusCode::BAD_REQUEST,
            "invalid_config",
        ),
        (
            "/v8/management/config.yaml",
            "server: [",
            StatusCode::BAD_REQUEST,
            "invalid_body",
        ),
        (
            "/v8/management/config/server/trusted-proxies",
            "[\"not-an-ip\"]",
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_config",
        ),
        (
            "/v8/management/config/server",
            "\"not-a-mapping\"",
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_config",
        ),
        (
            "/v8/management/config.yaml",
            "config-version: 8\nserver: {trusted-proxies: [not-an-ip]}\n",
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_config",
        ),
    ] {
        let before = std::fs::read(&file).unwrap();
        let (status, body, _) = management_config_request(&router, "PUT", path, body, None).await;
        assert_eq!(
            status,
            expected_status,
            "{path}: {}",
            String::from_utf8_lossy(&body)
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap()["error"],
            error
        );
        assert_eq!(std::fs::read(&file).unwrap(), before);
    }
    let manager = app.config_manager.as_ref().unwrap();
    let active_hash = app.config.read().unwrap().source_hash().to_owned();
    let mut invalid = initial.clone();
    invalid["server"]["trusted-proxies"] = json!(["not-an-ip"]);
    let invalid = invalid.to_string();
    std::fs::write(&file, &invalid).unwrap();
    let damaged = manager.file_snapshot().unwrap();
    assert!(manager.snapshot().is_err());
    let etag = format!("\"{}\"", damaged.etag);
    let (status, body, headers) =
        management_config_request(&router, "GET", "/v8/management/config.yaml", "", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers["etag"], etag);
    assert_eq!(
        Config::document_value(&body).unwrap()["server"]["trusted-proxies"],
        json!(["not-an-ip"])
    );
    let mut repaired = initial.clone();
    repaired["server"]["trusted-proxies"] = json!(["127.0.0.0/8"]);
    repaired["observability"] = json!({"logs":{"debug":true}});
    let repaired = repaired.to_string();
    for (body, expected_etag, expected_status) in [
        (
            invalid.as_str(),
            etag.as_str(),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            repaired.as_str(),
            "\"stale\"",
            StatusCode::PRECONDITION_FAILED,
        ),
    ] {
        let (status, _, _) = management_config_request(
            &router,
            "PUT",
            "/v8/management/config.yaml",
            body,
            Some(expected_etag),
        )
        .await;
        assert_eq!(status, expected_status);
        assert_eq!(manager.file_snapshot().unwrap().bytes, damaged.bytes);
        assert_eq!(app.config.read().unwrap().source_hash(), active_hash);
    }
    let (status, body, headers) = management_config_request(
        &router,
        "PUT",
        "/v8/management/config.yaml",
        &repaired,
        Some(&etag),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
    let recovered = manager.snapshot().unwrap();
    assert_eq!(headers["etag"], format!("\"{}\"", recovered.etag));
    assert_ne!(recovered.etag, damaged.etag);
    app.tasks.join().await.unwrap();
    assert_eq!(app.config.read().unwrap().get("debug"), Some(&json!(true)));
    assert_eq!(
        app.config.read().unwrap().get("trusted-proxies"),
        Some(&json!(["127.0.0.0/8"]))
    );
    // CPA's EnsureManagementServerID allocates an identity for invalid IDs; startup remains strict.
    let (status, body, headers) = management_config_request(
        &router,
        "PUT",
        "/v8/management/config/server/server-id",
        "\"not-a-uuid\"",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let response: Value = serde_json::from_slice(&body).unwrap();
    let id = uuid::Uuid::parse_str(response["server-id"].as_str().unwrap()).unwrap();
    assert!(!id.is_nil());
    let saved = app.config_manager.as_ref().unwrap().snapshot().unwrap();
    assert_eq!(headers["etag"], format!("\"{}\"", saved.etag));
    assert_eq!(
        Config::document_value(&saved.bytes).unwrap()["server"]["server-id"],
        id.to_string()
    );
    app.shutdown().await.unwrap();
}

#[test]
fn source_marker_removal_keeps_utf_encodings_comments_and_unrelated_metadata() {
    let oracle: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_config_operations/source_v8.json"
    ))
    .unwrap();
    let case = oracle["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["path"] == "/v8/management/config.yaml")
        .unwrap();
    let text = case["request_text"].as_str().unwrap();
    for little in [true, false] {
        let mut input = if little {
            vec![0xff, 0xfe]
        } else {
            vec![0xfe, 0xff]
        };
        for unit in text.encode_utf16() {
            input.extend_from_slice(&if little {
                unit.to_le_bytes()
            } else {
                unit.to_be_bytes()
            });
        }
        let output = Config::strip_auth_indexes(&input).unwrap();
        assert_eq!(&output[..2], &input[..2]);
        assert_eq!(Config::document_value(&output).unwrap(), case["persisted"]);
        let suffix = "---\n# suffix stays byte-for-byte\nopaque: \"second Ω\"\n"
            .encode_utf16()
            .flat_map(|unit| {
                if little {
                    unit.to_le_bytes()
                } else {
                    unit.to_be_bytes()
                }
            })
            .collect::<Vec<_>>();
        assert!(output.ends_with(&suffix));
        let decoded = String::from_utf16(
            &output[2..]
                .chunks_exact(2)
                .map(|pair| {
                    if little {
                        u16::from_le_bytes([pair[0], pair[1]])
                    } else {
                        u16::from_be_bytes([pair[0], pair[1]])
                    }
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        assert!(decoded.contains("# retained Ω"));
        assert_eq!(
            Config::document_value(&output).unwrap()["plugins"]["configs"]["custom"]["config"]["auth_index"],
            "plugin-owned"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn config_auth_status_uses_persisted_model_exclusions_and_reload() {
    let (router, app, _temp) = test_server().await;
    let (status, _, _) = json_request(
        &router,
        "PUT",
        "/v0/management/gemini-api-key",
        json!([{"api-key":"status-key","excluded-models":["blocked"]}]),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    app.tasks.join().await.unwrap();
    let auth = app
        .scheduler
        .credentials()
        .into_iter()
        .find(|auth| auth.provider.as_ref() == "gemini")
        .unwrap();
    let operations = ConfigOperations::new(app.clone());
    assert!(operations.set_auth_disabled(&auth, true).await.unwrap());
    let (_, disabled, _) =
        json_request(&router, "GET", "/v0/management/gemini-api-key", Value::Null).await;
    assert_eq!(
        disabled["gemini-api-key"][0]["excluded-models"],
        json!(["blocked", "*"])
    );
    assert!(operations.set_auth_disabled(&auth, false).await.unwrap());
    app.tasks.join().await.unwrap();
    let (_, enabled, _) =
        json_request(&router, "GET", "/v0/management/gemini-api-key", Value::Null).await;
    assert_eq!(
        enabled["gemini-api-key"][0]["excluded-models"],
        json!(["blocked"])
    );
    assert_eq!(
        app.scheduler
            .credentials()
            .iter()
            .find(|candidate| candidate.id == auth.id)
            .unwrap()
            .attributes["excluded_models"],
        "blocked"
    );
    app.shutdown().await.unwrap();
}

#[test]
fn mapping_deletion_preserves_nested_sibling_ownership() {
    let source = b"port: 8317\nplugins:\n  configs:\n    fixture:\n      enabled: true\n      unknown:\n        old: value\n      extra:\n        x: 1\n      mode: fast\n";
    let edited = Config::edit_management(
        source,
        &[
            "plugins".into(),
            "configs".into(),
            "fixture".into(),
            "unknown".into(),
        ],
        None,
        false,
    )
    .unwrap();
    assert_eq!(
        Config::document_value(&edited).unwrap()["plugins"]["configs"]["fixture"],
        json!({"enabled":true,"extra":{"x":1},"mode":"fast"})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn management_config_commits_to_git_before_publishing_the_mirror() {
    let temp = tempfile::tempdir().unwrap();
    let remote_path = temp.path().join("authority.git");
    let remote = git2::Repository::init_bare(&remote_path).unwrap();
    let seed = b"port: 8317\ndebug: false\n";
    let app = Application::open(
        Config::parse_yaml(seed).unwrap(),
        BackendConfig::Git {
            url: remote_path.to_string_lossy().into(),
            username: String::new(),
            token: String::new(),
            branch: "main".into(),
            local_path: temp.path().join("selected"),
        },
        ApplicationOptions {
            seed: Some(seed.to_vec()),
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(temp.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let adapter = Arc::new(Adapter(ConfigOperations::new(app.clone())));
    let router = routes(LegacyState::new(
        app.config_manager.as_ref().unwrap().as_ref().clone(),
        adapter,
    ));
    let (status, body, _) = json_request(
        &router,
        "PUT",
        "/v0/management/debug",
        json!({"value":true}),
    )
    .await;
    assert_eq!((status, body), (StatusCode::OK, json!({"status":"ok"})));
    let manager = app.config_manager.as_ref().unwrap();
    std::fs::write(
        manager.path(),
        b"port: 8317\nserver: {trusted-proxies: [not-an-ip]}\n",
    )
    .unwrap();
    assert!(manager.snapshot().is_err());
    let (status, body, _) = json_request(
        &router,
        "PUT",
        "/v0/management/config.yaml",
        json!({"port":8317,"debug":true}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        manager.snapshot().unwrap().config.get("debug"),
        Some(&json!(true))
    );
    let (status, body, _) = json_request(
        &router,
        "PATCH",
        "/v8/management/config",
        json!({"server":{"port":8318}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let committed = app.config_manager.as_ref().unwrap().snapshot().unwrap();
    let head = remote
        .find_reference("refs/heads/main")
        .unwrap()
        .peel_to_commit()
        .unwrap();
    let tree = head.tree().unwrap();
    let entry = tree
        .get_path(std::path::Path::new("config/config.yaml"))
        .unwrap();
    assert_eq!(
        remote.find_blob(entry.id()).unwrap().content(),
        committed.bytes.as_ref()
    );
    assert_eq!(committed.config.get("debug"), Some(&Value::Bool(true)));
    assert_eq!(committed.config.get("port"), Some(&json!(8318)));
    app.tasks.join().await.unwrap();
    assert_eq!(app.config.read().unwrap().get("port"), Some(&json!(8318)));
    app.shutdown().await.unwrap();
}
