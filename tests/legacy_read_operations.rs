#![recursion_limit = "256"]

use axum::{
    body::{Body, to_bytes},
    extract::ConnectInfo,
};
use http::{HeaderMap, Request, StatusCode};
use oxyproxy_api::{
    config::{Config, ConfigManager},
    core::{ScopeSnapshot, SelectionRequest},
    http::legacy::{
        ConfigOperations, LegacyOperation, LegacyOperations, LegacyState, ReadOperations, routes,
    },
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
    },
    scheduler::{SessionInfo, SessionInput},
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    future::Future,
    io::Write,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

struct Adapter {
    read: ReadOperations,
    config: ConfigOperations,
}
impl LegacyOperations for Adapter {
    fn decorate_config(&self, value: Value) -> Value {
        self.config.decorate_config(value)
    }
    fn execute(
        &self,
        operation: LegacyOperation,
        request: Request<Body>,
    ) -> Pin<Box<dyn Future<Output = http::Response<Body>> + Send + '_>> {
        Box::pin(async move {
            let request = match self.read.handle(operation, request).await {
                Ok(response) => return response,
                Err(request) => request,
            };
            match self.config.handle(operation, request).await {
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
        etag: Option<String>,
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
        Box::pin(async move { self.config.commit_config(etag.as_deref(), &bytes).await })
    }
}

async fn server(mut value: Value) -> (axum::Router, Arc<Application>, tempfile::TempDir) {
    let temp = tempfile::tempdir().unwrap();
    let config_path = temp.path().join("config.yaml");
    let auth_dir = temp.path().join("auth");
    value["auth-dir"] = json!(auth_dir);
    std::fs::write(&config_path, serde_json::to_vec(&value).unwrap()).unwrap();
    let app = Application::open(
        Config::parse_yaml(&std::fs::read(&config_path).unwrap()).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path: config_path.clone(),
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(temp.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let operations = Arc::new(Adapter {
        read: ReadOperations::new(app.clone()),
        config: ConfigOperations::new(app.clone()),
    });
    let router = routes(LegacyState::new(
        ConfigManager::open(config_path).unwrap(),
        operations,
    ));
    (router, app, temp)
}

async fn runtime_router(
    app: Arc<Application>,
) -> (
    axum::Router,
    Arc<oxyproxy_api::runtime::redis_output::RedisOutput>,
) {
    let redis = Arc::new(oxyproxy_api::runtime::redis_output::RedisOutput::new(
        app.config.clone(),
        oxyproxy_api::http::legacy::ManagementAuth::new(Default::default()),
        Default::default(),
    ));
    let router = oxyproxy_api::runtime::http::router(
        app.clone(),
        redis.clone(),
        None,
        Some("management-secret".into()),
    )
    .await
    .unwrap();
    (
        oxyproxy_api::runtime::http::finish_router(router, app.config.clone(), false),
        redis,
    )
}

async fn runtime_request(router: &axum::Router, method: &str, uri: &str) -> http::Response<Body> {
    runtime_request_body(router, method, uri, Body::empty()).await
}

async fn runtime_request_body(
    router: &axum::Router,
    method: &str,
    uri: &str,
    body: Body,
) -> http::Response<Body> {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("Authorization", "Bearer management-secret")
        .header("Content-Type", "application/json")
        .body(body)
        .unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:33221".parse::<std::net::SocketAddr>().unwrap(),
    ));
    router.clone().oneshot(request).await.unwrap()
}

async fn response_value(response: http::Response<Body>) -> Value {
    serde_json::from_slice(&to_bytes(response.into_body(), 2 << 20).await.unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_latest_version_routes_use_the_configured_loopback_proxy() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let proxy = tokio::spawn(async move {
        let mut requests = Vec::new();
        while requests.len() < 2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(socket.read_u8().await.unwrap());
            }
            let request = String::from_utf8(bytes).unwrap();
            if request.starts_with("CONNECT api.github.com:443 ") {
                requests.push(request);
            }
            socket
                .write_all(
                    b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await
                .unwrap();
        }
        requests
    });
    let mut config = base_config();
    config["proxy-url"] = json!(format!("http://{address}"));
    let (_, app, _temp) = server(config).await;
    let (router, _) = runtime_router(app.clone()).await;
    for path in [
        "/v0/management/latest-version",
        "/v8/management/server/latest-version",
    ] {
        let response = runtime_request(&router, "GET", path).await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let body = response_value(response).await;
        assert_eq!(body["error"], "request_failed");
        assert!(
            body["message"]
                .as_str()
                .is_some_and(|message| !message.is_empty())
        );
    }
    let requests = proxy.await.unwrap();
    assert_eq!(requests.len(), 2);
    for request in requests {
        assert!(request.starts_with("CONNECT api.github.com:443 HTTP/1.1\r\n"));
    }
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn runtime_management_read_aliases_return_live_queue_catalog_and_log_state() {
    let (_, app, temp) = server(base_config()).await;
    let (router, redis) = runtime_router(app.clone()).await;
    redis
        .publish_usage(bytes::Bytes::from_static(
            br#"{"request_id":"routed-usage"}"#,
        ))
        .await;
    let response = runtime_request(&router, "GET", "/v0/management/usage-queue?count=1").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response_value(response).await,
        json!([{"request_id":"routed-usage"}])
    );
    assert!(redis.pop_oldest(1).await.is_empty());

    let response = runtime_request(
        &router,
        "GET",
        "/v8/management/observability/requests/in-flight",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let in_flight = response_value(response).await;
    assert_eq!(in_flight["in_flight"], 0);
    assert_eq!(in_flight["by_provider"], json!({}));

    let logs = temp.path().join("logs");
    std::fs::create_dir_all(&logs).unwrap();
    std::fs::write(logs.join("main.log"), "application log\n").unwrap();
    std::fs::write(logs.join("main.log.1"), "rotated log\n").unwrap();
    std::fs::write(logs.join("error-routed.log"), "failure").unwrap();
    let response =
        runtime_request(&router, "GET", "/v8/management/observability/logs/errors").await;
    assert_eq!(response.status(), StatusCode::OK);
    let errors = response_value(response).await;
    assert_eq!(errors["files"][0]["name"], "error-routed.log");
    assert_eq!(errors["files"][0]["size"], 7);

    let response = runtime_request(&router, "DELETE", "/v8/management/observability/logs").await;
    assert_eq!(response.status(), StatusCode::OK);
    let deleted = response_value(response).await;
    assert_eq!(deleted["success"], true);
    assert_eq!(deleted["removed"], 1);
    assert!(!logs.join("main.log.1").exists());
    assert_eq!(std::fs::metadata(logs.join("main.log")).unwrap().len(), 0);
    assert!(logs.join("error-routed.log").exists());

    let response = runtime_request(&router, "GET", "/v0/management/model-definitions/claude").await;
    assert_eq!(response.status(), StatusCode::OK);
    let models = response_value(response).await;
    assert_eq!(models["channel"], "claude");
    assert!(!models["models"].as_array().unwrap().is_empty());
    app.shutdown().await.unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn public_model_catalog_reads_global_registry_without_management_workaround() {
    let mut config = base_config();
    config["api-keys"] = json!([]);
    config["openai-compatibility"] = json!([{
        "name":"catalog-fixture",
        "base-url":"http://127.0.0.1:1/v1",
        "api-key-entries":[{"api-key":"runtime-credential-secret"}],
        "models":[{"name":"configured-fixture-model"}]
    }]);
    let (_router, app, _temp) = server(config).await;
    assert!(
        app.config
            .read()
            .unwrap()
            .get("api-keys")
            .is_none_or(|keys| keys.as_array().is_some_and(Vec::is_empty))
    );

    let (runtime, _) = runtime_router(app.clone()).await;
    let response = runtime_request(&runtime, "GET", "/v8/management/models").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = runtime_request(&runtime, "GET", "/v1/models").await;
    assert_eq!(response.status(), StatusCode::OK);
    let catalog = response_value(response).await;
    assert!(
        catalog["data"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["id"] == "configured-fixture-model")
    );
    app.shutdown().await.unwrap();
}

async fn request(
    router: &axum::Router,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Vec<u8>) {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    let response = router
        .clone()
        .oneshot(builder.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    (
        parts.status,
        parts.headers,
        to_bytes(body, 2 << 20).await.unwrap().to_vec(),
    )
}

fn base_config() -> Value {
    json!({"port":8317,"logging-to-file":true,"request-log":false})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn management_requests_read_and_download_real_log_files() {
    let fixture: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_read_operations/management.json"
    ))
    .unwrap();
    let (router, app, temp) = server(base_config()).await;
    let logs = temp.path().join("logs");
    std::fs::create_dir_all(&logs).unwrap();
    std::fs::write(logs.join("main.log"), fixture["main_log"].as_str().unwrap()).unwrap();
    std::fs::write(logs.join("main.log.1"), "[2026-06-15 09:59:59] rotated\n").unwrap();
    std::fs::write(logs.join("error-test.log"), "abcdef").unwrap();
    std::fs::write(
        logs.join("api-call-2026-06-15T100000-12345678.log"),
        "request log",
    )
    .unwrap();

    let (status, _, body) = request(&router, "GET", "/v0/management/logs?limit=2", &[]).await;
    assert_eq!(status, StatusCode::OK);
    let read: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(read["lines"], fixture["tail_lines"]);
    assert_eq!(read["line-count"], 2);
    let cursor = read["next-cursor"].as_str().unwrap();
    assert!(!cursor.is_empty());
    std::fs::OpenOptions::new()
        .append(true)
        .open(logs.join("main.log"))
        .unwrap()
        .write_all(b"[2026-06-15 10:00:03] fourth\n")
        .unwrap();
    let query: String = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("cursor", cursor)
        .finish();
    let (status, _, body) = request(
        &router,
        "GET",
        &format!("/v8/management/observability/logs?{query}"),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["lines"],
        json!(["[2026-06-15 10:00:03] fourth"])
    );

    let (status, _, body) = request(&router, "GET", "/v0/management/request-error-logs", &[]).await;
    assert_eq!(status, StatusCode::OK);
    let files: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(files["files"].as_array().unwrap().len(), 1);
    assert_eq!(files["files"][0]["name"], "error-test.log");
    assert_eq!(files["files"][0]["size"], 6);

    let uri = "/v8/management/observability/logs/errors/error-test.log";
    let (status, headers, body) = request(&router, "GET", uri, &[("range", "bytes=1-3")]).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body, b"bcd");
    assert_eq!(headers["content-range"], "bytes 1-3/6");
    assert!(
        headers["content-disposition"]
            .to_str()
            .unwrap()
            .contains("error-test.log")
    );
    let modified = headers["last-modified"].to_str().unwrap();
    let (status, _, body) = request(&router, "GET", uri, &[("if-modified-since", modified)]).await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    assert!(body.is_empty());
    let (status, _, body) = request(
        &router,
        "GET",
        uri,
        &[("range", "bytes=1-3"), ("if-range", modified)],
    )
    .await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body, b"bcd");
    let (status, _, body) = request(
        &router,
        "GET",
        uri,
        &[
            ("range", "bytes=1-3"),
            ("if-range", "Mon, 01 Jan 1990 00:00:00 GMT"),
        ],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"abcdef");

    for uri in [
        "/v0/management/request-log-by-id/12345678",
        "/v8/management/observability/logs/requests/12345678",
    ] {
        let (status, _, body) = request(&router, "GET", uri, &[]).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"request log");
    }
    let large = std::fs::File::create(logs.join("error-large.log")).unwrap();
    large.set_len(16 << 20).unwrap();
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .uri("/v0/management/request-error-logs/error-large.log")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-length"], (16 << 20).to_string());
    let mut stream = response.into_body().into_data_stream();
    let chunk = futures_util::StreamExt::next(&mut stream)
        .await
        .unwrap()
        .unwrap();
    assert!(!chunk.is_empty());
    assert!(chunk.len() < 16 << 20);
    drop(stream);
    let (status, _, body) = request(&router, "DELETE", "/v0/management/logs", &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap()["removed"],
        1
    );
    assert_eq!(std::fs::metadata(logs.join("main.log")).unwrap().len(), 0);
    assert!(logs.join("error-test.log").exists());
    assert!(
        logs.join("api-call-2026-06-15T100000-12345678.log")
            .exists()
    );
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_and_manual_refresh_publish_into_the_same_live_catalogs() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (started, received) = tokio::sync::oneshot::channel();
    let (release, released) =
        tokio::sync::oneshot::channel::<Arc<oxyproxy_api::registry::catalog::Catalogs>>();
    let peer = tokio::spawn(async move {
        let mut started = Some(started);
        let mut released = Some(released);
        let mut catalogs = None;
        for id in ["startup-model", "manual-model"] {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(socket.read_u8().await.unwrap());
            }
            assert!(
                String::from_utf8(bytes)
                    .unwrap()
                    .starts_with("GET /models.json HTTP/1.1")
            );
            if let Some(started) = started.take() {
                started.send(()).unwrap();
                catalogs = Some(released.take().unwrap().await.unwrap());
            }
            if id == "manual-model" {
                assert!(
                    catalogs
                        .as_ref()
                        .unwrap()
                        .models("claude")
                        .iter()
                        .any(|model| model.id.as_ref() == "startup-model")
                );
            }
            let body =
                json!({"claude":[{"id":id,"object":"model","owned_by":"anthropic"}]}).to_string();
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }
    });
    let source_dir = tempfile::tempdir().unwrap();
    let codex_file = source_dir.path().join("codex.json");
    let mut codex: Value = serde_json::from_str(include_str!(
        "../src/registry/models/codex_client_models.json"
    ))
    .unwrap();
    codex["models"][0]["slug"] = json!("fixture-codex-model");
    std::fs::write(&codex_file, codex.to_string()).unwrap();
    let devin_file = source_dir.path().join("devin.json");
    std::fs::write(
        &devin_file,
        r#"{"models":[{"id":"fixture-devin-model","object":"model","owned_by":"devin"}]}"#,
    )
    .unwrap();
    let mut config = base_config();
    config["proxy-url"] = json!("direct");
    config["models"] = json!({"catalog":format!("http://{address}/models.json"),"codex-catalog":codex_file,"devin-catalog":devin_file});
    let (router, app, _temp) = server(config).await;
    tokio::time::timeout(Duration::from_secs(5), received)
        .await
        .unwrap()
        .unwrap();
    let catalogs = app.catalogs.clone();
    let (runtime, _) = runtime_router(app.clone()).await;
    let refresh = tokio::spawn({
        let router = runtime.clone();
        async move {
            let response = runtime_request(&router, "POST", "/v8/management/models/refresh").await;
            let status = response.status();
            (status, response_value(response).await)
        }
    });
    assert!(release.send(app.catalogs.clone()).is_ok());
    let (status, refreshed) = refresh.await.unwrap();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(refreshed["catalogs"]["catalog"]["refreshed"], true);
    assert!(Arc::ptr_eq(&catalogs, &app.catalogs));
    assert!(
        catalogs
            .models("claude")
            .iter()
            .any(|model| model.id.as_ref() == "manual-model")
    );
    assert_eq!(
        catalogs.codex_snapshot().2[0]["slug"],
        "fixture-codex-model"
    );
    let (status, _, body) = request(
        &router,
        "GET",
        "/v8/management/routing/model-definitions/claude",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&body).unwrap()["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["id"] == "manual-model")
    );
    let (status, _, body) = request(
        &router,
        "GET",
        "/v8/management/routing/model-definitions/devin",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        serde_json::from_slice::<Value>(&body).unwrap()["models"]
            .as_array()
            .unwrap()
            .iter()
            .any(|model| model["id"] == "devin/fixture-devin-model")
    );
    assert!(
        catalogs
            .models("devin")
            .iter()
            .any(|model| model.id.as_ref() == "fixture-devin-model")
    );
    peer.await.unwrap();
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn static_plugin_models_are_available_without_credentials() {
    let source_dir = tempfile::tempdir().unwrap();
    let binary = source_dir
        .path()
        .join(format!("fixture.{}", std::env::consts::DLL_EXTENSION));
    let output = std::process::Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/compat/legacy_read_operations/native.c")
        .arg("-o")
        .arg(binary)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut config = base_config();
    config["plugins"] =
        json!({"enabled":true,"dir":source_dir.path(),"configs":{"fixture":{"enabled":true}}});
    let (router, app, _temp) = server(config).await;
    assert!(app.scheduler.credentials().is_empty());
    let (status, _, body) = request(
        &router,
        "GET",
        "/v8/management/routing/model-definitions/WorkBuddy",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let models: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(models["channel"], "workbuddy");
    assert_eq!(models["models"][0]["id"], "plugin-static-model");
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_session_affinity_counts_all_callers() {
    let mut config = base_config();
    config["routing"] = json!({"strategy":"fill-first","session-affinity":true});
    config["openai-compatibility"] = json!([{"name":"Loopback","base-url":"http://127.0.0.1:1/v1","api-key-entries":[{"api-key":"upstream-key"}],"models":[{"name":"fixture-model"}]}]);
    let (router, app, _temp) = server(config).await;
    let mut credential = (*app.scheduler.credentials().into_iter().next().unwrap()).clone();
    credential.file_name = format!("{}.json", credential.id).into();
    credential.label = format!("Display {}", credential.id).into();
    let credential = app.scheduler.register(Arc::new(credential)).unwrap();
    let model = credential.models[0].clone();
    let scopes = [ScopeSnapshot::default()];
    for (index, scope) in scopes.iter().enumerate() {
        let selection = SelectionRequest {
            provider: credential.provider.clone(),
            model: model.clone(),
            scope: scope.clone(),
            ..Default::default()
        };
        for caller in ["caller-a", "caller-b"] {
            let mut session = SessionInfo::default();
            session.session_id = Some(Arc::from("session-for-delete"));
            session.caller_scope = Arc::from(caller);
            drop(
                app.scheduler
                    .acquire_with_session(&selection, &mut session, Instant::now())
                    .unwrap(),
            );
            assert_eq!(
                app.scheduler
                    .lookup_affinity_for_caller(
                        &credential.provider,
                        &model,
                        "session-for-delete",
                        caller,
                        scope,
                        Instant::now()
                    )
                    .status,
                "bound",
                "scope {index}"
            );
        }
    }
    let (status, _, body) = request(
        &router,
        "DELETE",
        "/v8/management/routing/session-affinity?session_id=session-for-delete",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let result: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(result["cache_removed"], 2);
    assert_eq!(
        result["removed"],
        result["cache_removed"].as_u64().unwrap() + result["lcp_removed"].as_u64().unwrap()
    );
    assert_eq!(result["active"], true);
    for _scope in &scopes {
        for caller in ["caller-a", "caller-b"] {
            assert_eq!(
                app.scheduler
                    .lookup_affinity_for_caller(
                        &credential.provider,
                        &model,
                        "session-for-delete",
                        caller,
                        _scope,
                        Instant::now()
                    )
                    .status,
                "unbound"
            );
        }
    }
    let selection = SelectionRequest {
        provider: credential.provider.clone(),
        model: model.clone(),
        ..Default::default()
    };
    for identifiers in [
        vec![("auth_index", credential.auth_index.as_ref())],
        vec![("name", credential.id.as_ref())],
        vec![("name", credential.file_name.as_ref())],
        vec![
            ("name", credential.id.as_ref()),
            ("auth_index", credential.auth_index.as_ref()),
        ],
        vec![
            ("name", credential.file_name.as_ref()),
            ("auth_index", credential.auth_index.as_ref()),
        ],
    ] {
        let mut session = SessionInfo::default();
        session.session_id = Some(Arc::from("credential-session"));
        drop(
            app.scheduler
                .acquire_with_session(&selection, &mut session, Instant::now())
                .unwrap(),
        );
        let query = url::form_urlencoded::Serializer::new(String::new())
            .extend_pairs(identifiers)
            .finish();
        let (status, _, body) = request(
            &router,
            "DELETE",
            &format!("/v8/management/routing/session-affinity?{query}"),
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let result: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(result["auth_index"], credential.auth_index.as_ref());
        assert_eq!(result["cache_removed"], 1);
        assert_eq!(result["removed"], 1);
        assert_eq!(result["lcp_removed"], 0);
        assert_eq!(result["active"], true);
        assert_eq!(
            app.scheduler
                .lookup_affinity_for_caller(
                    &credential.provider,
                    &model,
                    "credential-session",
                    "",
                    &ScopeSnapshot::default(),
                    Instant::now()
                )
                .status,
            "unbound"
        );
    }
    let headers = HeaderMap::new();
    let metadata = BTreeMap::from([("caller_scope".into(), json!("lcp-caller"))]);
    let mut lcp_id = None;
    for scope in &scopes {
        let mut session = app.scheduler.resolve_session(SessionInput {
            headers: &headers,
            body: br#"{"messages":[{"role":"user","content":"shared prefix"}]}"#,
            metadata: &metadata,
            format: "openai",
            count_tokens: false,
        });
        let selection = SelectionRequest {
            scope: scope.clone(),
            ..selection.clone()
        };
        for _ in 0..2 {
            drop(
                app.scheduler
                    .acquire_with_session(&selection, &mut session, Instant::now())
                    .unwrap(),
            );
        }
        let id = session.session_id.unwrap();
        assert!(id.starts_with("lcp:v1:"));
        if let Some(previous) = &lcp_id {
            assert_eq!(previous, &id);
        }
        lcp_id = Some(id);
    }
    let id = lcp_id.unwrap();
    let query: String = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("session_id", &id)
        .finish();
    let (status, _, body) = request(
        &router,
        "DELETE",
        &format!("/v8/management/routing/session-affinity?{query}"),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let result: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(result["cache_removed"], 1);
    assert_eq!(result["lcp_removed"], 1);
    assert_eq!(result["removed"], 2);
    app.shutdown().await.unwrap();
}
