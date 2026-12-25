use axum::{
    Router,
    body::{Body, to_bytes},
    extract::State,
    http::{Request, StatusCode},
    routing::any,
};
use oxyproxy_api::{
    config::Config,
    http::legacy::{LegacyOperation as Op, auth_operations::AuthOperations},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
    },
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tower::ServiceExt;

async fn runtime(directory: &std::path::Path) -> Arc<Application> {
    let auth = directory.join("auth");
    let path = directory.join("config.yaml");
    let bytes = format!("port: 8317\nauth-dir: {}\n", auth.display());
    std::fs::write(&path, &bytes).unwrap();
    Application::open(
        Config::parse_yaml(bytes.as_bytes()).unwrap(),
        BackendConfig::Local {
            auth_dir: auth,
            config_path: path,
        },
        ApplicationOptions {
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap()
}
async fn dispatch(
    State(operations): State<Arc<AuthOperations>>,
    request: Request<Body>,
) -> http::Response<Body> {
    let op = match (request.method().as_str(), request.uri().path()) {
        ("POST", "/auth-files") => Op::UploadAuthFile,
        ("GET", "/auth-files") => Op::ListAuthFiles,
        ("GET", "/v8/management/auth/files") => Op::ListAuthFiles,
        ("GET", "/api-key-usage") => Op::GetAPIKeyUsage,
        ("POST", "/reset-quota") => Op::ResetQuota,
        ("GET", "/download") => Op::DownloadAuthFile,
        ("PATCH", "/fields") => Op::PatchAuthFileFields,
        ("PATCH", "/status") => Op::PatchAuthFileStatus,
        ("DELETE", "/auth-files") => Op::DeleteAuthFile,
        ("GET", "/oauth/status") => Op::GetAuthStatus,
        ("POST", "/oauth/callback") => Op::PostOAuthCallbackV8,
        ("POST", "/siwc/bind") => Op::StartSIWCBind,
        ("GET", "/siwc/status") => Op::GetSIWCStatus,
        ("DELETE", "/oauth/session") => Op::CancelAuthSession,
        ("POST", "/v8/management/oauth/start") => Op::StartOAuthV8,
        _ => panic!("unregistered fixture route"),
    };
    operations
        .handle(op, request)
        .await
        .unwrap_or_else(|_| panic!("owned operation"))
}
fn routes(app: Arc<Application>) -> Router {
    Router::new()
        .route("/{*path}", any(dispatch))
        .with_state(Arc::new(AuthOperations::new(app)))
}
async fn call(router: &Router, method: &str, path: &str, input: &str) -> (StatusCode, Value) {
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(input.to_owned()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 16 << 20).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}
#[derive(Deserialize)]
struct Case {
    method: String,
    path: String,
    input: String,
    status: u16,
    body: Value,
}
#[tokio::test]
async fn source_file_mutation_trace_is_durable_and_published() {
    let directory = tempfile::tempdir().unwrap();
    let app = runtime(directory.path()).await;
    let router = routes(app.clone());
    let cases: Vec<Case> = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_auth_operations/source.json"
    ))
    .unwrap();
    for case in cases {
        let (status, body) = call(&router, &case.method, &case.path, &case.input).await;
        assert_eq!(status.as_u16(), case.status, "{}", case.path);
        assert_eq!(body, case.body, "{}", case.path);
        if case.method == "POST" {
            let auth = app.scheduler.credential("fixture.json").unwrap();
            assert_eq!(auth.metadata["unknown"]["precise"].to_string(), "1.2300");
            assert!(
                app.credentials
                    .as_ref()
                    .unwrap()
                    .directory()
                    .join("fixture.json")
                    .is_file()
            );
        }
        if case.path == "/fields" {
            let auth = app.scheduler.credential("fixture.json").unwrap();
            assert_eq!(auth.metadata["unknown"]["next"], true);
            assert_eq!(auth.attributes["header:X-Fixture"], "yes");
        }
        if case.path == "/status" {
            assert!(app.scheduler.credential("fixture.json").unwrap().disabled);
        }
    }
    assert!(app.scheduler.credential("fixture.json").is_none());
    app.shutdown().await.unwrap();
}
#[tokio::test]
async fn multipart_batch_list_and_siwc_target_lifecycle() {
    let directory = tempfile::tempdir().unwrap();
    let app = runtime(directory.path()).await;
    let router = routes(app.clone());
    let auth=json!({"type":"codex","email":"fixture@example.invalid","account_id":"account","access_token":"private-access","refresh_token":"private-refresh"}).to_string();
    let multipart = format!(
        "--fixture\r\nContent-Disposition: form-data; name=\"files\"; filename=\"one.json\"\r\nContent-Type: application/json\r\n\r\n{auth}\r\n--fixture\r\nContent-Disposition: form-data; name=\"files\"; filename=\"two.json\"\r\nContent-Type: application/json\r\n\r\n{auth}\r\n--fixture--\r\n"
    );
    let response = router
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/auth-files")
                .header("content-type", "multipart/form-data; boundary=fixture")
                .body(Body::from(multipart))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let (_, list) = call(&router, "GET", "/auth-files?page=1&page_size=1", "").await;
    assert_eq!(list["total"], 2);
    assert_eq!(list["has_more"], true);
    assert_eq!(list["files"][0]["name"], "one.json");
    assert!(list["files"][0].get("access_token").is_none());
    assert!(list["files"][0].get("metadata").is_none());
    let (_, bind) = call(&router, "POST", "/siwc/bind", r#"{"name":"one.json"}"#).await;
    assert_eq!(bind["flow"], "siwc_bind");
    let state = bind["state"].as_str().unwrap();
    let (_, wait) = call(&router, "GET", &format!("/oauth/status?state={state}"), "").await;
    assert_eq!(wait, json!({"status":"wait"}));
    let (_, status) = call(&router, "GET", "/siwc/status?name=one.json", "").await;
    assert_eq!(status, json!({"status":"off"}));
    let (code, _) = call(&router, "POST", "/auth-files?name=one.json", &auth).await;
    assert_eq!(code, StatusCode::OK);
    let (_, status) = call(&router, "GET", &format!("/oauth/status?state={state}"), "").await;
    assert_eq!(status["status"], "error");
    assert!(status.get("credential").is_none());
    let (_, removed) = call(
        &router,
        "DELETE",
        "/auth-files",
        r#"{"names":["one.json","two.json"]}"#,
    )
    .await;
    assert_eq!(
        removed,
        json!({"status":"ok","deleted":2,"files":["one.json","two.json"]})
    );
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn raw_bytes_commit_through_the_selected_git_authority() {
    use oxyproxy_api::runtime::{
        backends::{
            Authority,
            git::{GitConfig, GitStore},
        },
        credentials::Credentials,
    };
    let directory = tempfile::tempdir().unwrap();
    let remote_path = directory.path().join("authority.git");
    let remote = git2::Repository::init_bare(&remote_path).unwrap();
    let git = GitStore::open(GitConfig {
        url: remote_path.to_string_lossy().into(),
        username: String::new(),
        token: String::new(),
        branch: "main".into(),
        local_path: directory.path().join("selected"),
    })
    .unwrap();
    let credentials = Credentials::open_with_authority(Arc::new(Authority::Git(git))).unwrap();
    let raw = br#"{ "type": "claude", "access_token":"private", "unknown": {"keep": true} }"#;
    credentials
        .save_bytes_authoritative("selected.json", raw)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(credentials.directory().join("selected.json")).unwrap(),
        raw
    );
    assert_eq!(credentials.snapshot()[0].metadata["unknown"]["keep"], true);
    let head = remote
        .find_reference("refs/heads/main")
        .unwrap()
        .peel_to_commit()
        .unwrap();
    let tree = head.tree().unwrap();
    let entry = tree
        .get_path(std::path::Path::new("auths/selected.json"))
        .unwrap();
    assert_eq!(remote.find_blob(entry.id()).unwrap().content(), raw);
    credentials
        .remove_authoritative("selected.json")
        .await
        .unwrap();
    assert!(credentials.snapshot().is_empty());
}

#[tokio::test]
async fn native_plugin_virtual_source_rebuilds_from_the_selected_file() {
    let directory = tempfile::tempdir().unwrap();
    let plugins = directory.path().join("plugins");
    std::fs::create_dir(&plugins).unwrap();
    let plugin = plugins.join(format!("fixture.{}", std::env::consts::DLL_EXTENSION));
    let output = std::process::Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/compat/legacy_auth_operations/native.c")
        .arg("-o")
        .arg(&plugin)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let auth = directory.path().join("auth");
    let path = directory.path().join("config.yaml");
    let bytes = serde_json::to_vec(
        &json!({"port":8317,"auth-dir":auth,"plugins":{"enabled":true,"dir":plugins,"configs":{"fixture":{"enabled":true}}}}),
    )
    .unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir: auth,
            config_path: path,
        },
        ApplicationOptions {
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let router = routes(app.clone());
    let response = AuthOperations::new(app.clone())
        .handle(
            Op::UploadAuthFileV8,
            Request::builder()
                .method("POST")
                .uri("/v8/management/credentials?name=source.json")
                .body(Body::from(r#"{"type":"fixture","unknown":"retained"}"#))
                .unwrap(),
        )
        .await
        .unwrap_or_else(|_| panic!("owned operation"));
    assert_eq!(response.status(), StatusCode::OK);
    assert!(app.scheduler.credential("child-a").is_some());
    assert!(app.scheduler.credential("child-b").is_some());
    assert_ne!(
        app.scheduler.credential("child-a").unwrap().auth_index,
        app.scheduler.credential("child-b").unwrap().auth_index
    );
    let source_before = std::fs::read(
        app.credentials
            .as_ref()
            .unwrap()
            .directory()
            .join("source.json"),
    )
    .unwrap();
    let refreshed = app
        .coordinator
        .management_refresh("child-b", tokio_util::sync::CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(refreshed.metadata["access_token"], "refreshed");
    assert_eq!(
        std::fs::read(
            app.credentials
                .as_ref()
                .unwrap()
                .directory()
                .join("source.json")
        )
        .unwrap(),
        source_before
    );
    app.reload().await.unwrap();
    assert!(app.scheduler.credential("child-b").is_some());
    let (_, list) = call(&router, "GET", "/auth-files", "").await;
    assert_eq!(list["files"].as_array().unwrap().len(), 2);
    let (_, deleted) = call(&router, "DELETE", "/auth-files?name=source.json", "").await;
    assert_eq!(deleted, json!({"status":"ok"}));
    assert!(app.scheduler.credential("child-a").is_none());
    let (code, start) = call(
        &router,
        "POST",
        "/v8/management/oauth/start",
        r#"{"provider":"fixture","proxy_url":"http://127.0.0.1:3311"}"#,
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    let state = start["state"].as_str().unwrap();
    let (code, status) = call(&router, "GET", &format!("/oauth/status?state={state}"), "").await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(status, json!({"status":"ok"}));
    for (id, name) in [("login-a", "login-a.json"), ("login-b", "login-b.json")] {
        let auth = app.scheduler.credential(id).unwrap();
        assert_eq!(auth.proxy_url.as_ref(), "http://127.0.0.1:3311");
        let raw: Value = serde_json::from_slice(
            &std::fs::read(app.credentials.as_ref().unwrap().directory().join(name)).unwrap(),
        )
        .unwrap();
        assert_eq!(raw["proxy_url"], "http://127.0.0.1:3311");
        assert!(
            raw["access_token"]
                .as_str()
                .unwrap()
                .starts_with("private-")
        );
    }
    app.reload().await.unwrap();
    assert!(app.scheduler.credential("login-b").is_some());
    std::fs::remove_file(&plugin).unwrap();
    app.reload().await.unwrap();
    assert!(app.management_auth_plugin("fixture").await.is_none());
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn source_listing_projection_and_pagination() {
    let directory = tempfile::tempdir().unwrap();
    let app = runtime(directory.path()).await;
    let router = routes(app.clone());
    let fixture: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_auth_operations/projection.json"
    ))
    .unwrap();
    let (status, _) = call(
        &router,
        "POST",
        "/auth-files?name=projection.json",
        fixture["input"].as_str().unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, mut listing) = call(
        &router,
        "GET",
        "/auth-files?name=projection.json&page=1&page_size=1",
        "",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    listing.as_object_mut().unwrap().remove("observed_at");
    for entry in listing["files"].as_array_mut().unwrap() {
        let keys = fixture["list"]["files"][0].as_object().unwrap();
        entry
            .as_object_mut()
            .unwrap()
            .retain(|key, _| keys.contains_key(key));
    }
    assert_eq!(listing, fixture["list"]);
    app.shutdown().await.unwrap();
}

#[tokio::test]
async fn selected_object_authority_preserves_raw_source_bytes() {
    use oxyproxy_api::{
        runtime::{
            backends::{
                Authority,
                s3::{S3Config, S3Store},
            },
            credentials::Credentials,
        },
        transport::{Transport, TransportConfig},
    };
    let directory = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let raw = br#"{ "type":"claude", "access_token":"private", "unknown":{"precise":1.2300} }"#;
    let router = Router::new().route(
        "/bucket/selected/auths/raw.json",
        axum::routing::put(
            move |axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
                  body: bytes::Bytes| async move {
                assert!(uri.query().unwrap().contains("X-Amz-Signature="));
                assert_eq!(body.as_ref(), raw);
                StatusCode::OK
            },
        ),
    );
    let stop = tokio_util::sync::CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    let store = S3Store::new(
        S3Config {
            endpoint,
            bucket: "bucket".into(),
            access_key: "fixture".into(),
            secret_key: "fixture-secret".into(),
            region: "us-east-1".into(),
            prefix: "selected".into(),
            path_style: true,
            local_path: directory.path().join("mirror"),
        },
        Arc::new(Transport::new(TransportConfig::default()).unwrap()),
    )
    .unwrap();
    let files = Credentials::open_with_authority(Arc::new(Authority::S3(Arc::new(store)))).unwrap();
    files
        .save_bytes_authoritative("raw.json", raw)
        .await
        .unwrap();
    assert_eq!(
        std::fs::read(files.directory().join("raw.json")).unwrap(),
        raw
    );
    assert_eq!(
        files.snapshot()[0].metadata["unknown"]["precise"].to_string(),
        "1.2300"
    );
    stop.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn credential_pinned_verification_uses_the_selected_native_account() {
    let directory = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (sent, mut seen) = tokio::sync::mpsc::channel(1);
    let router = Router::new().route("/chat/completions",axum::routing::post(move |headers:http::HeaderMap, axum::Json(body):axum::Json<Value>| { let sent=sent.clone();async move {
        sent.send((headers["authorization"].to_str().unwrap().to_owned(),body["model"].clone())).await.unwrap();
        http::Response::builder().header("content-type","text/event-stream").body(Body::from("data: {\"id\":\"probe\",\"object\":\"chat.completion.chunk\",\"model\":\"probe-model\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"pong\"},\"finish_reason\":null}]}\n\ndata: {\"id\":\"probe\",\"object\":\"chat.completion.chunk\",\"model\":\"probe-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n")).unwrap()
    }}));
    let stop = tokio_util::sync::CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    let auth = directory.path().join("auth");
    let path = directory.path().join("config.yaml");
    let bytes=serde_json::to_vec(&json!({"port":8317,"auth-dir":auth,"openai-compatibility":[{"name":"probe-provider","base-url":endpoint,"api-key-entries":[{"api-key":"selected-account"},{"api-key":"other-account"}],"models":[{"name":"probe-model"}]}]})).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir: auth,
            config_path: path,
        },
        ApplicationOptions {
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let auth = app
        .scheduler
        .credentials()
        .into_iter()
        .find(|auth| {
            auth.attributes
                .get("api_key")
                .is_some_and(|key| key == "selected-account")
        })
        .unwrap();
    let verified = app
        .coordinator
        .management_verify(
            &auth.id,
            "probe-model",
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(verified.attributes["inference_verified"], "true");
    assert_eq!(
        seen.recv().await.unwrap(),
        ("Bearer selected-account".into(), json!("probe-model"))
    );
    app.shutdown().await.unwrap();
    stop.cancel();
    server.await.unwrap();
}

#[tokio::test]
async fn native_inference_observations_match_go_and_survive_refresh_reload_and_reset() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let directory = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let calls = Arc::new(AtomicUsize::new(0));
    let received = calls.clone();
    let upstream = Router::new().route("/responses", axum::routing::post(move |headers: http::HeaderMap| {
        let received = received.clone();
        async move {
            assert_eq!(headers["authorization"], "Bearer fixture-key");
            if received.fetch_add(1, Ordering::SeqCst) == 0 {
                http::Response::builder().header("content-type", "text/event-stream").header("x-codex-primary-used-percent", "91")
                    .body(Body::from("data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_test\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n")).unwrap()
            } else {
                http::Response::builder().status(429).header("retry-after", "60").header("x-codex-primary-used-percent", "100")
                    .body(Body::from(r#"{"error":{"message":"quota exhausted"}}"#)).unwrap()
            }
        }
    }));
    let stop = tokio_util::sync::CancellationToken::new();
    let stopped = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, upstream)
            .with_graceful_shutdown(stopped.cancelled_owned())
            .await
            .unwrap();
    });
    let auth_dir = directory.path().join("auth");
    let path = directory.path().join("config.yaml");
    let bytes = serde_json::to_vec(&json!({"port":8317,"auth-dir":auth_dir,"save-cooldown-status":true,"codex-api-key":[{"api-key":"fixture-key","base-url":endpoint,"models":[{"name":"gpt-5.4"}]}]})).unwrap();
    std::fs::write(&path, &bytes).unwrap();
    let app = Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir,
            config_path: path,
        },
        ApplicationOptions {
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(directory.path().join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let auth = app
        .scheduler
        .credentials()
        .into_iter()
        .find(|auth| auth.provider.as_ref() == "codex")
        .unwrap();
    app.coordinator
        .management_verify(
            &auth.id,
            "gpt-5.4",
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap();
    let error = app
        .coordinator
        .management_verify(
            &auth.id,
            "gpt-5.4",
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let router = routes(app.clone());
    // The Go observations oracle registers its Codex key explicitly as runtime-only.
    let register_runtime = || {
        let mut current = (*app.scheduler.credential(&auth.id).unwrap()).clone();
        current
            .attributes
            .insert("runtime_only".into(), "true".into());
        app.scheduler.register(Arc::new(current)).unwrap();
    };
    register_runtime();
    let (_, listing) = call(&router, "GET", "/v8/management/auth/files", "").await;
    let mut projected = listing["files"][0].clone();
    let expected: Value = serde_json::from_str(include_str!(
        "fixtures/compat/legacy_auth_operations/observations.json"
    ))
    .unwrap();
    projected
        .as_object_mut()
        .unwrap()
        .retain(|key, _| expected.get(key).is_some());
    for bucket in projected["recent_requests"].as_array_mut().unwrap() {
        bucket.as_object_mut().unwrap().remove("time");
    }
    projected["quota"]
        .as_object_mut()
        .unwrap()
        .remove("observed_at");
    for value in projected["model_quotas"]
        .as_object_mut()
        .unwrap()
        .values_mut()
    {
        value.as_object_mut().unwrap().remove("observed_at");
    }
    for value in projected["cooldowns"].as_array_mut().unwrap() {
        value.as_object_mut().unwrap().remove("retry_at");
        value.as_object_mut().unwrap().remove("remaining_seconds");
    }
    assert_eq!(projected, expected);
    app.coordinator
        .management_refresh(&auth.id, tokio_util::sync::CancellationToken::new())
        .await
        .unwrap();
    app.reload().await.unwrap();
    let records = app
        .scheduler
        .cooldown_state(std::time::Instant::now(), chrono::Utc::now());
    app.authority
        .as_ref()
        .unwrap()
        .save_cooldown_state(&records)
        .await
        .unwrap();
    assert!(
        !app.authority
            .as_ref()
            .unwrap()
            .load_cooldown_state()
            .await
            .unwrap()
            .is_empty()
    );
    let (_, usage) = call(&router, "GET", "/api-key-usage", "").await;
    let entry = &usage["codex"][format!("{endpoint}|fixture-key")];
    assert_eq!(
        (entry["success"].as_u64(), entry["failed"].as_u64()),
        (Some(1), Some(1))
    );
    assert_eq!(
        entry["recent_requests"]
            .as_array()
            .unwrap()
            .iter()
            .map(|bucket| bucket["success"].as_u64().unwrap() + bucket["failed"].as_u64().unwrap())
            .sum::<u64>(),
        2
    );
    let (status, reset) = call(
        &router,
        "POST",
        "/reset-quota",
        &json!({"auth_index":auth.auth_index}).to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reset["models"], json!(["gpt-5.4"]));
    register_runtime();
    let (_, listing) = call(&router, "GET", "/v8/management/auth/files", "").await;
    assert_eq!(listing["files"][0]["quota_blocked"], false);
    assert_eq!(listing["files"][0]["cooldowns"], json!([]));
    assert_eq!(listing["files"][0]["success"], 1);
    assert_eq!(listing["files"][0]["failed"], 1);
    assert_eq!(
        listing["files"][0]["quota"]["signals"]["X-Codex-Primary-Used-Percent"],
        "100"
    );
    assert!(
        app.scheduler
            .cooldown_state(std::time::Instant::now(), chrono::Utc::now())
            .is_empty()
    );
    assert!(
        app.authority
            .as_ref()
            .unwrap()
            .load_cooldown_state()
            .await
            .unwrap()
            .is_empty()
    );
    app.shutdown().await.unwrap();
    stop.cancel();
    server.await.unwrap();
}
