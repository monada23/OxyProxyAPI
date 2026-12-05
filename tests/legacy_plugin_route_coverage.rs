use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{ConnectInfo, State},
};
use bytes::Bytes;
use http::{HeaderMap, Request};
use oxyproxy_api::{
    config::Config,
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::router,
        plugin_store,
        redis_output::RedisOutput,
        usage_output::UsageOutput,
    },
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    future::IntoFuture,
    io::Write,
    net::SocketAddr,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpListener};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

fn compile(root: &Path) -> PathBuf {
    let path = root.join(format!("fixture-v1.2.0.{}", std::env::consts::DLL_EXTENSION));
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/compat/legacy_plugin_operations/native.c")
        .arg("-o")
        .arg(&path)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    path
}

fn config(root: &Path, extra: &str) -> Vec<u8> {
    format!(
        "port: 8317\nauth-dir: {:?}\nplugins:\n  enabled: true\n  dir: {:?}\n  configs:\n    fixture:\n      enabled: true\n      priority: 7\n      mode: safe\n      unknown:\n        retained: true\n{extra}",
        root.join("auth").to_str().unwrap(),
        root.join("plugins").to_str().unwrap()
    )
    .into_bytes()
}

async fn open(root: &Path, bytes: Vec<u8>) -> Arc<Application> {
    let path = root.join("config.yaml");
    std::fs::write(&path, &bytes).unwrap();
    Application::open(
        Config::parse_yaml(&bytes).unwrap(),
        BackendConfig::Local {
            auth_dir: root.join("auth"),
            config_path: path,
        },
        ApplicationOptions {
            local_model: true,
            watch_interval: Duration::from_secs(3600),
            log_directory: Some(root.join("logs")),
            ..Default::default()
        },
    )
    .await
    .unwrap()
}

fn output(app: &Arc<Application>) -> Arc<RedisOutput> {
    Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ))
}

async fn request(
    routes: &Router,
    method: &str,
    path: &str,
    body: Value,
    authenticated: bool,
) -> (u16, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header("Content-Type", "application/json");
    if authenticated {
        builder = builder.header("Authorization", "Bearer management-secret");
    }
    let mut request = builder
        .body(if body.is_null() {
            Body::empty()
        } else {
            Body::from(serde_json::to_vec(&body).unwrap())
        })
        .unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
    ));
    let response = routes.clone().oneshot(request).await.unwrap();
    let status = response.status().as_u16();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

fn normalize(value: &Value, plugins: &Path, index: &str, store: &str) -> Value {
    let mut encoded = serde_json::to_string(value)
        .unwrap()
        .replace(plugins.to_str().unwrap(), "$PLUGINS")
        .replace(index, "$AUTH_INDEX");
    if !store.is_empty() {
        encoded = encoded.replace(store, "$STORE");
    }
    encoded = encoded.replace(&format!(".{}", std::env::consts::DLL_EXTENSION), ".dylib");
    serde_json::from_str(&encoded).unwrap()
}

async fn store_proxy(registry: Bytes, artifact: Bytes) -> (String, CancellationToken, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let server_stop = stop.clone();
    let server = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = server_stop.cancelled() => break,
                accepted = listener.accept() => accepted,
            };
            let Ok((mut socket, _)) = accepted else { break };
            let registry = registry.clone();
            let artifact = artifact.clone();
            tokio::spawn(async move {
                let mut header = Vec::new();
                while !header.windows(4).any(|window| window == b"\r\n\r\n") {
                    let mut byte = [0];
                    if socket.read_exact(&mut byte).await.is_err() {
                        return;
                    }
                    header.push(byte[0]);
                    if header.len() > 32 * 1024 {
                        return;
                    }
                }
                let line = String::from_utf8_lossy(
                    header.split(|byte| *byte == b'\r' || *byte == b'\n').next().unwrap_or_default(),
                );
                if line.starts_with("CONNECT ") {
                    let _ = socket
                        .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
                        .await;
                    return;
                }
                let path = line.split_whitespace().nth(1).unwrap_or("");
                let bytes = if path.contains("/artifact.zip") { artifact } else { registry };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    bytes.len()
                );
                if socket.write_all(response.as_bytes()).await.is_ok() {
                    let _ = socket.write_all(&bytes).await;
                }
            });
        }
    });
    (format!("http://{address}"), stop, server)
}

async fn upstream() -> (
    String,
    Arc<Mutex<Vec<(String, String, Value)>>>,
    CancellationToken,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let observed = Arc::new(Mutex::new(Vec::<(String, String, Value)>::new()));
    async fn serve(
        State(observed): State<Arc<Mutex<Vec<(String, String, Value)>>>>,
        request: Request<Body>,
    ) -> (HeaderMap, String) {
        let path = request.uri().path().to_owned();
        let auth = request
            .headers()
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let bytes = to_bytes(request.into_body(), usize::MAX).await.unwrap();
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        observed.lock().unwrap().push((path, auth, body));
        let mut headers = HeaderMap::new();
        headers.insert("x-upstream", "fixture".parse().unwrap());
        (headers, r#"{"ok":true}"#.into())
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let server_stop = stop.clone();
    let server = tokio::spawn(
        axum::serve(
            listener,
            Router::new().fallback(serve).with_state(observed.clone()),
        )
        .with_graceful_shutdown(server_stop.cancelled_owned())
        .into_future(),
    );
    (url, observed, stop, server)
}

fn oracle() -> Value {
    serde_json::from_str(include_str!(
        "fixtures/compat/legacy_plugin_operations/oracle.json"
    ))
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_v0_plugin_routes_use_production_router() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    compile(&plugins);
    let auth = root.path().join("auth");
    std::fs::create_dir_all(&auth).unwrap();
    std::fs::write(
        auth.join("saved.json"),
        br#"{"type":"codex","token":{"accessToken":"native-token"},"email":"fixture@example.test"}"#,
    )
    .unwrap();
    let app = open(root.path(), config(root.path(), "")).await;
    let routes = router(app.clone(), output(&app), None, Some("management-secret".into()))
        .await
        .unwrap();
    let index = app
        .scheduler
        .credentials()
        .iter()
        .find(|auth| auth.file_name.as_ref() == "saved.json")
        .unwrap()
        .auth_index
        .to_string();
    assert_eq!(request(&routes, "GET", "/v0/management/plugins", Value::Null, false).await.0, 401);
    let oracle = oracle();
    for (name, method, path, body) in [
        ("list_v0", "GET", "/v0/management/plugins".into(), Value::Null),
        ("config", "GET", "/v0/management/plugins/fixture/config".into(), Value::Null),
        ("providers", "GET", "/v0/management/quota/providers".into(), Value::Null),
        ("quota_get", "GET", format!("/v0/management/plugins/fixture/quota?auth_index={index}"), Value::Null),
        ("quota_fetch", "POST", "/v0/management/plugins/fixture/quota".into(), json!({"auth_index":index})),
        ("quota_credential", "POST", "/v0/management/quota/fetch".into(), json!({"authIndex":index})),
    ] {
        let (status, body) = request(&routes, method, &path, body, true).await;
        let actual = normalize(&json!({"status":status,"body":body}), &plugins, &index, "");
        assert_eq!(actual, oracle["responses"][name], "{method} {path}");
    }
    let (url, observed, stop, server) = upstream().await;
    let (status, body) = request(
        &routes,
        "POST",
        "/v0/management/api-call",
        json!({"auth_index":index,"method":"post","url":format!("{url}/call"),"proxy_url":"direct","header":{"Authorization":"Bearer $TOKEN$","Content-Type":"application/json"},"data":"{\"token\":\"$TOKEN$\"}"}),
        true,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["status_code"], 200);
    assert_eq!(body["body"], "{\"ok\":true}");
    assert_eq!(body["header"]["X-Upstream"], json!(["fixture"]));
    assert_eq!(observed.lock().unwrap()[0].1, "Bearer native-token");
    assert_eq!(observed.lock().unwrap()[0].2, json!({"token":"native-token"}));
    stop.cancel();
    server.await.unwrap().unwrap();

    for (name, method, path, body) in [
        ("patch", "PATCH", "/v0/management/plugins/fixture/config", json!({"mode":"fast","unknown":null,"extra":{"x":1}})),
        ("patched_config", "GET", "/v0/management/plugins/fixture/config", Value::Null),
        ("put", "PUT", "/v0/management/plugins/fixture/config", json!({"enabled":true,"priority":7,"mode":"safe"})),
        ("enabled", "PATCH", "/v0/management/plugins/fixture/enabled", json!({"enabled":false})),
    ] {
        let (status, body) = request(&routes, method, path, body, true).await;
        let actual = normalize(&json!({"status":status,"body":body}), &plugins, &index, "");
        assert_eq!(actual, oracle["responses"][name], "{method} {path}");
    }
    let (status, body) = request(&routes, "DELETE", "/v0/management/plugins/fixture", Value::Null, true).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "deleted");
    assert_eq!(body["id"], "fixture");
    assert_eq!(body["configured_removed"], true);
    assert_eq!(body["file_deleted"], true);
    assert_eq!(body["restart_required"], false);
    assert!(body["path"].as_str().unwrap().contains("fixture-v1.2.0"));
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_v8_plugin_routes_use_production_router() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    let binary = compile(&plugins);
    let artifact = {
        let mut archive = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        archive
            .start_file(
                format!("fixture.{}", std::env::consts::DLL_EXTENSION),
                zip::write::SimpleFileOptions::default(),
            )
            .unwrap();
        archive.write_all(&std::fs::read(&binary).unwrap()).unwrap();
        Bytes::from(archive.finish().unwrap().into_inner())
    };
    let origin = "http://catalog.test";
    let hash = format!("{:x}", Sha256::digest(&artifact));
    let (proxy, proxy_stop, proxy_server) = store_proxy(
        Bytes::from(
            json!({"schema_version":2,"plugins":[{"id":"fixture","name":"Fixture","description":"Native fixture","author":"fixture","version":"1.2.0","install":{"type":"direct","artifacts":[{"goos":oxyproxy_api::runtime::plugin_store::current_platform().0,"goarch":oxyproxy_api::runtime::plugin_store::current_platform().1,"url":format!("{origin}/artifact.zip"),"sha256":hash,"size":artifact.len()}]}}]})
                .to_string(),
        ),
        artifact,
    )
    .await;
    let auth = root.path().join("auth");
    std::fs::create_dir_all(&auth).unwrap();
    std::fs::write(
        auth.join("saved.json"),
        br#"{"type":"codex","token":{"accessToken":"native-token"},"email":"fixture@example.test"}"#,
    )
    .unwrap();
    let bytes = format!(
        "port: 8317\nauth-dir: {:?}\nproxy-url: {proxy}\nplugins:\n  enabled: true\n  dir: {:?}\n  store-sources:\n    - {origin}/registry.json\n  store-auth:\n    - match: {origin}\n      type: none\n      allow-insecure: true\n  configs:\n    fixture:\n      enabled: true\n      priority: 7\n      mode: safe\n",
        auth.to_str().unwrap(), plugins.to_str().unwrap()
    ).into_bytes();
    let app = open(root.path(), bytes).await;
    let routes = router(app.clone(), output(&app), None, Some("management-secret".into()))
        .await
        .unwrap();
    let index = app
        .scheduler
        .credentials()
        .iter()
        .find(|auth| auth.file_name.as_ref() == "saved.json")
        .unwrap()
        .auth_index
        .to_string();
    let oracle = oracle();
    for (method, path, body, expected) in [
        ("GET", format!("/v8/management/plugins/fixture/quota?auth_index={index}"), Value::Null, "quota_get"),
        ("POST", "/v8/management/plugins/fixture/quota".into(), json!({"auth_index":index}), "quota_fetch"),
        ("DELETE", "/v8/management/plugins/fixture/quota".into(), json!({"auth_index":index}), "quota_reset"),
    ] {
        let (status, body) = request(&routes, method, &path, body, true).await;
        let actual = normalize(&json!({"status":status,"body":body}), &plugins, &index, "");
        assert_eq!(actual, oracle["responses"][expected], "{method} {path}");
    }
    for (method, path) in [("GET", "/v0/management/plugin-store"), ("GET", "/v8/management/plugins/store")] {
        let (status, body) = request(&routes, method, path, Value::Null, true).await;
        assert_eq!(status, 200, "{method} {path}");
        assert_eq!(body["plugins"][0]["id"], "fixture");
        assert_eq!(body["plugins"][0]["version"], "1.2.0");
        assert!(body["source_errors"].is_array());
    }
    let source = plugin_store::source_id(&format!("{origin}/registry.json"));
    for (method, path) in [
        ("POST", format!("/v0/management/plugin-store/fixture/install?source={source}&version=v1.2.0")),
        ("POST", format!("/v8/management/plugins/store/fixture/install?source={source}&version=v1.2.0")),
    ] {
        let (status, body) = request(&routes, method, &path, json!({"version":"1.2.0"}), true).await;
        assert_eq!(status, 200, "{method} {path}: {body}");
        assert_eq!(body["id"], "fixture");
        assert_eq!(body["version"], "1.2.0");
        assert_eq!(body["source_id"], source);
    }
    let (url, observed, stop, server) = upstream().await;
    for path in ["/v8/management/requests/api-call"] {
        let (status, body) = request(
            &routes,
            "POST",
            path,
            json!({"auth_index":index,"method":"post","url":format!("{url}/call"),"proxy_url":"direct","header":{"Authorization":"Bearer $TOKEN$"},"data":"{\"token\":\"$TOKEN$\"}"}),
            true,
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body["status_code"], 200);
    }
    assert_eq!(observed.lock().unwrap()[0].1, "Bearer native-token");
    stop.cancel();
    server.await.unwrap().unwrap();
    let (status, body) = request(&routes, "DELETE", "/v8/management/plugins/fixture", Value::Null, true).await;
    let actual = normalize(&json!({"status":status,"body":body}), &plugins, &index, "");
    assert_eq!(actual, oracle["responses"]["delete"]);
    app.shutdown().await.unwrap();
    proxy_stop.cancel();
    proxy_server.await.unwrap();
}
