use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{ConnectInfo, State},
};
use base64::{Engine, engine::general_purpose::STANDARD};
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
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

fn compile(root: &Path) -> PathBuf {
    let path = root.join(format!(
        "fixture-v1.2.0.{}",
        std::env::consts::DLL_EXTENSION
    ));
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
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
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

async fn store_proxy(
    registry: Bytes,
    artifact: Bytes,
) -> (String, CancellationToken, tokio::task::JoinHandle<()>) {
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
                    header
                        .split(|byte| *byte == b'\r' || *byte == b'\n')
                        .next()
                        .unwrap_or_default(),
                );
                if line.starts_with("CONNECT ") {
                    let _ = socket
                        .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
                        .await;
                    return;
                }
                let path = line.split_whitespace().nth(1).unwrap_or("");
                let (status, bytes) = if path.ends_with("/unavailable.json") {
                    (
                        "503 Service Unavailable",
                        Bytes::from_static(b" registry unavailable \n"),
                    )
                } else if path.contains("/artifact.zip") {
                    ("200 OK", artifact)
                } else {
                    ("200 OK", registry)
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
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
    let routes = router(
        app.clone(),
        output(&app),
        None,
        Some("management-secret".into()),
    )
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
    assert_eq!(
        request(&routes, "GET", "/v0/management/plugins", Value::Null, false)
            .await
            .0,
        401
    );
    let oracle = oracle();
    for (name, method, path, body) in [
        (
            "list_v0",
            "GET",
            "/v0/management/plugins".into(),
            Value::Null,
        ),
        (
            "config",
            "GET",
            "/v0/management/plugins/fixture/config".into(),
            Value::Null,
        ),
        (
            "providers",
            "GET",
            "/v0/management/quota/providers".into(),
            Value::Null,
        ),
        (
            "quota_get",
            "GET",
            format!("/v0/management/plugins/fixture/quota?auth_index={index}"),
            Value::Null,
        ),
        (
            "quota_fetch",
            "POST",
            "/v0/management/plugins/fixture/quota".into(),
            json!({"auth_index":index}),
        ),
        (
            "quota_credential",
            "POST",
            "/v0/management/quota/fetch".into(),
            json!({"authIndex":index}),
        ),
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
    assert_eq!(
        observed.lock().unwrap()[0].2,
        json!({"token":"native-token"})
    );
    stop.cancel();
    server.await.unwrap().unwrap();

    for (name, method, path, body) in [
        (
            "patch",
            "PATCH",
            "/v0/management/plugins/fixture/config",
            json!({"mode":"fast","unknown":null,"extra":{"x":1}}),
        ),
        (
            "patched_config",
            "GET",
            "/v0/management/plugins/fixture/config",
            Value::Null,
        ),
        (
            "put",
            "PUT",
            "/v0/management/plugins/fixture/config",
            json!({"enabled":true,"priority":7,"mode":"safe"}),
        ),
        (
            "enabled",
            "PATCH",
            "/v0/management/plugins/fixture/enabled",
            json!({"enabled":false}),
        ),
    ] {
        let (status, body) = request(&routes, method, path, body, true).await;
        let actual = normalize(&json!({"status":status,"body":body}), &plugins, &index, "");
        app.tasks.join().await.unwrap();
        assert_eq!(actual, oracle["responses"][name], "{method} {path}");
    }
    let (status, body) = request(
        &routes,
        "DELETE",
        "/v0/management/plugins/fixture",
        Value::Null,
        true,
    )
    .await;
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
async fn native_management_and_resource_handlers_map_http_through_production_router() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    compile(&plugins);
    let app = open(root.path(), config(root.path(), "")).await;
    let routes = router(
        app.clone(),
        output(&app),
        None,
        Some("management-secret".into()),
    )
    .await
    .unwrap();

    for (method, uri, decoded_path, status) in [
        (
            "POST",
            "/v0/management/plugins/fixture/%65cho?item=one&item=two&plus=a+b&empty=",
            "/v0/management/plugins/fixture/echo",
            201,
        ),
        (
            "GET",
            "/v0/resource/plugins/fixture/%64ashboard?item=one&item=two&plus=a+b&empty=",
            "/v0/resource/plugins/fixture/dashboard",
            200,
        ),
    ] {
        let mut builder = Request::builder()
            .method(method)
            .uri(uri)
            .header("X-Example", "one")
            .header("X-Example", "two");
        if method == "POST" {
            builder = builder.header("Authorization", "Bearer management-secret");
        }
        let mut request = builder.body(Body::from(vec![0, 1, 255])).unwrap();
        request.extensions_mut().insert(ConnectInfo(
            "127.0.0.1:33221".parse::<SocketAddr>().unwrap(),
        ));
        let response = routes.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status().as_u16(), status, "{method} {uri}");
        assert_eq!(response.headers()["content-type"], "application/json");
        assert_eq!(response.headers()["x-plugin"], "fixture");
        assert_eq!(
            response
                .headers()
                .get_all("set-cookie")
                .iter()
                .map(|value| value.to_str().unwrap())
                .collect::<Vec<_>>(),
            ["first=1", "second=2"]
        );
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let echo: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(echo["Method"], method);
        assert_eq!(echo["Path"], decoded_path);
        assert_eq!(echo["Headers"]["X-Example"], json!(["one", "two"]));
        assert_eq!(
            echo["Query"],
            json!({"item":["one","two"],"plus":["a b"],"empty":[""]})
        );
        assert_eq!(
            echo["Body"],
            if method == "POST" {
                json!(STANDARD.encode([0, 1, 255]))
            } else {
                Value::Null
            }
        );
    }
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
            json!({"schema_version":2,"plugins":[{"id":"fixture","name":"Fixture","description":"Native fixture","author":"fixture","version":"1.2.0","repository":"https://github.com/acme/direct","auth_required":true,"locales":{" EN_us ":{"name":" English ","tags":[" native "," "]},"en-US":{"name":"Canonical"},"fr":null,"fr-FR":null,"fr_FR":{"description":"French"},"zh-hant-tw-u-nu-hanidec":{"description":"Traditional"},"<b>":{"name":"A & B"},"   ":{"name":"blank"}},"install":{"type":"direct","unknown":"discarded","artifacts":[{"goos":"windows","goarch":"amd64","url":format!("{origin}/artifact.zip?#"),"sha256":hash,"size":artifact.len()},{"goos":oxyproxy_api::runtime::plugin_store::current_platform().0,"goarch":oxyproxy_api::runtime::plugin_store::current_platform().1,"url":format!("{origin}/artifact.zip"),"sha256":hash,"size":artifact.len(),"unknown":"discarded"}]}}]})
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
        "port: 8317\nauth-dir: {:?}\nproxy-url: {proxy}\nplugins:\n  enabled: true\n  dir: {:?}\n  store-sources:\n    - {origin}/registry.json\n    - {origin}/unavailable.json\n  store-auth:\n    - match: {origin}\n      type: none\n      allow-insecure: true\n  configs:\n    fixture:\n      enabled: true\n      priority: 7\n      mode: safe\n",
        auth.to_str().unwrap(), plugins.to_str().unwrap()
    ).into_bytes();
    let app = open(root.path(), bytes).await;
    let routes = router(
        app.clone(),
        output(&app),
        None,
        Some("management-secret".into()),
    )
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
    for (method, path) in [
        ("DELETE", "/v8/management/plugins/fixture/unregistered"),
        ("DELETE", "/v8/management/plugins/fixture/nested/quota"),
        (
            "POST",
            "/v8/management/plugins/store/fixture/nested/install",
        ),
        ("DELETE", "/v8/management/config"),
        ("POST", "/v8/management/config/server/port"),
        ("PATCH", "/v8/management/config.yaml"),
    ] {
        let (status, _) = request(&routes, method, path, Value::Null, true).await;
        assert_eq!(status, 404, "{method} {path}");
    }
    assert!(binary.is_file());
    for (method, path, body, expected) in [
        (
            "GET",
            format!("/v8/management/plugins/fixture/quota?auth_index={index}"),
            Value::Null,
            "quota_get",
        ),
        (
            "POST",
            "/v8/management/plugins/fixture/quota".into(),
            json!({"auth_index":index}),
            "quota_fetch",
        ),
        (
            "DELETE",
            "/v8/management/plugins/fixture/quota".into(),
            json!({"auth_index":index}),
            "quota_reset",
        ),
    ] {
        let (status, body) = request(&routes, method, &path, body, true).await;
        let actual = normalize(&json!({"status":status,"body":body}), &plugins, &index, "");
        assert_eq!(actual, oracle["responses"][expected], "{method} {path}");
    }
    for (method, path) in [
        ("GET", "/v0/management/plugin-store"),
        ("GET", "/v8/management/plugins/store"),
    ] {
        let (status, body) = request(&routes, method, path, Value::Null, true).await;
        assert_eq!(status, 200, "{method} {path}");
        assert_eq!(body["plugins"][0]["id"], "fixture");
        assert_eq!(body["plugins"][0]["version"], "1.2.0");
        assert_eq!(
            body["plugins"][0]["platforms"][0],
            json!({"goos":"windows","goarch":"amd64"})
        );
        assert_eq!(body["plugins"][0]["auth_configured"], false);
        assert_eq!(body["plugins"][0]["auth_required"], true);
        let locales = &body["plugins"][0]["locales"];
        assert!(locales.get("fr").is_none());
        assert_eq!(locales["fr-FR"]["description"], "French");
        assert_eq!(locales["en-US"]["name"], "Canonical");
        assert_eq!(
            locales["zh-Hant-TW-u-nu-hanidec"]["description"],
            "Traditional"
        );
        assert_eq!(locales["&lt;b&gt;"]["name"], "A &amp; B");
        assert!(
            body["source_errors"]
                .as_array()
                .unwrap()
                .iter()
                .any(|error| { error["message"] == "unexpected status 503: registry unavailable" })
        );
    }
    let source = plugin_store::source_id(&format!("{origin}/registry.json"));
    for (method, path) in [
        (
            "POST",
            format!("/v0/management/plugin-store/fixture/install?source={source}&version=v1.2.0"),
        ),
        (
            "POST",
            format!("/v8/management/plugins/store/fixture/install?source={source}&version=v1.2.0"),
        ),
    ] {
        let (status, body) =
            request(&routes, method, &path, json!({"version":"1.2.0"}), true).await;
        assert_eq!(status, 200, "{method} {path}: {body}");
        app.tasks.join().await.unwrap();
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
    let (status, body) = request(
        &routes,
        "DELETE",
        "/v8/management/plugins/fixture",
        Value::Null,
        true,
    )
    .await;
    let actual = normalize(&json!({"status":status,"body":body}), &plugins, &index, "");
    assert_eq!(actual, oracle["responses"]["delete"]);
    app.shutdown().await.unwrap();
    proxy_stop.cancel();
    proxy_server.await.unwrap();
}

async fn host_call(
    plugin: &oxyproxy_api::plugin::NativePlugin,
    scope: &oxyproxy_api::plugin::CallbackScope,
    method: &str,
    mut body: Value,
) -> Result<Value, oxyproxy_api::plugin::PluginError> {
    body["host_method"] = json!(method);
    plugin
        .rpc_with_scope(scope, "fixture.host_call", &body)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_v8_config_reconfigures_existing_image_and_recovers_registration() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    compile(&plugins);
    let app = open(root.path(), config(root.path(), "")).await;
    let routes = router(
        app.clone(),
        output(&app),
        None,
        Some("management-secret".into()),
    )
    .await
    .unwrap();
    let original = app.plugins.read().unwrap()[0].native.clone();
    let first: Value = original
        .rpc(CancellationToken::new(), "fixture.state", &json!({}))
        .await
        .unwrap();
    assert_eq!(first["counter"], 1);
    let binary = plugins.join(format!(
        "fixture-v1.2.0.{}",
        std::env::consts::DLL_EXTENSION
    ));
    let mut replacement = std::fs::read(&binary).unwrap();
    replacement.extend_from_slice(b"same-path-fixture");
    std::fs::write(&binary, replacement).unwrap();
    app.reload().await.unwrap();
    assert_eq!(
        app.management_plugins().await[0]
            .adapter
            .native
            .instance_id(),
        original.instance_id()
    );
    for (mode, expected_mode, priority, expected_priority, reconfigures) in [
        ("safe", "safe", 8, 8, 1),
        ("fast", "fast", 9, 9, 2),
        ("reject", "fast", 10, 9, 3),
        ("invalid", "fast", 11, 9, 5),
        ("bad-metadata", "fast", 12, 9, 7),
    ] {
        let (status, body) = request(
            &routes,
            "PUT",
            "/v8/management/config/plugins/configs/fixture",
            json!({"enabled":true,"priority":priority,"mode":mode}),
            true,
        )
        .await;
        assert_eq!(status, 200, "{body}");
        app.tasks.join().await.unwrap();
        let active = app.management_plugins().await.remove(0);
        assert_eq!(active.adapter.native.instance_id(), original.instance_id());
        assert_eq!(active.priority, expected_priority);
        assert_eq!(
            active.adapter.registration.metadata["Name"],
            if expected_mode == "fast" {
                "Reconfigured Fixture"
            } else {
                "Plugin <Fixture>"
            }
        );
        let state: Value = original
            .rpc(CancellationToken::new(), "fixture.state", &json!({}))
            .await
            .unwrap();
        assert_eq!(state["registers"], 1);
        assert_eq!(state["reconfigures"], reconfigures);
        assert_eq!(state["mode"], expected_mode);
        assert!(state["counter"].as_u64().unwrap() > first["counter"].as_u64().unwrap());
    }
    let (status, body) = request(
        &routes,
        "PUT",
        "/v8/management/config/plugins/configs/fixture",
        json!({"enabled":true,"priority":12,"mode":"rollback-fail"}),
        true,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    app.tasks.join().await.unwrap();
    assert!(!original.is_closed());
    assert!(app.management_plugins().await.is_empty());
    let (status, body) = request(
        &routes,
        "PUT",
        "/v8/management/config/plugins/configs/fixture",
        json!({"enabled":true,"priority":13,"mode":"safe"}),
        true,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    app.tasks.join().await.unwrap();
    let active = app.management_plugins().await.remove(0);
    assert_eq!(active.adapter.native.instance_id(), original.instance_id());
    assert_eq!(active.priority, 13);
    let state: Value = original
        .rpc(CancellationToken::new(), "fixture.state", &json!({}))
        .await
        .unwrap();
    assert_eq!(state["registers"], 1);
    assert_eq!(state["mode"], "safe");
    let (status, body) = request(
        &routes,
        "PUT",
        "/v8/management/config/plugins/configs/fixture/store",
        json!({"version":"99.0.0"}),
        true,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    app.tasks.join().await.unwrap();
    assert_eq!(
        app.management_plugins().await[0]
            .adapter
            .native
            .instance_id(),
        original.instance_id()
    );
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_v8_disable_closes_original_and_retired_operations_not_sibling() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    let binary = compile(&plugins);
    std::fs::copy(
        &binary,
        plugins.join(format!(
            "sibling-v1.0.0.{}",
            std::env::consts::DLL_EXTENSION
        )),
    )
    .unwrap();
    let app = open(
        root.path(),
        config(root.path(), "    sibling: {enabled: true}\n"),
    )
    .await;
    let routes = router(
        app.clone(),
        output(&app),
        None,
        Some("management-secret".into()),
    )
    .await
    .unwrap();
    let loaded = app.management_plugins().await;
    let original = loaded
        .iter()
        .find(|plugin| plugin.adapter.native.id() == "fixture")
        .unwrap()
        .adapter
        .native
        .clone();
    let sibling = loaded
        .iter()
        .find(|plugin| plugin.adapter.native.id() == "sibling")
        .unwrap()
        .adapter
        .native
        .clone();
    let original_scope = original.open_callback(CancellationToken::new()).unwrap();
    let sibling_scope = sibling.open_callback(CancellationToken::new()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (send, mut receive) = tokio::sync::mpsc::channel(2);
    let server = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let send = send.clone();
            tasks.spawn(async move {
                let mut request = [0; 4096];
                assert!(socket.read(&mut request).await.unwrap() > 0);
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n")
                    .await
                    .unwrap();
                let (release, ready) = tokio::sync::oneshot::channel();
                send.send(release).await.unwrap();
                if ready.await.is_ok() {
                    let _ = socket.write_all(b"ok").await;
                }
            });
        }
        while let Some(result) = tasks.join_next().await {
            result.unwrap();
        }
    });
    let mut streams = Vec::new();
    for (plugin, scope) in [(&original, &original_scope), (&sibling, &sibling_scope)] {
        let operation = host_call(plugin, scope, "host.http.operation_open", json!({}))
            .await
            .unwrap();
        let stream = host_call(plugin, scope, "host.http.do_stream", json!({"operation_id":operation["operation_id"],"method":"GET","url":url,"proxy_url":"direct"})).await.unwrap();
        streams.push(stream["stream_id"].clone());
    }
    let original_release = receive.recv().await.unwrap();
    let sibling_release = receive.recv().await.unwrap();
    let replacement_path = plugins.join(format!(
        "fixture-v2.0.0.{}",
        std::env::consts::DLL_EXTENSION
    ));
    std::fs::copy(&binary, &replacement_path).unwrap();
    let (status, body) = request(
        &routes,
        "PUT",
        "/v8/management/config/plugins/configs/fixture/priority",
        json!(8),
        true,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    app.tasks.join().await.unwrap();
    let replacement = app
        .management_plugins()
        .await
        .into_iter()
        .find(|plugin| plugin.adapter.native.id() == "fixture")
        .unwrap()
        .adapter
        .native
        .clone();
    assert_ne!(replacement.instance_id(), original.instance_id());
    assert!(
        !original.is_closed(),
        "a hot update must retain ownership of the original operation"
    );
    assert!(!original_scope.cancellation().is_cancelled());
    assert!(
        binary.exists(),
        "cleanup is one-time, not repeated on hot updates"
    );
    let (status, body) = request(
        &routes,
        "PUT",
        "/v8/management/config/plugins/configs/fixture/enabled",
        json!(false),
        true,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    app.tasks.join().await.unwrap();
    assert!(original.is_closed());
    assert!(replacement.is_closed());
    assert!(original_scope.cancellation().is_cancelled());
    assert!(original.open_callback(CancellationToken::new()).is_err());
    assert!(!sibling.is_closed());
    assert!(!sibling_scope.cancellation().is_cancelled());
    assert!(
        host_call(
            &original,
            &original_scope,
            "host.http.operation_open",
            json!({})
        )
        .await
        .is_err()
    );
    drop(original_release);
    sibling_release.send(()).unwrap();
    let chunk = host_call(
        &sibling,
        &sibling_scope,
        "host.http.stream_read",
        json!({"stream_id":streams[1]}),
    )
    .await
    .unwrap();
    assert_eq!(chunk["payload"], "b2s=");
    server.await.unwrap();
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn official_v8_delete_does_not_resurrect_initial_old_versions() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    let old = compile(&plugins);
    let selected = plugins.join(format!(
        "fixture-v2.0.0.{}",
        std::env::consts::DLL_EXTENSION
    ));
    std::fs::copy(&old, &selected).unwrap();
    let unrelated = plugins.join(format!(
        "unrelated-v1.0.0.{}",
        std::env::consts::DLL_EXTENSION
    ));
    std::fs::copy(&old, &unrelated).unwrap();
    let app = open(
        root.path(),
        config(root.path(), "      store: {version: '2.0.0'}\n"),
    )
    .await;
    assert!(!old.exists());
    assert!(selected.exists());
    assert!(unrelated.exists());
    let routes = router(
        app.clone(),
        output(&app),
        None,
        Some("management-secret".into()),
    )
    .await
    .unwrap();
    let (status, body) = request(
        &routes,
        "DELETE",
        "/v8/management/plugins/fixture",
        Value::Null,
        true,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(!selected.exists());
    let (status, body) = request(&routes, "GET", "/v8/management/plugins", Value::Null, true).await;
    assert_eq!(status, 200, "{body}");
    assert!(
        body["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .all(|plugin| plugin["id"] != "fixture")
    );
    assert!(unrelated.exists());
    app.shutdown().await.unwrap();
}
