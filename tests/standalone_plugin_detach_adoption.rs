#![cfg(unix)]

use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{ConnectInfo, State},
    routing::get,
};
use bytes::{Bytes, BytesMut};
use http::Request;
use oxyproxy_api::{
    config::{Config, ConfigWriteError},
    http::legacy::{
        LegacyOperation, ManagementAuth, ManagementAuthConfig, plugin_operations::PluginOperations,
    },
    plugin::PluginError,
    runtime::{
        assembly::{Application, ApplicationOptions},
        backends::BackendConfig,
        http::router,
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
    os::{fd::AsRawFd, unix::fs::PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

fn compile(root: &Path, id: &str, version: &str, source: &str, flags: &[String]) -> PathBuf {
    std::fs::create_dir_all(root).unwrap();
    let path = root.join(format!(
        "{id}-v{version}.{}",
        std::env::consts::DLL_EXTENSION
    ));
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC", "-pthread"][..]
        })
        .arg(format!("-DID=\"{id}\""))
        .args(flags)
        .arg(source)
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

async fn open(root: &Path, extra: &str) -> Arc<Application> {
    let plugins = root.join("plugins");
    std::fs::create_dir_all(&plugins).unwrap();
    let config = format!(
        "port: 8317\nauth-dir: {:?}\nproxy-url: direct\nplugins:\n  enabled: true\n  dir: {:?}\n  configs:\n    survivor: {{enabled: true}}\n{extra}",
        root.join("auth"),
        plugins
    );
    let path = root.join("config.yaml");
    std::fs::write(&path, &config).unwrap();
    Application::open(
        Config::parse_yaml(config.as_bytes()).unwrap(),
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

async fn call(
    ops: &PluginOperations,
    operation: LegacyOperation,
    path: &str,
    body: Value,
) -> Value {
    let response = ops
        .handle(
            operation,
            Request::builder()
                .uri(path)
                .body(if body.is_null() {
                    Body::empty()
                } else {
                    Body::from(body.to_string())
                })
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status().as_u16();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    json!({"status":status,"body":serde_json::from_slice::<Value>(&bytes).unwrap()})
}

async fn survivor_route(routes: &Router) {
    let mut request = Request::builder()
        .uri("/v0/management/status")
        .header("Authorization", "Bearer secret")
        .body(Body::empty())
        .unwrap();
    request.extensions_mut().insert(ConnectInfo(
        "127.0.0.1:12345".parse::<SocketAddr>().unwrap(),
    ));
    let response = routes.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.headers()["x-plugin"], "survivor");
}

async fn routes(app: &Arc<Application>) -> Router {
    let output = Arc::new(RedisOutput::new(
        app.config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    router(app.clone(), output, None, Some("secret".into()))
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_unlink_detaches_loaded_and_retired_instances_without_reloading_the_file() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    let old_path = compile(
        &plugins,
        "victim",
        "1.0.0",
        "tests/fixtures/compat/home_plugins/disable_callback.c",
        &[],
    );
    compile(
        &plugins,
        "survivor",
        "1.0.0",
        "tests/fixtures/compat/plugin_http/native.c",
        &[],
    );
    let app = open(root.path(), "    victim: {enabled: true}\n").await;
    let old = app
        .management_plugins()
        .await
        .into_iter()
        .find(|plugin| plugin.adapter.native.id() == "victim")
        .unwrap()
        .adapter;
    let new_path = compile(
        &plugins,
        "victim",
        "2.0.0",
        "tests/fixtures/compat/home_plugins/disable_callback.c",
        &[],
    );
    app.reload().await.unwrap();
    let replacement = app
        .management_plugins()
        .await
        .into_iter()
        .find(|plugin| plugin.adapter.native.id() == "victim")
        .unwrap()
        .adapter;
    assert_ne!(old.native.instance_id(), replacement.native.instance_id());
    assert!(!old.native.is_closed());
    let routes = routes(&app).await;
    survivor_route(&routes).await;

    let (gate, native_gate) = std::os::unix::net::UnixStream::pair().unwrap();
    old.native
        .call(
            CancellationToken::new(),
            "fixture.gate",
            &native_gate.as_raw_fd().to_ne_bytes(),
        )
        .await
        .unwrap();
    drop(native_gate);
    gate.set_nonblocking(true).unwrap();
    let mut gate = UnixStream::from_std(gate).unwrap();
    let state = old
        .native
        .call(CancellationToken::new(), "fixture.state", b"{}")
        .await
        .unwrap();
    let state = unsafe {
        std::mem::transmute::<usize, unsafe extern "C" fn(*mut u32)>(usize::from_ne_bytes(
            state.try_into().unwrap(),
        ))
    };
    let mut baseline = [0; 5];
    unsafe { state(baseline.as_mut_ptr()) };
    let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let scope = old.native.open_callback(CancellationToken::new()).unwrap();
    let canceled = scope.cancellation();
    let quota = tokio::spawn({
        let native = old.native.clone();
        let url = format!("http://{}/held", upstream.local_addr().unwrap());
        async move {
            native
                .rpc_with_scope::<Value>(&scope, "quota.fetch", &json!({"url":url}))
                .await
        }
    });
    let (mut socket, _) = upstream.accept().await.unwrap();
    let mut request = BytesMut::new();
    while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
        assert_ne!(socket.read_buf(&mut request).await.unwrap(), 0);
    }
    let before = std::fs::read(root.path().join("config.yaml")).unwrap();
    std::fs::set_permissions(&plugins, std::fs::Permissions::from_mode(0o555)).unwrap();
    let ops = PluginOperations::new(app.clone());
    let deleted = call(
        &ops,
        LegacyOperation::DeletePlugin,
        "/v8/management/plugins/victim",
        Value::Null,
    )
    .await;
    std::fs::set_permissions(&plugins, std::fs::Permissions::from_mode(0o755)).unwrap();
    let canceled_callback = tokio::time::timeout(Duration::from_secs(2), gate.read_u8()).await;
    if canceled_callback.is_err() {
        // Release the admitted native call before reporting an unload-ordering regression.
        old.native.shutdown();
        replacement.native.shutdown();
        assert_eq!(gate.read_u8().await.unwrap(), b'C');
        gate.write_all(b"R").await.unwrap();
        quota.await.unwrap().unwrap();
        app.shutdown().await.unwrap();
        panic!("failed unlink did not detach the admitted callback");
    }
    assert_eq!(canceled_callback.unwrap().unwrap(), b'C');
    assert_eq!(deleted["status"], 500, "{deleted}");
    assert_eq!(deleted["body"]["error"], "plugin_delete_failed");
    assert_eq!(
        std::fs::read(root.path().join("config.yaml")).unwrap(),
        before
    );
    assert!(old_path.is_file() && new_path.is_file());
    assert!(old.native.is_closed() && replacement.native.is_closed());
    assert!(canceled.is_cancelled());
    assert!(!app.management_plugin_busy("victim").await);
    // Drive the watcher's unchanged-config polling path without waiting for a timer.
    for _ in 0..3 {
        app.reload().await.unwrap();
        assert!(!app.management_plugin_busy("victim").await);
        assert_eq!(app.management_plugins().await.len(), 1);
    }
    assert_eq!(app.management_plugins().await.len(), 1);
    assert!(matches!(
        old.native.open_callback(CancellationToken::new()),
        Err(PluginError::Closed)
    ));
    assert!(!quota.is_finished());
    let mut counts = [0; 5];
    unsafe { state(counts.as_mut_ptr()) };
    assert_eq!(counts, [1, 1, 0, baseline[3], 0]);
    survivor_route(&routes).await;
    let polled = call(
        &ops,
        LegacyOperation::ListPlugins,
        "/v8/management/plugins",
        Value::Null,
    )
    .await;
    let victim = polled["body"]["plugins"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["id"] == "victim")
        .unwrap();
    assert_eq!(victim["configured"], true);
    assert_eq!(victim["enabled"], true);
    assert_eq!(victim["registered"], false);
    gate.write_all(b"R").await.unwrap();
    assert_eq!(
        quota.await.unwrap().unwrap(),
        json!({"canceled":true,"late_callback_rejected":true})
    );
    assert_eq!(gate.read_u8().await.unwrap(), b'S');
    unsafe { state(counts.as_mut_ptr()) };
    assert_eq!(counts, [1, 1, 1, baseline[3], 1]);
    let mut changed = before;
    changed.extend_from_slice(b"debug: true\n");
    std::fs::write(root.path().join("config.yaml"), changed).unwrap();
    app.reload().await.unwrap();
    assert!(app.management_plugin_busy("victim").await);
    assert_eq!(app.management_plugins().await.len(), 2);
    assert!(app.management_unload_plugin("victim").await);
    app.reload().await.unwrap();
    assert!(!app.management_plugin_busy("victim").await);
    compile(
        &plugins,
        "victim",
        "3.0.0",
        "tests/fixtures/compat/home_plugins/disable_callback.c",
        &[],
    );
    app.reload().await.unwrap();
    assert!(app.management_plugin_busy("victim").await);
    assert_eq!(app.management_plugins().await.len(), 2);
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_unlink_of_recovery_only_plugin_stays_detached_on_unchanged_polls() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    let path = compile(
        &plugins,
        "victim",
        "1.0.0",
        "tests/fixtures/compat/legacy_plugin_operations/native.c",
        &[],
    );
    compile(
        &plugins,
        "survivor",
        "1.0.0",
        "tests/fixtures/compat/plugin_http/native.c",
        &[],
    );
    let app = open(root.path(), "    victim: {enabled: true, mode: safe}\n").await;
    let original = app
        .management_plugins()
        .await
        .into_iter()
        .find(|plugin| plugin.adapter.native.id() == "victim")
        .unwrap()
        .adapter;
    app.management_save_plugin_config(
        "victim",
        Some(&json!({"enabled":true,"mode":"rollback-fail"})),
        false,
    )
    .await
    .unwrap();
    app.tasks.join().await.unwrap();
    assert!(!original.native.is_closed());
    assert!(app.management_plugin_busy("victim").await);
    assert_eq!(app.management_plugins().await.len(), 1);
    let state: Value = original
        .native
        .rpc(CancellationToken::new(), "fixture.state", &json!({}))
        .await
        .unwrap();
    assert_eq!(state["registers"], 1);
    assert_eq!(state["reconfigures"], 2);
    let routes = routes(&app).await;
    survivor_route(&routes).await;
    let before = std::fs::read(root.path().join("config.yaml")).unwrap();
    std::fs::set_permissions(&plugins, std::fs::Permissions::from_mode(0o555)).unwrap();
    let deleted = call(
        &PluginOperations::new(app.clone()),
        LegacyOperation::DeletePlugin,
        "/v8/management/plugins/victim",
        Value::Null,
    )
    .await;
    std::fs::set_permissions(&plugins, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(deleted["status"], 500, "{deleted}");
    assert_eq!(deleted["body"]["error"], "plugin_delete_failed");
    assert_eq!(
        std::fs::read(root.path().join("config.yaml")).unwrap(),
        before
    );
    assert!(path.is_file());
    assert!(original.native.is_closed());
    for _ in 0..3 {
        app.reload().await.unwrap();
        assert!(!app.management_plugin_busy("victim").await);
        assert_eq!(app.management_plugins().await.len(), 1);
        survivor_route(&routes).await;
    }
    app.management_save_plugin_config(
        "victim",
        Some(&json!({"enabled":true,"mode":"safe"})),
        false,
    )
    .await
    .unwrap();
    app.tasks.join().await.unwrap();
    let recovered = app
        .management_plugins()
        .await
        .into_iter()
        .find(|plugin| plugin.adapter.native.id() == "victim")
        .unwrap()
        .adapter;
    assert_ne!(
        recovered.native.instance_id(),
        original.native.instance_id()
    );
    let state: Value = recovered
        .native
        .rpc(CancellationToken::new(), "fixture.state", &json!({}))
        .await
        .unwrap();
    assert_eq!(state["registers"], 1);
    assert_eq!(state["mode"], "safe");
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopting_changed_library_allows_rollback_to_previously_detached_source() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    let source_a = compile(
        &plugins,
        "victim",
        "1.0.0",
        "tests/fixtures/compat/legacy_plugin_operations/native.c",
        &[],
    );
    let source_a_bytes = std::fs::read(&source_a).unwrap();
    compile(
        &plugins,
        "survivor",
        "1.0.0",
        "tests/fixtures/compat/plugin_http/native.c",
        &[],
    );
    let app = open(root.path(), "    victim: {enabled: true}\n").await;
    let original = app
        .management_plugins()
        .await
        .into_iter()
        .find(|plugin| plugin.adapter.native.id() == "victim")
        .unwrap()
        .adapter;
    let before = std::fs::read(root.path().join("config.yaml")).unwrap();
    std::fs::set_permissions(&plugins, std::fs::Permissions::from_mode(0o555)).unwrap();
    let deleted = call(
        &PluginOperations::new(app.clone()),
        LegacyOperation::DeletePlugin,
        "/v8/management/plugins/victim",
        Value::Null,
    )
    .await;
    std::fs::set_permissions(&plugins, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(deleted["status"], 500, "{deleted}");
    assert_eq!(deleted["body"]["error"], "plugin_delete_failed");
    assert!(original.native.is_closed());
    app.reload().await.unwrap();
    assert!(!app.management_plugin_busy("victim").await);
    let source_b = compile(
        &plugins,
        "victim",
        "2.0.0",
        "tests/fixtures/compat/plugin_http/native.c",
        &[],
    );
    app.reload().await.unwrap();
    let replacement = app
        .management_plugins()
        .await
        .into_iter()
        .find(|plugin| plugin.adapter.native.id() == "victim")
        .unwrap()
        .adapter;
    assert_eq!(replacement.registration.metadata["Name"], "victim");
    assert_ne!(
        replacement.native.instance_id(),
        original.native.instance_id()
    );
    assert_eq!(std::fs::read(&source_a).unwrap(), source_a_bytes);
    std::fs::remove_file(source_b).unwrap();
    app.reload().await.unwrap();
    let restored = app
        .management_plugins()
        .await
        .into_iter()
        .find(|plugin| plugin.adapter.native.id() == "victim")
        .unwrap()
        .adapter;
    assert_eq!(restored.registration.metadata["Name"], "Plugin <Fixture>");
    assert_ne!(restored.native.instance_id(), original.native.instance_id());
    assert_ne!(
        restored.native.instance_id(),
        replacement.native.instance_id()
    );
    let state: Value = restored
        .native
        .rpc(CancellationToken::new(), "fixture.state", &json!({}))
        .await
        .unwrap();
    assert_eq!(state["registers"], 1);
    assert_eq!(state["reconfigures"], 0);
    assert_eq!(
        std::fs::read(root.path().join("config.yaml")).unwrap(),
        before
    );
    app.reload().await.unwrap();
    assert!(app.management_plugin_busy("victim").await);
    survivor_route(&routes(&app).await).await;
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn installed_but_unadoptable_plugins_acknowledge_persistence_and_remain_visible_to_ui_polling()
 {
    for rejection in ["invalid-library", "register-failure"] {
        let root = tempfile::tempdir().unwrap();
        let plugins = root.path().join("plugins");
        compile(
            &plugins,
            "survivor",
            "1.0.0",
            "tests/fixtures/compat/plugin_http/native.c",
            &[],
        );
        let library = if rejection == "invalid-library" {
            b"synthetic invalid library".to_vec()
        } else {
            std::fs::read(compile(
                &root.path().join("package"),
                "broken",
                "1.0.0",
                "tests/fixtures/compat/legacy_plugin_operations/register_failure.c",
                &[],
            ))
            .unwrap()
        };
        let mut zip = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        zip.start_file(
            format!("broken.{}", std::env::consts::DLL_EXTENSION),
            zip::write::SimpleFileOptions::default(),
        )
        .unwrap();
        zip.write_all(&library).unwrap();
        let artifact = Bytes::from(zip.finish().unwrap().into_inner());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let (os, arch, _) = oxyproxy_api::runtime::plugin_store::current_platform();
        let registry = json!({"schema_version":2,"plugins":[{"id":"broken","name":"Broken","description":"Synthetic adoption failure","author":"fixture","version":"1.0.0","install":{"type":"direct","artifacts":[{"goos":os,"goarch":arch,"url":format!("{origin}/artifact.zip"),"sha256":format!("{:x}",Sha256::digest(&artifact)),"size":artifact.len()}]}}]});
        async fn serve(State(state): State<Arc<(Bytes, Bytes)>>, request: Request<Body>) -> Bytes {
            if request.uri().path() == "/artifact.zip" {
                state.1.clone()
            } else {
                state.0.clone()
            }
        }
        let stop = CancellationToken::new();
        let server = tokio::spawn(
            axum::serve(
                listener,
                Router::new()
                    .fallback(get(serve))
                    .with_state(Arc::new((Bytes::from(registry.to_string()), artifact))),
            )
            .with_graceful_shutdown(stop.clone().cancelled_owned())
            .into_future(),
        );
        let app = open(root.path(), &format!("  store-sources:\n    - {origin}/registry.json\n  store-auth:\n    - match: {origin}\n      type: none\n      allow-insecure: true\n")).await;
        let routes = routes(&app).await;
        let ops =
            PluginOperations::with_store_registry(app.clone(), format!("{origin}/registry.json"));
        let installed = call(
            &ops,
            LegacyOperation::InstallPluginFromStore,
            "/v8/management/plugins/store/broken/install",
            json!({}),
        )
        .await;
        assert_eq!(installed["status"], 200, "{rejection}: {installed}");
        assert_eq!(installed["body"]["status"], "installed");
        assert_eq!(
            std::fs::read(installed["body"]["path"].as_str().unwrap()).unwrap(),
            library
        );
        app.tasks.join().await.unwrap();
        let saved = app.config_manager.as_ref().unwrap().snapshot().unwrap();
        assert_eq!(
            saved.config.value["plugins"]["configs"]["broken"]["enabled"],
            true
        );
        assert_eq!(
            saved.config.value["plugins"]["configs"]["broken"]["store"]["version"],
            "1.0.0"
        );
        assert_eq!(
            app.config.read().unwrap().value["plugins"]["configs"]["broken"]["enabled"],
            true
        );
        survivor_route(&routes).await;
        let config = call(
            &ops,
            LegacyOperation::GetPluginConfig,
            "/v8/management/plugins/broken/config",
            Value::Null,
        )
        .await;
        assert_eq!(config["status"], 200);
        assert_eq!(config["body"]["enabled"], true);
        let poll = call(
            &ops,
            LegacyOperation::ListPlugins,
            "/v8/management/plugins",
            Value::Null,
        )
        .await;
        let broken = poll["body"]["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["id"] == "broken")
            .unwrap();
        assert_eq!(broken["configured"], true);
        assert_eq!(broken["enabled"], true);
        assert_eq!(broken["registered"], false);
        let poll = call(
            &ops,
            LegacyOperation::ListPluginStore,
            "/v8/management/plugins/store",
            Value::Null,
        )
        .await;
        assert_eq!(poll["status"], 200, "{poll}");
        assert_eq!(poll["body"]["plugins"][0]["configured"], true);
        assert_eq!(poll["body"]["plugins"][0]["registered"], false);
        let disabled = call(
            &ops,
            LegacyOperation::PatchPluginEnabled,
            "/v8/management/plugins/broken/enabled",
            json!({"enabled":false}),
        )
        .await;
        assert_eq!(disabled["status"], 200);
        app.tasks.join().await.unwrap();
        let enabled = call(
            &ops,
            LegacyOperation::PatchPluginEnabled,
            "/v8/management/plugins/broken/enabled",
            json!({"enabled":true}),
        )
        .await;
        assert_eq!(enabled["status"], 200);
        app.tasks.join().await.unwrap();
        assert_eq!(
            app.config.read().unwrap().value["plugins"]["configs"]["broken"]["enabled"],
            true
        );
        let saved = app.config_manager.as_ref().unwrap().snapshot().unwrap();
        assert_eq!(
            saved.config.value["plugins"]["configs"]["broken"]["enabled"],
            true
        );
        assert!(matches!(
            app.management_commit_config(Some("wrong-etag"), &saved.bytes)
                .await,
            Err(ConfigWriteError::PreconditionFailed)
        ));
        assert!(matches!(
            app.management_commit_config(Some(&saved.etag), b"plugins: [")
                .await,
            Err(ConfigWriteError::Invalid(_))
        ));
        assert_eq!(
            app.config_manager
                .as_ref()
                .unwrap()
                .snapshot()
                .unwrap()
                .etag,
            saved.etag
        );
        app.shutdown().await.unwrap();
        stop.cancel();
        server.await.unwrap().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saved_config_acknowledgement_does_not_wait_for_a_blocked_native_registration() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    let (gate, native_gate) = std::os::unix::net::UnixStream::pair().unwrap();
    compile(
        &plugins,
        "broken",
        "1.0.0",
        "tests/fixtures/compat/legacy_plugin_operations/register_failure.c",
        &[format!("-DREGISTER_GATE={}", native_gate.as_raw_fd())],
    );
    compile(
        &plugins,
        "survivor",
        "1.0.0",
        "tests/fixtures/compat/plugin_http/native.c",
        &[],
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (os, arch, _) = oxyproxy_api::runtime::plugin_store::current_platform();
    let registry = json!({"schema_version":2,"plugins":[{"id":"broken","name":"Broken","description":"Blocked registration","author":"fixture","version":"1.0.0","install":{"type":"direct","artifacts":[{"goos":os,"goarch":arch,"url":format!("{origin}/artifact.zip"),"sha256":"0".repeat(64),"size":1}]}}]});
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new().fallback(get(move || {
                let registry = registry.clone();
                async move { axum::Json(registry) }
            })),
        )
        .await
        .unwrap();
    });
    let app = open(root.path(), &format!("    broken: {{enabled: false}}\n  store-sources:\n    - {origin}/registry.json\n  store-auth:\n    - match: {origin}\n      type: none\n      allow-insecure: true\n")).await;
    let routes = routes(&app).await;
    survivor_route(&routes).await;
    gate.set_nonblocking(true).unwrap();
    let mut gate = UnixStream::from_std(gate).unwrap();
    let save = tokio::spawn({
        let app = app.clone();
        async move {
            app.management_save_plugin_config("broken", Some(&json!({"enabled":true})), true)
                .await
        }
    });
    assert_eq!(gate.read_u8().await.unwrap(), b'B');
    let first = tokio::time::timeout(Duration::from_secs(2), save).await;
    let ops = PluginOperations::with_store_registry(app.clone(), format!("{origin}/registry.json"));
    let mut polls = Vec::new();
    for (operation, path) in [
        (LegacyOperation::ListPlugins, "/v8/management/plugins"),
        (
            LegacyOperation::ListPluginStore,
            "/v8/management/plugins/store",
        ),
    ] {
        polls.push(
            tokio::time::timeout(
                Duration::from_secs(2),
                call(&ops, operation, path, Value::Null),
            )
            .await,
        );
    }
    let survivor = tokio::time::timeout(Duration::from_secs(2), survivor_route(&routes)).await;
    let operations = oxyproxy_api::http::legacy::ConfigOperations::new(app.clone());
    let mut writes = Vec::new();
    for (operation, path, value) in [
        (
            LegacyOperation::PutDebug,
            "/v0/management/debug",
            json!(true),
        ),
        (
            LegacyOperation::PutRequestRetry,
            "/v0/management/request-retry",
            json!(3),
        ),
    ] {
        writes.push(
            tokio::time::timeout(
                Duration::from_secs(2),
                operations.handle(
                    operation,
                    Request::builder()
                        .method("PUT")
                        .uri(path)
                        .body(Body::from(json!({"value":value}).to_string()))
                        .unwrap(),
                ),
            )
            .await,
        );
    }
    let read = operations
        .handle(
            LegacyOperation::GetDebug,
            Request::builder()
                .uri("/v0/management/debug")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let read: Value =
        serde_json::from_slice(&to_bytes(read.into_body(), usize::MAX).await.unwrap()).unwrap();
    let shutdown = tokio::time::timeout(Duration::from_secs(2), app.shutdown()).await;
    let repeated_shutdown = tokio::time::timeout(Duration::from_secs(2), app.shutdown()).await;
    let mut pending = [0];
    assert!(
        matches!(gate.try_read(&mut pending), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
    );
    // Physical native cleanup is still guarded after logical application shutdown.
    gate.write_all(b"RRRR").await.unwrap();
    drop(native_gate);
    let mut counts = [0; 6];
    gate.read_exact(&mut counts).await.unwrap();
    assert_eq!(counts, [b'S', 1, 1, 1, 0, 1]);
    first
        .expect("save acknowledgement waited for native registration")
        .unwrap()
        .unwrap();
    for write in writes {
        assert_eq!(
            write
                .expect("a previous adoption blocked the next persisted save")
                .unwrap()
                .status(),
            200
        );
    }
    assert_eq!(read, json!({"debug":true}));
    let saved = app.config_manager.as_ref().unwrap().snapshot().unwrap();
    assert_eq!(saved.config.value["debug"], true);
    assert_eq!(saved.config.value["request-retry"], 3);
    assert_eq!(
        saved.config.value["plugins"]["configs"]["broken"]["enabled"],
        true
    );
    assert_eq!(
        app.config.read().unwrap().value["plugins"]["configs"]["broken"]["enabled"],
        false
    );
    shutdown
        .expect("logical shutdown waited for native registration")
        .unwrap();
    repeated_shutdown
        .expect("repeated shutdown waited for native registration")
        .unwrap();
    for poll in polls {
        let poll = poll.expect("UI polling waited for native registration");
        assert_eq!(poll["status"], 200, "{poll}");
        let broken = poll["body"]["plugins"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["id"] == "broken")
            .unwrap();
        assert_eq!(broken["configured"], true);
        assert_eq!(broken["enabled"], true);
        assert_eq!(broken["registered"], false);
    }
    survivor.expect("survivor management route waited for native registration");
    assert_eq!(
        gate.read_u8().await.unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
    server.abort();
}
