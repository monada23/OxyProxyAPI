use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::{os::fd::AsRawFd, process::Command};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn compile(root: &Path, id: &str, version: &str, source: &str, flags: &[String]) {
    std::fs::create_dir_all(root).unwrap();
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
        .arg(root.join(format!(
            "{id}-v{version}.{}",
            std::env::consts::DLL_EXTENSION
        )))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

async fn open(root: &Path) -> Arc<Application> {
    let bytes = serde_json::to_vec(&json!({
        "port":8317,"auth-dir":root.join("auth"),"proxy-url":"direct",
        "plugins":{"enabled":true,"dir":root.join("plugins"),"configs":{"fixture":{"enabled":true,"priority":10}}}
    })).unwrap();
    let config = Config::parse_yaml(&bytes).unwrap();
    let path = root.join("config.yaml");
    std::fs::write(&path, bytes).unwrap();
    Application::open(
        config,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_route_mutation_is_published_when_later_sibling_fails() {
    let root = tempfile::tempdir().unwrap();
    compile(
        &root.path().join("plugins"),
        "fixture",
        "1.0.0",
        "tests/fixtures/compat/plugin_http/native.c",
        &[],
    );
    let app = open(root.path()).await;
    let reload = app.reload_gate.lock().await;
    let original = app.management_plugins().await.remove(0).adapter;
    let accepted = app.config.read().unwrap().clone();
    let mut changed = (*accepted).clone();
    changed.value["plugins"]["configs"]["fixture"]["mode"] = json!("new");
    changed.value["plugins"]["configs"]["broken"] = json!({"enabled":true,"priority":-1});
    std::fs::write(
        root.path()
            .join("plugins")
            .join(format!("broken-v1.0.0.{}", std::env::consts::DLL_EXTENSION)),
        b"not a library",
    )
    .unwrap();
    assert!(app.publish(Arc::new(changed)).await.is_err());
    let active = app.management_plugins().await.remove(0).adapter;
    assert_eq!(active.native.instance_id(), original.native.instance_id());
    assert!(!Arc::ptr_eq(&active, &original));
    assert!(!original.is_available());
    assert!(active.is_available());
    let routes: Value = active
        .invoke(CancellationToken::new(), "management.register", json!({}))
        .await
        .unwrap();
    assert_eq!(routes["routes"][0]["Path"], "reconfigured");
    assert_eq!(app.config.read().unwrap().value, accepted.value);
    let state = app.publication.lock().await;
    assert_eq!(state.loaded[0].config["mode"], "new");
    assert_eq!(*state.loaded[0].services.config.snapshot(), accepted.value);
    drop(state);
    drop(reload);
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_recovery_survives_a_later_invalid_sibling() {
    let root = tempfile::tempdir().unwrap();
    compile(
        &root.path().join("plugins"),
        "fixture",
        "1.0.0",
        "tests/fixtures/compat/legacy_plugin_operations/native.c",
        &[],
    );
    let app = open(root.path()).await;
    let reload = app.reload_gate.lock().await;
    let original = app.management_plugins().await.remove(0).adapter;
    let mut changed = (*app.config.read().unwrap().clone()).clone();
    changed.value["plugins"]["configs"]["fixture"]["mode"] = json!("rollback-fail");
    changed.value["plugins"]["configs"]["broken"] = json!({"enabled":true,"priority":-1});
    std::fs::write(
        root.path()
            .join("plugins")
            .join(format!("broken-v1.0.0.{}", std::env::consts::DLL_EXTENSION)),
        b"not a library",
    )
    .unwrap();
    assert!(app.publish(Arc::new(changed)).await.is_err());
    assert!(app.management_plugins().await.is_empty());
    assert!(app.plugins.read().unwrap().is_empty());
    let state = app.publication.lock().await;
    assert!(state.loaded.is_empty());
    assert!(state.retired.iter().any(|plugin| plugin.needs_recovery));
    drop(state);
    let mut recovery = (*app.config.read().unwrap().clone()).clone();
    recovery.value["plugins"]["configs"]["fixture"]["mode"] = json!("safe");
    app.publish(Arc::new(recovery)).await.unwrap();
    assert_eq!(
        app.management_plugins().await[0]
            .adapter
            .native
            .instance_id(),
        original.native.instance_id()
    );
    drop(reload);
    app.shutdown().await.unwrap();
}

async fn counts(native: &crate::plugin::NativePlugin) -> [u32; 5] {
    let raw = native
        .call(CancellationToken::new(), "fixture.counts", b"")
        .await
        .unwrap();
    std::array::from_fn(|index| {
        u32::from_ne_bytes(raw[index * 4..index * 4 + 4].try_into().unwrap())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn healthy_replacement_quiesces_before_opening_exclusive_resource() {
    replacement_outcome(0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quiesce_failure_restores_old_instance_without_loading_replacement() {
    replacement_outcome(1 | 4).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quiesce_and_rollback_failure_leave_old_instance_recovery_only() {
    replacement_outcome(1 | 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn structured_unsupported_quiesce_allows_replacement() {
    replacement_outcome(8).await;
}

async fn replacement_outcome(behavior: u32) {
    let root = tempfile::tempdir().unwrap();
    let resource = root.path().join("exclusive-resource");
    let mut flags = vec![format!("-DRESOURCE_PATH=\"{}\"", resource.display())];
    if behavior == 8 {
        flags.push("-DNO_RESOURCE".into());
    }
    let plugins = root.path().join("plugins");
    compile(
        &plugins,
        "fixture",
        "1.0.0",
        "tests/fixtures/compat/home_plugins/retained_lifecycle.c",
        &flags,
    );
    let app = open(root.path()).await;
    let reload = app.reload_gate.lock().await;
    let original = app.management_plugins().await.remove(0).adapter;
    original
        .native
        .call(
            CancellationToken::new(),
            "fixture.behavior",
            &behavior.to_ne_bytes(),
        )
        .await
        .unwrap();
    compile(
        &plugins,
        "fixture",
        "2.0.0",
        "tests/fixtures/compat/home_plugins/retained_lifecycle.c",
        &flags,
    );
    let mut config = (*app.config.read().unwrap().clone()).clone();
    config.value["plugins"]["configs"]["fixture"]["store"] = json!({"version":"2.0.0"});
    config.value["plugins"]["configs"]["fixture"]["priority"] = json!(30);
    app.publish(Arc::new(config)).await.unwrap();
    assert!(!original.is_available());
    assert!(
        original.is_active(),
        "retired admitted usage remains active"
    );
    assert!(!original.native.is_closed());
    let state = app.publication.lock().await;
    if let Some(plugin) = state.loaded.first() {
        assert_eq!(plugin.priority, 30);
        assert_eq!(plugin.adapter.priority, 30);
        assert_eq!(app.management_plugins().await[0].priority, 30);
    }
    if behavior & 1 != 0 {
        assert_eq!(counts(&original.native).await, [1, 1, 0, 0, 0]);
        if behavior & 2 != 0 {
            assert!(state.loaded.is_empty());
            assert_eq!(state.retired.len(), 1);
            assert!(state.retired[0].needs_recovery);
            assert!(app.management_plugins().await.is_empty());
            assert!(app.plugins.read().unwrap().is_empty());
        } else {
            assert_eq!(state.loaded.len(), 1);
            assert_eq!(
                state.loaded[0].adapter.native.instance_id(),
                original.native.instance_id()
            );
            assert!(state.loaded[0].adapter.is_available());
            assert_eq!(state.loaded[0].config["store"], Value::Null);
            assert_eq!(
                app.management_plugins().await[0]
                    .adapter
                    .native
                    .instance_id(),
                original.native.instance_id()
            );
        }
    } else {
        assert_eq!(counts(&original.native).await, [0, 1, 0, 0, 0]);
        assert_eq!(state.loaded.len(), 1);
        let replacement = &state.loaded[0].adapter;
        assert_ne!(
            replacement.native.instance_id(),
            original.native.instance_id()
        );
        assert!(replacement.is_available());
        assert_eq!(counts(&replacement.native).await, [0, 0, 0, 0, 0]);
    }
    if behavior != 8 {
        assert!(resource.exists());
    }
    drop(state);
    drop(reload);
    app.shutdown().await.unwrap();
    assert!(original.native.is_closed());
    assert!(!resource.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replacement_rollback_keeps_healthy_instance_and_requested_priority() {
    for behavior in [8_u32, 8 | 2, 4, 1 | 4] {
        let root = tempfile::tempdir().unwrap();
        let plugins = root.path().join("plugins");
        let flags = ["-DNO_RESOURCE".into(), "-DRESOURCE_PATH=\"unused\"".into()];
        let source = "tests/fixtures/compat/home_plugins/retained_lifecycle.c";
        compile(&plugins, "fixture", "1.0.0", source, &flags);
        let app = open(root.path()).await;
        let reload = app.reload_gate.lock().await;
        compile(&plugins, "middle", "1.0.0", source, &flags);
        let mut config = (*app.config.read().unwrap().clone()).clone();
        config.value["plugins"]["configs"]["middle"] = json!({"enabled":true,"priority":20});
        app.publish(Arc::new(config)).await.unwrap();
        let published = app.management_plugins().await;
        assert_eq!(published[0].adapter.native.id(), "middle");
        let original = published[1].adapter.clone();
        let accepted = app.publication.lock().await.loaded[1].config.clone();
        original
            .native
            .call(
                CancellationToken::new(),
                "fixture.behavior",
                &behavior.to_ne_bytes(),
            )
            .await
            .unwrap();
        std::fs::write(
            plugins.join(format!(
                "fixture-v2.0.0.{}",
                std::env::consts::DLL_EXTENSION
            )),
            b"not a library",
        )
        .unwrap();
        let mut config = (*app.config.read().unwrap().clone()).clone();
        config.value["plugins"]["configs"]["fixture"]["store"] = json!({"version":"2.0.0"});
        config.value["plugins"]["configs"]["fixture"]["priority"] = json!(30);
        app.publish(Arc::new(config)).await.unwrap();
        let published = app.management_plugins().await;
        assert_eq!(published[0].adapter.native.id(), "fixture");
        assert_eq!(published[0].priority, 30);
        assert_eq!(published[0].adapter.priority, 30);
        assert_eq!(published[1].adapter.native.id(), "middle");
        assert_eq!(
            published[0].adapter.native.instance_id(),
            original.native.instance_id()
        );
        assert!(published[0].adapter.is_available());
        let routes = published[0]
            .adapter
            .invoke(CancellationToken::new(), "management.register", json!({}))
            .await
            .unwrap();
        assert_eq!(routes["routes"][0]["Path"], "retained-state");
        let request = original
            .native
            .call(CancellationToken::new(), "fixture.lifecycle_request", b"")
            .await
            .unwrap();
        let request: Value = serde_json::from_slice(&request).unwrap();
        let yaml = STANDARD
            .decode(request["config_yaml"].as_str().unwrap())
            .unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&yaml).unwrap(), accepted);
        let state = app.publication.lock().await;
        assert_eq!(state.loaded[0].config, accepted);
        assert_eq!(state.loaded[0].priority, 30);
        assert!(state.retired.is_empty());
        drop(state);
        drop(reload);
        app.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_instance_is_not_republished_when_later_sibling_fails() {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    compile(
        &plugins,
        "fixture",
        "1.0.0",
        "tests/fixtures/compat/plugin_http/native.c",
        &[],
    );
    let app = open(root.path()).await;
    let reload = app.reload_gate.lock().await;
    let original = app.management_plugins().await.remove(0).adapter;
    let accepted = app.config.read().unwrap().clone();
    let mut changed = (*accepted).clone();
    changed.value["plugins"]["configs"]["fixture"]["enabled"] = json!(false);
    changed.value["plugins"]["configs"]["broken"] = json!({"enabled":true,"priority":-1});
    std::fs::write(
        plugins.join(format!("broken-v1.0.0.{}", std::env::consts::DLL_EXTENSION)),
        b"not a library",
    )
    .unwrap();
    assert!(app.publish(Arc::new(changed)).await.is_err());
    assert!(original.native.is_closed());
    assert!(app.management_plugins().await.is_empty());
    assert!(app.plugins.read().unwrap().is_empty());
    assert!(!app.management_plugin_busy("fixture").await);
    let state = app.publication.lock().await;
    assert!(state.loaded.is_empty());
    assert!(state.retired.is_empty());
    assert_eq!(app.config.read().unwrap().value, accepted.value);
    drop(state);
    drop(reload);
    app.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canceled_retained_recovery_serializes_reconnect_and_quiesces_reopened_resource() {
    let root = tempfile::tempdir().unwrap();
    let resource = root.path().join("exclusive-resource");
    let flags = vec![format!("-DRESOURCE_PATH=\"{}\"", resource.display())];
    let plugins = root.path().join("plugins");
    compile(
        &plugins,
        "fixture",
        "1.0.0",
        "tests/fixtures/compat/home_plugins/retained_lifecycle.c",
        &flags,
    );
    let app = open(root.path()).await;
    let reload = app.reload_gate.lock().await;
    let original = app
        .management_plugins()
        .await
        .remove(0)
        .adapter
        .native
        .clone();
    original
        .rpc::<Value>(CancellationToken::new(), "plugin.quiesce", &json!({}))
        .await
        .unwrap();
    assert!(!resource.exists());
    let mut changed = (*app.config.read().unwrap().clone()).clone();
    changed.value["plugins"]["configs"]["fixture"]["mode"] = json!("broken");
    app.publish(Arc::new(changed)).await.unwrap();
    assert!(app.management_plugins().await.is_empty());
    assert_eq!(counts(&original).await, [2, 1, 0, 0, 0]);
    assert!(resource.exists());
    let (gate, native_gate) = std::os::unix::net::UnixStream::pair().unwrap();
    original
        .call(
            CancellationToken::new(),
            "fixture.gate",
            &native_gate.as_raw_fd().to_ne_bytes(),
        )
        .await
        .unwrap();
    drop(native_gate);
    gate.set_nonblocking(true).unwrap();
    let mut gate = tokio::net::UnixStream::from_std(gate).unwrap();
    let mut recovery = (*app.config.read().unwrap().clone()).clone();
    recovery.value["plugins"]["configs"]["fixture"]["mode"] = json!("recovery");
    let recovery = Arc::new(recovery);
    let pending = tokio::spawn({
        let app = app.clone();
        let recovery = recovery.clone();
        async move { app.publish(recovery).await }
    });
    assert_eq!(gate.read_u8().await.unwrap(), b'B');
    pending.abort();
    assert!(pending.await.unwrap_err().is_cancelled());
    assert_eq!(counts(&original).await, [3, 1, 0, 1, 0]);
    assert!(
        !app.publication.lock().await.retired[0]
            .adapter
            .is_available()
    );
    let client = HomeClient::new(HomeConfig::new("127.0.0.1:1".into()), app.transport.clone());
    let mut replacement = Box::pin(app.publish_with_home(recovery, Some(client)));
    assert!(futures_util::poll!(&mut replacement).is_pending());
    assert!(app.publication.try_lock().is_err());
    assert_eq!(counts(&original).await, [3, 1, 0, 1, 0]);
    gate.write_all(b"R").await.unwrap();
    replacement.await.unwrap();
    assert_eq!(counts(&original).await, [3, 2, 0, 0, 0]);
    let new = app
        .management_plugins()
        .await
        .remove(0)
        .adapter
        .native
        .clone();
    assert_ne!(new.instance_id(), original.instance_id());
    assert_eq!(counts(&new).await, [0, 0, 0, 0, 0]);
    assert!(resource.exists());
    drop(reload);
    app.shutdown().await.unwrap();
    assert!(!resource.exists());
    assert!(original.is_closed());
    assert!(new.is_closed());
    assert_eq!(
        gate.read_u8().await.unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn upgrade_failure_restores_each_available_prior_instance() {
    for failure in ["load", "register", "initialize"] {
        for recovery in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let resource = root.path().join("exclusive-resource");
            let mut flags = vec![format!("-DRESOURCE_PATH=\"{}\"", resource.display())];
            let plugins = root.path().join("plugins");
            let source = "tests/fixtures/compat/home_plugins/retained_lifecycle.c";
            compile(&plugins, "fixture", "1.0.0", source, &flags);
            let app = open(root.path()).await;
            let reload = app.reload_gate.lock().await;
            let original = app.management_plugins().await.remove(0).adapter;
            let accepted_item = app.publication.lock().await.loaded[0].config.clone();
            let behavior = if recovery { 4_u32 } else { 2_u32 };
            original
                .native
                .call(
                    CancellationToken::new(),
                    "fixture.behavior",
                    &behavior.to_ne_bytes(),
                )
                .await
                .unwrap();
            if failure == "load" {
                std::fs::write(
                    plugins.join(format!(
                        "fixture-v2.0.0.{}",
                        std::env::consts::DLL_EXTENSION
                    )),
                    b"not a library",
                )
                .unwrap();
            } else {
                flags.push(if failure == "register" {
                    "-DFAIL_REGISTER".into()
                } else {
                    "-DFAIL_INITIALIZE".into()
                });
                compile(&plugins, "fixture", "2.0.0", source, &flags);
            }
            let mut config = (*app.config.read().unwrap().clone()).clone();
            config.value["plugins"]["configs"]["fixture"]["store"] = json!({"version":"2.0.0"});
            app.publish(Arc::new(config)).await.unwrap();
            assert_eq!(counts(&original.native).await, [1, 1, 0, 0, 0]);
            assert!(original.is_active());
            let state = app.publication.lock().await;
            if recovery {
                assert_eq!(state.loaded.len(), 1);
                let restored = &state.loaded[0];
                assert_eq!(
                    restored.adapter.native.instance_id(),
                    original.native.instance_id()
                );
                assert!(restored.adapter.is_available());
                assert_eq!(restored.config, accepted_item);
                assert!(state.retired.is_empty());
                assert_eq!(app.management_plugins().await.len(), 1);
                assert_eq!(app.plugins.read().unwrap().len(), 1);
            } else {
                assert!(state.loaded.is_empty());
                assert_eq!(state.retired.len(), 1);
                assert!(state.retired[0].needs_recovery);
                assert_eq!(
                    state.retired[0].adapter.native.instance_id(),
                    original.native.instance_id()
                );
                assert!(!state.retired[0].adapter.is_available());
                assert!(app.management_plugins().await.is_empty());
                assert!(app.plugins.read().unwrap().is_empty());
            }
            assert!(resource.exists());
            drop(state);
            drop(reload);
            app.shutdown().await.unwrap();
            assert!(original.native.is_closed());
            assert!(!resource.exists());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_replacement_survives_a_later_invalid_sibling() {
    let root = tempfile::tempdir().unwrap();
    let resource = root.path().join("exclusive-resource");
    let flags = vec![format!("-DRESOURCE_PATH=\"{}\"", resource.display())];
    let plugins = root.path().join("plugins");
    let source = "tests/fixtures/compat/home_plugins/retained_lifecycle.c";
    compile(&plugins, "fixture", "1.0.0", source, &flags);
    let app = open(root.path()).await;
    let reload = app.reload_gate.lock().await;
    let original = app.management_plugins().await.remove(0).adapter;
    let accepted = app.config.read().unwrap().clone();
    compile(&plugins, "fixture", "2.0.0", source, &flags);
    std::fs::write(
        plugins.join(format!("broken-v1.0.0.{}", std::env::consts::DLL_EXTENSION)),
        b"not a library",
    )
    .unwrap();
    let mut config = (*accepted).clone();
    config.value["plugins"]["configs"]["fixture"]["store"] = json!({"version":"2.0.0"});
    config.value["plugins"]["configs"]["broken"] = json!({"enabled":true,"priority":-1});
    assert!(app.publish(Arc::new(config)).await.is_err());
    let replacement = app.management_plugins().await.remove(0).adapter;
    assert_ne!(
        replacement.native.instance_id(),
        original.native.instance_id()
    );
    assert!(replacement.is_available());
    assert!(!replacement.native.is_closed());
    assert_eq!(counts(&replacement.native).await, [0, 0, 0, 0, 0]);
    assert_eq!(counts(&original.native).await, [0, 1, 0, 0, 0]);
    assert!(original.is_active());
    assert!(!original.is_available());
    let state = app.publication.lock().await;
    assert_eq!(state.loaded.len(), 1);
    assert_eq!(
        state.loaded[0].adapter.native.instance_id(),
        replacement.native.instance_id()
    );
    assert_eq!(state.loaded[0].config["store"]["version"], "2.0.0");
    assert_eq!(state.retired.len(), 1);
    assert_eq!(
        state.retired[0].adapter.native.instance_id(),
        original.native.instance_id()
    );
    assert!(!state.retired[0].needs_recovery);
    assert_eq!(*state.loaded[0].services.config.snapshot(), accepted.value);
    assert_eq!(app.config.read().unwrap().value, accepted.value);
    assert!(resource.exists());
    drop(state);
    drop(reload);
    app.shutdown().await.unwrap();
    assert!(original.native.is_closed());
    assert!(replacement.native.is_closed());
    assert!(!resource.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_releases_usage_backpressure_for_recovery_only_plugins() {
    let root = tempfile::tempdir().unwrap();
    let resource = root.path().join("exclusive-resource");
    compile(
        &root.path().join("plugins"),
        "fixture",
        "1.0.0",
        "tests/fixtures/compat/home_plugins/retained_lifecycle.c",
        &[
            format!("-DRESOURCE_PATH=\"{}\"", resource.display()),
            "-DUSAGE_PLUGIN".into(),
        ],
    );
    let app = open(root.path()).await;
    let redis = Arc::new(crate::runtime::redis_output::RedisOutput::new(
        app.config.clone(),
        crate::http::legacy::ManagementAuth::new(
            crate::http::legacy::ManagementAuthConfig::default(),
        ),
        crate::runtime::usage_output::UsageOutput::default(),
    ));
    app.coordinator.set_usage_publisher(Some(Arc::new(
        crate::runtime::usage_publication::UsagePublication::new(
            redis,
            app.config.clone(),
            app.plugins.clone(),
        ),
    )));
    let reload = app.reload_gate.lock().await;
    let mut changed = (*app.config.read().unwrap().clone()).clone();
    changed.value["plugins"]["configs"]["fixture"]["mode"] = json!("changed");
    app.publish(Arc::new(changed)).await.unwrap();
    assert!(app.management_plugins().await.is_empty());
    assert!(app.publication.lock().await.retired[0].needs_recovery);
    let publisher = app.coordinator.usage_publisher().unwrap();
    for _ in 0..4096 {
        publisher
            .publish(
                crate::plugin::services::UsageRecord::default(),
                CancellationToken::new(),
            )
            .await;
    }
    app.tasks.spawn(async move {
        publisher
            .publish(
                crate::plugin::services::UsageRecord::default(),
                CancellationToken::new(),
            )
            .await;
        Ok(())
    });
    drop(reload);
    tokio::time::timeout(Duration::from_secs(5), app.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(!resource.exists());
}

#[path = "canceled_load_test.rs"]
mod canceled_load_tests;
