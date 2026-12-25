use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canceled_register_and_cleanup_waiters_fence_replacement_until_physical_shutdown() {
    staged_load_cleanup(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_register_finishes_physical_cleanup_before_rollback() {
    staged_load_cleanup(false).await;
}

async fn staged_load_cleanup(cancel_waiter: bool) {
    let root = tempfile::tempdir().unwrap();
    let plugins = root.path().join("plugins");
    let resource = root.path().join("exclusive-resource");
    let trace = root.path().join("replacement-shutdowns");
    let flags = vec![format!("-DRESOURCE_PATH=\"{}\"", resource.display())];
    let source = "tests/fixtures/compat/home_plugins/retained_lifecycle.c";
    compile(&plugins, "fixture", "1.0.0", source, &flags);
    let app = open(root.path()).await;
    let reload = app.reload_gate.lock().await;
    let original = app.management_plugins().await.remove(0).adapter;
    original
        .native
        .call(
            CancellationToken::new(),
            "fixture.behavior",
            &4_u32.to_ne_bytes(),
        )
        .await
        .unwrap();

    let (register, native_register) = std::os::unix::net::UnixStream::pair().unwrap();
    let (shutdown, native_shutdown) = std::os::unix::net::UnixStream::pair().unwrap();
    let mut gated_flags = flags.clone();
    gated_flags.extend([
        format!("-DREGISTER_GATE={}", native_register.as_raw_fd()),
        format!("-DSHUTDOWN_GATE={}", native_shutdown.as_raw_fd()),
        format!("-DSHUTDOWN_TRACE=\"{}\"", trace.display()),
    ]);
    if !cancel_waiter {
        gated_flags.push("-DFAIL_REGISTER".into());
    }
    compile(
        &plugins,
        "fixture",
        "2.0.0",
        "tests/fixtures/compat/home_plugins/canceled_load.c",
        &gated_flags,
    );
    register.set_nonblocking(true).unwrap();
    shutdown.set_nonblocking(true).unwrap();
    let mut register = tokio::net::UnixStream::from_std(register).unwrap();
    let mut shutdown = tokio::net::UnixStream::from_std(shutdown).unwrap();
    let mut config = (*app.config.read().unwrap().clone()).clone();
    config.value["plugins"]["configs"]["fixture"]["store"] = json!({"version":"2.0.0"});
    let pending = tokio::spawn({
        let app = app.clone();
        let config = Arc::new(config.clone());
        async move { app.publish(config).await }
    });
    assert_eq!(register.read_u8().await.unwrap(), b'B');
    drop(native_register);
    drop(native_shutdown);
    assert!(resource.exists());
    assert_eq!(counts(&original.native).await, [0, 1, 0, 0, 0]);

    if cancel_waiter {
        pending.abort();
        assert!(pending.await.unwrap_err().is_cancelled());
        let staged = app.publication.lock().await.pending_plugin_cleanup["fixture"].clone();
        assert!(
            staged.is_closed(),
            "logical shutdown must not wait for native register"
        );
        staged.shutdown();
        assert!(futures_util::poll!(Box::pin(staged.wait_shutdown())).is_pending());
        assert!(!trace.exists());

        let mut retry = Box::pin(app.publish(Arc::new(config.clone())));
        assert!(futures_util::poll!(&mut retry).is_pending());
        assert_eq!(counts(&original.native).await, [0, 1, 0, 0, 0]);
        drop(retry);
        assert!(
            app.publication
                .lock()
                .await
                .pending_plugin_cleanup
                .contains_key("fixture")
        );

        compile(&plugins, "fixture", "3.0.0", source, &flags);
        config.value["plugins"]["configs"]["fixture"]["store"] = json!({"version":"3.0.0"});
        let mut replacement = Box::pin(app.publish(Arc::new(config)));
        assert!(futures_util::poll!(&mut replacement).is_pending());
        register.write_all(b"R").await.unwrap();
        assert_eq!(shutdown.read_u8().await.unwrap(), b'S');
        assert!(resource.exists(), "ABI shutdown still owns the resource");
        assert!(futures_util::poll!(Box::pin(staged.wait_shutdown())).is_pending());
        assert!(futures_util::poll!(&mut replacement).is_pending());
        assert_eq!(counts(&original.native).await, [0, 1, 0, 0, 0]);
        shutdown.write_all(b"R").await.unwrap();
        staged.wait_shutdown().await;
        staged.shutdown();
        replacement.await.unwrap();
        let active = app.management_plugins().await.remove(0).adapter;
        assert_ne!(active.native.instance_id(), original.native.instance_id());
        assert_ne!(active.native.instance_id(), staged.instance_id());
        assert_eq!(counts(&active.native).await, [0, 0, 0, 0, 0]);
        assert_eq!(counts(&original.native).await, [0, 2, 0, 0, 0]);
        assert!(
            original.is_active(),
            "retired admitted execution remains active"
        );
    } else {
        register.write_all(b"R").await.unwrap();
        assert_eq!(shutdown.read_u8().await.unwrap(), b'S');
        assert!(resource.exists());
        assert_eq!(counts(&original.native).await, [0, 1, 0, 0, 0]);
        assert!(!pending.is_finished());
        shutdown.write_all(b"R").await.unwrap();
        pending.await.unwrap().unwrap();
        let restored = app.management_plugins().await.remove(0).adapter;
        assert_eq!(restored.native.instance_id(), original.native.instance_id());
        assert_eq!(counts(&original.native).await, [1, 1, 0, 0, 0]);
        assert!(restored.is_available());
    }
    assert!(
        app.publication
            .lock()
            .await
            .pending_plugin_cleanup
            .is_empty()
    );
    assert_eq!(std::fs::read(&trace).unwrap(), b"S");
    assert!(resource.exists());
    drop(reload);
    app.shutdown().await.unwrap();
    assert!(!resource.exists());
    assert_eq!(std::fs::read(&trace).unwrap(), b"S");
    assert_eq!(
        shutdown.read_u8().await.unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}
