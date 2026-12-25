#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_quota_shutdown_defers_abi_until_call_finishes_even_without_waiter() {
    use oxyproxy_api::plugin::adapters::PluginAdapter;
    use std::sync::{Mutex, mpsc};

    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(if cfg!(target_os = "macos") {
        "shutdown.dylib"
    } else if cfg!(windows) {
        "shutdown.dll"
    } else {
        "shutdown.so"
    });
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC", "-pthread"][..]
        } else {
            &["-shared", "-fPIC", "-pthread"][..]
        })
        .arg("tests/fixtures/plugin/native_shutdown.c")
        .arg("-o")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    for drop_waiter in [false, true] {
        let (entered, ready) = tokio::sync::oneshot::channel();
        let entered = Mutex::new(Some(entered));
        let (release, blocked) = mpsc::channel();
        let blocked = Mutex::new(blocked);
        let callbacks = Arc::new(AtomicUsize::new(0));
        let observed = callbacks.clone();
        let native = NativePlugin::load(
            "blocked-quota",
            &path,
            Arc::new(move |context, method, _| {
                assert_eq!(method, "host.log");
                observed.fetch_add(1, Ordering::Relaxed);
                entered
                    .lock()
                    .unwrap()
                    .take()
                    .unwrap()
                    .send(context.cancellation)
                    .unwrap();
                blocked.lock().unwrap().recv().unwrap();
                Ok(br#"{"ok":true,"result":{}}"#.to_vec())
            }),
        )
        .unwrap();
        let probes = native
            .call(CancellationToken::new(), "fixture.probes", b"{}")
            .await
            .unwrap();
        let probes: Vec<usize> = probes
            .chunks_exact(std::mem::size_of::<usize>())
            .map(|bytes| usize::from_ne_bytes(bytes.try_into().unwrap()))
            .collect();
        assert_eq!(probes.len(), 2);
        let shutdown_count =
            unsafe { std::mem::transmute::<usize, unsafe extern "C" fn() -> u32>(probes[0]) };
        let wait_shutdown =
            unsafe { std::mem::transmute::<usize, unsafe extern "C" fn() -> i32>(probes[1]) };
        let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
            .await
            .unwrap();
        let scope = native.open_callback(CancellationToken::new()).unwrap();
        let call = tokio::spawn({
            let adapter = adapter.clone();
            async move {
                adapter
                    .invoke(CancellationToken::new(), "quota.fetch", json!({}))
                    .await
            }
        });
        let cancellation = ready.await.unwrap();
        if drop_waiter {
            call.abort();
            cancellation.cancelled().await;
        }
        native.shutdown();
        native.shutdown();
        assert!(native.is_closed());
        assert!(cancellation.is_cancelled());
        assert_eq!(unsafe { shutdown_count() }, 0);
        assert!(matches!(
            native.open_callback(CancellationToken::new()),
            Err(PluginError::Closed)
        ));
        assert!(matches!(
            native
                .rpc_with_scope::<Value>(&scope, "quota.fetch", &json!({}))
                .await,
            Err(PluginError::Closed)
        ));
        assert!(matches!(
            adapter
                .invoke(CancellationToken::new(), "quota.fetch", json!({}))
                .await,
            Err(PluginError::Closed)
        ));
        release.send(()).unwrap();
        if drop_waiter {
            assert!(call.await.unwrap_err().is_cancelled());
        } else {
            assert_eq!(call.await.unwrap().unwrap(), json!({}));
        }
        let late_status = tokio::task::spawn_blocking(move || unsafe { wait_shutdown() })
            .await
            .unwrap();
        assert_ne!(late_status, 0);
        native.shutdown();
        assert_eq!(unsafe { shutdown_count() }, 1);
        assert_eq!(callbacks.load(Ordering::Relaxed), 1);
    }
}
