#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_concurrent_context_ids_and_private_instance_images() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(if cfg!(target_os = "macos") {
        "contexts.dylib"
    } else {
        "contexts.so"
    });
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/plugin/native.c")
        .arg("-o")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let (ready, mut observed) = tokio::sync::mpsc::unbounded_channel();
    let dispatcher = Arc::new(
        move |context: oxyproxy_api::plugin::HostCallContext, method: &str, body: &[u8]| {
            assert_eq!(method, "host.log");
            ready
                .send((
                    context.plugin_id.to_string(),
                    context.instance_id,
                    context.callback_id.clone(),
                ))
                .unwrap();
            Ok(body.to_vec())
        },
    );
    let first = NativePlugin::load("first", &path, dispatcher.clone()).unwrap();
    let second = NativePlugin::load("second", &path, dispatcher).unwrap();
    let a = first.open_callback(CancellationToken::new()).unwrap();
    let b = first.open_callback(CancellationToken::new()).unwrap();
    let c = second.open_callback(CancellationToken::new()).unwrap();
    let calls: Vec<_> = [(&first, &a), (&first, &b), (&second, &c)]
        .into_iter()
        .map(|(plugin, scope)| {
            let plugin = plugin.clone();
            let scope = scope.clone();
            tokio::spawn(async move {
                plugin
                    .rpc_with_scope::<Value>(&scope, "fixture.scoped_wait", &json!({}))
                    .await
                    .unwrap()
            })
        })
        .collect();
    let mut identities = Vec::new();
    for _ in 0..3 {
        identities.push(observed.recv().await.unwrap());
    }
    assert_eq!(
        identities.iter().filter(|(id, _, _)| id == "first").count(),
        2
    );
    assert_eq!(
        identities
            .iter()
            .filter(|(id, _, _)| id == "second")
            .count(),
        1
    );
    assert_ne!(first.instance_id(), second.instance_id());
    assert!(identities.iter().all(|(_, _, id)| id.is_some()));
    a.cancellation().cancel();
    assert!(!b.cancellation().is_cancelled());
    assert!(!c.cancellation().is_cancelled());
    b.cancellation().cancel();
    c.cancellation().cancel();
    for call in calls {
        assert_eq!(call.await.unwrap()["done"], true);
    }
    let foreign = second
        .rpc_with_scope::<Value>(&a, "fixture.callback", &json!({}))
        .await;
    assert!(foreign.is_err());
    first.shutdown();
    second.shutdown();
}
