#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_stream_bridge_has_backpressure_and_drop_cancellation() {
    use oxyproxy_api::plugin::stream::StreamBridge;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(if cfg!(target_os = "macos") {
        "stream.dylib"
    } else if cfg!(windows) {
        "stream.dll"
    } else {
        "stream.so"
    });
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/plugin/native_stream.c")
        .arg("-o")
        .arg(&path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let bridge = StreamBridge::new(
        tokio::runtime::Handle::current(),
        Arc::new(|_, method, _| Err(format!("unexpected callback {method}"))),
    );
    let plugin = NativePlugin::load("stream-fixture", &path, bridge.dispatcher()).unwrap();
    let token = CancellationToken::new();
    let mut stream = bridge
        .execute_stream(
            &plugin,
            token.clone(),
            json!({"Model":"fixture","Stream":true}),
        )
        .await
        .unwrap();
    assert_eq!(stream.headers["Content-Type"][0], "text/event-stream");
    // Read more than the channel's capacity while native callbacks produce 128
    // chunks, then stop before EOF to exercise a blocked native sender.
    for _ in 0..32 {
        assert_eq!(stream.recv().await.unwrap().unwrap(), "chunk");
    }
    drop(stream);
    plugin
        .call(token.clone(), "fixture.join", b"{}")
        .await
        .unwrap();
    let mut complete = bridge
        .execute_stream(
            &plugin,
            token.clone(),
            json!({"Model":"fixture","Stream":true}),
        )
        .await
        .unwrap();
    for _ in 0..128 {
        assert_eq!(complete.recv().await.unwrap().unwrap(), "chunk");
    }
    assert!(complete.recv().await.is_none());
    drop(complete);
    plugin.call(token, "fixture.join", b"{}").await.unwrap();
    plugin.shutdown();
}
