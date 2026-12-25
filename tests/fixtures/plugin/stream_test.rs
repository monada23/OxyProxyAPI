#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_stream_bridge_has_backpressure_and_drop_cancellation() {
    use oxyproxy_api::plugin::stream::{StreamBridge, StreamRegistry};

    async fn callback_status(plugin: &NativePlugin, id: &Value) -> Value {
        let response = plugin
            .call(
                CancellationToken::new(),
                "fixture.context",
                &serde_json::to_vec(&json!({"host_callback_id":id})).unwrap(),
            )
            .await
            .unwrap();
        let mut envelope: Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(envelope["ok"], true);
        envelope["result"].take()
    }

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
    let (captured, mut contexts) = tokio::sync::mpsc::unbounded_channel();
    let registry = StreamRegistry::new();
    let bridge = StreamBridge::with_registry(
        tokio::runtime::Handle::current(),
        Arc::new(move |context, method, _| {
            if method == "fixture.capture" {
                captured.send(context).unwrap();
                Ok(br#"{"ok":true,"result":{}}"#.to_vec())
            } else {
                Err(format!("unexpected callback {method}"))
            }
        }),
        registry.clone(),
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
    let done = callback_status(&plugin, &complete.headers["callback-id"][0]).await;
    assert_eq!(done["done"], true);
    assert_eq!(done["reason"], "closed");
    drop(complete);
    plugin
        .call(token.clone(), "fixture.join", b"{}")
        .await
        .unwrap();

    let mut terminal = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        bridge.execute_stream(&plugin, token.clone(), json!({"Model":"terminal-fixture"})),
    )
    .await
    .unwrap()
    .unwrap();
    for _ in 0..16 {
        assert_eq!(terminal.recv().await.unwrap().unwrap(), "chunk");
    }
    let error = terminal.recv().await.unwrap().unwrap_err();
    assert_eq!(error.code, "transient_rate_limit");
    assert_eq!(error.message, "retry later");
    assert_eq!(error.http_status, 429);
    assert_eq!(error.retry_after_seconds, Some(3));
    assert!(terminal.recv().await.is_none());
    drop(terminal);

    let mut plain_terminal = bridge
        .execute_stream(
            &plugin,
            token.clone(),
            json!({"Model":"plain-terminal-fixture"}),
        )
        .await
        .unwrap();
    for _ in 0..16 {
        assert_eq!(plain_terminal.recv().await.unwrap().unwrap(), "chunk");
    }
    let error = plain_terminal.recv().await.unwrap().unwrap_err();
    assert_eq!(error.code, "");
    assert_eq!(error.message, " plain failure ");
    assert_eq!(error.http_status, 0);
    assert!(!error.retryable);
    drop(plain_terminal);

    let inline_cancel = CancellationToken::new();
    let mut inline = bridge
        .execute_stream(
            &plugin,
            inline_cancel.clone(),
            json!({"Model":"inline-fixture"}),
        )
        .await
        .unwrap();
    inline_cancel.cancel();
    assert_eq!(inline.recv().await.unwrap().unwrap(), "inline");
    assert!(inline.recv().await.is_none());
    drop(inline);

    let inline_error = bridge
        .execute_stream(
            &plugin,
            token.clone(),
            json!({"Model":"inline-error-fixture"}),
        )
        .await
        .err()
        .unwrap();
    assert!(inline_error.to_string().contains("Err"), "{inline_error}");
    assert!(
        bridge
            .execute_stream(
                &plugin,
                token.clone(),
                json!({"Model":"inline-invalid-fixture"}),
            )
            .await
            .is_err()
    );
    let mut null_chunks = bridge
        .execute_stream(
            &plugin,
            token.clone(),
            json!({"Model":"inline-null-fixture"}),
        )
        .await
        .unwrap();
    for _ in 0..2 {
        assert!(null_chunks.recv().await.unwrap().unwrap().is_empty());
    }
    assert!(null_chunks.recv().await.is_none());
    drop(null_chunks);

    for request in [
        b"null".as_slice(),
        b"{}",
        br#"{"stream_id":null,"error":null,"payload":123}"#,
    ] {
        let response = plugin
            .call(token.clone(), "fixture.close", request)
            .await
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&response).unwrap()["ok"],
            true
        );
    }
    for (request, message) in [
        (json!({}), "stream id is required"),
        (json!({"stream_id":"absent"}), "stream absent is not open"),
    ] {
        let error = plugin
            .rpc::<serde_json::Value>(token.clone(), "fixture.emit", &request)
            .await
            .unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }

    let idle_cancel = CancellationToken::new();
    let mut idle = bridge
        .execute_stream(
            &plugin,
            idle_cancel.clone(),
            json!({"Model":"idle-fixture"}),
        )
        .await
        .unwrap();
    let id = idle.headers["stream-id"][0].as_str().unwrap().to_owned();
    let done = callback_status(&plugin, &idle.headers["callback-id"][0]).await;
    assert_eq!(done["done"], false);
    let mut context = contexts.recv().await.unwrap();
    context.cancellation = CancellationToken::new();
    context.cancellation.cancel();
    let dispatcher = bridge.dispatcher();
    let canceled_id = id.clone();
    let error = tokio::task::spawn_blocking(move || {
        dispatcher(
            context,
            "host.stream.emit",
            &serde_json::to_vec(&json!({"stream_id":canceled_id})).unwrap(),
        )
    })
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error, "context canceled");

    let other_path = directory.path().join(if cfg!(target_os = "macos") {
        "other.dylib"
    } else if cfg!(windows) {
        "other.dll"
    } else {
        "other.so"
    });
    std::fs::copy(&path, &other_path).unwrap();
    let other_bridge = StreamBridge::with_registry(
        tokio::runtime::Handle::current(),
        Arc::new(|_, method, _| {
            assert_eq!(method, "fixture.capture");
            Ok(br#"{"ok":true,"result":{}}"#.to_vec())
        }),
        registry,
    );
    assert!(Arc::ptr_eq(&bridge.registry(), &other_bridge.registry()));
    let other = NativePlugin::load(
        "other-stream-fixture",
        &other_path,
        other_bridge.dispatcher(),
    )
    .unwrap();
    other
        .rpc::<Value>(
            token.clone(),
            "fixture.emit",
            &json!({"stream_id":id,"payload":"c2hhcmVk"}),
        )
        .await
        .unwrap();
    assert_eq!(idle.recv().await.unwrap().unwrap(), "shared");
    let mut other_stream = other_bridge
        .execute_stream(&other, token.clone(), json!({"Model":"idle-fixture"}))
        .await
        .unwrap();
    let other_id = other_stream.headers["stream-id"][0]
        .as_str()
        .unwrap()
        .to_owned();
    let number: u64 = id.parse().unwrap();
    assert_eq!(id, number.to_string());
    assert_eq!(other_id.parse::<u64>().unwrap(), number + 1);
    plugin
        .rpc::<Value>(
            token.clone(),
            "fixture.emit",
            &json!({
                "stream_id":other_id,
                "payload":"cGF5bG9hZA==",
                "error":"fallback",
                "error_detail":{
                    "code":" structured ",
                    "message":" stream failure ",
                    "http_status":429,
                    "retry_after_seconds":0,
                    "credential_scoped":true
                }
            }),
        )
        .await
        .unwrap();
    let chunk = other_stream.recv_chunk().await.unwrap();
    assert_eq!(chunk.payload, "payload");
    let error = chunk.error.unwrap();
    assert_eq!(error.code, "structured");
    assert_eq!(error.message, "stream failure");
    assert_eq!(error.http_status, 429);
    assert_eq!(error.retry_after_seconds, Some(0));
    assert!(error.credential_scoped);
    plugin
        .rpc::<Value>(
            token.clone(),
            "fixture.emit",
            &json!({"stream_id":other_id,"payload":"cGF5bG9hZA==","error":"consumer failure"}),
        )
        .await
        .unwrap();
    assert_eq!(
        other_stream.recv().await.unwrap().unwrap_err().message,
        "consumer failure"
    );
    plugin
        .rpc::<Value>(
            token.clone(),
            "fixture.close",
            &json!({"stream_id":other_id}),
        )
        .await
        .unwrap();
    assert!(other_stream.recv().await.is_none());
    let done = callback_status(&other, &other_stream.headers["callback-id"][0]).await;
    assert_eq!(done["reason"], "closed");
    other.shutdown();

    {
        let mut recv = std::pin::pin!(idle.recv());
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(recv.as_mut().poll(cx).is_pending()))
                .await
        );
        idle_cancel.cancel();
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(3), recv)
                .await
                .unwrap()
                .is_none()
        );
    }
    let error = plugin
        .rpc::<serde_json::Value>(token.clone(), "fixture.emit", &json!({"stream_id":id}))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains(&format!("stream {id} is not open")),
        "{error}"
    );
    assert!(idle.recv().await.is_none());
    drop(idle);

    let mut closed = bridge
        .execute_stream(&plugin, token.clone(), json!({"Model":"idle-fixture"}))
        .await
        .unwrap();
    contexts.recv().await.unwrap();
    let id = closed.headers["stream-id"][0].as_str().unwrap();
    plugin
        .rpc::<serde_json::Value>(
            token.clone(),
            "fixture.close",
            &json!({"stream_id":id,"error":null,"payload":123}),
        )
        .await
        .unwrap();
    let error = plugin
        .rpc::<serde_json::Value>(token.clone(), "fixture.emit", &json!({"stream_id":id}))
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains(&format!("stream {id} is not open")),
        "{error}"
    );
    assert!(closed.recv().await.is_none());
    let done = callback_status(&plugin, &closed.headers["callback-id"][0]).await;
    assert_eq!(done["reason"], "closed");
    plugin.shutdown();
}
