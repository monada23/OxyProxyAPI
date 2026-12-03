use oxyproxy_api::plugin::{NativePlugin, PluginError};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio_util::sync::CancellationToken;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_allocator_callback_cancellation_and_resident_unload() {
    let directory = tempfile::tempdir().unwrap();
    let library_path: PathBuf = directory.path().join(if cfg!(target_os = "macos") {
        "native.dylib"
    } else if cfg!(windows) {
        "native.dll"
    } else {
        "native.so"
    });
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/plugin/native.c")
        .arg("-o")
        .arg(&library_path)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let callbacks = Arc::new(AtomicUsize::new(0));
    let observed = callbacks.clone();
    let plugin = NativePlugin::load(
        "native-test",
        &library_path,
        Arc::new(move |context, method, request| {
            assert_eq!(context.plugin_id.as_ref(), "native-test");
            assert_eq!(method, "host.log");
            observed.fetch_add(1, Ordering::Relaxed);
            Ok(request.to_vec())
        }),
    )
    .unwrap();
    let registration = plugin
        .register(CancellationToken::new(), b"plugins: []")
        .await
        .unwrap();
    assert_eq!(registration.schema_version, 11);
    let bytes = b"non-NUL terminated\0binary";
    assert_eq!(
        plugin
            .call(CancellationToken::new(), "executor.execute", bytes)
            .await
            .unwrap(),
        bytes
    );
    let response: Value = plugin
        .rpc(
            CancellationToken::new(),
            "fixture.callback",
            &json!({"ok":true,"result":{"callback":true}}),
        )
        .await
        .unwrap();
    assert_eq!(response, json!({"callback":true}));
    assert_eq!(callbacks.load(Ordering::Relaxed), 1);
    let freed: usize = plugin
        .rpc(CancellationToken::new(), "fixture.frees", &json!({}))
        .await
        .unwrap();
    assert_eq!(freed, 3);
    let token = CancellationToken::new();
    let task = {
        let plugin = plugin.clone();
        let token = token.clone();
        tokio::spawn(async move { plugin.call(token, "fixture.wait", b"{}").await.unwrap() })
    };
    token.cancel();
    let done: Value = serde_json::from_slice(&task.await.unwrap()).unwrap();
    assert_eq!(done["result"]["done"], true);
    let error = plugin
        .rpc::<Value>(
            CancellationToken::new(),
            "fixture.structured_error",
            &json!({}),
        )
        .await
        .unwrap_err();
    let PluginError::Rpc(error) = error else {
        panic!("structured RPC error lost");
    };
    assert_eq!(error.http_status, 429);
    assert_eq!(error.retry_after_seconds, Some(0));
    assert!(error.credential_scoped);
    let address = plugin
        .call(CancellationToken::new(), "fixture.late_address", b"")
        .await
        .unwrap();
    let address = usize::from_ne_bytes(address.try_into().unwrap());
    let late = unsafe { std::mem::transmute::<usize, unsafe extern "C" fn() -> i32>(address) };
    plugin.shutdown();
    assert!(matches!(
        plugin
            .call(CancellationToken::new(), "fixture.frees", b"{}")
            .await,
        Err(PluginError::Closed)
    ));
    drop(plugin);
    // This enters the actual mapped native image after logical unload.
    // The fixture returned its own function address before shutdown; calling it
    // now enters the same private image, not a fresh dlopen of the source file.
    assert_ne!(unsafe { late() }, 0);
    assert_eq!(callbacks.load(Ordering::Relaxed), 1);
}

include!("fixtures/plugin/stream_test.rs");

include!("fixtures/plugin/contexts_test.rs");
