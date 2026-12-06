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
include!("fixtures/plugin/translation_test.rs");
include!("fixtures/plugin/services_test.rs");
include!("fixtures/plugin/interception_test.rs");

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_request_chain_patches_omits_merges_terminates_and_completes() {
    use bytes::Bytes;
    use http_body_util::BodyExt;
    use oxyproxy_api::{
        core::{ExecutionRequest, RequestContext, ScopeSnapshot},
        plugin::{
            CompletionOutcome, RequestCompletion, RequestInterceptors, adapters::PluginAdapter,
        },
    };
    use std::{collections::BTreeMap, sync::Arc};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(if cfg!(target_os = "macos") {
        "interceptor.dylib"
    } else if cfg!(windows) {
        "interceptor.dll"
    } else {
        "interceptor.so"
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
    let native = NativePlugin::load(
        "chain",
        &path,
        Arc::new(|_, _, _| Err("unexpected host call".into())),
    )
    .unwrap();
    let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
        .await
        .unwrap();
    let chain = RequestInterceptors::new(Arc::from([adapter]));
    let context = RequestContext {
        request_id: uuid::Uuid::new_v4(),
        trace_id: Arc::from("trace"),
        access: Default::default(),
        client_metadata: Default::default(),
        scope: ScopeSnapshot::default(),
        requested_model: Arc::from("model"),
        route: Arc::from("/original"),
        source_format: Arc::from("openai"),
        target_format: Arc::from("claude"),
        session_id: None,
        execution_session_id: None,
        parent_session_id: None,
        translation_hooks: None,
        caller_scope: Arc::from(""),
        client_key_hash: None,
        request_capture: None,
    };
    let mut request = ExecutionRequest {
        model: Arc::from("model"),
        payload: Bytes::from_static(br#"{"x":1}"#),
        original_payload: Bytes::from_static(br#"{"x":1}"#),
        source_format: Arc::from("openai"),
        response_format: Arc::from("openai"),
        stream: false,
        operation: Arc::from("generate"),
        method: http::Method::POST,
        path: Arc::from("/original"),
        headers: http::HeaderMap::new(),
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: None,
    };
    request.headers.insert("x-remove", "old".parse().unwrap());
    assert!(
        chain
            .except("chain")
            .before_auth(&mut request, &context, CancellationToken::new())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(request.payload, br#"{"x":1}"#.as_slice());
    assert!(
        chain
            .before_auth(&mut request, &context, CancellationToken::new())
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(request.payload, br#"{"x":3}"#.as_slice());
    assert_eq!(request.original_payload, br#"{"x":1}"#.as_slice());
    assert_eq!(request.path.as_ref(), "/changed");
    assert!(!request.headers.contains_key("x-remove"));
    assert_eq!(request.headers.get_all("x-chain").iter().count(), 2);
    let terminal = chain
        .after_auth(&mut request, &context, "claude", CancellationToken::new())
        .await
        .unwrap()
        .unwrap();
    assert!(terminal.credential_scoped);
    assert_eq!(terminal.response.status, 409);
    assert_eq!(
        terminal.response.body.collect().await.unwrap().to_bytes(),
        "stop"
    );
    let now = chrono::Utc::now();
    chain
        .complete(RequestCompletion {
            request_id: context.request_id.to_string(),
            trace_id: "trace".into(),
            source_format: "openai".into(),
            model: "model".into(),
            requested_model: "model".into(),
            stream: false,
            outcome: CompletionOutcome::Rejected,
            status_code: 409,
            error: String::new(),
            started_at: now,
            completed_at: now,
            metadata: BTreeMap::new(),
        })
        .await;
    assert_eq!(
        native
            .rpc::<usize>(CancellationToken::new(), "fixture.completed", &json!({}))
            .await
            .unwrap(),
        1
    );
    native.shutdown();
}
