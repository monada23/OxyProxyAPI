#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_translation_hooks_use_schema11_payloads_and_skip_only_origin() {
    use bytes::Bytes;
    use oxyproxy_api::plugin::{
        TranslationHooks, TranslationInput, adapters::PluginAdapter,
    };
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(if cfg!(target_os = "macos") {
        "translation.dylib"
    } else if cfg!(windows) {
        "translation.dll"
    } else {
        "translation.so"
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
        "translation",
        &path,
        Arc::new(|_, _, _| Err("unexpected host call".into())),
    )
    .unwrap();
    let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
        .await
        .unwrap();
    let hooks = TranslationHooks::new(Arc::from([adapter]));
    let input = |body: &'static [u8]| TranslationInput {
        from: "openai",
        to: "claude",
        model: "model",
        original_request: b"original",
        request: b"translated",
        body: Bytes::from_static(body),
        stream: true,
    };

    assert_eq!(
        hooks
            .normalize_request(input(b"input"), CancellationToken::new())
            .await,
        Bytes::from_static(b"one")
    );
    assert_eq!(
        hooks
            .translate_request(input(b"input"), CancellationToken::new())
            .await
            .unwrap(),
        Bytes::from_static(b"two")
    );
    assert_eq!(
        hooks
            .normalize_response_before(input(b"input"), CancellationToken::new())
            .await,
        Bytes::from_static(b"three")
    );
    assert_eq!(
        hooks
            .translate_response(input(b"input"), CancellationToken::new())
            .await
            .unwrap(),
        Bytes::from_static(b"four")
    );
    assert_eq!(
        hooks
            .normalize_response_after(input(b"input"), CancellationToken::new())
            .await,
        Bytes::from_static(b"five")
    );

    let same_format = TranslationInput {
        to: "openai",
        ..input(b"input")
    };
    assert_eq!(
        hooks
            .normalize_request(same_format, CancellationToken::new())
            .await,
        Bytes::from_static(b"one")
    );
    let excluded = hooks.except("translation");
    assert_eq!(
        excluded
            .normalize_request(input(b"input"), CancellationToken::new())
            .await,
        Bytes::from_static(b"input")
    );
    assert!(
        excluded
            .translate_request(input(b"input"), CancellationToken::new())
            .await
            .is_none()
    );
    native.shutdown();
}
