#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_translation_hooks_use_schema11_payloads_and_skip_only_origin() {
    use bytes::Bytes;
    use oxyproxy_api::plugin::{TranslationHooks, TranslationInput, adapters::PluginAdapter};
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
    let observed = Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let captured = observed.clone();
    let native = NativePlugin::load(
        "translation",
        &path,
        Arc::new(move |_, method, body| {
            assert_eq!(method, "host.log");
            captured
                .lock()
                .unwrap()
                .push(serde_json::from_slice(body).unwrap());
            Ok(b"{\"ok\":true,\"result\":null}".to_vec())
        }),
    )
    .unwrap();
    native
        .rpc::<Value>(
            CancellationToken::new(),
            "fixture.configure_stream",
            &json!({"capture":12}),
        )
        .await
        .unwrap();
    let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}")
        .await
        .unwrap();
    let hooks = TranslationHooks::new(Arc::from([adapter]));
    assert!(hooks.has_response_translator());
    assert!(hooks.has_response_hooks());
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
    assert!(!excluded.has_response_translator());
    assert!(!excluded.has_response_hooks());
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

    use base64::{Engine, engine::general_purpose::STANDARD};
    use oxyproxy_api::{
        registry::{ModelInfo, ThinkingSupport},
        translate::common::{
            summary::SummaryConfig,
            thinking_pipeline::{self, ThinkingInput},
        },
    };
    let model = ModelInfo {
        id: "model".into(),
        ..Default::default()
    };
    let input = |model_name| ThinkingInput {
        model: model_name,
        source_format: "openai",
        target_format: "gemini",
        provider: " FIXTURE-THINKING ",
        model_info: Some(&model),
        source: None,
        summary: SummaryConfig::default(),
        configuration_updates_changed: false,
    };
    let initial = json!({"reasoning_effort":"low","sentinel":"original"});
    for (name, expected) in [
        (
            "model(high)",
            json!({"Mode":"level","Budget":0,"Level":"high"}),
        ),
        (
            "model(2048)",
            json!({"Mode":"budget","Budget":2048,"Level":""}),
        ),
        ("model(auto)", json!({"Mode":"auto","Budget":-1,"Level":""})),
        ("model(none)", json!({"Mode":"none","Budget":0,"Level":""})),
    ] {
        let mut body = initial.clone();
        thinking_pipeline::apply_with_plugins(
            &mut body,
            input(name),
            Some(&hooks),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(body, json!({"plugin_applied":true}));
        let calls = observed.lock().unwrap();
        let call = calls.last().unwrap();
        assert_eq!(call["Provider"], "fixture-thinking");
        assert_eq!(call["Config"], expected);
        assert_eq!(call["Model"]["ID"], "model");
        assert_eq!(call["Model"]["UserDefined"], false);
        assert_eq!(call["Model"]["Thinking"], Value::Null);
        let raw = STANDARD.decode(call["Body"].as_str().unwrap()).unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&raw).unwrap(), initial);
    }
    let hybrid = ModelInfo {
        thinking: Some(ThinkingSupport {
            min: 1024,
            max: 8192,
            levels: vec!["low".into(), "high".into()],
            ..Default::default()
        }),
        ..model.clone()
    };
    let mut body = initial.clone();
    thinking_pipeline::apply_with_plugins(
        &mut body,
        ThinkingInput {
            target_format: "openai",
            model_info: Some(&hybrid),
            ..input("model(2048)")
        },
        Some(&hooks),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        observed.lock().unwrap().last().unwrap()["Config"],
        json!({"Mode":"budget","Budget":2048,"Level":""})
    );
    for mode in [20, 21, 22] {
        native
            .rpc::<Value>(
                CancellationToken::new(),
                "fixture.configure_stream",
                &json!({"capture":mode}),
            )
            .await
            .unwrap();
        let mut body = initial.clone();
        thinking_pipeline::apply_with_plugins(
            &mut body,
            input("model(high)"),
            Some(&hooks),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        assert_eq!(body, initial);
    }
    let identifiers: usize = native
        .rpc(
            CancellationToken::new(),
            "fixture.thinking_identifiers",
            &json!({}),
        )
        .await
        .unwrap();
    assert_eq!(
        identifiers, 1,
        "thinking identifiers must not be called during execution"
    );
    native
        .rpc::<Value>(
            CancellationToken::new(),
            "fixture.configure_stream",
            &json!({"capture":12}),
        )
        .await
        .unwrap();
    let mut body = json!({});
    thinking_pipeline::apply_with_plugins(
        &mut body,
        ThinkingInput {
            target_format: "unknown-target",
            ..input("model(high)")
        },
        Some(&excluded),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(body, json!({"plugin_applied":true}));
    assert_eq!(
        observed.lock().unwrap().last().unwrap()["Config"],
        json!({"Mode":"level","Budget":0,"Level":"high"})
    );
    native.shutdown();
}
