mod stream_interception_tests {
    use std::{
        collections::BTreeMap,
        path::PathBuf,
        process::Command,
        sync::{Arc, Mutex},
    };

    use base64::{Engine, engine::general_purpose::STANDARD};
    use bytes::Bytes;
    use http::{HeaderMap, Method};
    use oxyproxy_api::{
        core::{ExecutionRequest, RequestContext, ScopeSnapshot},
        plugin::{
            AfterAuthCapture, HostCallContext, NativePlugin, RequestInterceptors,
            StreamInterception, adapters::PluginAdapter,
        },
    };
    use serde_json::{Value, json};
    use tokio_util::sync::CancellationToken;

    struct Fixture {
        _directory: tempfile::TempDir,
        path: PathBuf,
        observed: Arc<Mutex<Vec<(String, Value)>>>,
        loaded: Mutex<Vec<NativePlugin>>,
    }

    impl Fixture {
        fn new() -> Self {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join(if cfg!(target_os = "macos") {
                "interception.dylib"
            } else if cfg!(windows) {
                "interception.dll"
            } else {
                "interception.so"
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
            Self {
                _directory: directory,
                path,
                observed: Arc::new(Mutex::new(Vec::new())),
                loaded: Mutex::new(Vec::new()),
            }
        }

        async fn adapter(
            &self,
            id: &str,
            schema: u32,
            role: u32,
            capture: u32,
        ) -> Arc<PluginAdapter> {
            let observed = self.observed.clone();
            let native = NativePlugin::load(
                id,
                &self.path,
                Arc::new(move |context: HostCallContext, method: &str, body: &[u8]| {
                    assert_eq!(method, "host.log");
                    assert!(context.callback_id.is_some());
                    assert_eq!(
                        context.request_context.as_ref().unwrap().trace_id.as_ref(),
                        "trace"
                    );
                    let mut observed = observed.lock().unwrap();
                    assert!(observed.len() < 16, "test observations must be drained");
                    observed.push((
                        context.plugin_id.to_string(),
                        serde_json::from_slice(body).unwrap(),
                    ));
                    Ok(br#"{"ok":true,"result":null}"#.to_vec())
                }),
            )
            .unwrap();
            native
                .rpc::<Value>(
                    CancellationToken::new(),
                    "fixture.configure_stream",
                    &json!({"schema":schema,"role":role,"capture":capture}),
                )
                .await
                .unwrap();
            self.loaded.lock().unwrap().push(native.clone());
            let adapter = PluginAdapter::register(native, CancellationToken::new(), b"{}")
                .await
                .unwrap();
            assert_eq!(adapter.registration.schema_version, schema);
            adapter
        }

        fn take(&self) -> Vec<(String, Value)> {
            std::mem::take(&mut *self.observed.lock().unwrap())
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            for native in self.loaded.get_mut().unwrap() {
                native.shutdown();
            }
        }
    }

    fn context() -> Arc<RequestContext> {
        Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: Arc::from("trace"),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: ScopeSnapshot::default(),
            requested_model: Arc::from("client-model"),
            route: Arc::from("/original"),
            source_format: Arc::from("openai"),
            target_format: Arc::from("claude"),
            session_id: None,
            execution_session_id: None,
            parent_session_id: None,
            translation_hooks: None,
            caller_scope: Arc::from(""),
            client_key_hash: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
        })
    }

    fn request() -> ExecutionRequest {
        let mut headers = HeaderMap::new();
        headers.insert("x-remove", "old".parse().unwrap());
        headers.append("x-request", "one".parse().unwrap());
        headers.append("x-request", "two".parse().unwrap());
        ExecutionRequest {
            model: Arc::from("model"),
            payload: Bytes::from_static(b"same"),
            original_payload: Bytes::from_static(b"original"),
            source_format: Arc::from("openai"),
            response_format: Arc::from("responses"),
            stream: true,
            operation: Arc::from("generate"),
            method: Method::POST,
            path: Arc::from("/original"),
            headers,
            query: vec![],
            metadata: BTreeMap::from([
                ("request_id".into(), json!("stream-request")),
                ("nested".into(), json!({"snapshot":true})),
            ]),
            proxy_override: None,
        }
    }

    async fn unmodified_capture(context: &RequestContext) -> AfterAuthCapture {
        RequestInterceptors::default()
            .after_auth_with_capture(&mut request(), context, "claude", CancellationToken::new())
            .await
            .unwrap()
            .capture
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_stream_schemas_preserve_init_snapshots_and_encode_nil_fields_as_null() {
        let fixture = Fixture::new();
        for schema in [2, 3, 4, 5, 11] {
            let adapter = fixture
                .adapter(&format!("schema-{schema}"), schema, 0, 3)
                .await;
            let chain = RequestInterceptors::new(Arc::from([adapter]));
            let context = context();
            let mut candidate = request();
            let captured = chain
                .after_auth_with_capture(
                    &mut candidate,
                    &context,
                    "claude",
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert!(captured.termination.is_none());
            let capture = captured.capture.unwrap();
            assert!(capture.original_request_replaced);
            assert_eq!(capture.original_request, "replaced");
            assert_eq!(candidate.original_payload, "replaced");
            let after_auth = fixture.take();
            assert_eq!(after_auth.len(), 1);
            assert_eq!(after_auth[0].1["Body"], STANDARD.encode(b"same"));

            candidate.payload = Bytes::from_static(b"prepared-and-translated");
            candidate.headers.clear();
            candidate
                .metadata
                .insert("nested".into(), json!({"snapshot":false}));
            let mut stream =
                StreamInterception::new(chain, capture, context.clone(), HeaderMap::new());
            stream.record_delivered(Bytes::from_static(b"prior"));
            assert!(
                stream
                    .payload(Bytes::new(), CancellationToken::new())
                    .await
                    .is_none()
            );
            assert!(fixture.take().is_empty());
            let output = stream
                .payload(Bytes::from_static(b"payload"), CancellationToken::new())
                .await
                .unwrap();
            assert_eq!(output, "payload");
            let calls = fixture.take();
            assert_eq!(calls.len(), 2);
            let init = &calls[0].1;
            let payload = &calls[1].1;
            assert_eq!(init["ChunkIndex"], -1);
            assert_eq!(payload["ChunkIndex"], 0);
            for input in [init, payload] {
                assert_eq!(input["RequestID"], "stream-request");
                assert_eq!(input["SourceFormat"], "responses");
                assert_eq!(input["Model"], "model");
                assert_eq!(input["RequestedModel"], "client-model");
                assert_eq!(input["RequestHeaders"]["X-Request"], json!(["one", "two"]));
                assert_eq!(input["Metadata"]["nested"], json!({"snapshot":true}));
            }
            assert_eq!(init["OriginalRequest"], STANDARD.encode(b"replaced"));
            assert_eq!(init["RequestBody"], STANDARD.encode(b"replaced"));
            assert_eq!(init.get("Body"), Some(&Value::Null));
            assert_eq!(
                init["HistoryChunks"],
                if schema < 5 {
                    json!([STANDARD.encode(b"prior")])
                } else {
                    Value::Null
                }
            );
            for field in ["OriginalRequest", "RequestBody"] {
                assert_eq!(
                    payload.get(field),
                    Some(&if schema < 3 {
                        json!(STANDARD.encode(b"replaced"))
                    } else {
                        Value::Null
                    })
                );
            }
            assert_eq!(
                payload.get("HistoryChunks"),
                Some(&if schema < 5 {
                    json!([STANDARD.encode(b"prior")])
                } else {
                    Value::Null
                })
            );
            assert_eq!(payload["Body"], STANDARD.encode(b"payload"));
            stream.finish(CancellationToken::new()).await;
            assert!(fixture.take().is_empty());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_after_auth_capture_distinguishes_equal_replacement_and_noop_edits() {
        use http_body_util::BodyExt;
        let fixture = Fixture::new();
        let context = context();
        for (mode, expected, replaced) in [
            (1, b"same".as_slice(), false),
            (2, b"same".as_slice(), true),
            (3, b"replaced".as_slice(), true),
            (4, br#"{"x":1}"#.as_slice(), false),
            (5, b"same".as_slice(), true),
            (6, br#"{"x":11}"#.as_slice(), true),
            (8, br#"{"x":11}"#.as_slice(), true),
            (9, br#"{"x":11}"#.as_slice(), false),
        ] {
            let adapter = fixture
                .adapter(&format!("capture-{mode}"), 11, 0, mode)
                .await;
            let chain = RequestInterceptors::new(Arc::from([adapter]));
            let mut candidate = request();
            match mode {
                4 => candidate.payload = Bytes::from_static(br#"{"x":1}"#),
                6 | 8 | 9 => candidate.payload = Bytes::from_static(br#"{"x":11}"#),
                _ => {}
            }
            let result = chain
                .after_auth_with_capture(
                    &mut candidate,
                    &context,
                    "claude",
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            assert!(result.termination.is_none());
            let capture = result.capture.unwrap();
            assert_eq!(capture.request.payload, expected);
            assert_eq!(capture.original_request_replaced, replaced);
            assert_eq!(
                capture.original_request.as_ref(),
                if replaced { expected } else { b"original" }
            );
            assert_eq!(
                candidate.original_payload.as_ref(),
                if replaced { expected } else { b"original" }
            );
            assert_eq!(capture.request.original_payload, candidate.original_payload);
            assert_eq!(candidate.payload, expected);
            if matches!(mode, 2 | 5) {
                assert_eq!(capture.request.path.as_ref(), "/captured");
                assert_eq!(capture.request.metadata["request_path"], "/captured");
                if mode == 2 {
                    assert!(!capture.request.headers.contains_key("x-remove"));
                } else {
                    assert_eq!(capture.request.headers["x-remove"], "old");
                }
                assert_eq!(
                    capture
                        .request
                        .headers
                        .get_all("x-captured")
                        .iter()
                        .map(|value| value.to_str().unwrap())
                        .collect::<Vec<_>>(),
                    ["one", "two"]
                );
            }
            assert_eq!(
                fixture.take().len(),
                if matches!(mode, 8 | 9) { 0 } else { 1 }
            );
        }
        let terminating = fixture.adapter("termination-null", 11, 0, 7).await;
        let chain = RequestInterceptors::new(Arc::from([terminating]));
        let mut candidate = request();
        let terminal = chain
            .after_auth(&mut candidate, &context, "claude", CancellationToken::new())
            .await
            .unwrap()
            .unwrap();
        assert!(terminal.credential_scoped);
        assert_eq!(candidate.payload, b"replaced".as_slice());
        assert_eq!(candidate.original_payload, "replaced");
        assert_eq!(candidate.path.as_ref(), "/terminated");
        assert_eq!(candidate.metadata["request_path"], "/terminated");
        assert_eq!(candidate.headers["x-remove"], "old");
        assert_eq!(candidate.headers["x-captured"], "one");
        assert_eq!(terminal.response.status, http::StatusCode::CONFLICT);
        assert_eq!(terminal.response.headers["x-terminated"], "yes");
        assert_eq!(
            terminal.response.body.collect().await.unwrap().to_bytes(),
            "stop"
        );
        assert_eq!(fixture.take().len(), 1);
        let terminal = fixture.adapter("termination", 11, 0, 0).await;
        let result = RequestInterceptors::new(Arc::from([terminal]))
            .after_auth_with_capture(&mut request(), &context, "claude", CancellationToken::new())
            .await
            .unwrap();
        assert!(result.termination.unwrap().credential_scoped);
        assert!(result.capture.is_none());
        assert!(fixture.take().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_stream_chain_orders_replacements_clears_drops_and_delivery_history() {
        let fixture = Fixture::new();
        let first = fixture.adapter("first", 2, 1, 1).await;
        let failed = fixture.adapter("failed", 11, 3, 1).await;
        let malformed = fixture.adapter("malformed", 3, 4, 1).await;
        let initiator = fixture.adapter("initiator", 2, 1, 1).await;
        let closed = fixture.adapter("closed", 2, 1, 1).await;
        let last = fixture.adapter("last", 2, 2, 1).await;
        closed.native.shutdown();
        let chain = RequestInterceptors::new(Arc::from([
            closed, first, failed, malformed, initiator, last,
        ]))
        .except(" initiator ");
        let context = context();
        let capture = unmodified_capture(&context).await;
        let mut headers = HeaderMap::new();
        for name in ["x-remove", "x-empty", "x-null", "x-list", "x-keep"] {
            headers.insert(name, "old".parse().unwrap());
        }
        let mut stream = StreamInterception::new(chain, capture, context, headers);
        let output = stream
            .payload(Bytes::from_static(b"first"), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(output, "final");
        assert_eq!(stream.headers()["x-step"], "two");
        assert_eq!(stream.headers()["x-keep"], "old");
        for name in ["x-remove", "x-empty", "x-null"] {
            assert!(!stream.headers().contains_key(name));
        }
        assert_eq!(
            stream
                .headers()
                .get_all("x-list")
                .iter()
                .map(|value| value.to_str().unwrap())
                .collect::<Vec<_>>(),
            ["one", "two"]
        );
        assert!(stream.history().is_empty(), "probing is not delivery");
        let calls = fixture.take();
        assert_eq!(
            calls
                .iter()
                .map(|(id, call)| (id.as_str(), call["ChunkIndex"].as_i64().unwrap()))
                .collect::<Vec<_>>(),
            [
                ("first", -1),
                ("first", 0),
                ("failed", 0),
                ("malformed", 0),
                ("last", 0)
            ]
        );
        let last = &calls.last().unwrap().1;
        assert_eq!(last["Body"], STANDARD.encode(b"rewritten"));
        assert_eq!(last["ResponseHeaders"]["X-Step"], json!(["one"]));
        assert_eq!(last["ResponseHeaders"]["X-List"], json!(["one", "two"]));
        assert_eq!(last.get("HistoryChunks"), Some(&Value::Null));
        stream.record_delivered(output);
        assert!(
            stream
                .payload(Bytes::from_static(b"drop"), CancellationToken::new())
                .await
                .is_none()
        );
        assert_eq!(stream.headers()["x-dropped"], "yes");
        assert_eq!(stream.history().len(), 1);
        let dropped = fixture.take();
        assert_eq!(dropped.len(), 1);
        assert_eq!(dropped[0].0, "first");
        assert_eq!(dropped[0].1["ChunkIndex"], 1);
        assert!(
            stream
                .payload(Bytes::new(), CancellationToken::new())
                .await
                .is_none()
        );
        assert!(fixture.take().is_empty());
        let output = stream
            .payload(Bytes::from_static(b"keep"), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(output, "keep", "empty plugin body must not clear payload");
        let calls = fixture.take();
        assert_eq!(calls.len(), 4);
        for (id, input) in calls {
            assert_eq!(input["ChunkIndex"], 2);
            assert_eq!(input["ResponseHeaders"]["X-Dropped"], json!(["yes"]));
            assert_eq!(
                input.get("HistoryChunks"),
                Some(&if id == "failed" {
                    Value::Null
                } else {
                    json!([STANDARD.encode(b"final")])
                })
            );
        }
        stream.finish(CancellationToken::new()).await;
        assert!(fixture.take().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_stream_history_is_bounded_by_count_and_bytes_with_oldest_eviction() {
        let fixture = Fixture::new();
        let adapter = fixture.adapter("history", 2, 0, 1).await;
        let context = context();
        let mut stream = StreamInterception::new(
            RequestInterceptors::new(Arc::from([adapter])),
            unmodified_capture(&context).await,
            context,
            HeaderMap::new(),
        );
        for index in 0..70 {
            let output = stream
                .payload(Bytes::from(index.to_string()), CancellationToken::new())
                .await
                .unwrap();
            stream.record_delivered(output);
            fixture.take();
            assert!(stream.history().len() <= 64);
        }
        stream
            .payload(Bytes::from_static(b"probe"), CancellationToken::new())
            .await
            .unwrap();
        let calls = fixture.take();
        let history = calls[0].1["HistoryChunks"].as_array().unwrap();
        assert_eq!(history.len(), 64);
        assert_eq!(history.first().unwrap(), &json!(STANDARD.encode(b"6")));
        assert_eq!(history.last().unwrap(), &json!(STANDARD.encode(b"69")));
        for byte in [0, 255] {
            stream.record_delivered(Bytes::from(vec![byte; 512 * 1024]));
        }
        assert_eq!(stream.history().len(), 2);
        assert_eq!(stream.history().byte_len(), 1024 * 1024);
        stream.record_delivered(Bytes::from_static(b"z"));
        assert_eq!(stream.history().len(), 2);
        assert_eq!(stream.history().byte_len(), 512 * 1024 + 1);
        stream
            .payload(Bytes::from_static(b"probe"), CancellationToken::new())
            .await
            .unwrap();
        let calls = fixture.take();
        let history = calls[0].1["HistoryChunks"].as_array().unwrap();
        assert_eq!(history.len(), 2);
        let binary = STANDARD.decode(history[0].as_str().unwrap()).unwrap();
        assert_eq!(binary.len(), 512 * 1024);
        assert!(binary.iter().all(|byte| *byte == 255));
        assert_eq!(history[1], STANDARD.encode(b"z"));
        stream.record_delivered(Bytes::from(vec![1; 1024 * 1024 + 1]));
        stream.record_delivered(Bytes::new());
        assert!(stream.history().is_empty());
        assert_eq!(stream.history().byte_len(), 0);
        stream
            .payload(Bytes::from_static(b"probe"), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(fixture.take()[0].1.get("HistoryChunks"), Some(&Value::Null));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_stream_header_init_waits_for_nonempty_payload_or_clean_eof() {
        let fixture = Fixture::new();
        let adapter = fixture.adapter("eof", 11, 1, 1).await;
        let chain = RequestInterceptors::new(Arc::from([adapter]));
        let context = context();
        let capture = unmodified_capture(&context).await;
        let mut error_before_payload = StreamInterception::new(
            chain.clone(),
            capture.clone(),
            context.clone(),
            HeaderMap::new(),
        );
        assert!(
            error_before_payload
                .payload(Bytes::new(), CancellationToken::new())
                .await
                .is_none()
        );
        // A failed source is dropped, not finished: no eager direct-plugin initialization here.
        drop(error_before_payload);
        assert!(fixture.take().is_empty());
        let mut empty = StreamInterception::new(chain, capture, context, HeaderMap::new());
        empty.finish(CancellationToken::new()).await;
        empty.finish(CancellationToken::new()).await;
        let calls = fixture.take();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].1["ChunkIndex"], -1);
        assert_eq!(calls[0].1.get("Body"), Some(&Value::Null));
        assert_eq!(calls[0].1.get("HistoryChunks"), Some(&Value::Null));
        assert_eq!(calls[0].1["OriginalRequest"], STANDARD.encode(b"original"));
        assert_eq!(calls[0].1["RequestBody"], STANDARD.encode(b"same"));
        assert_eq!(empty.headers().get_all("x-list").iter().count(), 2);
        assert!(empty.history().is_empty());
    }
}
