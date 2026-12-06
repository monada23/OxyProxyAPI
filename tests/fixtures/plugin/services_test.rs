mod concrete_services {
    use super::*;
    use axum::body::Body;
    use bytes::Bytes;
    use http::{HeaderMap, StatusCode};
    use oxyproxy_api::{
        core::{
            ExecutionRequest, ExecutionResponse, PreparedRequest, RequestContext, ScopeSnapshot,
        },
        plugin::{
            ConfigService, ExecutionFuture, HostServices, ScopedExecutor, kv::KvService,
            stream::StreamBridge,
        },
        registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
        runtime::{
            backends::{Authority, LocalStore},
            credentials::Credentials,
            kv::{BoltStore, SetOptions},
        },
        scheduler::{Scheduler, SchedulerConfig},
        transport::{Transport, TransportConfig},
    };
    use std::{
        collections::{BTreeMap, HashSet},
        sync::Mutex,
    };

    struct Executor(Mutex<Vec<(String, String)>>);
    impl ScopedExecutor for Executor {
        fn execute(
            &self,
            request: ExecutionRequest,
            context: Arc<RequestContext>,
            cancel: CancellationToken,
        ) -> ExecutionFuture<'_> {
            Box::pin(async move {
                assert!(!cancel.is_cancelled());
                assert_eq!(request.metadata["skip_interceptor_plugin_id"], "services");
                assert_eq!(request.metadata["skip_router_plugin_id"], "services");
                self.0
                    .lock()
                    .unwrap()
                    .push((request.model.to_string(), context.caller_scope.to_string()));
                Ok(ExecutionResponse {
                    status: StatusCode::CREATED,
                    headers: HeaderMap::new(),
                    body: Body::from(request.payload),
                    incomplete: false,
                    metadata: BTreeMap::new(),
                })
            })
        }
        fn count_tokens(
            &self,
            request: ExecutionRequest,
            context: Arc<RequestContext>,
            cancel: CancellationToken,
        ) -> ExecutionFuture<'_> {
            self.execute(request, context, cancel)
        }
        fn http_request(
            &self,
            request: PreparedRequest,
            _context: Arc<RequestContext>,
            _cancel: CancellationToken,
        ) -> ExecutionFuture<'_> {
            Box::pin(async move {
                Ok(ExecutionResponse {
                    status: StatusCode::OK,
                    headers: request.headers,
                    body: Body::from(request.body),
                    incomplete: false,
                    metadata: BTreeMap::new(),
                })
            })
        }
    }
    async fn callback(
        plugin: &NativePlugin,
        scope: &oxyproxy_api::plugin::CallbackScope,
        method: &str,
        mut request: Value,
    ) -> Result<Value, PluginError> {
        request["host_method"] = json!(method);
        plugin
            .rpc_with_scope(scope, "fixture.host_call", &request)
            .await
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn native_concrete_callbacks_scope_stream_operation_and_unload() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(if cfg!(target_os = "macos") {
            "services.dylib"
        } else if cfg!(windows) {
            "services.dll"
        } else {
            "services.so"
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
        let auth_dir = directory.path().join("auths");
        let authority = Arc::new(Authority::Local(
            LocalStore::open(auth_dir.clone(), directory.path().join("config.yaml")).unwrap(),
        ));
        let credentials = Arc::new(Credentials::open_with_authority(authority.clone()).unwrap());
        credentials
            .save_authoritative(
                "one.json",
                &json!({"type":"claude","access_token":"private-one","email":"one@example.test"}),
            )
            .await
            .unwrap();
        credentials
            .save_authoritative(
                "two.json",
                &json!({"type":"claude","access_token":"private-two"}),
            )
            .await
            .unwrap();
        let snapshot = credentials.snapshot();
        assert_eq!(snapshot.len(), 2);
        let one = snapshot
            .iter()
            .find(|auth| auth.file_name.as_ref() == "one.json")
            .unwrap()
            .clone();
        let two = snapshot
            .iter()
            .find(|auth| auth.file_name.as_ref() == "two.json")
            .unwrap()
            .clone();
        let registry = Arc::new(ModelRegistry::default());
        registry.register(
            one.id.clone(),
            one.provider.clone(),
            Arc::from([Arc::new(ModelInfo {
                id: Arc::from("model"),
                ..Default::default()
            })]),
        );
        let executor = Arc::new(Executor(Mutex::new(Vec::new())));
        let services = HostServices::new(
            credentials.clone(),
            registry,
            Arc::new(Catalogs::embedded().unwrap()),
            Arc::new(Scheduler::new(SchedulerConfig::default())),
            KvService::Local(Arc::new(
                BoltStore::open(&directory.path().join("kv.db")).unwrap(),
            )),
            ConfigService::new(Arc::new(json!({})), authority),
            executor.clone(),
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
            tokio::runtime::Handle::current(),
        );
        let bridge = StreamBridge::new(tokio::runtime::Handle::current(), services.dispatcher());
        let native = NativePlugin::load("services", &path, bridge.dispatcher()).unwrap();
        native.bind_services(&services);
        let foreign = NativePlugin::load("services", &path, bridge.dispatcher()).unwrap();
        foreign.bind_services(&services);
        let mut scope_snapshot = ScopeSnapshot::default();
        scope_snapshot.credentials = Some(Arc::new(HashSet::from([one.id.clone()])));
        let context = Arc::new(RequestContext {
            request_id: uuid::Uuid::new_v4(),
            trace_id: Arc::from("trusted"),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: scope_snapshot,
            requested_model: Arc::from("model"),
            route: Arc::from("/v1/chat/completions"),
            source_format: Arc::from("openai"),
            target_format: Arc::from("claude"),
            session_id: Some(Arc::from("session")),
            execution_session_id: None,
            parent_session_id: None,
            translation_hooks: None,
            caller_scope: Arc::from("caller-fixture"),
            client_key_hash: None,
            request_capture: None,
        });
        let scope = native.open_callback(CancellationToken::new()).unwrap();
        scope.bind_request(context.clone()).unwrap();
        assert!(scope.bind_request(context.clone()).is_err());
        let list = callback(&native, &scope, "host.auth.list", json!({}))
            .await
            .unwrap();
        assert_eq!(list["files"].as_array().unwrap().len(), 1);
        assert_eq!(list["files"][0]["auth_index"], one.auth_index.as_ref());
        let raw = callback(
            &native,
            &scope,
            "host.auth.get",
            json!({"auth_index":one.auth_index}),
        )
        .await
        .unwrap();
        assert_eq!(raw["json"]["access_token"], "private-one");
        assert!(
            callback(
                &native,
                &scope,
                "host.auth.get",
                json!({"auth_index":two.auth_index})
            )
            .await
            .is_err()
        );
        let runtime = callback(
            &native,
            &scope,
            "host.auth.get_runtime",
            json!({"auth_index":one.auth_index}),
        )
        .await
        .unwrap();
        assert_eq!(runtime["auth"]["id"], one.id.as_ref());
        let models = callback(&native, &scope, "host.auth.models", json!({}))
            .await
            .unwrap();
        assert_eq!(models["credentials"][0]["models"], json!(["model"]));
        assert!(
            callback(
                &native,
                &scope,
                "host.auth.save",
                json!({"name":"../bad.json","json":{}})
            )
            .await
            .is_err()
        );
        assert!(
            callback(
                &native,
                &scope,
                "host.auth.save",
                json!({"name":"new.json","json":{"type":"claude"}})
            )
            .await
            .is_err()
        );
        callback(
            &native,
            &scope,
            "host.auth.save",
            json!({"name":"one.json","json":{"type":"claude","access_token":"updated"}}),
        )
        .await
        .unwrap();
        assert!(
            callback(
                &native,
                &scope,
                "host.routing.reset_cooldown",
                json!({"auth_index":two.auth_index})
            )
            .await
            .is_err()
        );
        let affinity = callback(
            &native,
            &scope,
            "host.affinity.lookup",
            json!({"provider":"claude","model":"model","session_id":"session"}),
        )
        .await
        .unwrap();
        assert!(matches!(
            affinity["status"].as_str(),
            Some("unbound" | "unsupported")
        ));
        assert!(
            callback(
                &native,
                &scope,
                "host.affinity.lookup",
                json!({"provider":"claude","model":"model","session_id":"another-caller"})
            )
            .await
            .is_err()
        );
        callback(
            &native,
            &scope,
            "host.log",
            json!({"level":"fatal","message":"native fixture","fields":{"answer":42}}),
        )
        .await
        .unwrap();
        let result = callback(&native, &scope, "host.model.execute", json!({"model":"model","entry_protocol":"openai","exit_protocol":"claude","body":"b2s=","auth_id":one.id})).await.unwrap();
        assert_eq!(result["status_code"], 201);
        assert_eq!(result["body"], "b2s=");
        assert_eq!(
            *executor.0.lock().unwrap(),
            [("model".to_owned(), "caller-fixture".to_owned())]
        );
        assert!(
            callback(
                &native,
                &scope,
                "host.model.execute",
                json!({"model":"model","auth_id":two.id})
            )
            .await
            .is_err()
        );
        let stream = callback(
            &native,
            &scope,
            "host.model.execute_stream",
            json!({"model":"model","body":"b2s="}),
        )
        .await
        .unwrap();
        let stream_id = stream["stream_id"].clone();
        let foreign_scope = foreign.open_callback(CancellationToken::new()).unwrap();
        assert!(
            callback(
                &foreign,
                &foreign_scope,
                "host.model.stream_read",
                json!({"stream_id":stream_id})
            )
            .await
            .is_err()
        );
        assert!(
            callback(
                &native,
                &scope,
                "host.http.stream_read",
                json!({"stream_id":stream_id})
            )
            .await
            .is_err()
        );
        let chunk = callback(
            &native,
            &scope,
            "host.model.stream_read",
            json!({"stream_id":stream_id}),
        )
        .await
        .unwrap();
        assert_eq!(chunk["payload"], "b2s=");
        assert_eq!(
            callback(
                &native,
                &scope,
                "host.model.stream_read",
                json!({"stream_id":stream_id})
            )
            .await
            .unwrap()["done"],
            true
        );
        callback(
            &native,
            &scope,
            "host.model.stream_close",
            json!({"stream_id":stream_id}),
        )
        .await
        .unwrap();
        let caller = services.bind_caller(&native, context);
        assert!(
            callback(
                &foreign,
                &foreign_scope,
                "host.model.execute",
                json!({"model":"model","caller_scope":caller.id()})
            )
            .await
            .is_err()
        );
        let closed_id = caller.id().to_owned();
        drop(caller);
        assert!(
            callback(
                &native,
                &scope,
                "host.model.execute",
                json!({"model":"model","caller_scope":closed_id})
            )
            .await
            .is_err()
        );
        let operation = callback(&native, &scope, "host.http.operation_open", json!({}))
            .await
            .unwrap();
        let op = operation["operation_id"].clone();
        callback(
            &foreign,
            &foreign_scope,
            "host.http.cancel",
            json!({"operation_id":op}),
        )
        .await
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = [0; 8192];
            let count = socket.read(&mut bytes).await.unwrap();
            assert!(count > 0);
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
        });
        let http = callback(
            &native,
            &scope,
            "host.http.do_stream",
            json!({"operation_id":op,"url":format!("http://{address}/"),"method":"GET"}),
        )
        .await
        .unwrap();
        assert_eq!(http["status_code"], 200);
        assert_eq!(
            callback(
                &native,
                &scope,
                "host.http.stream_read",
                json!({"stream_id":http["stream_id"]})
            )
            .await
            .unwrap()["payload"],
            "b2s="
        );
        callback(
            &native,
            &scope,
            "host.http.stream_close",
            json!({"stream_id":http["stream_id"]}),
        )
        .await
        .unwrap();
        peer.await.unwrap();
        assert!(
            callback(
                &native,
                &scope,
                "host.http.do",
                json!({"operation_id":op,"url":"http://127.0.0.1/"})
            )
            .await
            .is_err()
        );
        let operation = callback(&native, &scope, "host.http.operation_open", json!({}))
            .await
            .unwrap();
        callback(
            &native,
            &scope,
            "host.http.cancel",
            json!({"operation_id":operation["operation_id"]}),
        )
        .await
        .unwrap();
        assert!(
            callback(
                &native,
                &scope,
                "host.http.do",
                json!({"operation_id":operation["operation_id"],"url":"http://127.0.0.1/"})
            )
            .await
            .is_err()
        );
        let cancel = CancellationToken::new();
        services
            .kv
            .as_ref()
            .unwrap()
            .set(
                "native:key",
                Bytes::from_static(b"old"),
                SetOptions::default(),
                &cancel,
            )
            .await
            .unwrap();
        assert!(
            services
                .kv
                .as_ref()
                .unwrap()
                .compare_and_swap(
                    "native:key",
                    Some(Bytes::from_static(b"old")),
                    Bytes::from_static(b"new"),
                    std::time::Duration::ZERO,
                    &cancel
                )
                .await
                .unwrap()
        );
        assert_eq!(
            services
                .kv
                .as_ref()
                .unwrap()
                .get("native:key", &cancel)
                .await
                .unwrap()
                .unwrap(),
            Bytes::from_static(b"new")
        );
        assert_eq!(
            services
                .kv
                .as_ref()
                .unwrap()
                .delete(&["native:key"], &cancel)
                .await
                .unwrap(),
            1
        );
        services
            .config
            .save(Arc::new(json!({"port":8317})), b"port: 8317\n")
            .await
            .unwrap();
        assert_eq!(services.config.snapshot()["port"], 8317);
        native.shutdown();
        assert!(
            native
                .rpc::<Value>(CancellationToken::new(), "fixture.callback", &json!({}))
                .await
                .is_err()
        );
        foreign.shutdown();
    }
}
