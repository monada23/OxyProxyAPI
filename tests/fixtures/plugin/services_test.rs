mod concrete_services {
    use super::*;
    use axum::body::Body;
    use bytes::Bytes;
    use http::{HeaderMap, StatusCode};
    use oxyproxy_api::{
        core::{
            AttemptOutcome, CredentialSnapshot, ExecutionRequest, ExecutionResponse,
            PreparedRequest, RequestContext, ScopeSnapshot, SelectionRequest,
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
        time::{Duration, Instant},
    };

    #[derive(Default)]
    struct Executor {
        calls: Mutex<Vec<(String, String)>>,
        stream_gate: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }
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
                self.calls
                    .lock()
                    .unwrap()
                    .push((request.model.to_string(), context.caller_scope.to_string()));
                let body = if let Some(gate) = self.stream_gate.lock().unwrap().take() {
                    Body::from_stream(futures_util::stream::once(async move {
                        gate.await.map_err(std::io::Error::other)?;
                        if cancel.is_cancelled() {
                            return Err(std::io::Error::other("model stream canceled"));
                        }
                        Ok(request.payload)
                    }))
                } else {
                    Body::from(request.payload)
                };
                Ok(ExecutionResponse {
                    status: StatusCode::CREATED,
                    headers: HeaderMap::new(),
                    body,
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
    async fn native_model_callbacks_validate_before_executor_lookup() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(if cfg!(target_os = "macos") {
            "validation.dylib"
        } else if cfg!(windows) {
            "validation.dll"
        } else {
            "validation.so"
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
        let services = HostServices::bootstrap(
            Arc::new(json!({})),
            Arc::new(Transport::new(TransportConfig::default()).unwrap()),
        )
        .unwrap();
        let (native, _bridge) = services.load_plugin("validation", &path).unwrap();
        let scope = native.open_callback(CancellationToken::new()).unwrap();
        for (method, stream) in [
            ("host.model.execute", false),
            ("host.model.execute_stream", true),
        ] {
            let error = callback(
                &native,
                &scope,
                method,
                json!({"stream": !stream, "proxy_url": "http://localhost:0"}),
            )
            .await
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("{method} requires stream={stream}")),
                "{error}"
            );
            let error = callback(
                &native,
                &scope,
                method,
                json!({"stream": stream, "proxy_url": "http://localhost:0"}),
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains("invalid proxy_url"), "{error}");
            let error = callback(
                &native,
                &scope,
                method,
                json!({"stream": stream, "proxy_url": "http://localhost:1"}),
            )
            .await
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("host model executor is unavailable"),
                "{error}"
            );
        }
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
                &json!({
                    "type": "claude",
                    "access_token": "private-one",
                    "email": "one@example.test",
                    "priority": 2,
                    "websockets": " True ",
                    "success": 999,
                    "status_message": {"forged": true},
                    "updated_at": 999,
                }),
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
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
        let mut observed = (*one).clone();
        observed.models = Arc::from([Arc::from("model")]);
        observed
            .attributes
            .insert("status_message".into(), "cooling".into());
        let refreshed_at = "2024-01-02T03:04:05Z";
        observed
            .attributes
            .insert("last_renewal_verified_at".into(), refreshed_at.into());
        scheduler.register(Arc::new(observed)).unwrap();
        let missing_path = auth_dir.join("runtime.json");
        scheduler
            .register(Arc::new(CredentialSnapshot {
                id: Arc::from("runtime-auth"),
                provider: Arc::from("vertex"),
                status: Arc::from("active"),
                attributes: BTreeMap::from([
                    ("runtime_only".into(), " True ".into()),
                    ("path".into(), missing_path.to_string_lossy().into_owned()),
                    ("api_key".into(), "runtime-key".into()),
                ]),
                ..Default::default()
            }))
            .unwrap();
        let executor = Arc::new(Executor::default());
        let services = HostServices::new(
            credentials.clone(),
            registry,
            Arc::new(Catalogs::embedded().unwrap()),
            scheduler,
            KvService::Local(Arc::new(
                BoltStore::open(&directory.path().join("kv.db")).unwrap(),
            )),
            ConfigService::new(
                Arc::new(json!({"save-cooldown-status": true})),
                authority.clone(),
            ),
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
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            request_capture: None,
        });
        let scope = native.open_callback(CancellationToken::new()).unwrap();
        scope.bind_request(context.clone()).unwrap();
        assert!(scope.bind_request(context.clone()).is_err());
        let reset = callback(
            &native,
            &scope,
            "host.routing.reset_cooldown",
            json!({"auth_index": one.auth_index}),
        )
        .await
        .unwrap();
        assert_eq!(
            reset,
            json!({"auth_index": one.auth_index, "models": ["model"]})
        );
        let selection = SelectionRequest {
            provider: one.provider.clone(),
            model: Arc::from("model"),
            pinned: Some(one.id.clone()),
            ..Default::default()
        };
        let now = Instant::now();
        let observed_at = chrono::Utc::now();
        for outcome in [
            AttemptOutcome {
                success: true,
                ..Default::default()
            },
            AttemptOutcome {
                status: Some(429),
                retry_after: Some(Duration::from_secs(120)),
                credential_scoped: true,
                ..Default::default()
            },
        ] {
            let lease = services.scheduler.acquire(&selection, now).unwrap();
            services
                .scheduler
                .complete_observed_at(lease, outcome, now, observed_at);
        }
        let list = callback(&native, &scope, "host.auth.list", json!({}))
            .await
            .unwrap();
        let files = list["files"].as_array().unwrap();
        assert_eq!(files.len(), 3);
        let listed = files
            .iter()
            .find(|entry| entry["auth_index"] == one.auth_index.as_ref())
            .unwrap();
        assert_eq!(listed["websockets"], true);
        assert_eq!(listed["source"], "file");
        assert_eq!(listed["priority"], 2);
        assert_eq!(listed["account_type"], "oauth");
        assert_eq!(listed["account"], "one@example.test");
        assert_eq!(listed["success"], 1);
        assert_eq!(listed["failed"], 1);
        let recent = listed["recent_requests"].as_array().unwrap();
        assert_eq!(recent.len(), 20);
        assert!(
            recent
                .iter()
                .any(|bucket| bucket["success"] == 1 && bucket["failed"] == 1)
        );
        let raw = callback(
            &native,
            &scope,
            "host.auth.get",
            json!({"auth_index":one.auth_index}),
        )
        .await
        .unwrap();
        assert_eq!(raw["json"]["access_token"], "private-one");
        let second = callback(
            &native,
            &scope,
            "host.auth.get",
            json!({"auth_index":two.auth_index}),
        )
        .await
        .unwrap();
        assert_eq!(second["json"]["access_token"], "private-two");
        let runtime = callback(
            &native,
            &scope,
            "host.auth.get_runtime",
            json!({"auth_index":one.auth_index}),
        )
        .await
        .unwrap();
        assert_eq!(runtime["auth"]["id"], one.id.as_ref());
        assert_eq!(runtime["auth"]["websockets"], true);
        let stamp = |key| {
            chrono::DateTime::parse_from_rfc3339(runtime["auth"][key].as_str().unwrap()).unwrap()
        };
        assert_eq!(runtime["auth"]["status"], "error");
        assert_eq!(runtime["auth"]["status_message"], "cooling");
        assert_eq!(runtime["auth"]["unavailable"], true);
        assert_eq!(
            stamp("updated_at").to_utc(),
            one.updated_at.unwrap().max(observed_at)
        );
        assert_eq!(
            stamp("last_refresh"),
            chrono::DateTime::parse_from_rfc3339(refreshed_at).unwrap()
        );
        assert!(stamp("next_retry_after") > observed_at);
        let cooldowns = services.scheduler.cooldown_state(now, observed_at);
        assert!(
            cooldowns
                .iter()
                .any(|record| record["auth_id"] == one.id.as_ref())
        );
        authority.save_cooldown_state(&cooldowns).await.unwrap();
        callback(
            &native,
            &scope,
            "host.routing.reset_cooldown",
            json!({"auth_index": one.auth_index}),
        )
        .await
        .unwrap();
        assert!(authority.load_cooldown_state().await.unwrap().is_empty());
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
        let created = callback(
            &native,
            &scope,
            "host.auth.save",
            json!({"name":"new.json","json":{"type":"claude"}}),
        )
        .await
        .unwrap();
        assert_eq!(created["name"], "new.json");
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
        let other_affinity = callback(
            &native,
            &scope,
            "host.affinity.lookup",
            json!({"provider":"claude","model":"model","session_id":"another-caller"}),
        )
        .await
        .unwrap();
        assert!(matches!(
            other_affinity["status"].as_str(),
            Some("unbound" | "unsupported")
        ));
        callback(
            &native,
            &scope,
            "host.log",
            json!({"level":"fatal","message":"native fixture","fields":{"answer":42}}),
        )
        .await
        .unwrap();
        let result = callback(&native, &scope, "host.model.execute", json!({"model":"model","entry_protocol":"openai","exit_protocol":"claude","body":"b2s=","auth_id":one.id})).await.unwrap();
        assert_eq!(
            result,
            json!({"status_code":201,"headers":null,"body":"b2s="})
        );
        assert_eq!(
            *executor.calls.lock().unwrap(),
            [("model".to_owned(), "caller-fixture".to_owned())]
        );
        let unbound = native.open_callback(CancellationToken::new()).unwrap();
        let auths = callback(&native, &unbound, "host.auth.list", json!({}))
            .await
            .unwrap();
        let empty_request = callback(
            &native,
            &unbound,
            "host.auth.list",
            json!({"host_empty":true}),
        )
        .await
        .unwrap();
        let files = auths["files"].as_array().unwrap();
        assert!(
            empty_request["files"]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| &entry["auth_index"])
                .eq(files.iter().map(|entry| &entry["auth_index"]))
        );
        let runtime = files
            .iter()
            .find(|entry| entry["name"] == "runtime-auth")
            .unwrap();
        assert_eq!(runtime["source"], "memory");
        assert_eq!(runtime["runtime_only"], true);
        assert_eq!(runtime["account_type"], "api_key");
        assert_eq!(runtime["account"], "runtime-key");
        assert_eq!(runtime["modtime"], "0001-01-01T00:00:00Z");
        let unobserved = files
            .iter()
            .find(|entry| entry["name"] == "two.json")
            .unwrap();
        assert_eq!(unobserved["recent_requests"].as_array().unwrap().len(), 20);
        let standalone = callback(
            &native,
            &unbound,
            "host.model.execute",
            json!({"model":"standalone","entry_protocol":"openai","exit_protocol":"claude","body":null,"headers":null,"query":null}),
        ).await.unwrap();
        assert_eq!(
            standalone,
            json!({"status_code":201,"headers":null,"body":null})
        );
        assert_eq!(
            executor.calls.lock().unwrap().last().unwrap(),
            &("standalone".to_owned(), String::new())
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
        let (release, gate) = tokio::sync::oneshot::channel();
        *executor.stream_gate.lock().unwrap() = Some(gate);
        let opening_parent = CancellationToken::new();
        let opening_scope = native.open_callback(opening_parent.clone()).unwrap();
        opening_scope.bind_request(context.clone()).unwrap();
        let stream = callback(
            &native,
            &opening_scope,
            "host.model.execute_stream",
            json!({"model":"model","body":"b2s=","stream":true}),
        )
        .await
        .unwrap();
        opening_parent.cancel();
        let reading_scope = native.open_callback(CancellationToken::new()).unwrap();
        release.send(()).unwrap();
        let stream_id = stream["stream_id"].clone();
        assert_eq!(stream.get("headers"), Some(&Value::Null));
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
            &reading_scope,
            "host.model.stream_read",
            json!({"stream_id":stream_id}),
        )
        .await
        .unwrap();
        assert_eq!(chunk, json!({"payload":"b2s=","error":"","done":false}));
        assert_eq!(
            callback(
                &native,
                &reading_scope,
                "host.model.stream_read",
                json!({"stream_id":stream_id})
            )
            .await
            .unwrap(),
            json!({"payload":null,"error":"","done":true})
        );
        callback(
            &native,
            &reading_scope,
            "host.model.stream_close",
            json!({"stream_id":stream_id}),
        )
        .await
        .unwrap();
        assert_eq!(
            callback(
                &native,
                &reading_scope,
                "host.model.stream_read",
                json!({"stream_id":stream_id})
            )
            .await
            .unwrap(),
            json!({"payload":null,"error":"","done":true})
        );
        drop(opening_scope);
        let opening_scope = native.open_callback(CancellationToken::new()).unwrap();
        let stream = callback(
            &native,
            &opening_scope,
            "host.model.execute_stream",
            json!({"model":"model","body":"b2s=","stream":true}),
        )
        .await
        .unwrap();
        drop(opening_scope);
        let ended = callback(
            &native,
            &reading_scope,
            "host.model.stream_read",
            json!({"stream_id": stream["stream_id"]}),
        )
        .await
        .unwrap();
        assert_eq!(ended, json!({"payload":null,"error":"","done":true}));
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
        let closed_scope_result = callback(
            &native,
            &scope,
            "host.model.execute",
            json!({"model":"model","caller_scope":closed_id}),
        )
        .await
        .unwrap();
        assert_eq!(closed_scope_result["status_code"], 201);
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
        assert!(
            callback(
                &foreign,
                &foreign_scope,
                "host.http.do",
                json!({"operation_id":op,"url":"not-a-url"}),
            )
            .await
            .is_err()
        );
        let other_scope = native.open_callback(CancellationToken::new()).unwrap();
        assert!(
            callback(
                &native,
                &other_scope,
                "host.http.do",
                json!({"operation_id":op,"url":"not-a-url"}),
            )
            .await
            .is_err()
        );
        assert!(
            callback(
                &native,
                &other_scope,
                "host.http.do_stream",
                json!({"operation_id":op,"url":"not-a-url"}),
            )
            .await
            .is_err()
        );
        drop(other_scope);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await.unwrap();
            assert_eq!(line, "GET / HTTP/1.1\r\n");
            let mut profile = Vec::new();
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if line.starts_with("X-")
                    || line.to_ascii_lowercase().starts_with("accept-encoding:")
                {
                    profile.push(line.trim_end().to_owned());
                }
            }
            assert_eq!(
                profile,
                ["X-Second: two", "X-First: one", "Accept-Encoding: gzip"]
            );
            socket
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\nx-response-id: one\r\nX-Response-ID: two\r\n\r\no")
                .await
                .unwrap();
        });
        let http = callback(
            &native,
            &scope,
            "host.http.do_stream",
            json!({
                "operation_id":op,
                "request":{
                    "url":format!("http://{address}/"),"method":"GET","body":null,
                    "headers":{"x-first":["one"],"x-second":["two"],"accept-encoding":["gzip"],"X-Unset":null}
                },
                "wire_profile":{
                    "header_profile":["X-Second","X-First","Accept-Encoding"],
                    "disable_auto_compression":true
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(http["status_code"], 200);
        assert_eq!(http["headers"]["X-Response-Id"], json!(["one", "two"]));
        let padded_id =
            json!({"stream_id":format!(" \t{}\r\n", http["stream_id"].as_str().unwrap())});
        callback(
            &foreign,
            &foreign_scope,
            "host.http.stream_close",
            padded_id.clone(),
        )
        .await
        .unwrap();
        for expected in [json!({"payload":"bw=="}), json!({"done":true})] {
            assert_eq!(
                callback(
                    &native,
                    &reading_scope,
                    "host.http.stream_read",
                    padded_id.clone()
                )
                .await
                .unwrap(),
                expected
            );
        }
        callback(&native, &scope, "host.http.stream_close", padded_id)
            .await
            .unwrap();
        peer.await.unwrap();

        let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bounce = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin_url = format!("http://{}", origin.local_addr().unwrap());
        let bounce_url = format!("http://{}", bounce.local_addr().unwrap());
        let start = format!("{origin_url}/start");
        let final_url = format!("{origin_url}/final");
        let hop = format!("{bounce_url}/hop");
        let bounce_app = axum::Router::new().fallback({
            let hop = hop.clone();
            async move |request: axum::extract::Request| {
                assert_eq!(request.method(), http::Method::POST);
                assert_eq!(request.headers()["x-trace"], "trace");
                assert_eq!(request.headers().get("x-api-key"), None);
                assert_eq!(request.headers().get("authorization"), None);
                let (parts, body) = request.into_parts();
                assert_eq!(axum::body::to_bytes(body, 32).await.unwrap(), "payload");
                if parts.uri.path() == "/hop" {
                    (
                        StatusCode::PERMANENT_REDIRECT,
                        [("location", format!("{hop}/next"))],
                    )
                } else {
                    (StatusCode::SEE_OTHER, [("location", final_url.clone())])
                }
            }
        });
        let origin_app =
            axum::Router::new().fallback(async move |request: axum::extract::Request| {
                assert_eq!(request.headers()["x-trace"], "trace");
                match request.uri().path() {
                    "/start" => {
                        assert_eq!(request.headers()["x-api-key"], "fixture-key");
                        (
                            StatusCode::TEMPORARY_REDIRECT,
                            [("location", "/same-origin".to_owned())],
                            "",
                        )
                    }
                    "/same-origin" => {
                        assert_eq!(request.method(), http::Method::POST);
                        assert_eq!(request.headers()["x-api-key"], "fixture-key");
                        assert_eq!(request.headers()["referer"], start.as_str());
                        (
                            StatusCode::TEMPORARY_REDIRECT,
                            [("location", hop.clone())],
                            "",
                        )
                    }
                    "/final" => {
                        assert_eq!(request.method(), http::Method::GET);
                        assert_eq!(request.headers().get("x-api-key"), None);
                        assert_eq!(request.headers().get("authorization"), None);
                        assert_eq!(
                            axum::body::to_bytes(request.into_body(), 32).await.unwrap(),
                            ""
                        );
                        (
                            StatusCode::OK,
                            [("x-redirect-proof", "final".to_owned())],
                            "redirected",
                        )
                    }
                    path => panic!("unexpected redirect path {path}"),
                }
            });
        let origin = tokio::spawn(async move { axum::serve(origin, origin_app).await.unwrap() });
        let bounce = tokio::spawn(async move { axum::serve(bounce, bounce_app).await.unwrap() });
        let redirect_request = json!({
            "url":format!("{origin_url}/start"), "method":"POST", "body":"cGF5bG9hZA==",
            "headers":{"x-api-key":["fixture-key"],"authorization":["Bearer fixture"],"x-trace":["trace"]}
        });
        let redirected = callback(&native, &scope, "host.http.do", redirect_request.clone())
            .await
            .unwrap();
        assert_eq!(redirected["StatusCode"], 200, "{redirected}");
        assert_eq!(redirected["Headers"]["X-Redirect-Proof"], json!(["final"]));
        assert_eq!(redirected["Body"], "cmVkaXJlY3RlZA==");
        let mut ordered_request = redirect_request;
        ordered_request["wire_profile"] = json!({"header_profile":["X-Trace", "X-Api-Key"]});
        let stream = callback(&native, &scope, "host.http.do_stream", ordered_request)
            .await
            .unwrap();
        assert_eq!(stream["status_code"], 200, "{stream}");
        assert_eq!(stream["headers"]["X-Redirect-Proof"], json!(["final"]));
        let stream_id = json!({"stream_id":stream["stream_id"]});
        assert_eq!(
            callback(&native, &scope, "host.http.stream_read", stream_id.clone())
                .await
                .unwrap(),
            json!({"payload":"cmVkaXJlY3RlZA=="})
        );
        assert_eq!(
            callback(&native, &scope, "host.http.stream_read", stream_id)
                .await
                .unwrap(),
            json!({"done":true})
        );
        origin.abort();
        bounce.abort();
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
        let cancel_scope = native.open_callback(CancellationToken::new()).unwrap();
        callback(
            &native,
            &cancel_scope,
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
