use axum::{Json, Router, routing::post};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot, ExecutionRequest, RequestContext, ScopeSnapshot,
        coordinator::Coordinator,
    },
    plugin::{ConfigService, HostServices, adapters::PluginAdapter, kv::KvService},
    providers::{ProviderExecutor, openai::OpenAiCompatProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, kv::BoltStore},
    scheduler::{Scheduler, SchedulerConfig, Strategy},
    transport::Transport,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashSet},
    process::Command,
    sync::Arc,
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct Outbound {
    authorization: String,
    body: Value,
    finish: oneshot::Sender<()>,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_nested_execution_preserves_parent_candidate_restrictions() {
    let directory = tempfile::tempdir().unwrap();
    let library = directory.path().join(if cfg!(target_os = "macos") {
        "nested-scope.dylib"
    } else if cfg!(windows) {
        "nested-scope.dll"
    } else {
        "nested-scope.so"
    });
    let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
        .args(if cfg!(target_os = "macos") {
            &["-dynamiclib", "-fPIC"][..]
        } else {
            &["-shared", "-fPIC"][..]
        })
        .arg("tests/fixtures/plugin/nested_scope.c")
        .arg("-o")
        .arg(&library)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    for reported in [false, true] {
        // Separate library mappings keep the native fixture's host pointer instance-local.
        let case = directory
            .path()
            .join(if reported { "reported" } else { "local" });
        std::fs::create_dir(&case).unwrap();
        let instance_library = case.join(library.file_name().unwrap());
        std::fs::copy(&library, &instance_library).unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            let (send, mut outbound) = mpsc::unbounded_channel();
            let upstream = Router::new().route("/chat/completions", post(move |headers: HeaderMap, Json(body): Json<Value>| {
                let send = send.clone();
                async move {
                    let authorization = headers["authorization"].to_str().unwrap().to_owned();
                    let (finish, wait) = oneshot::channel();
                    send.send(Outbound { authorization: authorization.clone(), body, finish }).unwrap();
                    wait.await.unwrap();
                    Json(json!({"id":"loopback", "object":"chat.completion", "model":"public",
                        "choices":[{"index":0,"message":{"role":"assistant","content":authorization},"finish_reason":"stop"}],
                        "usage":{"prompt_tokens":120,"prompt_tokens_details":{"cached_tokens":20},"completion_tokens":40,"total_tokens":160}}))
                }
            }));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let stop = CancellationToken::new();
            let stopped = stop.clone();
            let server = tokio::spawn(async move {
                axum::serve(listener, upstream).with_graceful_shutdown(stopped.cancelled_owned()).await.unwrap();
            });
            let inventory = [("parent", "nested"), ("c1", "compatible"), ("c2", "compatible"),
                ("outside", "compatible"), ("c3", "other")];
            let scheduler = Arc::new(Scheduler::new(SchedulerConfig { strategy: Strategy::FillFirst, ..Default::default() }));
            let registry = Arc::new(ModelRegistry::default());
            for (id, provider) in inventory {
                let model = if id == "parent" { "parent-model" } else { "public" };
                registry.register(id.into(), provider.into(), Arc::from([Arc::new(ModelInfo { id: model.into(), ..Default::default() })]));
                scheduler.register(Arc::new(CredentialSnapshot {
                    id: id.into(), auth_index: id.into(), provider: provider.into(), status: "active".into(),
                    models: Arc::from([Arc::from(model)]), capacity: 1,
                    priority: if id == "outside" || id == "c3" { 100 } else { 0 },
                    attributes: BTreeMap::from([("api_key".into(), id.into()), ("base_url".into(), base.clone())]),
                    ..Default::default()
                })).unwrap();
            }
            let tasks = Arc::new(RuntimeTasks::default());
            let coordinator = Arc::new(Coordinator::new(Arc::new(Config::parse_yaml(b"port: 0\n").unwrap()), scheduler.clone(), registry.clone(), tasks.clone()));
            let catalogs = Arc::new(Catalogs::embedded().unwrap());
            let transport = Arc::new(Transport::new(Default::default()).unwrap());
            for provider in ["compatible", "other"] {
                coordinator.register_executor(provider.into(), Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
                    provider.into(), transport.clone(), None, Arc::new(json!({})), catalogs.clone(), None,
                ))));
            }
            let services = HostServices::new(None, registry, catalogs.clone(), scheduler,
                KvService::Local(Arc::new(BoltStore::open(&case.join("kv.db")).unwrap())),
                ConfigService::home(Arc::new(json!({}))), coordinator.clone(), transport, tokio::runtime::Handle::current());
            let (native, bridge) = services.load_plugin("nested-scope", &instance_library).unwrap();
            let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}").await.unwrap();
            coordinator.register_plugin_executor("nested".into(), adapter.clone(), bridge, catalogs, Arc::from([]));
            coordinator.set_plugins(Arc::from([adapter]));
            let child_payload = json!({"model":"public","messages":[{"role":"user","content":"nested hello"}]}).to_string();
            let parent_payload = json!({"id":"parent-response","object":"response",
                "usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0,"cost":0.01},
                "output":[{"type":"image_generation_call","status":"completed","result":"image"}],
                "tool_usage":{"image_gen":{"input_tokens":2,"output_tokens":3,"total_tokens":5,"cost":0.04}}}).to_string();
            let payload = Bytes::from(json!({"model":"parent-model","tools":[{"type":"image_generation","model":"image-model"}]}).to_string());
            let mut parents = Vec::new();
            let mut handles = HashSet::new();
            for selected in ["c1", "c2"] {
                let scope = ScopeSnapshot {
                    providers: Some(Arc::new(HashSet::from([Arc::from("nested"), Arc::from("compatible")]))),
                    credentials: Some(Arc::new(HashSet::from([Arc::from("parent"), Arc::from(selected)]))),
                };
                let context = Arc::new(RequestContext {
                    request_id: Uuid::new_v4(), trace_id: "native-nested".into(), access: Default::default(), client_metadata: Default::default(), scope,
                    requested_model: "parent-model".into(), route: "/v1/responses".into(), source_format: "codex".into(), target_format: "codex".into(),
                    session_id: None, parent_session_id: None, execution_session_id: None, translation_hooks: None,
                    http_log: None,
                    plugin_nested_execution: None,
                    antigravity_credits: false,
                    caller_scope: "client".into(), client_key_hash: None, request_capture: None,
                });
                parents.push(context.request_id);
                let original_scope = context.scope.clone();
                let caller = services.bind_caller(&native, context.clone());
                assert!(handles.insert(caller.id().to_owned()));
                let request = ExecutionRequest {
                    model: "parent-model".into(), payload: payload.clone(), original_payload: payload.clone(), source_format: "codex".into(), response_format: "codex".into(),
                    stream: false, operation: "generate".into(), method: Method::POST, path: "/v1/responses".into(), headers: HeaderMap::new(), query: vec![], proxy_override: None,
                    metadata: BTreeMap::from([("caller_handle".into(), json!(caller.id())), ("child_payload".into(), json!(STANDARD.encode(&child_payload))),
                        ("parent_payload".into(), json!(STANDARD.encode(&parent_payload)))]),
                };
                let running = coordinator.clone();
                let parent_context = context.clone();
                let cancel = CancellationToken::new();
                let cancellation = cancel.clone();
                let pending = tokio::spawn(async move { running.execute(request, parent_context, cancellation).await });
                let observed = outbound.recv().await.unwrap();
                assert_eq!(observed.authorization, format!("Bearer {selected}"));
                assert_eq!(observed.body["messages"][0]["content"], "nested hello");
                assert!(observed.body.get("caller_handle").is_none());
                observed.finish.send(()).unwrap();
                let response = pending.await.unwrap().unwrap();
                assert_eq!(response.status, StatusCode::OK);
                assert_eq!(response.metadata["caller_handle"], caller.id());
                assert_eq!(response.metadata["input_unchanged"], true);
                let child: Value = serde_json::from_slice(&STANDARD.decode(response.metadata["child_body"].as_str().unwrap()).unwrap()).unwrap();
                assert_eq!(child["choices"][0]["message"]["content"], format!("Bearer {selected}"));
                assert_eq!(response.body.collect().await.unwrap().to_bytes().as_ref(), parent_payload.as_bytes());
                tasks.join().await.unwrap();
                assert_eq!(context.scope.providers, original_scope.providers);
                assert_eq!(context.scope.credentials, original_scope.credentials);
                assert_eq!(context.request_id, *parents.last().unwrap());
                assert!(!cancel.is_cancelled());
                cancel.cancel();
                drop(caller);
                assert_eq!(coordinator.in_flight_snapshot().0, 0);
            }
            assert!(outbound.try_recv().is_err());
            let inspection: Value = native.rpc(CancellationToken::new(), "fixture.inspect", &json!({})).await.unwrap();
            assert_eq!(inspection["executions"], 2);
            assert_eq!(inspection["completed"], 2);
            assert!(inspection["freed"].as_u64().unwrap() >= 5);
            let context = Arc::new(RequestContext {
                request_id: Uuid::new_v4(), trace_id: "nested-stream".into(), access: Default::default(), client_metadata: Default::default(),
                scope: ScopeSnapshot::default(), requested_model: "parent-model".into(), route: "/v1/chat/completions".into(),
                source_format: "openai".into(), target_format: "openai".into(), session_id: None, parent_session_id: None,
                plugin_nested_execution: None,
                execution_session_id: None, translation_hooks: None, http_log: None, antigravity_credits: false,
                caller_scope: "client".into(), client_key_hash: None, request_capture: None,
            });
            let caller = services.bind_caller(&native, context);
            for close_early in [false, true] {
                let opening_parent = CancellationToken::new();
                let opening_scope = native.open_callback(opening_parent.clone()).unwrap();
                let cancel = CancellationToken::new();
                let callback = native.open_callback(cancel.clone()).unwrap();
                let opened: Value = native.rpc_with_scope(&opening_scope, "fixture.host_call", &json!({
                    "host_method":"host.model.execute_stream", "stream":true, "caller_scope":caller.id(), "model":"parent-model",
                    "entry_protocol":"openai", "exit_protocol":"openai", "forced_provider":"nested", "path":"/v1/chat/completions",
                    "body":STANDARD.encode(r#"{"model":"parent-model","messages":[],"stream":true}"#),
                })).await.unwrap();
                opening_parent.cancel();
                let id = opened["stream_id"].as_str().unwrap();
                if close_early {
                    let _: Value = native.rpc_with_scope(&callback, "fixture.host_call", &json!({
                        "host_method":"host.model.stream_close", "stream_id":id,
                    })).await.unwrap();
                } else {
                    let mut chunks = Vec::new();
                    loop {
                        let chunk: Value = native.rpc_with_scope(&callback, "fixture.host_call", &json!({
                            "host_method":"host.model.stream_read", "stream_id":id,
                        })).await.unwrap();
                        if chunk["done"] == true { break; }
                        let bytes = STANDARD.decode(chunk["payload"].as_str().unwrap()).unwrap();
                        assert!(!bytes.starts_with(b"data:"), "nested execution must receive adapter payloads, not public SSE");
                        chunks.push(serde_json::from_slice::<Value>(&bytes).unwrap());
                    }
                    assert_eq!(chunks.len(), 2);
                    assert_eq!(chunks[0]["choices"][0]["delta"]["content"], "nested-stream");
                    assert_eq!(chunks[1]["choices"][0]["finish_reason"], "stop");
                }
                tasks.join().await.unwrap();
                assert_eq!(coordinator.in_flight_snapshot().0, 0);
                assert!(!cancel.is_cancelled());
            }
            drop(caller);
            services.close_instance(&native);
            native.shutdown();
            assert!(native.is_closed());
            tasks.shutdown().await.unwrap();
            stop.cancel();
            server.await.unwrap();
        }).await.unwrap();
    }
}
