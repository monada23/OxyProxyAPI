use axum::{Json, Router, routing::post};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    core::{CredentialSnapshot, ExecutionRequest, RequestContext, coordinator::Coordinator},
    plugin::{ConfigService, HostServices, adapters::PluginAdapter, kv::KvService},
    providers::{ProviderExecutor, openai::OpenAiCompatProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{RuntimeTasks, kv::BoltStore},
    scheduler::{Scheduler, SchedulerConfig, Strategy},
    store::{CredentialInfo, Inventory, KeyCreate, PriceCreate, ProviderInfo, Store},
    transport::Transport,
    usage::{MetricRate, PriceSpec, PricingMode, TokenRates},
};
use serde_json::{Value, json};
use std::{collections::{BTreeMap, HashSet}, process::Command, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct Outbound {
    authorization: String,
    body: Value,
    finish: oneshot::Sender<()>,
}

fn local_price() -> PriceSpec {
    PriceSpec {
        mode: PricingMode::Local,
        reported_field: None,
        token_rates: Some(TokenRates {
            input_uncached: "1".into(),
            input_cache_read: "0.1".into(),
            input_cache_write: "0".into(),
            output_non_reasoning: "2".into(),
            output_reasoning: "0".into(),
            unclassified: "0".into(),
        }),
        metric_rates: vec![],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_nested_execution_inherits_each_parent_scope_and_settles_once() {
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
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));

    for reported in [false, true] {
        // Separate library mappings keep the native fixture's host pointer instance-local.
        let case = directory.path().join(if reported { "reported" } else { "local" });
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
            let store = Store::open(case.join("ledger.sqlite3")).unwrap();
            let inventory = [("parent", "nested"), ("c1", "compatible"), ("c2", "compatible"),
                ("outside", "compatible"), ("c3", "other")];
            store.set_inventory(Inventory {
                providers: ["nested", "compatible", "other"].into_iter().map(|id| ProviderInfo {
                    provider_id: id.into(), display_name: id.into(),
                }).collect(),
                credentials: inventory.iter().map(|(id, provider)| CredentialInfo {
                    credential_id: (*id).into(), provider_id: (*provider).into(), name: (*id).into(), auth_index: (*id).into(),
                }).collect(),
            }).await.unwrap();
            let providers = store.create_provider_group("providers".into(), vec!["nested".into(), "compatible".into()]).await.unwrap();
            let group = store.create_credential_group("credentials".into(), vec!["parent".into(), "c1".into(), "c3".into()]).await.unwrap();
            let key = store.create_key(KeyCreate {
                name: "caller".into(), provider_group_id: Some(providers.id), credential_group_id: Some(group.id),
                quota_usd: Some("1".into()), ..Default::default()
            }, chrono::Utc::now().timestamp()).await.unwrap().resource.id;
            for (provider, model, operation, spec) in [
                ("compatible", "public", "generate", local_price()),
                ("nested", "parent-model", "generate", if reported {
                    PriceSpec { mode: PricingMode::Reported, reported_field: Some("cost".into()), token_rates: None, metric_rates: vec![] }
                } else { local_price() }),
                ("nested", "image-model", "images", PriceSpec {
                    mode: PricingMode::Local, reported_field: None,
                    token_rates: Some(TokenRates {
                        input_uncached: "0".into(), input_cache_read: "0".into(), input_cache_write: "0".into(),
                        output_non_reasoning: "0".into(), output_reasoning: "0".into(), unclassified: "0".into(),
                    }),
                    metric_rates: vec![MetricRate { metric: "image_count".into(), per: 1, usd: "0.04".into() }],
                }),
            ] {
                store.create_price(PriceCreate {
                    provider_id: provider.into(), upstream_model: model.into(), service_tier: "".into(), operation: operation.into(), spec,
                }).await.unwrap();
            }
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
            let coordinator = Arc::new(Coordinator::new(Arc::new(Config::parse_yaml(b"port: 0\n").unwrap()), scheduler.clone(), registry.clone(), Some(store.clone()), tasks.clone()));
            let catalogs = Arc::new(Catalogs::embedded().unwrap());
            let transport = Arc::new(Transport::new(Default::default()).unwrap());
            for provider in ["compatible", "other"] {
                coordinator.register_executor(provider.into(), Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
                    provider.into(), transport.clone(), None, Arc::new(json!({})), catalogs.clone(), None,
                ))));
            }
            let services = HostServices::new(None, registry, catalogs, scheduler,
                KvService::Local(Arc::new(BoltStore::open(&case.join("kv.db")).unwrap())),
                ConfigService::home(Arc::new(json!({}))), coordinator.clone(), transport, tokio::runtime::Handle::current());
            let (native, bridge) = services.load_plugin("nested-scope", &instance_library).unwrap();
            let adapter = PluginAdapter::register(native.clone(), CancellationToken::new(), b"{}").await.unwrap();
            coordinator.register_plugin_executor("nested".into(), adapter.clone(), bridge, "codex".into());
            coordinator.set_plugins(Arc::from([adapter]));
            let child_payload = json!({"model":"public","messages":[{"role":"user","content":"nested hello"}]}).to_string();
            let parent_payload = json!({"id":"parent-response","object":"response",
                "usage":{"input_tokens":0,"output_tokens":0,"total_tokens":0,"cost":0.01},
                "output":[{"type":"image_generation_call","status":"completed","result":"image"}],
                "tool_usage":{"image_gen":{"input_tokens":2,"output_tokens":3,"total_tokens":5,"cost":0.04}}}).to_string();
            let payload = Bytes::from(json!({"model":"parent-model","tools":[{"type":"image_generation","model":"image-model"}]}).to_string());
            let mut parents = Vec::new();
            let mut revisions = Vec::new();
            let mut handles = HashSet::new();
            for selected in ["c1", "c2"] {
                let scope = store.scope(key).await.unwrap().snapshot();
                revisions.push(scope.scope.revision);
                let context = Arc::new(RequestContext {
                    request_id: Uuid::new_v4(), trace_id: "native-nested".into(), key_id: Some(key), scope,
                    requested_model: "parent-model".into(), route: "/v1/responses".into(), source_format: "codex".into(), target_format: "codex".into(),
                    session_id: None, parent_session_id: None, execution_session_id: None, translation_hooks: None,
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
                assert!(observed.body.get("scope_revision").is_none());
                let started = store.usage(key, None, None, chrono::Utc::now().timestamp()).await.unwrap();
                assert_eq!(started.totals.attempts, if selected == "c1" { 2 } else { 4 });
                assert_eq!(started.totals.requests, if selected == "c1" { 2 } else { 4 });
                if selected == "c1" {
                    store.patch_credential_group(group.id, None, Some(vec!["parent".into(), "c2".into(), "c3".into()])).await.unwrap();
                    assert!(store.scope(key).await.unwrap().scope.revision > original_scope.scope.revision);
                }
                observed.finish.send(()).unwrap();
                let response = pending.await.unwrap().unwrap();
                assert_eq!(response.status, StatusCode::OK);
                assert_eq!(response.metadata["caller_handle"], caller.id());
                assert_eq!(response.metadata["input_unchanged"], true);
                let child: Value = serde_json::from_slice(&STANDARD.decode(response.metadata["child_body"].as_str().unwrap()).unwrap()).unwrap();
                assert_eq!(child["choices"][0]["message"]["content"], format!("Bearer {selected}"));
                assert_eq!(response.body.collect().await.unwrap().to_bytes().as_ref(), parent_payload.as_bytes());
                tasks.join().await.unwrap();
                assert_eq!(context.scope.scope, original_scope.scope);
                assert_eq!(context.scope.credentials, original_scope.credentials);
                assert_eq!(context.request_id, *parents.last().unwrap());
                assert!(!cancel.is_cancelled());
                cancel.cancel();
                drop(caller);
                assert_eq!(coordinator.in_flight_snapshot().0, 0);
            }
            assert!(revisions[1] > revisions[0]);
            assert!(outbound.try_recv().is_err());
            let records = store.usage_records(key, None, 100).await.unwrap();
            assert_eq!(records.len(), 6);
            assert_eq!(records.iter().map(|r| r.execution_id).collect::<HashSet<_>>().len(), 6);
            assert_eq!(records.iter().map(|r| r.request_id).collect::<HashSet<_>>().len(), 4);
            assert_eq!(records.iter().map(|r| r.attempt_id).collect::<HashSet<_>>().len(), 4);
            for (index, parent_id) in parents.iter().enumerate() {
                let parent = records.iter().find(|r| r.request_id == *parent_id && !r.additional).unwrap();
                let image = records.iter().find(|r| r.request_id == *parent_id && r.additional).unwrap();
                let child = records.iter().find(|r| r.credential_id == if index == 0 { "c1" } else { "c2" }).unwrap();
                assert_eq!(parent.credential_id, "parent");
                assert_eq!(parent.provider, "nested");
                assert_eq!(parent.scope_revision, revisions[index]);
                assert_eq!(parent.cost_usd.as_deref(), Some(if reported { "0.01000000" } else { "0.00000000" }));
                assert_eq!(image.attempt_id, parent.attempt_id);
                assert_eq!(image.parent_attempt_id, parent.attempt_id);
                assert_eq!(image.model, "image-model");
                assert_eq!(image.detail["image_count"], 1);
                assert_eq!(image.raw_cost.as_deref(), if reported { Some("0.04") } else { None });
                assert_eq!(image.billing_status, if reported { "covered_by_parent" } else { "charged" });
                assert_eq!(image.cost_usd.as_deref(), if reported { None } else { Some("0.04000000") });
                assert_eq!(child.provider, "compatible");
                assert_eq!(child.scope_revision, revisions[index]);
                assert_eq!(child.parent_attempt_id, child.attempt_id);
                assert!(!child.additional);
                assert_ne!(child.request_id, parent.request_id);
                assert_ne!(child.attempt_id, parent.attempt_id);
                assert_eq!(child.cost_usd.as_deref(), Some("0.00018200"));
                assert_eq!(child.detail["input_tokens"], 120);
                assert_eq!(child.detail["cache_read_tokens"], 20);
                assert_eq!(child.detail["output_tokens"], 40);
                assert!(records.iter().all(|r| r.key_id == key && !r.failed && r.pricing_revision.is_some()));
            }
            let usage = store.usage(key, None, None, chrono::Utc::now().timestamp()).await.unwrap();
            assert_eq!(usage.totals.requests, 4);
            assert_eq!(usage.totals.attempts, 4);
            assert_eq!(usage.totals.successes, 4);
            assert_eq!(usage.unresolved_attempts, 0);
            assert_eq!(usage.quota.used_usd, if reported { "0.02036400" } else { "0.08036400" });
            let inspection: Value = native.rpc(CancellationToken::new(), "fixture.inspect", &json!({})).await.unwrap();
            assert_eq!(inspection["executions"], 2);
            assert_eq!(inspection["completed"], 2);
            assert!(inspection["freed"].as_u64().unwrap() >= 5);
            services.close_instance(&native);
            native.shutdown();
            assert!(native.is_closed());
            tasks.shutdown().await.unwrap();
            store.shutdown().await.unwrap();
            stop.cancel();
            server.await.unwrap();
        }).await.unwrap();
    }
}
