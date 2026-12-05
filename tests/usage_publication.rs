use std::{
    collections::BTreeMap,
    process::Command,
    sync::{Arc, RwLock},
};

use axum::{Router, routing::post};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, Method};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    core::{
        AdmissionRequest, CredentialSnapshot, ExecutionObservation, ExecutionRequest,
        RequestContext, ScopeSnapshot, SelectionRequest, coordinator::Coordinator,
        execution::ExecutionTask,
    },
    http::legacy::{ManagementAuth, ManagementAuthConfig},
    plugin::{
        HostCallContext, HostDispatcher, NativePlugin, adapters::PluginAdapter,
        stream::StreamBridge,
    },
    providers::{ProviderExecutor, openai::OpenAiCompatProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::{
        RuntimeTasks, redis_output::RedisOutput, usage_output::UsageOutput,
        usage_publication::UsagePublication,
    },
    scheduler::Scheduler,
    store::{CredentialInfo, Inventory, KeyCreate, PriceCreate, ProviderInfo, Store},
    transport::Transport,
    usage::{PriceSpec, PricingMode, TokenRates},
};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

struct NativeUsage {
    _directory: tempfile::TempDir,
    adapter: Arc<PluginAdapter>,
    records: mpsc::UnboundedReceiver<Value>,
}

impl NativeUsage {
    async fn new(payload: Value) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let source = include_str!("fixtures/plugin/native_usage.c")
            .replace("USAGE_PAYLOAD", &STANDARD.encode(payload.to_string()));
        let source_path = directory.path().join("usage.c");
        std::fs::write(&source_path, source).unwrap();
        let library = directory.path().join(if cfg!(target_os = "macos") {
            "usage.dylib"
        } else if cfg!(windows) {
            "usage.dll"
        } else {
            "usage.so"
        });
        let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
            .args(if cfg!(target_os = "macos") {
                &["-dynamiclib", "-fPIC"][..]
            } else {
                &["-shared", "-fPIC"][..]
            })
            .arg(&source_path)
            .arg("-o")
            .arg(&library)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let (sender, records) = mpsc::unbounded_channel();
        let dispatcher: Arc<HostDispatcher> = Arc::new(move |_: HostCallContext, method, bytes| {
            assert_eq!(method, "host.log");
            sender.send(serde_json::from_slice(bytes).unwrap()).unwrap();
            Ok(br#"{"ok":true,"result":null}"#.to_vec())
        });
        let native = NativePlugin::load("usage-publication", &library, dispatcher).unwrap();
        let adapter = PluginAdapter::register(native, CancellationToken::new(), b"plugins: []")
            .await
            .unwrap();
        Self {
            _directory: directory,
            adapter,
            records,
        }
    }

    async fn record(&mut self) -> Value {
        tokio::time::timeout(std::time::Duration::from_secs(5), self.records.recv())
            .await
            .unwrap()
            .unwrap()
    }

    async fn state(&self) -> Value {
        self.adapter
            .native
            .rpc(CancellationToken::new(), "fixture.state", &json!({}))
            .await
            .unwrap()
    }
}

fn context() -> Arc<RequestContext> {
    Arc::new(RequestContext {
        request_id: Uuid::new_v4(),
        trace_id: "client-trace".into(),
        key_id: None,
        scope: ScopeSnapshot::default(),
        requested_model: "public-alias".into(),
        route: "/v1/chat/completions".into(),
        source_format: "openai".into(),
        target_format: "openai".into(),
        session_id: None,
        parent_session_id: None,
        execution_session_id: None,
        translation_hooks: None,
        caller_scope: "client".into(),
        client_key_hash: Some([7; 32]),
        request_capture: None,
    })
}

fn request(model: &str, tier: &str) -> ExecutionRequest {
    let payload = Bytes::from(
        json!({"model":model,"service_tier":tier,"messages":[{"role":"user","content":"hello"}]})
            .to_string(),
    );
    ExecutionRequest {
        model: model.into(),
        payload: payload.clone(),
        original_payload: payload,
        source_format: "openai".into(),
        response_format: "openai".into(),
        stream: false,
        operation: "generate".into(),
        method: Method::POST,
        path: "/v1/chat/completions".into(),
        headers: HeaderMap::new(),
        query: vec![],
        metadata: BTreeMap::new(),
        proxy_override: Some("direct".into()),
    }
}

fn sink(
    native: &NativeUsage,
) -> (
    Arc<UsagePublication>,
    Arc<RedisOutput>,
    Arc<RwLock<Arc<Config>>>,
) {
    let config = Arc::new(RwLock::new(Arc::new(
        Config::parse_yaml(b"usage-statistics-enabled: true\n").unwrap(),
    )));
    let output = Arc::new(RedisOutput::new(
        config.clone(),
        ManagementAuth::new(ManagementAuthConfig::default()),
        UsageOutput::default(),
    ));
    output.set_enabled(true);
    let plugins = Arc::new(RwLock::new(Arc::from([native.adapter.clone()])));
    (
        Arc::new(UsagePublication::new(
            output.clone(),
            config.clone(),
            plugins,
        )),
        output,
        config,
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_phases_publish_once_with_frozen_wire_identity_with_and_without_ledger() {
    let mut native = NativeUsage::new(json!({})).await;
    let (sink, output, _) = sink(&native);
    let (sent, mut requests) = mpsc::unbounded_channel();
    let app = Router::new().route("/chat/completions", post(move |axum::Json(body): axum::Json<Value>| {
        let sent = sent.clone();
        async move {
            sent.send(body.clone()).unwrap();
            axum::Json(json!({"model":"response-audit-model","service_tier":"response-audit-tier","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":120,"prompt_tokens_details":{"cached_tokens":20},"completion_tokens":40,"total_tokens":160}}))
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let stop = CancellationToken::new();
    let shutdown = stop.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.cancelled_owned())
            .await
            .unwrap();
    });
    let auth = Arc::new(CredentialSnapshot {
        id: "credential".into(),
        provider: "openai".into(),
        auth_index: "stable-index".into(),
        status: "active".into(),
        models: Arc::from([Arc::from("wire-draft"), Arc::from("wire-final")]),
        attributes: BTreeMap::from([
            ("base_url".into(), base),
            ("api_key".into(), "upstream-private-key".into()),
        ]),
        proxy_url: "direct".into(),
        ..Default::default()
    });
    let provider = Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
        "openai".into(),
        Arc::new(Transport::new(Default::default()).unwrap()),
        None,
        Arc::new(json!({})),
        Arc::new(Catalogs::embedded().unwrap()),
        None,
    )));
    for metered in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::open(directory.path().join("usage.sqlite3")).unwrap();
        store
            .set_inventory(Inventory {
                providers: vec![ProviderInfo {
                    provider_id: "openai".into(),
                    display_name: "OpenAI".into(),
                }],
                credentials: vec![CredentialInfo {
                    credential_id: "credential".into(),
                    provider_id: "openai".into(),
                    name: "usage".into(),
                    auth_index: "stable-index".into(),
                }],
            })
            .await
            .unwrap();
        let now = chrono::Utc::now().timestamp();
        let key = store
            .create_key(
                KeyCreate {
                    name: "metered".into(),
                    quota_usd: Some("1".into()),
                    ..Default::default()
                },
                now,
            )
            .await
            .unwrap()
            .resource
            .id;
        for (model, tier) in [("wire-draft", "default"), ("wire-final", "priority")] {
            store
                .create_price(PriceCreate {
                    provider_id: "openai".into(),
                    upstream_model: model.into(),
                    service_tier: tier.into(),
                    operation: "generate".into(),
                    spec: PriceSpec {
                        mode: PricingMode::Local,
                        reported_field: None,
                        metric_rates: vec![],
                        token_rates: Some(TokenRates {
                            input_uncached: "1".into(),
                            input_cache_read: "0.1".into(),
                            input_cache_write: "0".into(),
                            output_non_reasoning: "2".into(),
                            output_reasoning: "0".into(),
                            unclassified: "0".into(),
                        }),
                    },
                })
                .await
                .unwrap();
        }
        let mut ctx = (*context()).clone();
        let ledger = if metered {
            let admission = store
                .admit(AdmissionRequest {
                    request_id: ctx.request_id,
                    key_id: key,
                    now,
                })
                .await
                .unwrap();
            ctx.key_id = Some(key);
            ctx.scope = admission.scope.clone();
            Some((store.clone(), admission))
        } else {
            None
        };
        let ctx = Arc::new(ctx);
        let mut prepared = provider
            .prepare(
                request("wire-draft", "default"),
                auth.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let observation = ExecutionObservation::default();
        prepared.observation = Some(observation.clone());
        let scheduler = Arc::new(Scheduler::default());
        scheduler.replace(vec![auth.clone()]).unwrap();
        let lease = scheduler
            .acquire(
                &SelectionRequest {
                    provider: "openai".into(),
                    model: "wire-draft".into(),
                    scope: ctx.scope.clone(),
                    ..Default::default()
                },
                std::time::Instant::now(),
            )
            .unwrap();
        let task = ExecutionTask::start(scheduler, lease, ctx.clone(), &mut prepared, ledger)
            .await
            .unwrap()
            .with_usage_publisher(Some(sink.clone()));
        let draft = observation
            .begin_phase("wire-draft".into(), "default".into(), "generate".into())
            .await
            .unwrap();
        prepared.observation = Some(draft.observation.clone());
        provider
            .execute(
                prepared,
                auth.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap();
        let mut prepared = provider
            .prepare(
                request("wire-final", "priority"),
                auth.clone(),
                ctx.clone(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let final_phase = observation
            .begin_phase(
                prepared.upstream_model.clone(),
                prepared.service_tier.clone(),
                prepared.operation.clone(),
            )
            .await
            .unwrap();
        observation.select_primary(&final_phase).unwrap();
        prepared.observation = Some(final_phase.observation.clone());
        let tasks = RuntimeTasks::default();
        task.execute(provider.clone(), prepared, &tasks, CancellationToken::new())
            .await
            .unwrap()
            .body
            .collect()
            .await
            .unwrap();
        tasks.join().await.unwrap();
        let first_wire = requests.recv().await.unwrap();
        let final_wire = requests.recv().await.unwrap();
        assert_eq!(first_wire["model"], "wire-draft");
        assert_eq!(final_wire["model"], "wire-final");
        let first = native.record().await;
        let final_record = native.record().await;
        assert_eq!(first["RequestID"], draft.execution_id.to_string());
        assert_eq!(
            final_record["RequestID"],
            final_phase.execution_id.to_string()
        );
        assert_eq!(first["Model"], first_wire["model"]);
        assert_eq!(final_record["Model"], final_wire["model"]);
        assert_eq!(first["EffectiveServiceTier"], first_wire["service_tier"]);
        assert_eq!(
            final_record["EffectiveServiceTier"],
            final_wire["service_tier"]
        );
        assert_eq!(final_record["Alias"], "public-alias");
        assert_eq!(final_record["Source"], "stable-index");
        assert_eq!(final_record["Detail"]["InputTokens"], 120);
        let queued = output.pop_oldest(10).await;
        assert_eq!(queued.len(), 2);
        for (payload, record) in queued.iter().zip([&first, &final_record]) {
            let payload: Value = serde_json::from_slice(payload).unwrap();
            assert_eq!(payload["execution_id"], record["RequestID"]);
            assert_eq!(payload["operation"], "generate");
            assert_eq!(payload["model"], record["Model"]);
            assert_eq!(payload["tokens"]["input_tokens"], 120);
            let serialized = payload.to_string();
            assert!(serialized.contains(if metered { "client-key:" } else { "sha256:" }));
            assert_eq!(serialized.contains("upstream-private-key"), false);
        }
        if metered {
            let rows = store.usage_records(key, None, 10).await.unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].execution_id, draft.execution_id);
            assert_eq!(rows[1].execution_id, final_phase.execution_id);
            assert_eq!(rows[0].additional, true);
            assert_eq!(rows[1].additional, false);
            assert_eq!(rows[1].cost_usd.as_deref(), Some("0.00018200"));
        }
        store.shutdown().await.unwrap();
    }
    assert_eq!(native.state().await["usage"], 4);
    stop.cancel();
    server.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_execution_delivers_primary_and_additional_to_shared_subscribers_and_live_statistics()
 {
    let mut native = NativeUsage::new(json!({"usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5},"tool_usage":{"image_gen":{"input_tokens":1,"output_tokens":2,"total_tokens":3,"cost":"0.04"}},"output":[{"type":"image_generation_call","status":"completed","result":"image"}]})).await;
    let (sink, output, config) = sink(&native);
    let scheduler = Arc::new(Scheduler::default());
    let auth = Arc::new(CredentialSnapshot {
        id: "native".into(),
        provider: "fixture".into(),
        auth_index: "native-index".into(),
        status: "active".into(),
        models: Arc::from([Arc::from("wire-final")]),
        ..Default::default()
    });
    scheduler.replace(vec![auth.clone()]).unwrap();
    let registry = Arc::new(ModelRegistry::default());
    registry.register(
        auth.id.clone(),
        auth.provider.clone(),
        Arc::from([Arc::new(ModelInfo {
            id: "wire-final".into(),
            ..Default::default()
        })]),
    );
    let tasks = Arc::new(RuntimeTasks::default());
    let coordinator = Coordinator::new(
        config.read().unwrap().clone(),
        scheduler,
        registry,
        None,
        tasks.clone(),
    );
    let bridge = StreamBridge::new(
        tokio::runtime::Handle::current(),
        Arc::new(|_, _, _| unreachable!()),
    );
    coordinator.register_plugin_executor(
        "fixture".into(),
        native.adapter.clone(),
        bridge,
        "codex".into(),
    );
    coordinator.set_usage_publisher(Some(sink));
    *config.write().unwrap() =
        Arc::new(Config::parse_yaml(b"usage-statistics-enabled: false\n").unwrap());
    coordinator
        .execute(
            request("wire-final", "priority"),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .body
        .collect()
        .await
        .unwrap();
    tasks.join().await.unwrap();
    let primary = native.record().await;
    let additional = native.record().await;
    assert_eq!(primary["Model"], "wire-final");
    assert_eq!(primary["EffectiveServiceTier"], "priority");
    assert_eq!(additional["Model"], "gpt-image-2");
    assert_eq!(additional["Detail"]["InputTokens"], 1);
    assert_eq!(output.pop_oldest(10).await.len(), 0);
    *config.write().unwrap() =
        Arc::new(Config::parse_yaml(b"usage-statistics-enabled: true\n").unwrap());
    let (mut subscriber, unsubscribe) = output.subscribe_usage();
    assert_eq!(
        serde_json::from_slice::<Value>(&subscriber.recv().await.unwrap()).unwrap(),
        json!({"support_refresh":true})
    );
    coordinator
        .execute(
            request("wire-final", "priority"),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .body
        .collect()
        .await
        .unwrap();
    tasks.join().await.unwrap();
    for operation in ["generate", "images"] {
        let record = native.record().await;
        let payload: Value = serde_json::from_slice(&subscriber.recv().await.unwrap()).unwrap();
        assert_eq!(payload["execution_id"], record["RequestID"]);
        assert_eq!(payload["operation"], operation);
        if operation == "images" {
            assert_eq!(payload["cost_details"]["cost"], "0.04");
        }
    }
    let counted = coordinator
        .count_tokens(
            request("wire-final", "priority"),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    counted.body.collect().await.unwrap();
    tasks.join().await.unwrap();
    assert_eq!(native.state().await, json!({"usage":4,"execute":2}));
    assert_eq!(subscriber.try_recv().is_err(), true);
    unsubscribe();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_execution_without_usage_delivers_an_unknown_observation_once() {
    let mut native = NativeUsage::new(json!({"choices":[{"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}]})).await;
    let (sink, output, config) = sink(&native);
    let scheduler = Arc::new(Scheduler::default());
    let auth = Arc::new(CredentialSnapshot {
        id: "unknown".into(),
        provider: "fixture".into(),
        status: "active".into(),
        models: Arc::from([Arc::from("wire-final")]),
        ..Default::default()
    });
    scheduler.replace(vec![auth.clone()]).unwrap();
    let registry = Arc::new(ModelRegistry::default());
    registry.register(
        auth.id.clone(),
        auth.provider.clone(),
        Arc::from([Arc::new(ModelInfo {
            id: "wire-final".into(),
            ..Default::default()
        })]),
    );
    let tasks = Arc::new(RuntimeTasks::default());
    let coordinator = Coordinator::new(
        config.read().unwrap().clone(),
        scheduler,
        registry,
        None,
        tasks.clone(),
    );
    coordinator.register_plugin_executor(
        "fixture".into(),
        native.adapter.clone(),
        StreamBridge::new(
            tokio::runtime::Handle::current(),
            Arc::new(|_, _, _| unreachable!()),
        ),
        "openai".into(),
    );
    coordinator.set_usage_publisher(Some(sink));
    coordinator
        .execute(
            request("wire-final", "priority"),
            context(),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .body
        .collect()
        .await
        .unwrap();
    tasks.join().await.unwrap();
    let record = native.record().await;
    assert_eq!(record["Detail"], json!({}));
    let queued = output.pop_oldest(10).await;
    assert_eq!(queued.len(), 1);
    let queued: Value = serde_json::from_slice(&queued[0]).unwrap();
    assert_eq!(queued.get("tokens"), None);
    assert_eq!(queued.get("cost_details"), None);
    assert_eq!(native.state().await["usage"], 1);
}
