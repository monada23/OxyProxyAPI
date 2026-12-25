use std::{
    collections::BTreeMap,
    process::Command,
    sync::{Arc, RwLock},
};

use axum::{Router, body::Body, response::Response, routing::post};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use http::{HeaderMap, Method};
use http_body_util::BodyExt;
use oxyproxy_api::{
    config::Config,
    core::{
        AccessIdentity, CredentialSnapshot, ExecutionObservation, ExecutionRequest, RequestContext,
        ScopeSnapshot, SelectionRequest, coordinator::Coordinator, execution::ExecutionTask,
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
    transport::Transport,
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
        Self::with_format(payload, "openai").await
    }

    async fn with_format(payload: Value, format: &str) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let source = include_str!("fixtures/plugin/native_usage.c")
            .replace("USAGE_PAYLOAD", &STANDARD.encode(payload.to_string()))
            .replace("EXECUTOR_FORMAT", format)
            .replace(
                "VISIBLE_USAGE",
                &STANDARD.encode(json!({"usage":{"prompt_tokens":999}}).to_string()),
            );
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
        access: AccessIdentity {
            principal: "real-client-key".into(),
            provider: "config-inline".into(),
            is_native_key: true,
            metadata: Default::default(),
        },
        client_metadata: Default::default(),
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
        http_log: None,
        plugin_nested_execution: None,
        antigravity_credits: false,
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
async fn native_usage_subscriber_receives_exact_pinned_detail_wire() {
    let mut native = NativeUsage::new(json!({})).await;
    // sdk/pluginapi.UsageDetail at CPA 1c0d1cd5 exports only these counters.
    for (detail, expected) in [
        (
            json!({
                "input_tokens":101,"output_tokens":102,"reasoning_tokens":103,
                "cached_tokens":104,"cache_read_tokens":105,"cache_creation_tokens":106,
                "total_tokens":107,"cache_creation_5m_tokens":0,"cache_creation_1h_tokens":109,
                "text_input_tokens":110,"image_input_tokens":111,"audio_input_tokens":null,
                "video_input_tokens":113,"file_input_tokens":114,"cached_text_tokens":115,
                "cached_image_tokens":116,"cached_audio_tokens":117,"text_output_tokens":118,
                "image_output_tokens":119,"audio_output_tokens":120,
                "token_breakdown":{"total_tokens":107},"response_service_tier":"priority",
                "cache_creation_30m_tokens":0,"cache_creation_12h_tokens":12,
                "accepted_prediction_tokens":1,"rejected_prediction_tokens":2,
                "cache_details":{"ttl":"5m"},"web_search_requests":2,"image_count":1,
                "requested_image_details":{"size":"1024x1024"},
                "image_details":{"size":"1024x1024"},"media_counts":{"completion_media":1},
                "tool_usage_details":{"web_search_calls":2},"iterations":[{"tokens":3}],
                "cost_details":{"cost":0,"is_byok":false,"upstream_inference_cost":0.125},
                "speed":"fast","inference_geo":"us","upstream_service_tier":"ON_DEMAND"
            }),
            json!({
                "InputTokens":101,"OutputTokens":102,"ReasoningTokens":103,
                "CachedTokens":104,"CacheReadTokens":105,"CacheCreationTokens":106,
                "TotalTokens":107,"CacheCreation5mTokens":0,"CacheCreation1hTokens":109,
                "TextInputTokens":110,"ImageInputTokens":111,"AudioInputTokens":null,
                "VideoInputTokens":113,"FileInputTokens":114,"CachedTextTokens":115,
                "CachedImageTokens":116,"CachedAudioTokens":117,"TextOutputTokens":118,
                "ImageOutputTokens":119,"AudioOutputTokens":120
            }),
        ),
        (
            json!({}),
            json!({
                "InputTokens":0,"OutputTokens":0,"ReasoningTokens":0,
                "CachedTokens":0,"CacheReadTokens":0,"CacheCreationTokens":0,
                "TotalTokens":0,"CacheCreation5mTokens":null,"CacheCreation1hTokens":null,
                "TextInputTokens":null,"ImageInputTokens":null,"AudioInputTokens":null,
                "VideoInputTokens":null,"FileInputTokens":null,"CachedTextTokens":null,
                "CachedImageTokens":null,"CachedAudioTokens":null,"TextOutputTokens":null,
                "ImageOutputTokens":null,"AudioOutputTokens":null
            }),
        ),
    ] {
        let mut record = oxyproxy_api::plugin::services::UsageRecord::default();
        record.detail = detail;
        record.response_service_tier = "priority".into();
        oxyproxy_api::plugin::services::HostServices::publish_usage(
            &[native.adapter.clone()],
            &record,
            CancellationToken::new(),
        )
        .await;
        let received = native.record().await;
        assert_eq!(received["Detail"], expected);
        assert_eq!(received["ResponseServiceTier"], "priority");
    }
    assert_eq!(native.state().await["usage"], 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_phases_publish_once_with_frozen_native_and_plugin_principals() {
    let mut native = NativeUsage::new(json!({})).await;
    let (sink, output, _) = sink(&native);
    let (sent, mut requests) = mpsc::unbounded_channel();
    let app = Router::new().route("/chat/completions", post(move |axum::Json(body): axum::Json<Value>| {
        let sent = sent.clone();
        async move {
            let mut headers = HeaderMap::new();
            headers.insert("x-phase-model", body["model"].as_str().unwrap().parse().unwrap());
            headers.append("x-upstream-tag", "first".parse().unwrap());
            headers.append("x-upstream-tag", "second".parse().unwrap());
            headers.insert("x-ratelimit-remaining-requests", "17".parse().unwrap());
            sent.send(body).unwrap();
            (headers, axum::Json(json!({"model":"response-audit-model","service_tier":"response-audit-tier","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],"usage":{"prompt_tokens":120,"prompt_tokens_details":{"cached_tokens":20},"completion_tokens":40,"total_tokens":160}})))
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
    for native_key in [true, false] {
        let mut ctx = (*context()).clone();
        ctx.access = AccessIdentity {
            principal: if native_key {
                "real-config-key"
            } else {
                "real-plugin-principal"
            }
            .into(),
            provider: if native_key {
                "config-inline"
            } else {
                "plugin:fixture-auth:fixture-auth-plugin"
            }
            .into(),
            is_native_key: native_key,
            metadata: Default::default(),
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
        let task = ExecutionTask::start(scheduler, lease, ctx.clone(), &mut prepared)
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
        assert_eq!(final_record["Source"], "upstream-private-key");
        assert_eq!(final_record["AuthType"], "apikey");
        assert_eq!(final_record["Detail"]["InputTokens"], 120);
        let queued = output.pop_oldest(10).await;
        assert_eq!(queued.len(), 2);
        for (payload, record) in queued.iter().zip([&first, &final_record]) {
            let payload: Value = serde_json::from_slice(payload).unwrap();
            assert_eq!(payload["execution_id"], record["RequestID"]);
            assert_eq!(
                payload["latency_ms"],
                record["Latency"].as_i64().unwrap() / 1_000_000
            );
            assert_eq!(
                payload["ttft_ms"],
                record["TTFT"].as_i64().unwrap() / 1_000_000
            );
            assert_eq!(payload["response_headers"], record["ResponseHeaders"]);
            let headers = &payload["response_headers"];
            assert_eq!(headers["X-Phase-Model"], json!([record["Model"]]));
            assert_eq!(headers["X-Upstream-Tag"], json!(["first", "second"]));
            assert_eq!(headers["X-Ratelimit-Remaining-Requests"], json!(["17"]));
            assert_eq!(payload.get("operation"), None);
            assert_eq!(payload["model"], record["Model"]);
            assert_eq!(payload["tokens"]["input_tokens"], 120);
            let serialized = payload.to_string();
            assert_eq!(payload["api_key"], ctx.access.principal.as_ref());
            assert_eq!(payload["is_native_key"], native_key);
            assert_eq!(payload["access_provider"], ctx.access.provider.as_ref());
            assert!(!serialized.contains("client-key:") && !serialized.contains("sha256:"));
            assert_eq!(payload["source"], "upstream-private-key");
        }
    }
    assert_eq!(native.state().await["usage"], 4);
    stop.cancel();
    server.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn plugin_execution_publishes_only_primary_to_shared_subscribers_and_live_statistics() {
    let mut native = NativeUsage::with_format(json!({"usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5},"tool_usage":{"image_gen":{"input_tokens":1,"output_tokens":2,"total_tokens":3,"cost":"0.04"}},"output":[{"type":"image_generation_call","status":"completed","result":"image"}]}), "codex").await;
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
        Arc::new(Catalogs::embedded().unwrap()),
        Arc::from([]),
    );
    coordinator.set_usage_publisher(Some(sink));
    *config.write().unwrap() =
        Arc::new(Config::parse_yaml(b"usage-statistics-enabled: false\n").unwrap());
    let mut translated_context = (*context()).clone();
    translated_context.translation_hooks = Some(Arc::new(
        oxyproxy_api::plugin::TranslationHooks::new(Arc::from([native.adapter.clone()])),
    ));
    let visible = coordinator
        .execute(
            request("wire-final", "priority"),
            Arc::new(translated_context),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .body
        .collect()
        .await
        .unwrap()
        .to_bytes();
    let visible: Value = serde_json::from_slice(&visible).unwrap();
    assert_eq!(visible["usage"]["prompt_tokens"], 999);
    tasks.join().await.unwrap();
    let primary = native.record().await;
    assert_eq!(primary["Model"], "wire-final");
    assert_eq!(primary["EffectiveServiceTier"], "priority");
    assert_eq!(
        primary["Detail"]["InputTokens"], 3,
        "usage must be parsed before client response hooks"
    );
    assert!(native.records.try_recv().is_err());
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
    let record = native.record().await;
    let payload: Value = serde_json::from_slice(&subscriber.recv().await.unwrap()).unwrap();
    assert_eq!(payload["execution_id"], record["RequestID"]);
    assert_eq!(payload["tokens"]["input_tokens"], 3);
    assert_eq!(payload.get("operation"), None);
    assert!(native.records.try_recv().is_err());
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
    assert_eq!(native.state().await, json!({"usage":2,"execute":2}));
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
        tasks.clone(),
    );
    coordinator.register_plugin_executor(
        "fixture".into(),
        native.adapter.clone(),
        StreamBridge::new(
            tokio::runtime::Handle::current(),
            Arc::new(|_, _, _| unreachable!()),
        ),
        Arc::new(Catalogs::embedded().unwrap()),
        Arc::from([]),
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
    assert_eq!(record["Detail"]["InputTokens"], 0);
    assert_eq!(record["Detail"]["OutputTokens"], 0);
    assert_eq!(record["Detail"]["TextInputTokens"], Value::Null);
    assert_eq!(record["Failure"], json!({"StatusCode":0,"Body":""}));
    assert_eq!(record["ResponseHeaders"], Value::Null);
    assert_eq!(record.get("ClientMetadata"), None);
    assert_eq!(record.get("AccessTokenSha256"), None);
    assert_eq!(record.get("FailureCode"), None);
    let queued = output.pop_oldest(10).await;
    assert_eq!(queued.len(), 1);
    let queued: Value = serde_json::from_slice(&queued[0]).unwrap();
    assert_eq!(queued["tokens"]["input_tokens"], 0);
    assert_eq!(queued["tokens"]["cache_read_tokens_present"], true);
    assert_eq!(queued["failed"], false);
    assert_eq!(queued.get("cost_details"), None);
    assert_eq!(native.state().await["usage"], 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gemini_clean_eof_publishes_native_success_and_translated_truncation() {
    let mut native = NativeUsage::new(json!({})).await;
    let (sink, output, config) = sink(&native);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().route("/{*path}", post(|| async {
        ([("content-type", "text/event-stream")],
            "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hello\"}]}}],\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":1,\"totalTokenCount\":4,\"trafficType\":\"ON_DEMAND\",\"promptTokensDetails\":[{\"modality\":\"IMAGE\",\"tokenCount\":3}]}}\n\ndata: {\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":2,\"totalTokenCount\":5}}\n\n")
    }));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let auth = Arc::new(CredentialSnapshot {
        id: "gemini-eof".into(),
        provider: "gemini".into(),
        status: "active".into(),
        models: Arc::from([Arc::from("gemini-2.5-flash")]),
        attributes: BTreeMap::from([
            ("base_url".into(), base),
            ("api_key".into(), "fixture".into()),
        ]),
        proxy_url: "direct".into(),
        ..Default::default()
    });
    let scheduler = Arc::new(Scheduler::default());
    scheduler.replace(vec![auth.clone()]).unwrap();
    let registry = Arc::new(ModelRegistry::default());
    registry.register(
        auth.id.clone(),
        auth.provider.clone(),
        Arc::from([Arc::new(ModelInfo {
            id: "gemini-2.5-flash".into(),
            ..Default::default()
        })]),
    );
    let tasks = Arc::new(RuntimeTasks::default());
    let coordinator = Coordinator::new(
        config.read().unwrap().clone(),
        scheduler,
        registry,
        tasks.clone(),
    );
    coordinator.register_executor(
        "gemini".into(),
        Arc::new(ProviderExecutor::Gemini(
            oxyproxy_api::providers::gemini::GeminiProvider::new(
                Arc::new(Transport::new(Default::default()).unwrap()),
                Arc::new(json!({})),
                Arc::new(Catalogs::embedded().unwrap()),
                None,
            ),
        )),
    );
    coordinator.set_usage_publisher(Some(sink));
    for format in ["gemini", "openai"] {
        let mut request = request("gemini-2.5-flash", "");
        request.stream = true;
        request.path = "/plugin/generate".into();
        request.source_format = "gemini".into();
        request.response_format = format.into();
        request.payload =
            Bytes::from_static(br#"{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}"#);
        request.original_payload = request.payload.clone();
        let response = coordinator
            .execute(request, context(), CancellationToken::new())
            .await
            .unwrap();
        let result = response.body.collect().await;
        let failed = format == "openai";
        assert_eq!(result.is_err(), failed);
        tasks.join().await.unwrap();
        let record = native.record().await;
        assert_eq!(record["Failed"], failed);
        assert_eq!(record["Detail"]["InputTokens"], 3);
        assert_eq!(record["Detail"]["OutputTokens"], 2);
        assert_eq!(record["Detail"]["ImageInputTokens"], 3);
        assert_eq!(record["ResponseServiceTier"], "ON_DEMAND");
        assert_eq!(record["ServiceTier"], "auto");
        assert_eq!(record["Generate"], true);
        if failed {
            assert_eq!(record["Failure"]["StatusCode"], 502);
            assert!(
                record["Failure"]["Body"]
                    .as_str()
                    .unwrap()
                    .contains("finishReason")
            );
        }
        let queued = output.pop_oldest(10).await;
        assert_eq!(queued.len(), 1);
        let queued: Value = serde_json::from_slice(&queued[0]).unwrap();
        assert_eq!(queued["failed"], failed);
        assert_eq!(queued["tokens"]["input_tokens"], 3);
        assert_eq!(queued["tokens"]["output_tokens"], 2);
        assert_eq!(queued["tokens"]["image_input_tokens"], 3);
        assert_eq!(queued["upstream_service_tier"], "ON_DEMAND");
        assert_eq!(queued["service_tier"], "auto");
        assert_eq!(queued["generate"], true);
        if failed {
            assert_eq!(queued["fail"]["code"], "stream_truncated");
        }
    }
    tasks.shutdown().await.unwrap();
    server.abort();
    let _ = server.await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gemini_read_error_publishes_unknown_status_without_truncation() {
    let mut native = NativeUsage::new(json!({})).await;
    let (sink, output, config) = sink(&native);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let error_ready = Arc::new(tokio::sync::Notify::new());
    let peer_error_ready = error_ready.clone();
    let app = Router::new().route(
        "/{*path}",
        post(move || {
            let error_ready = peer_error_ready.clone();
            async move {
                Response::builder()
                    .status(200)
                    .header("content-type", "text/event-stream")
                    .body(Body::from_stream(
                        stream::once(async {
                            Ok::<_, std::io::Error>(Bytes::from_static(
                                b"data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hello\"}]}}]}\n\n",
                            ))
                        })
                        .chain(stream::once(async move {
                            error_ready.notified().await;
                            Err(std::io::Error::other("fixture stream failure"))
                        })),
                    ))
                    .unwrap()
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let auth = Arc::new(CredentialSnapshot {
        id: "gemini-read-error".into(),
        provider: "gemini".into(),
        status: "active".into(),
        models: Arc::from([Arc::from("gemini-2.5-flash")]),
        attributes: BTreeMap::from([
            ("base_url".into(), base),
            ("api_key".into(), "fixture".into()),
        ]),
        proxy_url: "direct".into(),
        ..Default::default()
    });
    let scheduler = Arc::new(Scheduler::default());
    scheduler.replace(vec![auth.clone()]).unwrap();
    let registry = Arc::new(ModelRegistry::default());
    registry.register(
        auth.id.clone(),
        auth.provider.clone(),
        Arc::from([Arc::new(ModelInfo {
            id: "gemini-2.5-flash".into(),
            ..Default::default()
        })]),
    );
    let tasks = Arc::new(RuntimeTasks::default());
    let coordinator = Coordinator::new(
        config.read().unwrap().clone(),
        scheduler,
        registry,
        tasks.clone(),
    );
    coordinator.register_executor(
        "gemini".into(),
        Arc::new(ProviderExecutor::Gemini(
            oxyproxy_api::providers::gemini::GeminiProvider::new(
                Arc::new(Transport::new(Default::default()).unwrap()),
                Arc::new(json!({})),
                Arc::new(Catalogs::embedded().unwrap()),
                None,
            ),
        )),
    );
    coordinator.set_usage_publisher(Some(sink));
    let mut request = request("gemini-2.5-flash", "");
    request.stream = true;
    request.path = "/plugin/generate".into();
    request.source_format = "gemini".into();
    request.response_format = "gemini".into();
    request.payload =
        Bytes::from_static(br#"{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}"#);
    request.original_payload = request.payload.clone();
    let response = coordinator
        .execute(request, context(), CancellationToken::new())
        .await
        .unwrap();
    let mut body = response.body.into_data_stream();
    let first = body.next().await.unwrap().unwrap();
    assert!(String::from_utf8_lossy(&first).contains("hello"));
    error_ready.notify_one();
    let mut stream_error = None;
    while let Some(chunk) = body.next().await {
        if let Err(error) = chunk {
            stream_error = Some(error.to_string());
            break;
        }
    }
    let stream_error = stream_error.unwrap();
    assert!(!stream_error.is_empty());
    tasks.join().await.unwrap();
    let record = native.record().await;
    assert_eq!(record["Failed"], true);
    assert_eq!(
        record["Failure"],
        json!({"StatusCode":0,"Body":stream_error})
    );
    let queued = output.pop_oldest(10).await;
    assert_eq!(queued.len(), 1);
    let queued: Value = serde_json::from_slice(&queued[0]).unwrap();
    assert_eq!(queued["failed"], true);
    assert_eq!(queued["fail"]["status_code"], 500);
    assert_eq!(queued["fail"]["code"], "stream_truncated");
    server.abort();
    let _ = server.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn structured_stream_rejection_publishes_configured_failure_classification() {
    let mut native = NativeUsage::new(json!({})).await;
    let (sink, output, config) = sink(&native);
    let configured_body = r#"{"error":{"status":429,"message":"configured stream failure"}}"#;
    for (body, status, action, code) in [
        (configured_body, 429, Some("stop"), Some("request_scoped")),
        (
            configured_body,
            429,
            Some("continue"),
            Some("request_scoped"),
        ),
        (
            configured_body,
            429,
            Some("stop-and-cooldown"),
            Some("force_cooldown"),
        ),
        (
            configured_body,
            429,
            Some("continue-and-cooldown"),
            Some("force_cooldown"),
        ),
        (
            r#"{"error":{"status":429,"message":"upstream failure","code":"credential_rejected"}}"#,
            429,
            None,
            None,
        ),
        (
            r#"{"error":{"status":400,"message":"invalid request","code":"credential_rejected"}}"#,
            400,
            None,
            Some("request_scoped"),
        ),
        (
            r#"{"error":{"status":422,"message":"invalid request","code":"credential_rejected"}}"#,
            422,
            None,
            Some("request_scoped"),
        ),
    ] {
        let app = Router::new().route(
            "/chat/completions",
            post(move || async move {
                (
                    [("content-type", "text/event-stream")],
                    format!("data: {body}\n\n"),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let auth = Arc::new(CredentialSnapshot {
            id: "structured-error".into(),
            provider: "openai".into(),
            status: "active".into(),
            models: Arc::from([Arc::from("wire-final")]),
            attributes: BTreeMap::from([
                ("base_url".into(), base.clone()),
                ("api_key".into(), "fixture".into()),
            ]),
            metadata: action.map_or_else(BTreeMap::new, |action| {
                BTreeMap::from([(
                    "request_scoped_errors".into(),
                    json!([
                        {"status":429,"match":["configured stream failure"],"action":action}
                    ]),
                )])
            }),
            proxy_url: "direct".into(),
            ..Default::default()
        });
        let scheduler = Arc::new(Scheduler::default());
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
            tasks.clone(),
        );
        coordinator.register_executor(
            "openai".into(),
            Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
                "openai".into(),
                Arc::new(Transport::new(Default::default()).unwrap()),
                None,
                Arc::new(json!({})),
                Arc::new(Catalogs::embedded().unwrap()),
                None,
            ))),
        );
        coordinator.set_usage_publisher(Some(sink.clone()));
        let mut request = request("wire-final", "");
        request.stream = true;
        request.payload =
            Bytes::from_static(br#"{"model":"wire-final","messages":[],"stream":true}"#);
        request.original_payload = request.payload.clone();
        let response = coordinator
            .execute(request, context(), CancellationToken::new())
            .await
            .unwrap();
        assert!(response.body.collect().await.is_err());
        tasks.join().await.unwrap();
        let record = native.record().await;
        assert_eq!(record["Failed"], true);
        assert_eq!(record["Failure"], json!({"StatusCode":status,"Body":body}));
        let queued = output.pop_oldest(10).await;
        assert_eq!(queued.len(), 1);
        let queued: Value = serde_json::from_slice(&queued[0]).unwrap();
        let mut expected = json!({"status_code":status,"body":body});
        if let Some(code) = code {
            expected["code"] = code.into();
        }
        assert_eq!(queued["fail"], expected, "action={action:?}, body={body}");
        server.abort();
        let _ = server.await;
    }
}
