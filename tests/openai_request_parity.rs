use axum::{
    Router,
    body::{Body, to_bytes},
    routing::post,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, Method, Request, StatusCode};
use oxyproxy_api::{
    config::Config,
    core::{
        CredentialSnapshot, ExecutionRequest, PreparedExecution, RequestContext,
        coordinator::Coordinator,
    },
    http::public::{inference, responses, state::PublicState},
    logging::{Logger, LoggingConfig},
    plugin::{NativePlugin, TranslationHooks, adapters::PluginAdapter},
    providers::{ProviderExecutor, openai::OpenAiCompatProvider},
    registry::{ModelInfo, ModelRegistry, catalog::Catalogs},
    runtime::RuntimeTasks,
    scheduler::{Scheduler, SchedulerConfig},
    transport::Transport,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    process::Command,
    sync::{Arc, RwLock},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

struct Fixture {
    _directory: tempfile::TempDir,
    state: Arc<PublicState>,
    upstream: tokio::task::JoinHandle<()>,
    requests: mpsc::UnboundedReceiver<Value>,
    credential: Arc<CredentialSnapshot>,
}

impl Fixture {
    async fn new(is_compat: bool, rewrite: Option<Value>, normalized_key: Option<&str>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let (sender, requests) = mpsc::unbounded_channel();
        let app = Router::new().route("/v1/chat/completions", post(move |body: Bytes| {
            let sender = sender.clone();
            async move {
                sender.send(serde_json::from_slice(&body).unwrap()).unwrap();
                axum::Json(json!({"id":"chat-fixed","object":"chat.completion","model":"selected",
                    "choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
                    "usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let upstream = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = Arc::new(
            Config::parse_yaml(
                &serde_json::to_vec(&json!({
                    "port":0,"api-keys":["test-secret"],
                    "openai-compatibility":[{"name":"named","base-url":format!("http://{address}/v1"),
                        "support-prompt-cache-key":true,
                        "models":[{"name":"selected","alias":"public","is-compat":is_compat}]}]
                }))
                .unwrap(),
            )
            .unwrap(),
        );
        // CPA drops compatibility entries without a base URL before executors see them.
        assert_eq!(config.value["openai-compatibility"][0]["name"], "named");
        assert_eq!(
            config.value["openai-compatibility"][0]["models"][0]["is-compat"],
            is_compat
        );
        assert_eq!(
            config.value["openai-compatibility"][0]["support-prompt-cache-key"],
            true
        );
        let credential = Arc::new(CredentialSnapshot {
            id: "fixed".into(),
            provider: "named".into(),
            status: "active".into(),
            models: Arc::from([Arc::from("public")]),
            capacity: 8,
            attributes: BTreeMap::from([("base_url".into(), format!("http://{address}/v1"))]),
            metadata: BTreeMap::from([(
                "models".into(),
                json!([{"name":"selected","alias":"public"}]),
            )]),
            ..Default::default()
        });
        let scheduler = Arc::new(Scheduler::new(SchedulerConfig::default()));
        scheduler.register(credential.clone()).unwrap();
        let registry = Arc::new(ModelRegistry::default());
        registry.register(
            credential.id.clone(),
            credential.provider.clone(),
            Arc::from([Arc::new(ModelInfo {
                id: "public".into(),
                user_defined: true,
                ..Default::default()
            })]),
        );
        let catalogs = Arc::new(Catalogs::embedded().unwrap());
        let coordinator = Arc::new(Coordinator::new(
            config.clone(),
            scheduler,
            registry,
            Arc::new(RuntimeTasks::default()),
        ));
        coordinator.register_executor(
            "named".into(),
            Arc::new(ProviderExecutor::OpenAi(OpenAiCompatProvider::new(
                "named".into(),
                Arc::new(Transport::new(Default::default()).unwrap()),
                None,
                Arc::new(config.value.clone()),
                catalogs.clone(),
                None,
            ))),
        );
        let plugins: Arc<[Arc<PluginAdapter>]> = if rewrite.is_some() || normalized_key.is_some() {
            let source = directory.path().join("rewrite.c");
            let library = directory.path().join(if cfg!(target_os = "macos") {
                "rewrite.dylib"
            } else {
                "rewrite.so"
            });
            std::fs::write(&source, r#"
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef struct {void *ptr;size_t len;} buffer;
typedef struct {uint32_t abi;void *ctx;int(*call)(void*,const char*,const uint8_t*,size_t,buffer*);void(*free_buffer)(void*,size_t);} host_api;
typedef struct {uint32_t abi;int(*call)(const char*,const uint8_t*,size_t,buffer*);void(*free_buffer)(void*,size_t);void(*shutdown)(void);} plugin_api;
static const host_api *host;
static void release(void *p,size_t n){(void)n;free(p);}
static void stop(void){}
static int call(const char *method,const uint8_t *request,size_t len,buffer *out){
 if(!strcmp(method,"plugin.register")){
  const char *registration="{\"ok\":true,\"result\":{\"schema_version\":11,\"metadata\":{\"name\":\"request-rewrite\",\"version\":\"fixture\",\"author\":\"fixture\",\"githubrepository\":\"https://example.invalid/fixture\"},\"capabilities\":{\"request_interceptor\":true,\"request_normalizer\":true}}}";
  out->len=strlen(registration);out->ptr=malloc(out->len);memcpy(out->ptr,registration,out->len);return 0;
 }
 buffer result={0};int rc=host->call(host->ctx,method,request,len,&result);
 if(!rc){out->len=result.len;out->ptr=malloc(out->len);memcpy(out->ptr,result.ptr,out->len);}
 if(result.ptr)host->free_buffer(result.ptr,result.len);return rc;
}
int cliproxy_plugin_init(const host_api *api,plugin_api *out){host=api;out->abi=1;out->call=call;out->free_buffer=release;out->shutdown=stop;return 0;}
"#).unwrap();
            let output = Command::new(std::env::var_os("CC").unwrap_or_else(|| "cc".into()))
                .args(if cfg!(target_os = "macos") {
                    &["-dynamiclib", "-fPIC"][..]
                } else {
                    &["-shared", "-fPIC"][..]
                })
                .arg(source)
                .arg("-o")
                .arg(&library)
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let normalized_key = normalized_key.map(str::to_owned);
            let native = NativePlugin::load(
                "request-rewrite",
                library,
                Arc::new(move |_, method, bytes| {
                    let result = match method {
                        "request.intercept_after" => {
                            let input: Value = serde_json::from_slice(bytes).unwrap();
                            assert_eq!(input["Model"], "selected");
                            assert_eq!(input["RequestedModel"], "public");
                            assert_eq!(input["ToFormat"], "openai");
                            let body: Value = serde_json::from_slice(
                                &STANDARD.decode(input["Body"].as_str().unwrap()).unwrap(),
                            )
                            .unwrap();
                            assert_eq!(body["model"], "public");
                            rewrite.as_ref().map_or_else(
                                || json!({}),
                                |body| json!({"Body":STANDARD.encode(body.to_string())}),
                            )
                        }
                        "request.normalize" => {
                            let input: Value = serde_json::from_slice(bytes).unwrap();
                            let mut body: Value = serde_json::from_slice(
                                &STANDARD.decode(input["Body"].as_str().unwrap()).unwrap(),
                            )
                            .unwrap();
                            if let Some(key) = &normalized_key {
                                body["prompt_cache_key"] = json!(key);
                            }
                            json!({"Body":STANDARD.encode(body.to_string())})
                        }
                        _ => json!({}),
                    };
                    Ok(serde_json::to_vec(&json!({"ok":true,"result":result})).unwrap())
                }),
            )
            .unwrap();
            Arc::from([
                PluginAdapter::register(native, CancellationToken::new(), b"{}")
                    .await
                    .unwrap(),
            ])
        } else {
            Arc::from([])
        };
        coordinator.set_plugins(plugins.clone());
        let logger = Arc::new(Logger::new(LoggingConfig {
            request_log: false,
            commercial_mode: false,
            error_logs_max_files: 0,
            logs_max_total_size_mb: 0,
            directory: directory.path().join("logs"),
            version: "test".into(),
        }));
        let state = Arc::new(PublicState {
            coordinator,
            logger,
            config: Arc::new(RwLock::new(config)),
            catalogs,
            home: None,
            plugins: Arc::new(RwLock::new(plugins)),
        });
        Self {
            _directory: directory,
            state,
            upstream,
            requests,
            credential,
        }
    }

    async fn call(&self, path: &str, body: Value) -> Value {
        let response = inference::routes(self.state.clone())
            .merge(responses::http::routes(self.state.clone()))
            .oneshot(
                Request::post(path)
                    .header("authorization", "Bearer test-secret")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        serde_json::from_slice(&body).unwrap()
    }

    async fn prepare(
        &self,
        source: &str,
        working: Value,
        original: Value,
        operation: &str,
    ) -> PreparedExecution {
        let config = self.state.config.read().unwrap().value.clone();
        let provider = OpenAiCompatProvider::new(
            "named".into(),
            Arc::new(Transport::new(Default::default()).unwrap()),
            None,
            Arc::new(config),
            self.state.catalogs.clone(),
            None,
        );
        let path = if source == "openai-response" {
            "/v1/responses"
        } else {
            "/v1/chat/completions"
        };
        let context = Arc::new(RequestContext {
            request_id: uuid::Uuid::nil(),
            trace_id: "".into(),
            access: Default::default(),
            client_metadata: Default::default(),
            scope: Default::default(),
            requested_model: "public".into(),
            route: path.into(),
            source_format: source.into(),
            target_format: "openai".into(),
            session_id: None,
            parent_session_id: None,
            execution_session_id: None,
            caller_scope: "".into(),
            client_key_hash: None,
            request_capture: None,
            http_log: None,
            plugin_nested_execution: None,
            antigravity_credits: false,
            translation_hooks: Some(Arc::new(TranslationHooks::new(
                self.state.plugins.read().unwrap().clone(),
            ))),
        });
        provider
            .prepare(
                ExecutionRequest {
                    model: "selected".into(),
                    payload: Bytes::from(working.to_string()),
                    original_payload: Bytes::from(original.to_string()),
                    source_format: source.into(),
                    response_format: source.into(),
                    stream: false,
                    operation: operation.into(),
                    method: Method::POST,
                    path: path.into(),
                    headers: HeaderMap::new(),
                    query: vec![],
                    metadata: BTreeMap::new(),
                    proxy_override: None,
                },
                self.credential.clone(),
                context,
                CancellationToken::new(),
            )
            .await
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.upstream.abort();
    }
}

#[tokio::test]
async fn selected_compat_model_preserves_claude_reasoning_without_copilot_media() {
    for is_compat in [false, true] {
        let mut fixture = Fixture::new(is_compat, None, None).await;
        for (model, thinking, reasoning_active) in [
            (
                "public",
                json!({"type":"enabled","budget_tokens":1024}),
                true,
            ),
            ("public(high)", Value::Null, true),
            (
                "public(none)",
                json!({"type":"enabled","budget_tokens":1024}),
                false,
            ),
        ] {
            fixture.call("/v1/messages", json!({"model":model,"max_tokens":64,
            "thinking":thinking,
            "messages":[
                {"role":"user","content":"hello"},
                {"role":"assistant","content":[{"type":"thinking","thinking":"unsigned replay","signature":""},{"type":"text","text":"first"}]},
                {"role":"user","content":"use a tool"},
                {"role":"assistant","content":[{"type":"tool_use","id":"call-1","name":"lookup","input":{}}]},
                {"role":"user","content":[{"type":"tool_result","tool_use_id":"call-1","content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"AA=="}}]}]}
            ]})).await;
            let wire = fixture.requests.recv().await.unwrap();
            assert_eq!(wire["model"], "selected");
            let messages = wire["messages"].as_array().unwrap();
            let replay = messages
                .iter()
                .find(|m| m["role"] == "assistant" && m["tool_calls"].is_null())
                .unwrap();
            assert_eq!(
                replay.get("reasoning_content"),
                is_compat.then(|| json!("unsigned replay")).as_ref()
            );
            let call = messages
                .iter()
                .find(|m| m["tool_calls"].is_array())
                .unwrap();
            assert_eq!(
                call.get("reasoning_content"),
                (is_compat && reasoning_active).then(|| json!(" ")).as_ref()
            );
            let tool = messages.iter().find(|m| m["role"] == "tool").unwrap();
            assert!(
                tool["content"].is_string(),
                "ordinary compatibility must not opt into Copilot inline media"
            );
            assert!(messages.iter().any(|m| {
                m["role"] == "user"
                    && m["content"]
                        .as_array()
                        .is_some_and(|parts| parts.iter().any(|p| p["type"] == "image_url"))
            }));
        }
    }
}

#[tokio::test]
async fn responses_configuration_updates_use_the_working_source_for_generate_and_count() {
    let original = json!({"model":"public","reasoning":{"effort":"low"},"input":[{"role":"user","content":"hello"}]});
    let mut working = original.clone();
    working["input"].as_array_mut().unwrap().extend([
        json!({"type":"configuration_update","reasoning":{"effort":"medium"}}),
        json!({"type":"configuration_update","reasoning":{"effort":"high"}}),
    ]);
    let mut fixture = Fixture::new(false, Some(working.clone()), None).await;
    fixture.call("/v1/responses", original.clone()).await;
    let wire = fixture.requests.recv().await.unwrap();
    assert_eq!(wire["reasoning_effort"], "high");
    assert!(wire.get("input").is_none());

    let prepared = fixture
        .prepare("openai-response", working, original, "count_tokens")
        .await;
    let counted: Value = serde_json::from_slice(&prepared.request.body).unwrap();
    assert_eq!(counted["reasoning_effort"], "high");
    assert!(counted.get("input").is_none());
}

#[tokio::test]
async fn cache_keys_prefer_working_then_original_then_translated_payload() {
    for (working_key, original_key, expected) in [
        (Some(" new "), Some("old"), "new"),
        (Some("  "), Some(" old "), "old"),
        (None, Some(" old "), "old"),
        (Some("  "), Some("  "), "translated"),
        (None, None, "translated"),
    ] {
        let mut original = json!({"model":"public","messages":[{"role":"user","content":"hello"}]});
        if let Some(key) = original_key {
            original["prompt_cache_key"] = json!(key);
        }
        let mut working = original.clone();
        working["messages"][0]["content"] = json!("rewritten after auth");
        working.as_object_mut().unwrap().remove("prompt_cache_key");
        if let Some(key) = working_key {
            working["prompt_cache_key"] = json!(key);
        }
        let fixture = Fixture::new(false, None, Some("translated")).await;
        let prepared = fixture
            .prepare("openai", working, original, "generate")
            .await;
        let wire: Value = serde_json::from_slice(&prepared.request.body).unwrap();
        assert_eq!(wire["model"], "selected");
        assert_eq!(wire["messages"][0]["content"], "rewritten after auth");
        assert_eq!(wire["prompt_cache_key"], expected);
    }
}

#[tokio::test]
async fn after_auth_replacement_becomes_the_original_for_cache_keys() {
    for (working_key, expected) in [
        (Some(" new "), "new"),
        (Some("  "), "translated"),
        (None, "translated"),
    ] {
        let original = json!({"model":"public","prompt_cache_key":"old",
            "messages":[{"role":"user","content":"hello"}]});
        let mut working = json!({"model":"public",
            "messages":[{"role":"user","content":"rewritten after auth"}]});
        if let Some(key) = working_key {
            working["prompt_cache_key"] = json!(key);
        }
        let mut fixture = Fixture::new(false, Some(working), Some("translated")).await;
        fixture.call("/v1/chat/completions", original).await;
        let wire = fixture.requests.recv().await.unwrap();
        assert_eq!(wire["model"], "selected");
        assert_eq!(wire["messages"][0]["content"], "rewritten after auth");
        assert_eq!(wire["prompt_cache_key"], expected);
    }
}
